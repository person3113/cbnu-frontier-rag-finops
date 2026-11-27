<#
이 스크립트는 인스턴스가 사라져도 살아남아야 하는 상태를 S3 상태 버킷에 올린다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\snapshot-state.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, aws-cli(s3 sync·cp), docker(Chroma 볼륨 tar)
워크플로우 단계: 수집·적재 -> [스냅샷] -> (Spot 회수 · destroy) -> restore-state.ps1

보존 대상은 ADR-014 표가 정한다 — 수집 원본·정제본과 Chroma 벡터 인덱스다.
**PostgreSQL 회원 데이터는 폐기 대상이라 여기서 올리지 않는다**(ADR-018). 재생성이 가입 요청
한 번이라, 10일치 수집을 지키려고 만든 장치에 30초면 다시 만드는 것을 얹지 않는다.

NOTE: 실행 위치는 **로컬 Windows**다. 지금 보호해야 할 원본이 로컬에 쌓이고 있고(#99가 매일
      돌린다) Chroma도 로컬 compose 볼륨에 있다. 인스턴스(#150) 위에서 도는 판본은 그 인스턴스가
      실제로 생길 때 같은 절차를 bash로 옮긴다 — 지금 만들면 검증할 자리가 없다.
#>

[CmdletBinding()]
param(
    # 비우면 terraform output에서 읽는다. 계정 ID가 이름에 들어가 저장소에 적어 둘 수 없다.
    [string]$Bucket,

    # 청킹 규칙 버전. 청킹 구현은 #26이라 그때까지 고정값이다. 규칙이 생기면 그쪽이 원본이 된다.
    [string]$ChunkerVersion = "v1",

    [string]$EmbeddingModel,
    [string]$EmbeddingRevision,

    # docker compose 기본 프로젝트 이름(`compose` 디렉터리) + 볼륨 이름.
    [string]$ChromaVolume = "compose_chroma-data",

    # 원본만 올리고 벡터는 건너뛴다. 수집 중 주기 스냅샷처럼 인덱스가 아직 없을 때 쓴다.
    [switch]$SkipVectors
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$Bucket = Get-StateBucket -Bucket $Bucket
Write-Host "상태 버킷: s3://$Bucket"

# ---- 수집 원본·정제본 (재수집 10일. K-4 증빙의 원천) ----

# NOTE: `--delete`를 붙이지 않는다. 로컬이 비어 있는 상태로 한 번 잘못 돌면 버킷의 10일치가
#       같이 지워진다. 스냅샷은 쌓는 방향으로만 동작한다.
$sources = @(
    @{ Local = "data\raw\tour"; Key = "source/tourapi" },
    @{ Local = "data\raw\culture"; Key = "source/culture" }
)

foreach ($source in $sources) {
    $localPath = Join-Path $RepoRoot $source.Local
    if (-not (Test-Path $localPath)) {
        Write-Host "건너뜀 — $($source.Local) 이 없다"
        continue
    }
    Write-Host "원본 업로드: $($source.Local) -> s3://$Bucket/$($source.Key)/"
    Invoke-Native aws @("s3", "sync", $localPath, "s3://$Bucket/$($source.Key)/", "--only-show-errors")
}

# ---- Chroma 벡터 인덱스 (재생성 가능하지만 수십 분. 기동 경로에서 그 시간을 뺀다) ----

if ($SkipVectors) {
    Write-Host "벡터 스냅샷 건너뜀 (-SkipVectors)"
    exit 0
}

if (-not (Test-DockerVolumeExists -VolumeName $ChromaVolume)) {
    Write-Host "벡터 스냅샷 건너뜀 — 도커 볼륨 '$ChromaVolume' 이 없다. 적재 전이면 정상이다."
    exit 0
}

$vectorKey = "$(Get-VectorPrefix -ChunkerVersion $ChunkerVersion -EmbeddingModel $EmbeddingModel -EmbeddingRevision $EmbeddingRevision)/chroma.tar.gz"

# 컨테이너를 세우고 묶는다. 도는 중에 묶으면 SQLite와 HNSW의 시점이 어긋난 스냅샷이 나오고,
# 그건 복원할 때까지 멀쩡해 보인다 (state-common.ps1 Get-ContainersUsingVolume).
$running = Get-ContainersUsingVolume -VolumeName $ChromaVolume
$stageDir = Join-Path ([System.IO.Path]::GetTempPath()) "cbnu-state-snapshot-$(Get-Random)"
New-Item -ItemType Directory -Path $stageDir | Out-Null

try {
    if ($running.Count -gt 0) {
        Write-Host "Chroma 컨테이너 $($running.Count)개를 잠시 세운다"
        Invoke-Native docker (@("stop") + $running)
    }

    Write-Host "벡터 인덱스 압축: $ChromaVolume"
    Invoke-Native docker @(
        "run", "--rm",
        "-v", "${ChromaVolume}:/data:ro",
        "-v", "${stageDir}:/backup",
        "alpine:3.21",
        "tar", "czf", "/backup/chroma.tar.gz", "-C", "/data", "."
    )

    Write-Host "벡터 업로드: s3://$Bucket/$vectorKey"
    Invoke-Native aws @("s3", "cp", (Join-Path $stageDir "chroma.tar.gz"), "s3://$Bucket/$vectorKey", "--only-show-errors")
}
finally {
    # 압축이 실패해도 컨테이너는 되돌려 놓는다. 세워 둔 채 끝나면 다음 사람이 원인을 못 찾는다.
    if ($running.Count -gt 0) {
        Write-Host "Chroma 컨테이너를 다시 올린다"
        & docker start @running | Out-Null
    }
    Remove-Item -Recurse -Force $stageDir -ErrorAction SilentlyContinue
}

Write-Host "스냅샷 완료"
Invoke-Native aws @("s3", "ls", "--recursive", "--human-readable", "--summarize", "s3://$Bucket/")
