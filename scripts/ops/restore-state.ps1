<#
이 스크립트는 S3 상태 버킷의 스냅샷을 내려받아 로컬 원본과 Chroma 볼륨을 되살린다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\restore-state.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, aws-cli(s3 sync·cp), docker(볼륨에 tar 풀기)
워크플로우 단계: snapshot-state.ps1 -> (Spot 회수 · destroy · 새 환경) -> [복원] -> 기동

**벡터 스냅샷에는 버전 가드가 걸린다.** 현재 설정된 임베딩 모델·리비전·chunkerVersion으로
만든 키가 버킷에 없으면 **되살리지 않고 건너뛴다**(ADR-014 1절). 모델이나 리비전이 바뀌면
같은 공간에서 비교할 수 없으므로, 낡은 벡터를 조용히 되살리는 쪽이 지우는 쪽보다 위험하다.
그때는 원본이 남아 있으므로 적재 배치(#26)가 다시 만든다.

NOTE: PostgreSQL 회원 데이터는 복원 대상이 아니다 — 애초에 스냅샷에 없다(ADR-018).
      시연·측정 직전에 계정을 새로 만든다.
#>

[CmdletBinding()]
param(
    [string]$Bucket,
    [string]$ChunkerVersion = "v1",
    [string]$EmbeddingModel,
    [string]$EmbeddingRevision,
    [string]$ChromaVolume = "compose_chroma-data",

    # 원본만 되살리고 벡터는 건드리지 않는다. 인덱스를 일부러 다시 만들 때 쓴다.
    [switch]$SkipVectors
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$Bucket = Get-StateBucket -Bucket $Bucket
Write-Host "상태 버킷: s3://$Bucket"

# ---- 수집 원본·정제본 ----

$sources = @(
    @{ Local = "data\raw\tour"; Key = "source/tourapi" },
    @{ Local = "data\raw\culture"; Key = "source/culture" }
)

foreach ($source in $sources) {
    $localPath = Join-Path $RepoRoot $source.Local
    Write-Host "원본 복원: s3://$Bucket/$($source.Key)/ -> $($source.Local)"
    Invoke-Native aws @("s3", "sync", "s3://$Bucket/$($source.Key)/", $localPath, "--only-show-errors")
}

# ---- Chroma 벡터 인덱스 — 버전이 맞을 때만 ----

if ($SkipVectors) {
    Write-Host "벡터 복원 건너뜀 (-SkipVectors)"
    exit 0
}

$vectorKey = "$(Get-VectorPrefix -ChunkerVersion $ChunkerVersion -EmbeddingModel $EmbeddingModel -EmbeddingRevision $EmbeddingRevision)/chroma.tar.gz"

$vectorExists = Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $Bucket, "--key", $vectorKey)
if (-not $vectorExists) {
    # 버전 가드가 걸린 자리다. 실패가 아니라 설계된 분기이므로 0으로 끝낸다.
    Write-Host "벡터 스냅샷 없음 — s3://$Bucket/$vectorKey"
    Write-Host "현재 설정에 맞는 인덱스가 버킷에 없다. 되살리지 않고 원본에서 재생성한다 (적재 배치 #26)."
    exit 0
}

$stageDir = Join-Path ([System.IO.Path]::GetTempPath()) "cbnu-state-restore-$(Get-Random)"
New-Item -ItemType Directory -Path $stageDir | Out-Null
$running = @()

try {
    Write-Host "벡터 다운로드: s3://$Bucket/$vectorKey"
    Invoke-Native aws @("s3", "cp", "s3://$Bucket/$vectorKey", (Join-Path $stageDir "chroma.tar.gz"), "--only-show-errors")

    $running = Get-ContainersUsingVolume -VolumeName $ChromaVolume
    if ($running.Count -gt 0) {
        Write-Host "Chroma 컨테이너 $($running.Count)개를 잠시 세운다"
        Invoke-Native docker (@("stop") + $running)
    }

    # 볼륨을 비우고 푼다. 남은 파일 위에 덮으면 이전 컬렉션의 세그먼트가 섞여, 스냅샷 시점이
    # 아니라 두 시점이 겹친 인덱스가 된다.
    # NOTE: `-v`로 지정한 볼륨이 없으면 docker가 빈 볼륨을 만들어 준다 — 새 환경의 정상 경로다.
    Write-Host "볼륨에 풀기: $ChromaVolume"
    Invoke-Native docker @(
        "run", "--rm",
        "-v", "${ChromaVolume}:/data",
        "-v", "${stageDir}:/backup:ro",
        "alpine:3.21",
        "sh", "-c", "rm -rf /data/..?* /data/.[!.]* /data/* && tar xzf /backup/chroma.tar.gz -C /data"
    )
}
finally {
    if ($running.Count -gt 0) {
        Write-Host "Chroma 컨테이너를 다시 올린다"
        & docker start @running | Out-Null
    }
    Remove-Item -Recurse -Force $stageDir -ErrorAction SilentlyContinue
}

Write-Host "복원 완료"
