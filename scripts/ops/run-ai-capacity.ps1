<#
이 스크립트는 AI 경로 처리 상한 회차(#335)의 **자산을 S3로 올리고, 끝난 회차의 결과를 받아 온다.**

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\run-ai-capacity.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, aws-cli(s3 cp · sync), scripts/measure/ai_capacity_probe.py,
                 scripts/measure/ai-capacity-agent.sh(인스턴스 안에서 실제로 도는 쪽)
워크플로우 단계: [자산 업로드] -> start-stack.ps1 -MeasureJob ai-capacity -ArmKnobs(두 인스턴스가 에이전트 기동) ->
                 [결과 수신] -> `_docs/reports/raw/` 리포트 -> stop-stack.ps1

BUSINESS: **`ssm:SendCommand`가 정책에서 빠져 있어**(infra/iam/README.md) 로컬에서 인스턴스에
          명령을 밀어 넣을 수 없다. run-embedding-bench.ps1(#276)과 같은 모양이다 — 이 스크립트가
          하는 일은 "자산을 놓고, 기동 명령을 찍어 주고, 결과를 받아 오는 것"까지다(#339).

NOTE: 인프라를 만들지도 지우지도 않는다. 회차 종료는 `stop-stack.ps1`(terminate)이 정의한다 —
      그걸 빠뜨리면 상시 과금이다.
#>

[CmdletBinding()]
param(
    # 비우면 terraform output에서 읽는다. 계정 ID가 이름에 들어가 저장소에 적어 둘 수 없다.
    [string]$Bucket,

    # 회차 이름. 결과 파일 이름에 그대로 박힌다.
    [string]$Label = "split",

    # 결과를 받아 온다. 업로드는 하지 않는다.
    [switch]$Fetch,

    # -Fetch 폴더의 날짜 접두사. 회차 스크립트가 고른 값(Get-FreeRawStamp)을 넘긴다. 비우면 오늘이다.
    [string]$Stamp,

    # 일일 갱신된 작업 데이터 대신 보존해 둔 측정 청크를 선택한다(#289).
    [ValidateScript({ Test-Path -LiteralPath $_ -PathType Container })]
    [string]$ChunkDir
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$Bucket = Get-StateBucket -Bucket $Bucket
$prefix = "s3://$Bucket/measure/ai-capacity"
Write-Host "상태 버킷: s3://$Bucket"

# ---- 결과 받기 ----

if ($Fetch) {
    if (-not $Stamp) { $Stamp = Get-Date -Format "yyMMdd" }
    $outDir = Join-Path $RepoRoot "_docs\reports\raw\$Stamp-ai-capacity-$Label"
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null

    Write-Host "결과 수신: $prefix/result/$Label/ -> $outDir"
    Invoke-Native aws @("s3", "sync", "$prefix/result/$Label/", $outDir, "--only-show-errors")

    Get-ChildItem $outDir -Recurse -File | ForEach-Object {
        Write-Host ("  {0,-52} {1,8:N0} B" -f $_.Name, $_.Length)
    }
    exit 0
}

# ---- 자산 올리기 ----

$assets = "$prefix/assets"
$measureDir = Join-Path $RepoRoot "scripts\measure"

# 프로브는 `scripts/measure/` 모양으로 마운트된다(에이전트의 run_python). 질의 파일은 그 기준
# 상대 경로(`queries/load-queries.txt`)에 있어야 프로브의 기본값이 풀린다.
Write-Host "프로브 · 질의 · 에이전트 업로드 -> $assets/"
Invoke-Native aws @(
    "s3", "cp", (Join-Path $measureDir "ai_capacity_probe.py"), "$assets/ai_capacity_probe.py",
    "--only-show-errors"
)
Invoke-Native aws @(
    's3', 'cp', (Join-Path $measureDir 'connection_smoke.py'), "$assets/connection_smoke.py",
    '--only-show-errors'
)
Invoke-Native aws @(
    "s3", "cp", (Join-Path $measureDir "queries\load-queries.txt"),
    "$assets/queries/load-queries.txt", "--only-show-errors"
)
Invoke-Native aws @(
    "s3", "cp", (Join-Path $measureDir "ai-capacity-agent.sh"), "$assets/ai-capacity-agent.sh",
    "--only-show-errors"
)

# BUSINESS: **벡터 스냅샷이 없는 날은 인스턴스의 `rag_documents`가 비어 있다.** 에이전트가 그때
#           스텁 임베딩으로 적재하므로 적재 코드와 청크를 같이 올린다(run-embedding-bench.ps1과 같은
#           자리). 적재 코드는 배포 이미지에 없다(apps/ai/Dockerfile).
$batchDir = Join-Path $RepoRoot "apps\ai\batch"
if (-not $ChunkDir) { $ChunkDir = Join-Path $RepoRoot "data\chunks" }
Write-Host "적재 코드 · 청크 업로드 -> $assets/batch/ · $assets/chunks/"
Invoke-Native aws @(
    "s3", "sync", $batchDir, "$assets/batch/",
    "--exclude", "__pycache__/*", "--only-show-errors"
)
if (Test-Path $chunkDir) {
    Invoke-Native aws @(
        "s3", "sync", $chunkDir, "$assets/chunks/",
        "--exclude", "*", "--include", "*.jsonl", "--include", "stats.json",
        "--only-show-errors"
    )
}
else {
    Write-Warning "data\chunks\ 가 없다 — 인스턴스 컬렉션이 비어 있으면 가드에서 멈춘다."
}

# BUSINESS: **같은 label의 지난 회차 동기화 표식(`ai/ready` · `done`)을 지운다**(#344). 두 인스턴스의
#           에이전트가 이 표식으로 순서를 맞추므로, 낡은 표식이 남아 있으면 앱 쪽이 적재가 끝나기
#           전에 부하를 건다. 스택을 띄우기 **전인** 여기서 지워야 에이전트와 경쟁하지 않는다.
#           결과 파일은 지우지 않는다 — 덮어쓰일 뿐이다.
Write-Host "지난 회차 동기화 표식 정리 -> $prefix/result/$Label/"
Invoke-Native aws @("s3", "rm", "$prefix/result/$Label/ai/ready", "--only-show-errors")
Invoke-Native aws @("s3", "rm", "$prefix/result/$Label/done", "--only-show-errors")
# hold 모드(#211)의 두 표식도 같은 이유로 지운다.
Invoke-Native aws @("s3", "rm", "$prefix/result/$Label/holding", "--only-show-errors")
Invoke-Native aws @("s3", "rm", "$prefix/result/$Label/release", "--only-show-errors")
Invoke-Native aws @("s3", "rm", "$prefix/result/$Label/smoke-ready", "--only-show-errors")
Invoke-Native aws @("s3", "rm", "$prefix/result/$Label/smoke-run", "--only-show-errors")

# ---- 다음 단계 ----

# contracts/load-test.md 3절 arm A와 같은 조건이다(preliminary_load.py `_COMMON_ENV` + blocking).
# 캐시는 조회와 쓰기 둘 다 끈다 — 쓰기가 켜져 있으면 upsert가 Chroma 부하에 섞인다(#119).
# #341 이전에는 에이전트가 컨테이너를 이 값으로 재기동했지만, AI 컨테이너가 다른 인스턴스로
# 가면서 SSM(`app_arm_knobs`)으로 준다(#344).
$armKnobs = @(
    "LLM_PROVIDER=stub",
    "LLM_STUB_LATENCY_MS=1100",
    "EMBEDDING_BACKEND=stub",
    "EMBEDDING_MAX_CONCURRENCY=2",
    "RECOMMENDATION_CACHE_LOOKUP_ENABLED=false",
    "CACHE_WRITE_ENABLED=false",
    "SERVER_TOMCAT_THREADS_MAX=200",
    "RETRIEVAL_MAX_DISTANCE=2.0",
    "RECOMMENDATION_DISPATCH_IMPL=blocking"
) -join ","

# NOTE: **SSM 셸 단계가 없다**(#339, ADR-033). 기동 인자로 측정 작업을 넘기면 앱 인스턴스가
#       배포 뒤에 에이전트를 root로 띄운다(AI 인스턴스는 `--role ai`). 이미 떠 있는 스택이면 두
#       인스턴스가 다시 만들어진다 — arm 노브는 부팅 때만 읽히므로 그게 맞다.
Write-Host ""
Write-Host "자산 업로드 끝. 측정 작업과 함께 기동한다:" -ForegroundColor Cyan
Write-Host "  .\scripts\ops\start-stack.ps1 -MeasureJob ai-capacity -MeasureArgs `"--label $Label`" -ArmKnobs `"$armKnobs`""
Write-Host ""
Write-Host "진행 상황: aws s3 cp $prefix/result/$Label/$Label-agent.log - (약 15~20분)"
Write-Host "결과 수신:"
Write-Host "  .\scripts\ops\run-ai-capacity.ps1 -Fetch -Label $Label"
Write-Host "회차 종료는 stop-stack.ps1 이다. 빠뜨리면 상시 과금이 된다." -ForegroundColor Yellow
