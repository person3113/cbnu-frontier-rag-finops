<#
이 스크립트는 임베딩 실측 회차(#276)의 **자산을 S3로 올리고, 끝난 회차의 결과를 받아 온다.**

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\run-embedding-bench.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, aws-cli(s3 sync), scripts/measure/embedding_bench.py,
                 scripts/measure/embedding-bench-agent.sh(인스턴스 안에서 실제로 도는 쪽)
워크플로우 단계: 스택 기동(start-stack.ps1) -> [자산 업로드] -> 사람이 SSM 셸에서 에이전트 기동 ->
                 [결과 수신] -> `_docs/reports/raw/` 판정 리포트

BUSINESS: **`ssm:SendCommand`가 정책에서 빠져 있어**(infra/iam/README.md) 로컬에서 인스턴스에
          명령을 밀어 넣을 수 없다. 그래서 이 스크립트가 하는 일은 "자산을 놓고, 사람이 칠 한
          줄을 찍어 주고, 결과를 받아 오는 것"까지다. **회차 자체는 인스턴스 안에서 돈다.**

NOTE: 인프라를 만들지도 지우지도 않는다. S3 객체를 쓰고 읽는 것이 전부라 원복이 필요 없고,
      회차 종료는 `stop-stack.ps1`(terminate)이 정의한다 — 그걸 빠뜨리면 상시 과금이다(#276).
#>

[CmdletBinding()]
param(
    # 비우면 terraform output에서 읽는다. 계정 ID가 이름에 들어가 저장소에 적어 둘 수 없다.
    [string]$Bucket,

    # 회차 이름. 결과 파일 이름과 JSON에 그대로 박힌다.
    [string]$Label = "costack",

    # 결과를 받아 온다. 업로드는 하지 않는다.
    [switch]$Fetch,

    # 적재 자산(batch/ · data/chunks/)을 빼고 올린다. 마이크로 벤치마크만 다시 돌릴 때.
    [switch]$SkipIngestAssets
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$Bucket = Get-StateBucket -Bucket $Bucket
$prefix = "s3://$Bucket/measure/embedding-bench"
Write-Host "상태 버킷: s3://$Bucket"

# ---- 결과 받기 ----

if ($Fetch) {
    $stamp = Get-Date -Format "yyMMdd"
    $outDir = Join-Path $RepoRoot "_docs\reports\raw\$stamp-embedding-instance-bench"
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null

    Write-Host "결과 수신: $prefix/result/$Label/ -> $outDir"
    Invoke-Native aws @("s3", "sync", "$prefix/result/$Label/", $outDir, "--only-show-errors")

    Get-ChildItem $outDir -Recurse -File | ForEach-Object {
        Write-Host ("  {0,-44} {1,8:N0} B" -f $_.Name, $_.Length)
    }
    Write-Host ""
    Write-Host '판정 리포트는 이 디렉터리를 원본으로 _docs/reports/raw/ 에 쓴다.'
    exit 0
}

# ---- 자산 올리기 ----

$assets = "$prefix/assets"
$measureDir = Join-Path $RepoRoot "scripts\measure"

Write-Host "벤치 스크립트 업로드 -> $assets/"
Invoke-Native aws @(
    "s3", "cp", (Join-Path $measureDir "embedding_bench.py"), "$assets/embedding_bench.py",
    "--only-show-errors"
)
Invoke-Native aws @(
    "s3", "cp", (Join-Path $measureDir "queries\load-queries.txt"), "$assets/load-queries.txt",
    "--only-show-errors"
)

# BUSINESS: **적재 코드(`batch/`)는 배포 이미지에 없다**(apps/ai/Dockerfile — 온라인 경로
#           이미지에 오프라인 적재 코드를 섞지 않는다). 그 결정을 뒤집는 대신 여기서 따로
#           올리고, 인스턴스가 일회성 컨테이너에 마운트만 한다.
if (-not $SkipIngestAssets) {
    $batchDir = Join-Path $RepoRoot "apps\ai\batch"
    $chunkDir = Join-Path $RepoRoot "data\chunks"

    Write-Host "적재 코드 업로드 -> $assets/batch/"
    Invoke-Native aws @(
        "s3", "sync", $batchDir, "$assets/batch/",
        "--exclude", "__pycache__/*", "--only-show-errors"
    )

    if (Test-Path $chunkDir) {
        Write-Host "청크 업로드 -> $assets/chunks/ (18 MB 안팎)"
        Invoke-Native aws @(
            "s3", "sync", $chunkDir, "$assets/chunks/",
            "--exclude", "*", "--include", "*.jsonl", "--include", "stats.json",
            "--only-show-errors"
        )
    }
    else {
        Write-Warning "data\chunks\ 가 없다 — 적재 회차는 건너뛰게 된다. `python -m batch.chunk` 먼저."
    }
}

Write-Host "에이전트 스크립트 업로드 -> $assets/"
Invoke-Native aws @(
    "s3", "cp", (Join-Path $measureDir "embedding-bench-agent.sh"),
    "$assets/embedding-bench-agent.sh", "--only-show-errors"
)

# ---- 사람이 칠 한 줄 ----

# terraform은 경고를 stderr로 내는데 Windows PowerShell 5.1이 그 한 줄을 종료 오류로
# 승격시킨다. Get-StateBucket과 같은 이유로 호출 동안만 Continue로 내린다.
$terraformDir = Join-Path $RepoRoot "infra\terraform"
$previous = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $instanceId = (& terraform -chdir="$terraformDir" output -raw ai_instance_id 2>$null)
}
finally {
    $ErrorActionPreference = $previous
}
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($instanceId)) {
    $instanceId = "<AI 인스턴스 ID — terraform output -raw ai_instance_id>"
}
else {
    $instanceId = $instanceId.Trim()
}

$fetchLine = "  .\scripts\ops\run-embedding-bench.ps1 -Fetch -Label $Label"
$kickLine = "  sudo aws s3 cp s3://$Bucket/measure/embedding-bench/assets/embedding-bench-agent.sh /tmp/"
# NOTE: 리다이렉트까지 `sudo sh -c` 안에 둔다. `sudo nohup bash … > /var/log/…`는 리다이렉트를
#       sudo 밖(ssm-user)이 열어 `Permission denied`로 에이전트가 시작도 안 한다(#339).
# AI 인스턴스(#341)에는 /etc/default/round-snapshot-agent가 없어 버킷 이름을 환경으로 넘긴다.
$runLine = "  sudo sh -c 'STATE_BUCKET=$Bucket nohup bash /tmp/embedding-bench-agent.sh --label $Label > /var/log/embedding-bench.log 2>&1 &'"

Write-Host ""
Write-Host "자산 업로드 끝. 기본 경로 — 스택을 측정 작업과 함께 띄운다(SSM 셸이 필요 없다, #339):" -ForegroundColor Cyan
Write-Host "  .\scripts\ops\start-stack.ps1 -MeasureJob embedding-bench -MeasureArgs `"--label $Label`""
Write-Host ""
Write-Host "이미 떠 있는 스택에 손으로 띄울 때만 SSM 셸에서 아래를 친다:"
Write-Host ""
Write-Host "  aws ssm start-session --target $instanceId --region ap-northeast-2"
Write-Host $kickLine
Write-Host $runLine
Write-Host "  exit"
Write-Host ""
Write-Host '진행 상황: 다시 들어가 sudo tail -f /var/log/embedding-bench.log'
Write-Host "결과 수신:"
Write-Host $fetchLine
Write-Host "회차 종료는 stop-stack.ps1 이다. 빠뜨리면 상시 과금이 된다." -ForegroundColor Yellow
