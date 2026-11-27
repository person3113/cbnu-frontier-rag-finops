<#
이 스크립트는 시계열 관측 인스턴스(Prometheus · Grafana 1대)를 한 줄로 띄우고, 이미지 pull과 기동이
끝났는지까지 확인한다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\start-obs.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(대기·상태 조회)
워크플로우 단계: start-stack.ps1(측정 대상) -> start-loadgen.ps1 -> [관측 기동 · 이미지 pull] -> 진단 회차 -> stop-obs.ps1

BUSINESS: **이 스크립트가 끝난 뒤에 진단 회차를 시작한다**(ADR-039 결정 2 · #414 "이미지는 회차 시작 전에
          pull"). 이미지 pull은 앞단 NAT을 타고, 앞단은 측정 경로에 있다. 회차 중에 pull이 겹치면
          측정 대상의 경로가 흔들린다. 그래서 부팅 기록의 `deployStatus`가 `ok`가 될 때까지 여기서 기다린다.

**판정 회차(`K-1`~`K-3` · `K-7`)에는 쓰지 않는다**(ADR-039 결정 3 · contracts/load-test.md 10절). 이 인스턴스가
뜬 회차는 진단 회차이고 `K-*` 증빙으로 인용하지 않는다.

**측정 대상과 발생기와 따로 뜬다.** 수명이 다르기 때문이다 — 관측은 진단 회차에만 뜬다. start-stack.ps1 ·
start-loadgen.ps1과 합치지 않는다.

NOTE: `terraform destroy`가 아니라 `apply -var`로 껐다 켠다. 이유는 start-stack.ps1 머리말과 같다 — 대상을
      지정하지 않은 destroy는 예산·이상탐지까지 지운다(#147).
#>

[CmdletBinding()]
param(
    # 부팅 기록이 올라올 때까지 기다리는 상한(초). Docker 설치 + 이미지 두 개 pull이라 loadgen(1,200초)보다 짧다.
    [int]$BootTimeoutSeconds = 900,

    # 떠 있는 스택이 `start-stack.ps1 -OnDemand`로 떴으면 같이 준다. **안 주면 앞단이 Spot으로 다시
    # 만들어진다** — `-target`이 의존 그래프를 따라 앞단까지 닿고 `use_spot` 기본값(true)이 온디맨드 앞단과
    # 달라 교체 대상이 된다(start-loadgen.ps1과 같은 이유, #145).
    [switch]$OnDemand
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"

function Get-TerraformOutput {
    <#
    .SYNOPSIS
    terraform output 하나를 문자열로 읽는다. 값이 null이면 빈 문자열을 돌려준다.

    .DESCRIPTION
    NOTE: Windows PowerShell 5.1은 $ErrorActionPreference='Stop'에서 네이티브 명령의 stderr 한 줄을 종료
          오류로 승격시킨다. terraform은 경고를 stderr로 낸다. start-loadgen.ps1의 같은 함수와 같은 이유로
          호출 동안만 Continue로 내린다.
    #>
    param([Parameter(Mandatory = $true)][string]$Name)

    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $value = (& terraform "-chdir=$terraformDir" output -raw $Name 2>$null)
    }
    finally {
        $ErrorActionPreference = $previous
    }

    if ($LASTEXITCODE -ne 0 -or -not $value) { return "" }
    return $value.Trim()
}

# ---- 기동 ----
#
# **앞단 · 앱 · 브로커 · 발생기의 토글을 건드리지 않는다.** 값을 주지 않으면 변수 기본값(false)이 적용돼 떠 있는
# 스택이 조용히 내려간다. 현재 상태를 읽어 그대로 되돌려 준다(start-loadgen.ps1과 같다).
$edgeNow = if (Get-TerraformOutput -Name "edge_public_ip") { "true" } else { "false" }
$appNow = if (Get-TerraformOutput -Name "app_instance_id") { "true" } else { "false" }
$brokerNow = if (Get-TerraformOutput -Name "broker_instance_id") { "true" } else { "false" }

$previous = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $loadgenIds = (& terraform "-chdir=$terraformDir" output -json loadgen_instance_ids 2>$null) -join ""
}
finally {
    $ErrorActionPreference = $previous
}
$loadgenNow = if ($loadgenIds -and $loadgenIds.Trim() -ne "{}") { "true" } else { "false" }

if ($edgeNow -ne "true") {
    throw "앞단 인스턴스가 떠 있지 않다. 관측은 이미지 pull · Docker 설치 · SSM 세션을 앞단 NAT으로만 한다 -> 먼저 scripts\ops\start-stack.ps1"
}
if ($appNow -ne "true") {
    Write-Warning "측정 대상(앱 인스턴스)이 떠 있지 않다. 관측은 긁을 곳이 없는 채로 뜬다 — 앱이 뜨면 그때부터 읽힌다."
}

Write-Host "관측 기동: Prometheus + Grafana 1대 (앞단=$edgeNow, 앱=$appNow, 브로커=$brokerNow, 발생기=$loadgenNow 유지)"
Invoke-Native terraform @(
    "-chdir=$terraformDir", "apply", "-auto-approve",
    "-var", "edge_instance_enabled=$edgeNow",
    "-var", "app_instance_enabled=$appNow",
    "-var", "broker_instance_enabled=$brokerNow",
    "-var", "loadgen_instances_enabled=$loadgenNow",
    "-var", "obs_instance_enabled=true",
    "-var", "use_spot=$(if ($OnDemand) { 'false' } else { 'true' })",
    # NOTE: **관측 리소스만 건드린다**(start-loadgen.ps1의 같은 자리 NOTE, #211). 앱 · AI 인스턴스의 arm 노브 ·
    #       측정 작업은 이 스크립트가 알 수 없는 값이라, 전체 apply로 두면 변수 기본값이 적용돼 떠 있는 회차
    #       대상이 기본 노브로 재생성된다.
    "-target=aws_s3_object.obs_files",
    "-target=aws_instance.obs"
)

$region = Get-TerraformOutput -Name "region"
if (-not $region) { throw "리전을 terraform output에서 읽지 못했다." }

$obsId = Get-TerraformOutput -Name "obs_instance_id"
if (-not $obsId) { throw "관측 인스턴스 ID를 읽지 못했다. apply가 실제로 인스턴스를 만들었는지 확인한다." }

Write-Host ""
Write-Host "running 대기 중... ($obsId)"
Invoke-Native aws @("ec2", "wait", "instance-running", "--region", $region, "--instance-ids", $obsId)

# ---- 부팅 기록이 올라올 때까지 ----
#
# 부팅이 끝나기 전에는 `boot/<인스턴스 ID>.json`이 유일한 관측 경로다. 그 기록은 **Docker 설치 · 이미지 pull ·
# 두 서비스 기동**이 끝난 뒤에야 올라온다(obs-user-data.sh.tftpl) — 그래서 이 대기가 곧 "회차 시작 전에 pull을
# 끝낸다"의 구현이다.
$bucket = Get-StateBucket
$key = "boot/$obsId.json"
Write-Host ""
Write-Host "부팅 기록 대기 중 (최대 $BootTimeoutSeconds 초)..."

$record = $null
$deadline = (Get-Date).AddSeconds($BootTimeoutSeconds)
while ((Get-Date) -lt $deadline) {
    if (Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $bucket, "--key", $key)) {
        $raw = (& aws s3 cp "s3://$bucket/$key" - 2>$null)
        if ($LASTEXITCODE -eq 0 -and $raw) {
            $record = ($raw -join "`n") | ConvertFrom-Json
            break
        }
    }
    Start-Sleep -Seconds 15
}

if (-not $record) {
    Write-Warning "부팅 기록이 아직 안 올라왔다. 인스턴스는 떠 있다. 이미지 pull이 끝났는지 모르는 상태라 **회차를 시작하지 않는다.**"
    Write-Warning "나중에 확인: aws s3 cp s3://$bucket/$key -"
    exit 1
}

Write-Host "  상태          $($record.deployStatus) (생애주기 $($record.lifecycle))"
Write-Host "  배포 소요     $($record.deploySeconds)초 (NAT 대기 $($record.natWaitSeconds)초 / 헬스 대기 $($record.healthWaitSeconds)초)"
Write-Host "  구간          Docker $($record.dockerSeconds)초 / pull $($record.pullSeconds)초 / up $($record.upSeconds)초"
Write-Host "  스크레이프    $($record.targetsUp)/$($record.targetsTotal) 대상 up (앱 $($record.appTarget) · AI $($record.aiTarget) · 자기 자신)"
Write-Host "  기준선        vCPU $($record.cpuCount) / 메모리 총 $($record.memTotalMb) MB / 여유 $($record.memAvailableMb) MB"

if ($record.deployStatus -ne "ok") {
    # 실패 지점이 문자열로 들어 있다 — failed-docker-install · failed-pull · failed-files · unhealthy 등.
    # 셸이 없어 이 문자열이 원인 조사의 출발점 전부다. 로그 원본은 boot/<id>.log.
    Write-Warning "관측 배포가 정상 종료하지 않았다 (deployStatus=$($record.deployStatus)). 로그: aws s3 cp s3://$bucket/boot/$obsId.log -"
    exit 1
}

# 대상이 안 읽히는 것은 실패가 아니다(obs가 앱보다 먼저 뜨는 회차가 있다). 다만 회차를 시작하기 전에는
# 사람이 눈으로 알아야 한다 — 빈 그래프는 회차가 끝난 뒤에야 드러난다.
if ($record.targetsUp -lt $record.targetsTotal) {
    Write-Warning "읽히는 대상이 $($record.targetsUp)/$($record.targetsTotal)개다. 앱 · AI가 아직 안 떴으면 정상이다. **회차를 시작하기 전에 콘솔의 up 패널로 확인한다.**"
}

Write-Host ""
Write-Host "콘솔 열기     -> powershell -ExecutionPolicy Bypass -File scripts\ops\obs-ui.ps1"
Write-Host "끝나면 반드시 내린다 -> scripts\ops\stop-obs.ps1"
Write-Host "이 인스턴스가 뜬 회차는 진단 회차다. K-* 증빙으로 인용하지 않는다(ADR-039)."
