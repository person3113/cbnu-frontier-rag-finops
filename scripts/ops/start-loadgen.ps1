<#
이 스크립트는 부하 발생기(nGrinder Controller 1대 · Agent 1대)를 한 줄로 띄우고 두 대가
실제로 이어졌는지까지 확인한다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\start-loadgen.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(대기·상태 조회)
워크플로우 단계: start-stack.ps1(측정 대상) -> [발생기 기동] -> loadgen-ui.ps1(콘솔) -> 회차 실행 -> stop-loadgen.ps1

BUSINESS: **기동·정지가 스크립트 한 줄이어야 한다**(#208 완료 조건). 발생기는 측정 회차에만
          뜨는데, 손으로 콘솔을 여는 구성이면 "끝나면 내린다"가 지켜지지 않는다. 그 순간
          `K-6`의 두 축 중 가동시간 축소가 무너진다(ADR-003).

**측정 대상과 따로 뜬다.** start-stack.ps1과 합치지 않은 이유는 수명이 다르기 때문이다 —
앱·브로커는 개발·시연에도 뜨지만 발생기는 회차에만 뜬다. 합치면 발생기가 얹혀서 도는 시간이
생기고, 그건 요금이자 "측정 대상 밖" 전제를 흐리는 일이다.

NOTE: `terraform destroy`가 아니라 `apply -var`로 껐다 켠다. 이유는 start-stack.ps1 머리말과
      같다 — 대상을 지정하지 않은 destroy는 예산·이상탐지까지 지운다(#147).
#>

[CmdletBinding()]
param(
    # 앞단·앱·브로커를 건드리지 않는다. **앞단은 이미 떠 있어야 한다** —
    # 발생기의 아웃바운드와 SSM 세션이 전부 앞단 NAT을 탄다(ADR-021).
    #
    # NOTE: 측정 대상이 안 떠 있으면 발생기는 쏠 곳이 없다. 그래서 아래에서 한 번 확인하고
    #       경고만 낸다 — 막지는 않는다. 발생기만 띄워 콘솔을 확인하는 회차도 있다.
    [int]$BootTimeoutSeconds = 1200,

    # 떠 있는 스택이 `start-stack.ps1 -OnDemand`로 떴으면 같이 준다. **안 주면 앞단이 Spot으로 다시
    # 만들어진다** — 발생기의 `-target`이 의존 그래프를 따라 앞단까지 닿고, `use_spot` 기본값(true)이
    # 온디맨드 앞단과 달라 교체 대상이 된다(#145에서 Spot 용량 부족으로 앞단이 지워진 채 멈췄다).
    [switch]$OnDemand,
    [switch]$ArrivalRunner
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"

function Get-TerraformOutput {
    <#
    .SYNOPSIS
    terraform output 하나를 문자열로 읽는다. 값이 null이면 빈 문자열을 돌려준다.

    .DESCRIPTION
    NOTE: Windows PowerShell 5.1은 $ErrorActionPreference='Stop'에서 네이티브 명령의
          stderr 한 줄을 종료 오류로 승격시킨다. terraform은 경고를 stderr로 낸다.
          start-stack.ps1의 같은 함수와 같은 이유로 호출 동안만 Continue로 내린다.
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
# **앞단·앱·브로커의 토글을 건드리지 않는다.** 값을 주지 않으면 Terraform이 변수 기본값(false)을
# 쓰므로, 떠 있는 스택이 조용히 내려간다. 그래서 현재 상태를 읽어 그대로 되돌려 준다 —
# start-stack.ps1이 "값을 항상 명시한다"고 적어 둔 것의 반대 방향이다.
$edgeNow = if (Get-TerraformOutput -Name "edge_public_ip") { "true" } else { "false" }
$appNow = if (Get-TerraformOutput -Name "app_instance_id") { "true" } else { "false" }
$brokerNow = if (Get-TerraformOutput -Name "broker_instance_id") { "true" } else { "false" }

if ($edgeNow -ne "true") {
    throw "앞단 인스턴스가 떠 있지 않다. 발생기는 아웃바운드와 SSM 세션을 앞단 NAT으로만 탄다 -> 먼저 scripts\ops\start-stack.ps1"
}
if ($appNow -ne "true") {
    Write-Warning "측정 대상(앱 인스턴스)이 떠 있지 않다. 발생기는 쏠 곳이 없는 채로 뜬다."
}

Write-Host "발생기 기동: Controller 1대 + Agent 1대 (앞단=$edgeNow, 앱=$appNow, 브로커=$brokerNow 유지)"
Invoke-Native terraform @(
    "-chdir=$terraformDir", "apply", "-auto-approve",
    "-var", "edge_instance_enabled=$edgeNow",
    "-var", "app_instance_enabled=$appNow",
    "-var", "broker_instance_enabled=$brokerNow",
    "-var", "loadgen_instances_enabled=true",
    "-var", "arrival_runner_enabled=$(([bool]$ArrivalRunner).ToString().ToLowerInvariant())",
    "-var", "use_spot=$(if ($OnDemand) { 'false' } else { 'true' })",
    # NOTE: **발생기 리소스만 건드린다**(#211). 앱 · AI 인스턴스의 arm 노브 · 측정 작업 · Spot
    #       여부(`app_arm_knobs` · `app_measure_job` · `use_spot`)는 이 스크립트가 알 수 없는 값이라,
    #       전체 apply로 두면 변수 기본값이 적용돼 **떠 있는 회차 대상이 기본 노브로 재생성된다.**
    #       토글 셋은 `-target`의 의존 그래프가 읽을 때를 위해 그대로 둔다.
    "-target=aws_s3_object.loadgen_compose",
    "-target=aws_s3_object.arrival_assets",
    "-target=aws_instance.loadgen"
)

$region = Get-TerraformOutput -Name "region"
if (-not $region) { throw "리전을 terraform output에서 읽지 못했다." }

# output이 map이라 -raw로 못 읽는다. -json으로 받아 두 ID를 꺼낸다.
$previous = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $idsJson = (& terraform "-chdir=$terraformDir" output -json loadgen_instance_ids 2>$null)
}
finally {
    $ErrorActionPreference = $previous
}
if ($LASTEXITCODE -ne 0 -or -not $idsJson) { throw "발생기 인스턴스 ID를 읽지 못했다. apply가 실제로 인스턴스를 만들었는지 확인한다." }
$ids = ($idsJson -join "`n") | ConvertFrom-Json

$roles = [ordered]@{ controller = $ids.controller; agent = $ids.agent }
foreach ($role in $roles.Keys) {
    if (-not $roles[$role]) { throw "발생기 $role 인스턴스 ID가 비어 있다." }
}

Write-Host ""
Write-Host "running 대기 중..."
Invoke-Native aws @("ec2", "wait", "instance-running", "--region", $region, "--instance-ids", $roles["controller"], $roles["agent"])

# ---- 부팅 기록이 올라올 때까지 ----
#
# 부팅이 끝나기 전에는 `boot/<인스턴스 ID>.json`이 유일한 관측 경로다. 여기서 기다리는 이유다.
#
# NOTE: **"발생기에는 셸이 안 열린다"고 적혀 있던 자리다.** #301에서 세션 문서를 조건 없는
#       Statement로 빼면서 그 구분이 사라졌다 — IAM으로는 "이 문서는 이 인스턴스에만"을
#       표현할 수 없다(태그 조건이 문서 리소스에서는 참이 될 수 없다, infra/iam/README.md).
#       뜬 뒤에는 발생기에도 `aws ssm start-session`으로 들어갈 수 있다.
#
# NOTE: **대기가 start-stack.ps1보다 길다(1,200초).** Controller 이미지가 779 MB이고 첫 기동에
#       war 압축 해제가 붙으며, agent는 그 Controller가 뜬 **뒤에야** 자기 바이너리를 받는다.
#       두 인스턴스가 동시에 부팅하지만 완료는 직렬이다.
$bucket = Get-StateBucket
$records = @{}

foreach ($role in $roles.Keys) {
    $key = "boot/$($roles[$role]).json"
    Write-Host ""
    Write-Host "$role ($($roles[$role])) 부팅 기록 대기 중 (최대 $BootTimeoutSeconds 초)..."

    $deadline = (Get-Date).AddSeconds($BootTimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $bucket, "--key", $key)) {
            $raw = (& aws s3 cp "s3://$bucket/$key" - 2>$null)
            if ($LASTEXITCODE -eq 0 -and $raw) {
                $records[$role] = ($raw -join "`n") | ConvertFrom-Json
                break
            }
        }
        Start-Sleep -Seconds 15
    }

    if (-not $records[$role]) {
        Write-Warning "$role 부팅 기록이 아직 안 올라왔다. 인스턴스는 떠 있다."
        Write-Warning "나중에 확인: aws s3 cp s3://$bucket/$key -"
        continue
    }

    $r = $records[$role]
    Write-Host "  상태          $($r.deployStatus) (링크 $($r.linkStatus))"
    Write-Host "  배포 소요     $($r.deploySeconds)초 (NAT 대기 $($r.natWaitSeconds)초 / 헬스 대기 $($r.healthWaitSeconds)초)"
    Write-Host "  구간          Docker $($r.dockerSeconds)초 / pull $($r.pullSeconds)초 / up $($r.upSeconds)초"
    Write-Host "  기준선        vCPU $($r.cpuCount) / 메모리 총 $($r.memTotalMb) MB / 여유 $($r.memAvailableMb) MB"

    if ($r.deployStatus -ne "ok") {
        # 실패 지점이 문자열로 들어 있다 — failed-docker-install · failed-pull · unhealthy ·
        # link-no-agent 등. 셸이 없어 이 문자열이 원인 조사의 출발점 전부다.
        Write-Warning "$role 배포가 정상 종료하지 않았다 (deployStatus=$($r.deployStatus))."
    }
}

# ---- 두 대가 이어졌나 ----
#
# BUSINESS: **#208의 완료 조건이다** — "Agent가 Controller에 붙는다". Controller 부팅 기록의
#           `attachedAgents`는 nGrinder `/agent/api`에게 직접 물어본 값이라(loadgen-user-data)
#           콘솔을 열지 않고도 확인된다.
$controllerRecord = $records["controller"]
if ($controllerRecord -and $controllerRecord.attachedAgents -lt 1) {
    Write-Warning "Controller에 붙은 agent가 0대다. 콘솔에서 확인한다 -> scripts\ops\loadgen-ui.ps1"
}
elseif ($controllerRecord) {
    Write-Host ""
    Write-Host "Controller에 붙은 agent: $($controllerRecord.attachedAgents)대"
}

Write-Host ""
Write-Host "콘솔 열기     -> powershell -ExecutionPolicy Bypass -File scripts\ops\loadgen-ui.ps1"
Write-Host "회차 중 CPU   -> powershell -ExecutionPolicy Bypass -File scripts\ops\loadgen-vitals.ps1"
Write-Host "끝나면 반드시 내린다 -> scripts\ops\stop-loadgen.ps1"
