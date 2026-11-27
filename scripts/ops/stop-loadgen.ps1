<#
이 스크립트는 부하 발생기 인스턴스 2대만 내린다. 측정 대상(앞단·앱·브로커)은 건드리지 않는다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\stop-loadgen.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(잔여 확인)
워크플로우 단계: start-loadgen.ps1 -> 회차 실행 -> [발생기 정지] -> (측정 대상은 그대로)

BUSINESS: **발생기는 회차에만 뜬다**(ADR-003 온디맨드 원칙 · #208 "상시 가동인가: 아니다").
          회차가 끝나고도 떠 있으면 시간당 약 34원(`c7i-flex.large` Spot x2)이 아무 측정도
          하지 않는 채로 나간다. 내리는 것이 띄우는 것만큼 쉬워야 실제로 내린다.

**정지는 terminate다.** Spot을 `one-time`으로 요청했으므로(loadgen.tf) 인스턴스가 멈추는 게
아니라 사라지고, 루트 볼륨도 함께 사라진다. **nGrinder 콘솔 안의 테스트 결과도 여기서
없어진다** — 회차 결과는 내리기 전에 콘솔에서 받아 `_docs/reports/raw/`에 남긴다
(CONVENTIONS.md 1절 "부하 테스트").

NOTE: `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이 디렉터리의
      예산·이상탐지·망까지 지운다(#147). stop-stack.ps1과 같은 규약이다.
#>

[CmdletBinding()]
param(
    # 스택이 `start-stack.ps1 -OnDemand`로 떠 있으면 같이 준다. 안 주면 `-target`이 앞단까지 닿아
    # `use_spot` 기본값(true)으로 온디맨드 앞단을 교체하려 든다 — start-loadgen.ps1과 같은 이유(#145).
    [switch]$OnDemand
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"

function Get-TerraformOutput {
    <#
    .SYNOPSIS
    terraform output 하나를 문자열로 읽는다. 값이 null이면 빈 문자열을 돌려준다.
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

# 측정 대상의 현재 상태를 그대로 되돌려 준다. 값을 빼면 변수 기본값(false)이 적용돼
# **떠 있는 측정 대상이 같이 내려간다** — 회차 중이라면 그건 측정을 버리는 일이다.
$edgeNow = if (Get-TerraformOutput -Name "edge_public_ip") { "true" } else { "false" }
$appNow = if (Get-TerraformOutput -Name "app_instance_id") { "true" } else { "false" }
$brokerNow = if (Get-TerraformOutput -Name "broker_instance_id") { "true" } else { "false" }

Write-Host "발생기 정지 (앞단=$edgeNow, 앱=$appNow, 브로커=$brokerNow 유지)"
Invoke-Native terraform @(
    "-chdir=$terraformDir", "apply", "-auto-approve",
    "-var", "edge_instance_enabled=$edgeNow",
    "-var", "app_instance_enabled=$appNow",
    "-var", "broker_instance_enabled=$brokerNow",
    "-var", "loadgen_instances_enabled=false",
    "-var", "use_spot=$(if ($OnDemand) { 'false' } else { 'true' })",
    # 발생기 리소스만 건드린다 — start-loadgen.ps1의 같은 자리 NOTE(#211).
    "-target=aws_s3_object.loadgen_compose",
    "-target=aws_instance.loadgen"
)

# ---- 정말 사라졌는지 확인한다 ----
#
# apply가 성공했다는 것과 계정에 발생기가 안 남았다는 것은 다르다. 남은 과금을 못 보고
# 넘어가는 게 `K-5`에서 가장 비싸다(stop-stack.ps1과 같은 규약).
$region = Get-TerraformOutput -Name "region"
if (-not $region) { throw "리전을 terraform output에서 읽지 못했다." }

$remaining = & aws ec2 describe-instances --region $region `
    --filters "Name=instance-state-name,Values=pending,running,stopping,stopped" "Name=tag:Issue,Values=208" `
    --query "Reservations[].Instances[].{Id:InstanceId,Type:InstanceType,Name:Tags[?Key=='Name']|[0].Value}" `
    --output text

Write-Host ""
if ($remaining) {
    Write-Warning "발생기 태그(Issue=208)가 붙은 인스턴스가 아직 살아 있다:"
    $remaining | ForEach-Object { Write-Warning "  $_" }
}
else {
    Write-Host "발생기 인스턴스 없음. 측정 대상은 위에 적힌 상태 그대로다."
}
