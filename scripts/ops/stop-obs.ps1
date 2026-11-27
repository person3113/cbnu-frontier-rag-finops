<#
이 스크립트는 시계열 관측 인스턴스만 내린다. 측정 대상(앞단·앱·AI·브로커)과 발생기는 건드리지 않는다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\stop-obs.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(잔여 확인)
워크플로우 단계: start-obs.ps1 -> 진단 회차 -> [관측 정지] -> (나머지는 그대로)

BUSINESS: **관측은 진단 회차에만 뜬다**(ADR-039 결정 2). 회차가 끝나고도 떠 있으면 시간당 약 6원
          (`t4g.small` Spot + 루트 EBS)이 아무것도 안 긁는 채로 나간다. 내리는 것이 띄우는 것만큼 쉬워야
          실제로 내린다.

**정지는 terminate다.** Spot을 `one-time`으로 요청했으므로(obs.tf) 인스턴스가 멈추는 게 아니라 사라지고,
루트 볼륨도 함께 사라진다. **Prometheus 시계열과 Grafana 화면이 여기서 없어진다** — 남길 것은 내리기 전에
스크린샷이나 내보낸 값으로 `_docs/reports/raw/`에 옮긴다.

NOTE: `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이 디렉터리의 예산·이상탐지·망까지
      지운다(#147). stop-loadgen.ps1과 같은 규약이다.
#>

[CmdletBinding()]
param(
    # 스택이 `start-stack.ps1 -OnDemand`로 떠 있으면 같이 준다. 안 주면 `-target`이 앞단까지 닿아 `use_spot`
    # 기본값(true)으로 온디맨드 앞단을 교체하려 든다 — start-obs.ps1과 같은 이유(#145).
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

# 나머지의 현재 상태를 그대로 되돌려 준다. 값을 빼면 변수 기본값(false)이 적용돼 **떠 있는 측정 대상이 같이
# 내려간다** — 회차 중이라면 그건 측정을 버리는 일이다.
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

Write-Host "관측 정지 (앞단=$edgeNow, 앱=$appNow, 브로커=$brokerNow, 발생기=$loadgenNow 유지)"
Invoke-Native terraform @(
    "-chdir=$terraformDir", "apply", "-auto-approve",
    "-var", "edge_instance_enabled=$edgeNow",
    "-var", "app_instance_enabled=$appNow",
    "-var", "broker_instance_enabled=$brokerNow",
    "-var", "loadgen_instances_enabled=$loadgenNow",
    "-var", "obs_instance_enabled=false",
    "-var", "use_spot=$(if ($OnDemand) { 'false' } else { 'true' })",
    # 관측 리소스만 건드린다 — start-obs.ps1의 같은 자리 NOTE.
    "-target=aws_s3_object.obs_files",
    "-target=aws_instance.obs"
)

# ---- 정말 사라졌는지 확인한다 ----
#
# apply가 성공했다는 것과 계정에 관측 인스턴스가 안 남았다는 것은 다르다. 남은 과금을 못 보고 넘어가는 게
# `K-5`에서 가장 비싸다(stop-stack.ps1 · stop-loadgen.ps1과 같은 규약).
$region = Get-TerraformOutput -Name "region"
if (-not $region) { throw "리전을 terraform output에서 읽지 못했다." }

$remaining = & aws ec2 describe-instances --region $region `
    --filters "Name=instance-state-name,Values=pending,running,stopping,stopped" "Name=tag:Issue,Values=414" `
    --query "Reservations[].Instances[].{Id:InstanceId,Type:InstanceType,Name:Tags[?Key=='Name']|[0].Value}" `
    --output text

Write-Host ""
if ($remaining) {
    Write-Warning "관측 태그(Issue=414)가 붙은 인스턴스가 아직 살아 있다:"
    $remaining | ForEach-Object { Write-Warning "  $_" }
}
else {
    Write-Host "관측 인스턴스 없음. 나머지는 위에 적힌 상태 그대로다."
}
