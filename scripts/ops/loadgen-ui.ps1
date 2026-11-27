<#
이 스크립트는 nGrinder Controller 웹 콘솔을 로컬 포트로 끌어온다(SSM 포트 포워딩).

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\loadgen-ui.ps1`
하위(협력 모듈): terraform output(인스턴스 ID), aws-cli + Session Manager 플러그인
워크플로우 단계: start-loadgen.ps1 -> [콘솔 열기] -> 시나리오 등록·실행 -> stop-loadgen.ps1

BUSINESS: **Controller에는 Public IP가 없고 앞단 Nginx에도 경로가 없다**(loadgen.tf ·
          docker-compose.loadgen.yml). 앞단에 경로를 얹으면 앞단의 80 포트가 `0.0.0.0/0`이라
          (network.tf) 기본 계정(admin/admin)의 콘솔이 그대로 인터넷에 열린다. 포트 포워딩은
          **이 스크립트가 도는 동안, 이 노트북에서만** 열린다.

**Ctrl+C로 끝낸다.** 세션이 살아 있는 동안만 포워딩이 유지되므로 콘솔을 쓰는 내내 이 창을
띄워 둔다. 창을 닫으면 포워딩만 끊기고 **인스턴스는 그대로 떠 있다** — 내리는 것은
stop-loadgen.ps1이다.

NOTE: **AWS CLI의 Session Manager 플러그인이 따로 필요하다.** aws-cli에 들어 있지 않은 별도
      설치물이고, 없으면 `SessionManagerPlugin is not found`로 끝난다. 아래에서 먼저 확인한다.
      설치는 사람이 한 번 한다 — https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html
#>

[CmdletBinding()]
param(
    # 로컬에서 열 포트. 기본값이 80이 아닌 이유는 이 노트북에서 로컬 compose 스택이
    # 같은 포트를 쓸 수 있어서다(infra/compose/docker-compose.local.yml).
    [int]$LocalPort = 18080,

    # 기본은 Controller다. agent 인스턴스에는 열어 볼 포트가 없지만, 포워딩 자체를
    # 확인해야 할 때를 위해 남겨 둔다.
    [ValidateSet("controller", "agent")]
    [string]$Role = "controller"
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"

# ---- 사전 조건 ----

if (-not (Get-Command "session-manager-plugin" -ErrorAction SilentlyContinue)) {
    throw "Session Manager 플러그인이 PATH에 없다. 설치 후 다시 실행한다: https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html"
}

$previous = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $idsJson = (& terraform "-chdir=$terraformDir" output -json loadgen_instance_ids 2>$null)
    $region = (& terraform "-chdir=$terraformDir" output -raw region 2>$null)
}
finally {
    $ErrorActionPreference = $previous
}

if (-not $idsJson) { throw "발생기 인스턴스 ID를 읽지 못했다. 먼저 scripts\ops\start-loadgen.ps1로 띄운다." }
$ids = ($idsJson -join "`n") | ConvertFrom-Json
$instanceId = $ids.$Role
if (-not $instanceId) { throw "발생기 $Role 인스턴스가 떠 있지 않다." }
$region = $region.Trim()

# ---- SSM 에이전트가 등록됐는지 ----
#
# 인스턴스가 `running`인 것과 SSM이 그 인스턴스를 관리 대상으로 잡은 것은 다르다. 등록은
# **앞단 NAT을 통해** 이뤄지므로(iam.tf) 앞단이 늦게 뜬 회차에서는 1~2분 늦다. 여기서
# 확인하지 않으면 `TargetNotConnected`가 원인 없이 튀어나온다.
Write-Host "SSM 등록 확인 중 ($Role / $instanceId)..."
$registered = $false
$deadline = (Get-Date).AddSeconds(300)
while ((Get-Date) -lt $deadline) {
    $state = & aws ssm describe-instance-information --region $region `
        --filters "Key=InstanceIds,Values=$instanceId" `
        --query "InstanceInformationList[0].PingStatus" --output text 2>$null
    if ($state -eq "Online") { $registered = $true; break }
    Start-Sleep -Seconds 10
}

if (-not $registered) {
    throw "SSM이 $instanceId 를 아직 관리 대상으로 잡지 못했다. 앞단 인스턴스가 떠 있는지 확인한다 (세션이 앞단 NAT을 탄다)."
}

Write-Host ""
Write-Host "콘솔 주소   http://localhost:$LocalPort"
Write-Host "초기 계정   admin / admin  (이미지에 박힌 초기값 — 콘솔이 인터넷에서 닿지 않아 그대로 쓴다)"
Write-Host "끝내기      Ctrl+C  (포워딩만 끊긴다. 인스턴스는 stop-loadgen.ps1로 내린다)"
Write-Host ""

# NOTE: **JSON이 아니라 AWS CLI 단축 문법으로 넘긴다**(#349). Windows PowerShell 5.1은 네이티브
#       인자 안의 큰따옴표를 깨뜨려 `{"portNumber":["80"]...}`이 `{portNumber:[80]...}`로 닿고
#       `Invalid JSON`으로 끝난다(#211 회차). 단축 문법에는 따옴표가 없어 5.1 · 7 어느 쪽에서도
#       같은 문자열이 닿는다. start-stack.ps1이 `-var-file`로 피한 것과 같은 문제다.
$parameters = "portNumber=80,localPortNumber=$LocalPort"

& aws ssm start-session `
    --region $region `
    --target $instanceId `
    --document-name "AWS-StartPortForwardingSession" `
    --parameters $parameters
