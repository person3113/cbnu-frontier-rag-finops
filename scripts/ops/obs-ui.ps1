<#
이 스크립트는 Grafana 콘솔을 로컬 포트로 끌어온다(SSM 포트 포워딩).

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\obs-ui.ps1`
하위(협력 모듈): terraform output(인스턴스 ID), aws-cli + Session Manager 플러그인
워크플로우 단계: start-obs.ps1 -> [콘솔 열기] -> 진단 회차 중 시계열 확인 -> stop-obs.ps1

BUSINESS: **관측 인스턴스에는 Public IP가 없고 `obs` SG에 인바운드가 없으며 앞단 Nginx에도 경로가 없다**
          (obs.tf · network.tf). 앞단 80 포트는 `0.0.0.0/0`이라 경로를 얹으면 콘솔이 인터넷에 열린다 —
          Grafana는 로그인 없이 연다(docker-compose.obs.yml). 포워딩은 **이 스크립트가 도는 동안, 이
          노트북에서만** 열린다. loadgen-ui.ps1과 같은 패턴이다.

**Ctrl+C로 끝낸다.** 창을 닫으면 포워딩만 끊기고 **인스턴스는 그대로 떠 있다** — 내리는 것은 stop-obs.ps1이다.

NOTE: **AWS CLI의 Session Manager 플러그인이 따로 필요하다**(loadgen-ui.ps1과 같다).
NOTE: **로컬 IAM 정책에 `prometheus-grafana` 태그가 있어야 한다**(infra/iam/terraform-agent-policy.json의
      `SsmStartPortForwardSession`). 정책 JSON을 고친 뒤에는 scripts/ops/update-iam-policy.ps1로 올린다(#297) — 안 올리면
      세션을 여는 단계만 `AccessDeniedException`으로 실패한다.
#>

[CmdletBinding()]
param(
    # 로컬에서 열 포트. 기본값이 3000이 아닌 이유는 이 노트북에서 로컬 개발 서버가 같은 포트를 쓸 수 있어서다.
    [int]$LocalPort = 13000,

    # 인스턴스 쪽 포트. 3000 = Grafana, 9090 = Prometheus(쿼리를 직접 칠 때).
    [ValidateSet(3000, 9090)]
    [int]$RemotePort = 3000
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
    $instanceId = (& terraform "-chdir=$terraformDir" output -raw obs_instance_id 2>$null)
    $region = (& terraform "-chdir=$terraformDir" output -raw region 2>$null)
}
finally {
    $ErrorActionPreference = $previous
}

if (-not $instanceId) { throw "관측 인스턴스 ID를 읽지 못했다. 먼저 scripts\ops\start-obs.ps1로 띄운다." }
$instanceId = $instanceId.Trim()
$region = $region.Trim()

# ---- SSM 에이전트가 등록됐는지 ----
#
# 인스턴스가 `running`인 것과 SSM이 그 인스턴스를 관리 대상으로 잡은 것은 다르다. 등록은 **앞단 NAT을
# 통해** 이뤄지므로 앞단이 늦게 뜬 회차에서는 1~2분 늦다. 여기서 확인하지 않으면 `TargetNotConnected`가
# 원인 없이 튀어나온다(loadgen-ui.ps1과 같다).
Write-Host "SSM 등록 확인 중 ($instanceId)..."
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
if ($RemotePort -eq 3000) {
    Write-Host "로그인      없음 (콘솔이 인터넷에서 닿지 않는다). 대시보드: 진단 회차 개요"
}
Write-Host "끝내기      Ctrl+C  (포워딩만 끊긴다. 인스턴스는 stop-obs.ps1로 내린다)"
Write-Host ""

# NOTE: **JSON이 아니라 AWS CLI 단축 문법으로 넘긴다**(loadgen-ui.ps1의 같은 자리 NOTE, #349). Windows
#       PowerShell 5.1은 네이티브 인자 안의 큰따옴표를 깨뜨린다.
$parameters = "portNumber=$RemotePort,localPortNumber=$LocalPort"

& aws ssm start-session `
    --region $region `
    --target $instanceId `
    --document-name "AWS-StartPortForwardingSession" `
    --parameters $parameters
