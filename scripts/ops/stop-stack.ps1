<#
이 스크립트는 AWS 스택의 과금 리소스(앞단 · 앱 인스턴스 · AI 인스턴스)를 한 줄로 내린다.
AI 인스턴스는 `app_instance_enabled`를 따르므로 앱과 같이 내려간다(#341, infra/terraform/ai.tf).

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(잔여 확인)
워크플로우 단계: start-stack.ps1 -> 개발·시연·측정 -> [정지] -> (망·예산·버킷만 남음)

BUSINESS: `K-6`(온디맨드 대비 70% 절감)의 두 축 중 하나가 가동시간 축소다. 내리는 것이
          띄우는 것만큼 쉽지 않으면 결국 켜 둔 채로 두게 되고, 그 순간 절감률은 Spot 할인
          단독인 62.6%로 떨어진다(ADR-003).

**정지는 terminate다.** Spot을 `one-time`으로 요청했으므로(app.tf) 인스턴스가 멈추는 게
아니라 사라지고, `delete_on_termination`이 걸린 루트 볼륨도 함께 사라진다.
**인스턴스 위에서 만든 것 중 S3에 올리지 않은 것은 여기서 없어진다** —
먼저 `snapshot-state.ps1`을 돌린다(ADR-014).

NOTE: `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이 디렉터리의
      예산·이상탐지·망까지 지운다. 실제로 #147에서 그렇게 지워졌고, 예산은 `K-5`의
      1차 방어선이다. 여기서 내리는 것은 **과금되는 인스턴스뿐**이고 망은 무과금이라
      켜 둔다(network.tf).
#>

[CmdletBinding()]
param(
    # 앱만 내리고 앞단은 남긴다. 앱을 다시 만들면서 앞단 Public IP를 유지하고 싶을 때 쓴다.
    [switch]$KeepEdge,

    # 남겨 둘 앞단이 `start-stack.ps1 -OnDemand`로 떴으면 같이 준다(#412). **안 주면 `-KeepEdge`의
    # apply가 `use_spot` 기본값(true)으로 돌아 온디맨드 앞단을 Spot 앞단으로 교체한다** —
    # Spot 용량이 없으면 앞단만 지워진 채 멈춘다(#145와 같은 경로). 앞단을 내리는 정지에서는
    # 영향이 없다. start-loadgen.ps1의 `-OnDemand`와 같은 규약이다.
    [switch]$OnDemand
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"
$edgeEnabled = if ($KeepEdge) { "true" } else { "false" }
$useSpot = if ($OnDemand) { "false" } else { "true" }

# 발생기는 `-KeepEdge`일 때만 지금 상태 그대로 둔다(#412). 회차 도중 arm을 바꾸려고 앱만 내릴 때
# 빼면 기본값(false)이 적용돼 발생기가 terminate되고 그 안의 결과가 함께 사라진다(start-stack.ps1과
# 같은 규칙). 앞단까지 내리는 정지는 발생기도 같이 내린다 — 발생기의 아웃바운드가 앞단 NAT을
# 타서(ADR-021) 앞단 없이는 쓸모가 없고, 잊고 남기면 과금이 이어진다(`K-5`).
$loadgenNow = "false"
$arrivalNow = 'false'
if ($KeepEdge) {
    $previousPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $loadgenIds = (& terraform "-chdir=$terraformDir" output -json loadgen_instance_ids 2>$null) -join ""
    }
    finally {
        $ErrorActionPreference = $previousPref
    }
    if ($loadgenIds -and $loadgenIds.Trim() -ne "{}") { $loadgenNow = "true" }
    $previousPref = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $arrivalNow = (& terraform "-chdir=$terraformDir" output -raw arrival_runner_enabled 2>$null) -join '' }
    finally { $ErrorActionPreference = $previousPref }
    if ($arrivalNow -ne 'true') { $arrivalNow = 'false' }
}

# 관측 인스턴스도 발생기와 같은 규칙이다(#414). `-KeepEdge`일 때만 그대로 두고, 앞단까지 내리는 정지는
# 같이 내린다 — 관측의 아웃바운드와 SSM 세션도 앞단 NAT을 타서 앞단 없이는 쓸모가 없고, 잊고 남기면
# 과금이 이어진다.
$obsNow = "false"
if ($KeepEdge) {
    $previousPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $obsId = (& terraform "-chdir=$terraformDir" output -raw obs_instance_id 2>$null)
    }
    finally {
        $ErrorActionPreference = $previousPref
    }
    if ($LASTEXITCODE -eq 0 -and $obsId) { $obsNow = "true" }
}

Write-Host "스택 정지: 앞단=$edgeEnabled, 앱=false, AI=false, 브로커=false, 발생기=$loadgenNow 유지, Spot=$useSpot"
Invoke-Native terraform @(
    "-chdir=$terraformDir", "apply", "-auto-approve",
    "-var", "edge_instance_enabled=$edgeEnabled",
    "-var", "app_instance_enabled=false",
    # 앞단의 구매 옵션과 발생기 상태는 항상 명시한다 — 빼면 변수 기본값이 적용된다(#412).
    "-var", "use_spot=$useSpot",
    "-var", "loadgen_instances_enabled=$loadgenNow",
    "-var", "arrival_runner_enabled=$arrivalNow",
    "-var", "obs_instance_enabled=$obsNow",
    # 브로커(#197)도 같이 내린다. **`-KeepEdge`로도 남기지 않는다** — 앞단을 남기는 이유는
    # Public IP 유지인데, 브로커에는 유지할 주소가 없고(사설 IP가 상수다) 토픽과 오프셋은
    # 애초에 보존 대상이 아니다(ARCHITECTURE.md 9절).
    "-var", "broker_instance_enabled=false"
)

# ---- 정말 사라졌는지 확인한다 ----
#
# apply가 성공했다는 것과 계정에 인스턴스가 안 남았다는 것은 다르다. 손으로 만든 것이나
# 프로브가 남아 있으면 여기서 걸린다. 남은 과금을 못 보고 넘어가는 게 `K-5`에서 가장 비싸다.

$previous = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $region = (& terraform "-chdir=$terraformDir" output -raw region 2>$null)
}
finally {
    $ErrorActionPreference = $previous
}
if ($LASTEXITCODE -ne 0 -or -not $region) { throw "리전을 terraform output에서 읽지 못했다." }
$region = $region.Trim()

$remaining = & aws ec2 describe-instances --region $region `
    --filters "Name=instance-state-name,Values=pending,running,stopping,stopped" `
    --query "Reservations[].Instances[].{Id:InstanceId,Type:InstanceType,Name:Tags[?Key=='Name']|[0].Value}" `
    --output text

Write-Host ""
if ($remaining) {
    Write-Warning "아직 살아 있는 인스턴스가 있다:"
    $remaining | ForEach-Object { Write-Warning "  $_" }
    Write-Warning "-KeepEdge로 돌렸다면 앞단이다. 아니면 무엇인지 확인한다."
}
else {
    Write-Host "살아 있는 인스턴스 없음. 남은 것은 무과금 망과 예산·상태 버킷뿐이다."
}
