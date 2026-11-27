<#
이 스크립트는 측정 회차 동안 **발생기 자신의** CPU·네트워크를 CloudWatch에서 뽑아 표로 낸다.

상위(호출자): 사람 — 회차가 끝난 직후 `powershell -ExecutionPolicy Bypass -File scripts\ops\loadgen-vitals.ps1`
하위(협력 모듈): terraform output(인스턴스 ID·리전), aws-cli(cloudwatch get-metric-statistics)
워크플로우 단계: start-loadgen.ps1 -> 회차 실행 -> [발생기 상태 기록] -> stop-loadgen.ps1

BUSINESS: **발생기가 포화하면 그 회차 수치는 대상이 아니라 발생기를 잰 값이다**(#208 완료
          조건). `c7i-flex.large`는 기준 CPU 40%를 넘겨 오래 돌면 스로틀이 걸리고, 그러면
          부하가 **조용히** 줄어든다 — nGrinder 리포트에는 TPS가 낮게 나올 뿐 이유가 안 적힌다.
          그래서 회차마다 이 값을 같이 남긴다. 앞단 인스턴스 CPU를 같이 기록하라는
          ARCHITECTURE.md 8절과 같은 이유이고, 같은 수단(CloudWatch)을 쓴다.

**출력은 `_docs/reports/raw/`에 남긴다.** 인스턴스가 사라지면 다시 뽑을 수 없는 값이 아니지만
(CloudWatch는 15개월 보관) 회차와 묶어 두지 않으면 나중에 어느 구간이 어느 회차인지 모른다
(CONVENTIONS.md 1절 "측정 결과 원본은 반드시 남긴다").

NOTE: **메모리는 여기 없다.** CloudWatch 기본 지표에 메모리가 없고, 넣으려면 CloudWatch Agent를
      깔아 커스텀 지표로 올려야 하는데 그건 지표당 과금이다. 발생기 메모리는 **기동 시점의
      기준선**을 부팅 기록(`boot/<id>.json`의 `memTotalMb`·`memAvailableMb`)에서 보고,
      회차 중 부족했는지는 컨테이너 OOM 여부로 판단한다(배치 파일의 `mem_limit` 3g).
      #481부터 진단 러너는 별도 systemd 수집기의 3초 호스트 표본으로 메모리와 CPU를 감시한다.
      이 스크립트는 기존 CloudWatch 5분 표본을 회차 이후에 대조하는 역할을 유지한다.

NOTE: 기본 모니터링은 **5분 단위**다. 상세 모니터링(1분)은 과금 대상이라 켜지 않았다
      (infra/iam/README.md의 `CloudWatchMetricsReadOnly`).
#>

[CmdletBinding()]
param(
    # 몇 시간 전부터 볼지. 기본 3시간은 회차 하나(기동 + 워밍업 + 본 측정)를 덮는 길이다.
    [int]$HoursBack = 3,

    # 적으면 결과를 그 파일로도 쓴다. `_docs/reports/raw/<회차>-loadgen-vitals.csv` 형태로 남긴다.
    [string]$OutFile = ""
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"

$previous = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $idsJson = (& terraform "-chdir=$terraformDir" output -json loadgen_instance_ids 2>$null)
    $region = (& terraform "-chdir=$terraformDir" output -raw region 2>$null)
}
finally {
    $ErrorActionPreference = $previous
}

if (-not $idsJson) { throw "발생기 인스턴스 ID를 읽지 못했다. 발생기가 떠 있을 때 돌린다 (내린 뒤에는 ID를 알 수 없다)." }
$ids = ($idsJson -join "`n") | ConvertFrom-Json
$region = $region.Trim()

$start = (Get-Date).ToUniversalTime().AddHours(-$HoursBack).ToString("yyyy-MM-ddTHH:mm:ssZ")
$end = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")

function Get-MetricRows {
    <#
    .SYNOPSIS
    인스턴스 하나의 지표 한 종류를 시각순 행으로 돌려준다.

    .DESCRIPTION
    회차 구간을 사람이 눈으로 훑을 수 있게 **평균과 최대를 한 줄에** 놓는다.
    평균만 보면 짧은 포화가 묻히고, 최대만 보면 5분 하나의 튐이 회차 전체처럼 보인다.
    #>
    param(
        [Parameter(Mandatory = $true)][string]$Role,
        [Parameter(Mandatory = $true)][string]$InstanceId,
        [Parameter(Mandatory = $true)][string]$MetricName,
        [Parameter(Mandatory = $true)][string]$Unit
    )

    $raw = & aws cloudwatch get-metric-statistics `
        --region $region `
        --namespace "AWS/EC2" `
        --metric-name $MetricName `
        --dimensions "Name=InstanceId,Value=$InstanceId" `
        --start-time $start --end-time $end `
        --period 300 --statistics Average Maximum `
        --output json

    if ($LASTEXITCODE -ne 0 -or -not $raw) { return @() }

    $parsed = ($raw -join "`n") | ConvertFrom-Json
    return $parsed.Datapoints |
        Sort-Object Timestamp |
        ForEach-Object {
            [pscustomobject]@{
                Role      = $Role
                Metric    = $MetricName
                Timestamp = ([datetime]$_.Timestamp).ToString("yyyy-MM-dd HH:mm")
                Average   = [math]::Round($_.Average, 2)
                Maximum   = [math]::Round($_.Maximum, 2)
                Unit      = $Unit
            }
        }
}

$rows = @()
foreach ($role in @("controller", "agent")) {
    $instanceId = $ids.$role
    if (-not $instanceId) { continue }

    Write-Host "$role ($instanceId) 지표 조회 중..."
    $rows += Get-MetricRows -Role $role -InstanceId $instanceId -MetricName "CPUUtilization" -Unit "%"

    # 발생기가 실제로 요청을 쏘고 있었는지의 증거다. CPU만 보면 "돌기는 했는데 쏘지는
    # 않았다"를 구분할 수 없다.
    $rows += Get-MetricRows -Role $role -InstanceId $instanceId -MetricName "NetworkOut" -Unit "bytes/5min"
}

if (-not $rows) {
    Write-Warning "구간에 데이터가 없다. 기본 모니터링은 5분 단위이고 기동 직후에는 첫 점이 아직 없다."
    return
}

Write-Host ""
$rows | Format-Table -AutoSize

# ---- 포화 판정 ----
#
# BUSINESS: **`c7i-flex`의 기준 CPU는 40%다**(ADR-023). 그 선을 넘겨 오래 돌면 스로틀이 걸려
#           부하가 조용히 줄어든다. 넘었다고 회차가 무효는 아니지만, **리포트에 그 사실이
#           같이 적히지 않으면 낮은 TPS가 시스템의 한계처럼 읽힌다.**
$overBaseline = $rows | Where-Object { $_.Metric -eq "CPUUtilization" -and $_.Average -ge 40 }
if ($overBaseline) {
    Write-Warning "발생기 CPU 평균이 기준선(40%)을 넘은 구간이 $($overBaseline.Count)개 있다. 이 회차 수치는 발생기 포화를 함께 적어 해석한다."
}
else {
    Write-Host "발생기 CPU 평균이 기준선(40%) 아래다. 발생기 포화로 인한 왜곡은 없다고 볼 수 있다."
}

if ($OutFile) {
    $rows | Export-Csv -Path $OutFile -NoTypeInformation -Encoding UTF8
    Write-Host ""
    Write-Host "저장: $OutFile"
}
