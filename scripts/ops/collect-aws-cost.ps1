<#
이 스크립트는 한 달치 AWS 실지출과 `K-6`(온디맨드 대비 절감률) 계산에 필요한 원본을
Cost Explorer에서 뽑아 `_docs/reports/raw/aws-cost-<yyyy-MM>.md`로 남긴다.

상위(호출자): 사람 — 월초에 한 번. 9월분은 `-Month 2026-09`
하위(협력 모듈): aws-cli(ce · ec2), _docs/reports/raw/(산출물)
워크플로우 단계: 스택 기동·정지(가동시간 발생) -> [월별 집계] -> #40 FinOps 비용 분석 보고서(12월)

BUSINESS: `K-6`은 "온디맨드 대비 70% 절감"이라 **실제로 쓴 금액만으로는 증명되지 않는다.**
          같은 구성을 온디맨드로 24시간 돌렸다면 얼마였는지(반사실 기준선)가 같이 있어야
          비율이 나온다. 그 기준선은 그 달의 인스턴스 구성과 가동시간을 알아야 만들어지고,
          12월에 몰아서 복원할 수 없다. 그래서 매달 같은 절차로 뽑는다.

NOTE: 집계는 **크레딧 차감 전 gross**다. Cost Explorer는 기본적으로 크레딧을 음수 라인으로
      섞어 주므로 RECORD_TYPE=Usage 필터가 없으면 합계가 0에 가깝게 나온다. 그 숫자를
      적으면 `K-5`·`K-6` 증빙이 통째로 무의미해진다 (ADR-003 "비용 집계 규칙").

NOTE: Cost Explorer API는 **요청당 $0.01**이다. 한 번 돌면 3~5콜이라 60~70원이고 월 1회가
      전제다. 반복 실행으로 감시하는 용도로 쓰지 않는다.
#>

[CmdletBinding()]
param(
    # 집계 대상 달. 청구가 확정된 뒤(다음 달 초) 다시 돌리면 잠정값이 확정값으로 덮인다.
    [ValidatePattern('^\d{4}-\d{2}$')]
    [string]$Month = (Get-Date -Format "yyyy-MM"),

    # 원화 환산 기준. ADR-003이 1,400원/USD로 산정했고 그 값과 비교되므로 기본값을 맞춘다.
    [double]$UsdToKrw = 1400,

    # 파일에 쓰지 않고 화면으로만 본다.
    [switch]$Print
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$Region = "ap-northeast-2"
$HoursPerMonth = 730          # ADR-003 산정과 같은 값. 월 길이로 바꾸면 과거 달과 비교가 깨진다
$EbsGbMonthUsd = 0.0912       # gp3, ap-northeast-2 (ADR-003 실측 단가표)
$Ipv4HourUsd = 0.005          # in-use Public IPv4 (같은 표)

# 온디맨드 시간당 단가(USD, ap-northeast-2 Linux). 출처는 AWS 공개 가격 파일
# `b0.p.awsstatic.com/.../ec2-ondemand-without-sec-sel/Asia Pacific (Seoul)/Linux/index.json`
# (2026-09-25 게시분)이고, 9월 청구서의 `BoxUsage` 실효 단가와 소수 넷째 자리까지 같다.
# NOTE: 상수로 박는 이유는 ADR-037. 예전 출처(닫힌 Spot 요청의 SpotPrice)는 AWS가 요청을
#       목록에서 지우면 사라져서, 월말·월초 재실행에서 기준선이 통째로 비었다(#395).
# NOTE: 단가가 바뀌면 여기를 고친다. 아래 BoxUsage 대조가 불일치를 리포트에 적어 준다.
$OnDemandUsd = @{
    "t4g.small"      = 0.0208
    "m7i-flex.large" = 0.11771
    "c7i-flex.large" = 0.09576
}

# 월별 인스턴스 구성 — 원본은 `_docs/updatable/ARCHITECTURE.md` 7절 "월별 인스턴스 구성"이다.
# 여기 값은 그 표의 사본이고, 표가 바뀌면 여기도 같이 바꾼다. 사본을 두는 이유는 반사실
# 기준선이 "그 달에 무엇이 떠 있었는가"의 함수인데, 그건 청구서에서 되읽을 수 없기 때문이다.
# NOTE: `c7i-flex.large`는 AI · 브로커 · 부하 발생기가 같은 타입이라 한 키에 합쳐 센다.
#       9월은 측정이 앞당겨져 네 역할이 모두 떴다 — AI 1 + 브로커 1 + 발생기 2 = 4대.
#       EBS는 그 달 구성의 루트 볼륨 합이다(앞단 8 + 앱 22 + AI 16 + 브로커 12 + 발생기 12×2).
$Lineup = @{
    "2026-09" = @{ Instances = @{ "t4g.small" = 1; "m7i-flex.large" = 1; "c7i-flex.large" = 4 }; EbsGb = 82; Ipv4 = 1 }
    "2026-10" = @{ Instances = @{ "t4g.small" = 1; "m7i-flex.large" = 1; "c7i-flex.large" = 1 }; EbsGb = 50; Ipv4 = 1 }
    "2026-11" = @{ Instances = @{ "t4g.small" = 1; "m7i-flex.large" = 1; "c7i-flex.large" = 2 }; EbsGb = 80; Ipv4 = 1 }
    "2026-12" = @{ Instances = @{ "t4g.small" = 1; "m7i-flex.large" = 1; "c7i-flex.large" = 4 }; EbsGb = 100; Ipv4 = 1 }
}

# `CONVENTIONS.md` 1절 월별 상한 표의 예상액(원). 실제와의 차이를 매달 같이 적기 위한 값이다.
$PlannedKrw = @{ "2026-09" = 7400; "2026-10" = 13600; "2026-11" = 20300; "2026-12" = 33500 }

function Invoke-AwsJson {
    <#
    .SYNOPSIS
    aws-cli를 실행하고 표준출력 JSON을 객체로 돌려준다. 실패하면 멈춘다.
    #>
    param([Parameter(Mandatory = $true)][string[]]$Arguments)

    $raw = & aws @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "aws $($Arguments -join ' ') 가 종료 코드 $LASTEXITCODE 로 실패했다."
    }
    return ($raw | ConvertFrom-Json)
}

function Get-CostGroups {
    <#
    .SYNOPSIS
    한 달치를 지정한 차원으로 묶어 비용과 사용량을 돌려준다.

    .DESCRIPTION
    NOTE: $RecordType을 비우면 크레딧·세금 라인까지 섞여 들어온다. gross를 원하면 반드시 준다.
    #>
    param(
        [Parameter(Mandatory = $true)][string]$Start,
        [Parameter(Mandatory = $true)][string]$End,
        [Parameter(Mandatory = $true)][string]$Dimension,
        [string]$RecordType = "Usage"
    )

    $cliArgs = @(
        "ce", "get-cost-and-usage",
        "--time-period", "Start=$Start,End=$End",
        "--granularity", "MONTHLY",
        "--metrics", "UnblendedCost", "UsageQuantity",
        "--group-by", "Type=DIMENSION,Key=$Dimension"
    )
    # NOTE: 필터 JSON을 인자로 직접 넘기지 않는다. Windows PowerShell 5.1이 네이티브 명령에
    #       인자를 넘길 때 큰따옴표를 벗겨서 `{Dimensions:{Key:...}}`가 되고, aws-cli가
    #       `Invalid JSON`으로 거부한다. 파일로 넘기면 셸이 손댈 곳이 없다.
    $filterFile = $null
    try {
        if ($RecordType) {
            $filterFile = [System.IO.Path]::GetTempFileName()
            $filter = '{"Dimensions":{"Key":"RECORD_TYPE","Values":["' + $RecordType + '"]}}'
            [System.IO.File]::WriteAllText($filterFile, $filter, (New-Object System.Text.UTF8Encoding $false))
            $cliArgs += @("--filter", "file://$($filterFile.Replace('\', '/'))")
        }

        $result = Invoke-AwsJson -Arguments $cliArgs
    }
    finally {
        if ($filterFile -and (Test-Path $filterFile)) { Remove-Item $filterFile -Force }
    }
    $rows = @()
    foreach ($period in $result.ResultsByTime) {
        foreach ($group in $period.Groups) {
            $rows += [pscustomobject]@{
                Key      = $group.Keys[0]
                CostUsd  = [double]$group.Metrics.UnblendedCost.Amount
                Quantity = [double]$group.Metrics.UsageQuantity.Amount
            }
        }
    }
    return $rows
}

function Get-SpotPriceNow {
    <#
    .SYNOPSIS
    조회 시점의 Spot 최저 단가(USD/시)를 AZ 전체에서 골라 돌려준다. 없으면 $null.

    .DESCRIPTION
    실제 가동이 있었으면 실효 단가(청구액 / 사용시간)를 쓰는 게 정확하다. 이 값은
    **가동시간이 0이라 실효 단가를 못 구할 때의 대체값**이고, 리포트에 출처와 함께 적힌다.
    #>
    param([Parameter(Mandatory = $true)][string]$InstanceType)

    $now = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    $prices = Invoke-AwsJson -Arguments @(
        "ec2", "describe-spot-price-history", "--region", $Region,
        "--instance-types", $InstanceType,
        "--product-descriptions", "Linux/UNIX",
        "--start-time", $now,
        "--query", "SpotPriceHistory[].SpotPrice", "--output", "json"
    )
    if (-not $prices -or @($prices).Count -eq 0) { return $null }
    return (@($prices) | ForEach-Object { [double]$_ } | Measure-Object -Minimum).Minimum
}

function Format-Usd {
    param($Value)
    if ($null -eq $Value) { return "미확인" }
    return '$' + ("{0:N4}" -f $Value)
}

function Format-Krw {
    param($Value)
    if ($null -eq $Value) { return "미확인" }
    return ("{0:N0}원" -f $Value)
}

# ---- 1. 집계 구간 확정 ----
#
# Cost Explorer의 End는 열린 구간이다. 진행 중인 달이면 "내일"까지만 요청할 수 있고,
# 그렇게 뽑은 값은 잠정이다. 확정값은 다음 달 초에 다시 돌려서 덮는다.

$monthStart = [datetime]::ParseExact("$Month-01", "yyyy-MM-dd", $null)
$nextMonth = $monthStart.AddMonths(1)
$tomorrow = (Get-Date).Date.AddDays(1)
$isPartial = $nextMonth -gt $tomorrow
$periodEnd = if ($isPartial) { $tomorrow } else { $nextMonth }

if ($periodEnd -le $monthStart) { throw "$Month 은 아직 시작하지 않았다." }
if (-not $Lineup.ContainsKey($Month)) {
    throw "$Month 의 인스턴스 구성이 이 스크립트에 없다. ARCHITECTURE.md 7절 표를 보고 Lineup에 추가한다."
}

$start = $monthStart.ToString("yyyy-MM-dd")
$end = $periodEnd.ToString("yyyy-MM-dd")
$pulledAt = (Get-Date).ToString("yyyy-MM-dd HH:mm")
$plan = $Lineup[$Month]

Write-Host "집계 구간: $start ~ $end (열린 구간)$(if ($isPartial) { ' — 잠정' })"

# ---- 2. Cost Explorer 조회 ----

$byRecordType = Get-CostGroups -Start $start -End $end -Dimension "RECORD_TYPE" -RecordType ""
$byService = Get-CostGroups -Start $start -End $end -Dimension "SERVICE"
$byUsageType = Get-CostGroups -Start $start -End $end -Dimension "USAGE_TYPE"

$grossUsd = ($byRecordType | Where-Object { $_.Key -eq "Usage" } | Measure-Object -Property CostUsd -Sum).Sum
$creditUsd = ($byRecordType | Where-Object { $_.Key -eq "Credit" } | Measure-Object -Property CostUsd -Sum).Sum
if ($null -eq $grossUsd) { $grossUsd = 0.0 }
if ($null -eq $creditUsd) { $creditUsd = 0.0 }

# ---- 3. 인스턴스별 가동시간과 두 축 분해 ----
#
# `APN2-SpotUsage:m7i-flex.large` 같은 USAGE_TYPE의 UsageQuantity가 곧 인스턴스-시간이다.
# 온디맨드로 돌아간 시간이 있으면 `BoxUsage:`로 따로 잡히므로 둘 다 본다.

$rows = @()

foreach ($type in ($plan.Instances.Keys | Sort-Object)) {
    $count = $plan.Instances[$type]
    $suffix = ":" + $type
    $usage = $byUsageType | Where-Object {
        $_.Key.EndsWith($suffix) -and ($_.Key -match "SpotUsage|BoxUsage")
    }

    $hours = ($usage | Measure-Object -Property Quantity -Sum).Sum
    $costUsd = ($usage | Measure-Object -Property CostUsd -Sum).Sum
    if ($null -eq $hours) { $hours = 0.0 }
    if ($null -eq $costUsd) { $costUsd = 0.0 }

    # 실효 단가가 우선이다. 실제로 청구된 값이라 조회 시점 단가보다 정확하다.
    if ($hours -gt 0) {
        $spotRate = $costUsd / $hours
        $rateSource = "실효(청구액/시간)"
    }
    else {
        $spotRate = Get-SpotPriceNow -InstanceType $type
        $rateSource = "조회 시점 최저가"
    }

    $odRate = if ($OnDemandUsd.ContainsKey($type)) { $OnDemandUsd[$type] } else { $null }
    $baselineHours = $HoursPerMonth * $count

    # 온디맨드 폴백(`start-stack.ps1 -OnDemand`)으로 돈 시간이 있으면 청구서가 단가를 직접 알려 준다.
    # 상수와 어긋나면 AWS가 단가를 바꾼 것이므로 리포트에 불일치를 적는다 — 조용히 넘기지 않는다.
    $box = $byUsageType | Where-Object { $_.Key.EndsWith($suffix) -and $_.Key -match "BoxUsage" }
    $boxHours = ($box | Measure-Object -Property Quantity -Sum).Sum
    $boxCostUsd = ($box | Measure-Object -Property CostUsd -Sum).Sum
    # NOTE: 시간은 있는데 0원인 BoxUsage가 있다 — 9월 `t4g.small` 4.48시간이 $0.0000이었다.
    #       단가가 바뀐 게 아니라 무상 사용분으로 보이므로 대조에서 뺀다. 넣으면 매번 불일치로 뜬다.
    $boxFree = $boxHours -gt 0 -and $boxCostUsd -le 0
    $boxRate = if ($boxHours -gt 0 -and -not $boxFree) { $boxCostUsd / $boxHours } else { $null }

    # 두 축의 분해. 순서가 결과를 바꾸므로 ADR-024가 정한 순서를 그대로 쓴다 —
    # 먼저 24/7 기준으로 Spot 할인을 계산하고, 남은 차이를 가동시간 축소로 돌린다.
    $baselineUsd = if ($null -ne $odRate) { $odRate * $baselineHours } else { $null }
    $spotSavedUsd = if ($null -ne $odRate -and $null -ne $spotRate) { ($odRate - $spotRate) * $baselineHours } else { $null }
    $hoursSavedUsd = if ($null -ne $spotRate) { $spotRate * ($baselineHours - $hours) } else { $null }

    $rows += [pscustomobject]@{
        Type          = $type
        Count         = $count
        Hours         = $hours
        CostUsd       = $costUsd
        SpotRate      = $spotRate
        RateSource    = $rateSource
        OnDemandRate  = $odRate
        BoxHours      = $boxHours
        BoxRate       = $boxRate
        BoxFree       = $boxFree
        BaselineHours = $baselineHours
        BaselineUsd   = $baselineUsd
        SpotSavedUsd  = $spotSavedUsd
        HoursSavedUsd = $hoursSavedUsd
    }
}

$unknownRate = @($rows | Where-Object { $null -eq $_.OnDemandRate }).Count -gt 0
# 1% 넘게 어긋나면 불일치로 본다. 반올림 차이(소수 다섯째 자리)는 여기 걸리지 않는다.
$rateMismatch = @($rows | Where-Object {
        $null -ne $_.BoxRate -and $null -ne $_.OnDemandRate -and
        [math]::Abs($_.BoxRate - $_.OnDemandRate) / $_.OnDemandRate -gt 0.01
    })

# ---- 4. 반사실 기준선 ----
#
# 기준선의 정의는 ADR-003 "세 안의 월 비용 비교"와 같다 — 같은 구성을 온디맨드로 24/7.
# 컴퓨트 + EBS + IPv4만 센다. 실제 지출 쪽에는 S3·데이터 전송처럼 기준선에 없는 항목도
# 들어가므로 양쪽이 대칭이 아니다. 그 차이는 리포트 본문에 적어 둔다.

$baselineComputeUsd = ($rows | Where-Object { $null -ne $_.BaselineUsd } | Measure-Object -Property BaselineUsd -Sum).Sum
if ($null -eq $baselineComputeUsd) { $baselineComputeUsd = 0.0 }
$baselineEbsUsd = $EbsGbMonthUsd * $plan.EbsGb
$baselineIpv4Usd = $Ipv4HourUsd * $HoursPerMonth * $plan.Ipv4
$baselineUsd = $baselineComputeUsd + $baselineEbsUsd + $baselineIpv4Usd

$savingRate = if ($baselineUsd -gt 0) { (1 - ($grossUsd / $baselineUsd)) * 100 } else { 0 }

# ---- 4b. Spot 단가 축 (`K-6` 주 지표, ADR-049) ----
#
# BUSINESS: 24/7 기준선 대비 절감률은 "거의 안 켰다"는 사실만 보여 준다. 실무 FinOps의 손잡이는
#           **같은 시간을 얼마나 싸게 샀나**와 **Spot이 안 잡혀 온디맨드로 돈 대가**다. 그래서
#           ① Spot으로 돈 시간만의 할인율과 ② 온디맨드 폴백까지 넣은 실제 할인율을 나눠 낸다.
# NOTE: 폴백 시간(`BoxUsage`)은 청구액이 곧 온디맨드 가격이라 상수 없이 그대로 쓴다.
#       상수(`OnDemandUsd`)가 필요한 것은 Spot 시간을 온디맨드로 환산할 때뿐이다.
#       `t3.small` 발생기처럼 상수가 없는 타입의 Spot 시간은 ①②에서 빼고 표에 적는다.
$spotTypes = $byUsageType | Where-Object { $_.Key -match "(SpotUsage|BoxUsage):(?<t>.+)$" } |
    ForEach-Object { ($_.Key -split ":")[-1] } | Sort-Object -Unique
$spotRows = @()
foreach ($type in $spotTypes) {
    $spot = $byUsageType | Where-Object { $_.Key -match "SpotUsage" -and $_.Key.EndsWith(":" + $type) }
    $box = $byUsageType | Where-Object { $_.Key -match "BoxUsage" -and $_.Key.EndsWith(":" + $type) }
    $spotHours = [double](($spot | Measure-Object -Property Quantity -Sum).Sum)
    $spotUsd = [double](($spot | Measure-Object -Property CostUsd -Sum).Sum)
    $boxHours = [double](($box | Measure-Object -Property Quantity -Sum).Sum)
    $boxUsd = [double](($box | Measure-Object -Property CostUsd -Sum).Sum)
    $od = if ($OnDemandUsd.ContainsKey($type)) { $OnDemandUsd[$type] } else { $null }
    $spotAsOdUsd = if ($null -ne $od) { $spotHours * $od } else { $null }
    $spotRows += [pscustomobject]@{
        Type = $type; SpotHours = $spotHours; SpotUsd = $spotUsd; BoxHours = $boxHours; BoxUsd = $boxUsd
        SpotAsOdUsd = $spotAsOdUsd
        SpotDiscount = if ($spotAsOdUsd -gt 0) { (1 - $spotUsd / $spotAsOdUsd) * 100 } else { $null }
    }
}
$priced = @($spotRows | Where-Object { $null -ne $_.SpotAsOdUsd -or $_.SpotHours -eq 0 })
$spotPaidUsd = [double](($priced | Measure-Object -Property SpotUsd -Sum).Sum)
$spotAsOdTotalUsd = [double](($priced | Where-Object { $null -ne $_.SpotAsOdUsd } | Measure-Object -Property SpotAsOdUsd -Sum).Sum)
$boxPaidUsd = [double](($priced | Measure-Object -Property BoxUsd -Sum).Sum)
$spotHoursTotal = [double](($priced | Measure-Object -Property SpotHours -Sum).Sum)
$boxHoursTotal = [double](($priced | Measure-Object -Property BoxHours -Sum).Sum)
# ① Spot 시간만: 같은 시간을 온디맨드로 샀다면 대비
$spotOnlyRate = if ($spotAsOdTotalUsd -gt 0) { (1 - $spotPaidUsd / $spotAsOdTotalUsd) * 100 } else { $null }
# ② 폴백 포함: 전체 컴퓨트 시간을 온디맨드로 샀다면 대비
$effectiveDenom = $spotAsOdTotalUsd + $boxPaidUsd
$effectiveRate = if ($effectiveDenom -gt 0) { (1 - ($spotPaidUsd + $boxPaidUsd) / $effectiveDenom) * 100 } else { $null }
$fallbackShare = if (($spotHoursTotal + $boxHoursTotal) -gt 0) { $boxHoursTotal / ($spotHoursTotal + $boxHoursTotal) * 100 } else { $null }
$fmtRate = { param($v) if ($null -eq $v) { "—" } else { "{0:N1}%" -f $v } }
$plannedKrw = if ($PlannedKrw.ContainsKey($Month)) { $PlannedKrw[$Month] } else { $null }
$actualKrw = $grossUsd * $UsdToKrw

# ---- 5. 리포트 작성 ----
#
# 손으로 적는 구간은 다시 돌려도 보존한다. 크레딧 잔액·프리티어 확인처럼 API로 못 읽는 값이
# 거기 들어가는데, 다음 달 확정값을 덮어 쓸 때 그게 같이 날아가면 매달 다시 조사하게 된다.

$manualBegin = "<!-- 손으로 적는 구간 시작 -->"
$manualEnd = "<!-- 손으로 적는 구간 끝 -->"

$reportPath = Join-Path $RepoRoot "_docs\reports\raw\aws-cost-$Month.md"
$manualBody = $null
if (Test-Path $reportPath) {
    $existing = Get-Content $reportPath -Raw -Encoding UTF8
    $pattern = [regex]::Escape($manualBegin) + "(?<body>[\s\S]*?)" + [regex]::Escape($manualEnd)
    $found = [regex]::Match($existing, $pattern)
    if ($found.Success) {
        $manualBody = $found.Groups["body"].Value.Trim()
        Write-Host "기존 파일의 '손으로 적는 구간'을 보존한다."
    }
}
if (-not $manualBody) {
    $manualBody = @"
### 크레딧 (콘솔에서 확인 — API 없음)

| 항목 | 값 | 확인일 |
| --- | --- | --- |
| 잔여 크레딧 | US`$? | |
| 만료일 | 2027-01-04 | |

### 프리티어 한도 확인

- (무엇이 무료였고 무엇이 크레딧에서 나갔는지)

### 예상과의 차이 해석

- (왜 어긋났는지 · 월별 상한 표를 조정할지)
"@
}

$lines = New-Object System.Collections.Generic.List[string]
$lines.Add("# AWS 월별 비용 집계 — $Month")
$lines.Add("")
$lines.Add("- Issue: #152 · 부모 epic #22 · 소비처 #40(FinOps 비용 분석 보고서, 12월)")
$lines.Add("- 뽑은 명령: ``powershell -ExecutionPolicy Bypass -File scripts\ops\collect-aws-cost.ps1 -Month $Month``")
$lines.Add("- 조회 시각: $pulledAt · 구간 ``$start ~ $end`` (End는 열린 구간)")
$lines.Add("- 환율: 1 USD = $UsdToKrw 원 (ADR-003 산정과 같은 값)")
$lines.Add("- 집계 규칙: **크레딧 차감 전 gross** · 산식은 [ADR-024](../../decisions/ADR-024-cost-baseline-method.md) · Spot 단가 축은 [ADR-049](../../decisions/ADR-049-k6-spot-unit-price-primary.md)")
$lines.Add("")
if ($isPartial) {
    $lines.Add("> ⚠️ **잠정값이다.** $Month 청구가 아직 확정되지 않았고 Cost Explorer 반영도 약 24시간 늦다.")
    $lines.Add("> 다음 달 초에 같은 명령을 다시 돌려 확정값으로 덮는다. 손으로 적은 구간은 보존된다.")
    $lines.Add("")
}
$lines.Add("---")
$lines.Add("")
$lines.Add("## 1. 요약")
$lines.Add("")
$lines.Add("| 항목 | 값 |")
$lines.Add("| --- | --- |")
$lines.Add("| 실제 gross 지출 | $(Format-Usd $grossUsd) = $(Format-Krw $actualKrw) |")
$lines.Add("| 적용된 크레딧 | $(Format-Usd $creditUsd) |")
$lines.Add("| **``K-6`` ① Spot 시간만의 할인율** (같은 시간 온디맨드 대비) | **$(& $fmtRate $spotOnlyRate)** (목표 70%, ADR-049) |")
$lines.Add("| **``K-6`` ② 폴백 포함 실제 할인율** | **$(& $fmtRate $effectiveRate)** |")
$lines.Add("| 온디맨드 폴백 시간 비중 | $(& $fmtRate $fallbackShare) ($("{0:N2}" -f $boxHoursTotal) / $("{0:N2}" -f ($spotHoursTotal + $boxHoursTotal))시간) |")
$lines.Add("| (보조) 온디맨드 24/7 환산 기준선 | $(Format-Usd $baselineUsd) = $(Format-Krw ($baselineUsd * $UsdToKrw)) |")
$lines.Add("| (보조) 24/7 대비 절감률 | $("{0:N1}" -f $savingRate)% — 가동시간 축소 효과가 대부분이라 주 지표가 아니다 |")
if ($null -ne $plannedKrw) {
    $diff = $actualKrw - $plannedKrw
    $sign = if ($diff -ge 0) { "+" } else { "" }
    $lines.Add("| ``CONVENTIONS.md`` 1절 예상액 | $(Format-Krw $plannedKrw) |")
    $lines.Add("| 예상 대비 차이 | $sign$(Format-Krw $diff) |")
}
$lines.Add("")
if ($unknownRate) {
    $lines.Add("> **온디맨드 단가가 ``미확인``인 타입이 있다.** 스크립트의 ``OnDemandUsd`` 표에 그 타입이 없다.")
    $lines.Add("> 해당 타입은 기준선에서 빠져 있으므로 위 절감률은 그만큼 보수적으로 낮게 나온다.")
    $lines.Add("> 공개 가격 파일에서 단가를 읽어 표에 추가한 뒤 다시 돌린다 (ADR-037).")
    $lines.Add("")
}
if ($rateMismatch.Count -gt 0) {
    $lines.Add("> ⚠️ **온디맨드 단가 상수가 청구서와 어긋난다.** 아래 표의 ``BoxUsage 실효``가 상수와 1% 넘게 다르다.")
    $lines.Add("> AWS가 단가를 바꿨을 수 있다. 공개 가격 파일을 다시 확인하고 ``OnDemandUsd``를 고친다 (ADR-037).")
    $lines.Add("")
}
$lines.Add("## 2. 인스턴스별 가동시간과 두 축 분해")
$lines.Add("")
$lines.Add("**절감의 두 축을 합쳐 놓지 않는다.** Spot 할인은 단가를 낮추고 가동시간 축소는 시간을 줄인다.")
$lines.Add("합쳐 놓으면 ADR-003이 ``안 1``(Spot 상시 가동)을 62.6%로 탈락시킨 근거가 리포트에서 사라진다.")
$lines.Add("")
$lines.Add("| 타입 | 대수 | 실제 가동 | 실제 지출 | Spot 단가 | 단가 출처 | 온디맨드 단가 | 24/7 기준선 | Spot 할인분 | 가동시간 축소분 |")
$lines.Add("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
foreach ($row in $rows) {
    $cells = @(
        "``$($row.Type)``",
        $row.Count,
        ("{0:N2}시간" -f $row.Hours),
        (Format-Usd $row.CostUsd),
        (Format-Usd $row.SpotRate),
        $row.RateSource,
        (Format-Usd $row.OnDemandRate),
        (Format-Usd $row.BaselineUsd),
        (Format-Usd $row.SpotSavedUsd),
        (Format-Usd $row.HoursSavedUsd)
    )
    $lines.Add("| " + ($cells -join " | ") + " |")
}
$lines.Add("")
$lines.Add("기준선 가동시간은 타입당 $HoursPerMonth 시간 × 대수다. 온디맨드 단가는 스크립트 상수(AWS 공개 가격 파일, ADR-037)다.")
$lines.Add("")
$lines.Add("**Spot 단가는 Spot과 온디맨드 폴백(``BoxUsage``, ``-OnDemand`` 기동분)을 합친 실효값이다.** 폴백 비중이 크면 이 값이")
$lines.Add("온디맨드 단가에 가까워지고 ``Spot 할인분``이 그만큼 작아진다. 아래 표가 그 비중과 단가 대조다.")
$lines.Add("")
$lines.Add("| 타입 | 온디맨드 폴백 시간 | 폴백 비중 | ``BoxUsage`` 실효 단가 | 상수 대조 |")
$lines.Add("| --- | --- | --- | --- | --- |")
foreach ($row in $rows) {
    $boxHoursValue = if ($null -eq $row.BoxHours) { 0.0 } else { $row.BoxHours }
    $share = if ($row.Hours -gt 0) { "{0:N1}%" -f ($boxHoursValue / $row.Hours * 100) } else { "—" }
    $check = if ($row.BoxFree) { "0원 청구 — 대조 제외" }
    elseif ($null -eq $row.BoxRate -or $null -eq $row.OnDemandRate) { "—" }
    elseif ([math]::Abs($row.BoxRate - $row.OnDemandRate) / $row.OnDemandRate -gt 0.01) { "**불일치**" }
    else { "일치" }
    $cells = @(
        "``$($row.Type)``",
        ("{0:N2}시간" -f $boxHoursValue),
        $share,
        $(if ($row.BoxFree) { Format-Usd ([double]0) } else { Format-Usd $row.BoxRate }),
        $check
    )
    $lines.Add("| " + ($cells -join " | ") + " |")
}
$lines.Add("")
$lines.Add("### Spot 단가 축 — 타입별 (ADR-049)")
$lines.Add("")
$lines.Add("| 타입 | Spot 시간 | Spot 지출 | 같은 시간 온디맨드 환산 | ① Spot 할인율 | 폴백(``BoxUsage``) 시간 | 폴백 지출 |")
$lines.Add("| --- | --- | --- | --- | --- | --- | --- |")
foreach ($row in $spotRows) {
    $asOd = if ($row.SpotHours -eq 0) { "Spot 시간 없음 — 폴백 지출만 ②에 포함" }
    elseif ($null -eq $row.SpotAsOdUsd) { "단가 상수 없음 — ①②에서 제외" }
    else { Format-Usd $row.SpotAsOdUsd }
    $lines.Add("| ``$($row.Type)`` | $("{0:N2}" -f $row.SpotHours)시간 | $(Format-Usd $row.SpotUsd) | $asOd | $(& $fmtRate $row.SpotDiscount) | $("{0:N2}" -f $row.BoxHours)시간 | $(Format-Usd $row.BoxUsd) |")
}
$lines.Add("")
$lines.Add("① = 1 − Spot 지출 ÷ (Spot 시간 × 온디맨드 단가). ② = 1 − (Spot 지출 + 폴백 지출) ÷ (Spot 시간 × 온디맨드 단가 + 폴백 지출).")
$lines.Add("폴백 지출은 청구액이 곧 온디맨드 가격이라 그대로 분모에 들어간다.")
$lines.Add("")
$lines.Add("## 3. 기준선 구성")
$lines.Add("")
$lines.Add("| 항목 | 산식 | 금액 |")
$lines.Add("| --- | --- | --- |")
$lines.Add("| 컴퓨트 (온디맨드 24/7) | 위 표의 ``24/7 기준선`` 합 | $(Format-Usd $baselineComputeUsd) |")
$lines.Add("| EBS gp3 | $(Format-Usd $EbsGbMonthUsd)/GB·월 × $($plan.EbsGb)GB | $(Format-Usd $baselineEbsUsd) |")
$lines.Add("| Public IPv4 | $(Format-Usd $Ipv4HourUsd)/시 × $HoursPerMonth 시 × $($plan.Ipv4) | $(Format-Usd $baselineIpv4Usd) |")
$lines.Add("| **합계** | | **$(Format-Usd $baselineUsd)** |")
$lines.Add("")
$lines.Add("> **기준선과 실제 지출은 대칭이 아니다.** 기준선은 ADR-003 비교표와 같은 정의라 컴퓨트·EBS·IPv4만")
$lines.Add("> 세는데, 실제 지출에는 S3·데이터 전송처럼 기준선에 없는 항목도 들어간다. 절감률을 **낮게** 잡는")
$lines.Add("> 방향이라 증빙으로는 안전한 쪽이다.")
$lines.Add("")
$lines.Add("## 4. 서비스별 gross 지출")
$lines.Add("")
$lines.Add("| 서비스 | gross |")
$lines.Add("| --- | --- |")
foreach ($service in ($byService | Where-Object { $_.CostUsd -gt 0 } | Sort-Object CostUsd -Descending)) {
    $lines.Add("| $($service.Key) | $(Format-Usd $service.CostUsd) |")
}
$lines.Add("")
$lines.Add("## 5. USAGE_TYPE 원본")
$lines.Add("")
$lines.Add("| USAGE_TYPE | gross | 사용량 |")
$lines.Add("| --- | --- | --- |")
foreach ($usage in ($byUsageType | Sort-Object CostUsd -Descending)) {
    $lines.Add("| ``$($usage.Key)`` | $(Format-Usd $usage.CostUsd) | $("{0:N6}" -f $usage.Quantity) |")
}
$lines.Add("")
$lines.Add("## 6. API로 못 읽는 것")
$lines.Add("")
$lines.Add("``freetier:GetFreeTierUsage``와 ``pricing:GetProducts`` 둘 다 이 IAM 사용자에 없다.")
$lines.Add("온디맨드 단가는 권한 없이 받을 수 있는 공개 가격 파일에서 읽어 상수로 두었다 (ADR-037).")
$lines.Add("**권한을 넓히는 건 사람만 할 수 있으므로**(``AGENTS.md`` 1절) 아래는 콘솔에서 확인해 적는다.")
$lines.Add("")
$lines.Add("| 확인할 것 | 어디서 |")
$lines.Add("| --- | --- |")
$lines.Add("| 잔여 크레딧 · 만료일 | Billing and Cost Management → Credits |")
$lines.Add("| 프리티어 사용 한도 | Billing and Cost Management → Free tier |")
$lines.Add("")
$lines.Add($manualBegin)
$lines.Add("")
$lines.Add($manualBody)
$lines.Add("")
$lines.Add($manualEnd)
$lines.Add("")

$report = ($lines -join "`r`n")

if ($Print) {
    Write-Output $report
}
else {
    # BOM 있는 UTF-8로 쓴다 — 저장소의 다른 문서와 같은 인코딩이다.
    [System.IO.File]::WriteAllText($reportPath, $report, (New-Object System.Text.UTF8Encoding $true))
    Write-Host "작성: $reportPath"
}

Write-Host ""
Write-Host ("gross {0} / Spot 할인율 ① {1} · ② {2} · 폴백 비중 {3} / (보조) 24/7 대비 {4:N1}%" -f (Format-Usd $grossUsd), (& $fmtRate $spotOnlyRate), (& $fmtRate $effectiveRate), (& $fmtRate $fallbackShare), $savingRate)
if ($null -ne $plannedKrw) {
    Write-Host ("예상 {0} 대비 실제 {1}" -f (Format-Krw $plannedKrw), (Format-Krw $actualKrw))
}
