<#
이 스크립트는 회수당한(또는 회수를 흉내 낸) 앱 인스턴스를 다시 띄우고 **재기동 소요 시간을 잰다**.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\restart-stack.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(종료·대기·기록 조회)
워크플로우 단계: 회수 통지 -> 인스턴스 안 스냅샷(spot-interruption-watch.sh) -> [재기동·실측] -> 개발·측정 재개

BUSINESS: **Spot 회수는 사고가 아니라 정상 시나리오다**(ADR-014). 그래서 복구가 "장애 대응"이
          아니라 스크립트 한 줄이어야 하고, 그 한 줄이 걸리는 시간이 곧 회차 손실 시간이다.
          ADR-014는 정상 복원 경로를 2~3분으로 **산정**했다. 여기서 재는 값이 그 산정의 실측
          대응물이고, 어긋나면 ADR-014를 갱신한다.

NOTE: 앞단은 건드리지 않는다. 앞단이 살아 있는 동안에는 Private Subnet의 기본 경로가 그대로라
      앱만 다시 만들면 되고, 앞단까지 회수됐다면 그건 start-stack.ps1이 처음부터 도는 경우다.

NOTE: **떠 있는 스택의 변수값을 state에서 읽어 그대로 넘긴다**(#349). 이 스크립트는 회차 **중에**
      도는 경로라, 변수 하나라도 기본값으로 떨어지면 복구가 아니라 회차 파괴가 된다 — 발생기가
      terminate되며 앞 arm 결과가 사라지고, 앱은 arm 노브 없이 뜨고, 측정 작업이 바뀌면 멀쩡한
      AI 인스턴스까지 재생성된다. 사람이 인자로 다시 적게 두지 않은 이유는 회수가 예고 없이
      오기 때문이다 — 그 순간 회차 인자를 정확히 기억하고 있을 거라고 기대할 수 없다.
#>

[CmdletBinding()]
param(
    # 회수를 흉내 낸다 — 실제 회수를 기다릴 수 없으므로 앱 인스턴스를 먼저 terminate 한다.
    # 붙이지 않으면 "이미 사라진 인스턴스를 다시 만드는" 실제 회수 상황을 그대로 처리한다.
    [switch]$SimulateInterruption,

    # 브로커 인스턴스(#197)를 켠 채로 둔다. **떠 있는 브로커는 붙이지 않아도 유지된다**(#349 —
    # state에서 읽는다). 이 스위치가 따로 하는 일은 꺼져 있던 브로커를 새로 띄우는 것뿐이다.
    [switch]$WithBroker,

    # 부팅 기록(boot/<인스턴스 ID>.json)이 올라올 때까지 기다리는 시간.
    #
    # NOTE: **컨테이너 배포까지 끝나야 기록이 올라온다**(#186) — 이미지 pull 987 MiB와
    #       헬스체크 대기가 여기 들어 있다. 300초에서 올렸다. 정상 회차 실측 82초(#188).
    [int]$BootTimeoutSeconds = 900
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"

function Get-TerraformOutput {
    <#
    .SYNOPSIS
    terraform output 하나를 문자열로 읽는다. 값이 null이면 빈 문자열을 돌려준다.

    .DESCRIPTION
    NOTE: start-stack.ps1에 같은 함수가 있다. 공용화하지 않은 이유는 state-common.ps1이
          스냅샷·복원 두 스크립트의 값 해석기로 정의돼 있어서다 — 기동 계열 스크립트가
          쓰는 헬퍼를 거기 섞으면 그 파일의 책임이 흐려진다.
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

$region = Get-TerraformOutput -Name "region"
if (-not $region) { throw "리전을 terraform output에서 읽지 못했다." }

function Read-MeasureJob {
    <#
    .SYNOPSIS
    인스턴스의 user_data에서 측정 작업 이름과 인자를 되읽는다.

    .DESCRIPTION
    NOTE: **Terraform state에는 변수값이 남지 않는다.** `app_measure_job`이 흔적을 남기는 자리는
          렌더된 user_data뿐이라(ai.tf · app.tf) 그걸 풀어 읽는다. 형식은 두 부팅 템플릿의
          `MEASURE_JOB="..."` 줄과 `<작업>-agent.sh <인자> >/var/log/` 명령 줄이다 — 템플릿을
          고치면 여기도 같이 고친다.

    Args:
        Resource: `terraform show -json`의 aws_instance 리소스 하나.

    Returns:
        @{ Job = <작업 이름 또는 "">; Args = <인자 문자열> }. 형식이 안 맞으면 throw한다 —
        빈 값으로 넘기면 조용히 측정 없는 인스턴스가 된다.
    #>
    param([Parameter(Mandatory = $true)]$Resource)

    $encoded = $Resource.values.user_data_base64
    if (-not $encoded) { throw "$($Resource.address)의 user_data_base64가 state에 없다. 측정 작업을 되읽을 수 없다." }

    # user_data는 base64gzip이다(app.tf NOTE — 16 KB 상한).
    $bytes = [Convert]::FromBase64String($encoded)
    $gzip = New-Object System.IO.Compression.GZipStream((New-Object System.IO.MemoryStream(, $bytes)), [System.IO.Compression.CompressionMode]::Decompress)
    $reader = New-Object System.IO.StreamReader($gzip, [System.Text.Encoding]::UTF8)
    try { $userData = $reader.ReadToEnd() } finally { $reader.Dispose() }

    if ($userData -notmatch 'MEASURE_JOB="([^"]*)"') { throw "$($Resource.address)의 user_data에서 MEASURE_JOB 줄을 못 찾았다. 부팅 템플릿 형식이 바뀌었는지 본다." }
    $job = $Matches[1]
    if (-not $job) { return @{ Job = ""; Args = "" } }

    if ($userData -notmatch '-agent\.sh (.*?) >/var/log/') { throw "$($Resource.address)의 user_data에서 측정 인자 줄을 못 찾았다." }
    $jobArgs = $Matches[1].Trim()

    # AI 쪽 `ai-capacity`에는 ai.tf가 `--role ai`를 앞에 붙여 둔다. 변수로 되돌릴 때는 뗀다.
    if ($Resource.name -eq "ai" -and $job -eq "ai-capacity") {
        $jobArgs = ($jobArgs -replace '^--role ai\s*', '')
    }

    return @{ Job = $job; Args = $jobArgs }
}

# ---- 떠 있는 스택의 변수값 (#349) ----
#
# BUSINESS: **회수 흉내보다 먼저 읽는다.** 흉내는 AWS CLI로 지우므로 state가 바뀌지 않지만,
#           실제 회수든 흉내든 여기서 읽는 것은 "회수 직전 회차가 무엇으로 돌고 있었나"다.
#
# NOTE: `terraform show -json`은 state를 새로 고치지 않는다. 그래서 이미 회수된 앱 인스턴스도
#       마지막 apply 때 모습 그대로 여기 남아 있다 — 실제 회수 경로가 이걸 기대고 선다.
#       SSM 비밀값도 이 출력에 들어 있으므로 **화면에 찍지 않는다.** 필요한 값만 꺼내고 버린다.
$previousPref = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $stateJson = (& terraform "-chdir=$terraformDir" show -json 2>$null) -join "`n"
    $showCode = $LASTEXITCODE
}
finally {
    $ErrorActionPreference = $previousPref
}
if ($showCode -ne 0 -or -not $stateJson) { throw "terraform show -json이 실패했다 (종료 코드 $showCode)." }

$resources = @(($stateJson | ConvertFrom-Json).values.root_module.resources | Where-Object { $_.mode -eq "managed" })
$stateJson = $null

function Find-StateResource {
    <#
    .SYNOPSIS
    state에서 타입 · 이름이 맞는 관리 리소스를 모두 돌려준다(count · for_each면 여러 개).
    #>
    param([string]$Type, [string]$Name)
    return @($resources | Where-Object { $_.type -eq $Type -and $_.name -eq $Name })
}

$edge = @(Find-StateResource "aws_instance" "edge")
if ($edge.Count -eq 0) {
    throw "앞단이 state에 없다. 앞단까지 내려갔으면 이 스크립트가 아니라 start-stack.ps1로 처음부터 띄운다."
}

# 앞단의 Spot 블록 유무가 곧 `use_spot`이다(edge.tf `dynamic "instance_market_options"`).
# 빼면 온디맨드로 띄워 둔 스택에서 기본값(Spot)이 적용돼 앞단까지 재생성된다.
$useSpot = if (@($edge[0].values.instance_market_options).Count -gt 0) { "true" } else { "false" }

$brokerEnabled = if ($WithBroker -or (Find-StateResource "aws_instance" "broker").Count -gt 0) { "true" } else { "false" }
$loadgenNow = if ((Find-StateResource "aws_instance" "loadgen").Count -gt 0) { "true" } else { "false" }
# 관측 인스턴스도 같은 규칙이다(#414). 빼면 기본값(false)이 적용돼 떠 있던 obs가 내려가고 시계열이 사라진다.
$obsNow = if ((Find-StateResource "aws_instance" "obs").Count -gt 0) { "true" } else { "false" }

# arm 노브는 SSM 파라미터의 키 목록이 곧 맵이다(ssm.tf `app_config`). 노브가 아닌 셋은 ssm.tf가
# 다른 변수에서 합쳐 넣는 값이라 빼 둔다 — 넣으면 맵에 섞여 SSM에 같은 키가 두 번 들어간다.
$derivedKeys = @("IMAGE_TAG", "RECOMMENDATION_DISPATCH_KAFKA_BOOTSTRAP_SERVERS", "RECOMMENDATION_DISPATCH_PARALLELISM")
$knobs = [ordered]@{}
foreach ($parameter in (Find-StateResource "aws_ssm_parameter" "app_config" | Sort-Object { $_.index })) {
    if ($derivedKeys -notcontains $parameter.index) { $knobs[$parameter.index] = $parameter.values.value }
}

# 측정 작업은 AI 인스턴스 쪽을 먼저 본다 — 두 작업(`ai-capacity` · `embedding-bench`)이 모두
# 그쪽에 실리고(ai.tf `ai_measure_jobs`), 회수 대상인 앱 쪽에는 `embedding-bench`가 없다.
$measure = @{ Job = ""; Args = "" }
$measureSource = @(Find-StateResource "aws_instance" "ai") + @(Find-StateResource "aws_instance" "app")
if ($measureSource.Count -gt 0) { $measure = Read-MeasureJob -Resource $measureSource[0] }

# 5.1이 네이티브 인자 안의 큰따옴표를 깨뜨리므로 맵은 `-var-file`로 넘긴다(start-stack.ps1과 같다).
# 측정 인자도 공백이 들어가므로 같은 파일에 싣는다.
$stackVarFile = Join-Path $env:TEMP "restart-stack.tfvars.json"
[System.IO.File]::WriteAllText($stackVarFile, (@{
    app_arm_knobs        = $knobs
    app_measure_job      = $measure.Job
    app_measure_job_args = $measure.Args
} | ConvertTo-Json -Compress))

$armText = ($knobs.Keys | ForEach-Object { "$_=$($knobs[$_])" }) -join ","
Write-Host "현재 상태 유지: 발생기=$loadgenNow, 브로커=$brokerEnabled, Spot=$useSpot, 측정=$(if ($measure.Job) { "$($measure.Job) $($measure.Args)" } else { '없음' }), arm=$armText"

# ---- 회수 흉내 ----
#
# BUSINESS: **AWS FIS의 Spot 중단 시뮬레이션을 쓰지 않는다.** 실험 템플릿에 붙일 IAM 역할이
#           필요한데 자격증명·권한 발급은 사람 몫이라(AGENTS.md 1절) 에이전트가 만들 수 없다.
#           대신 실제 회수가 인스턴스에 남기는 결과 — **인스턴스가 terminate 되어 사라진다** —
#           를 그대로 만든다. 통지 감지 경로는 인스턴스 안 드릴이 따로 검증한다
#           (spot-interruption-watch.sh --drill, 부팅마다 자동).
#
# NOTE: 여기서만 AWS CLI로 인스턴스를 지운다. 다른 곳(stop-stack.ps1)은 Terraform으로 내린다.
#       회수는 **Terraform이 모르는 채로 인스턴스가 사라지는 사건**이고, 그 drift를 다음
#       apply가 복구하는 것까지가 이 스크립트가 재는 경로이기 때문이다. state는 아래 apply가
#       바로 맞춘다 — 남겨 두는 drift가 아니다.
if ($SimulateInterruption) {
    $victim = Get-TerraformOutput -Name "app_instance_id"
    if (-not $victim) { throw "앱 인스턴스가 켜져 있지 않다. 흉내 낼 대상이 없다." }

    Write-Host "회수 흉내: $victim terminate"
    Invoke-Native aws @("ec2", "terminate-instances", "--region", $region, "--instance-ids", $victim)
    Invoke-Native aws @("ec2", "wait", "instance-terminated", "--region", $region, "--instance-ids", $victim)
    Write-Host "  사라졌다. 여기서부터가 복구 시간이다."
}

# ---- 재기동 ----

$t0 = Get-Date

Write-Host ""
Write-Host "앱 인스턴스 재생성 중..."
Invoke-Native terraform @(
    "-chdir=$terraformDir", "apply", "-auto-approve",
    "-var", "edge_instance_enabled=true",
    "-var", "app_instance_enabled=true",
    # 아래는 전부 위에서 state로 읽은 현재 값이다(#349). **하나라도 빼면 변수 기본값이 적용돼**
    # 재는 대상이 "앱 단독 회수의 복구"가 아니게 된다 — 브로커 · 발생기가 내려가거나, 앞단 ·
    # AI 인스턴스가 같이 재생성된다.
    "-var", "broker_instance_enabled=$brokerEnabled",
    "-var", "loadgen_instances_enabled=$loadgenNow",
    "-var", "obs_instance_enabled=$obsNow",
    "-var", "use_spot=$useSpot",
    "-var-file=$stackVarFile"
)
$tApply = Get-Date

$appId = Get-TerraformOutput -Name "app_instance_id"
if (-not $appId) { throw "앱 인스턴스 ID를 읽지 못했다. apply가 실제로 인스턴스를 만들었는지 확인한다." }

Invoke-Native aws @("ec2", "wait", "instance-running", "--region", $region, "--instance-ids", $appId)
$tRunning = Get-Date

# ---- 복원과 배포가 끝날 때까지 ----
#
# 부팅 기록이 올라오면 복원 · 회수 감시 기동 · **컨테이너 배포**(#186)가 모두 끝난 것이다.
# 이 인스턴스는 접속 수단이 없어 그게 유일한 확인 경로다(app-user-data.sh.tftpl).

$bucket = Get-StateBucket
$bootKey = "boot/$appId.json"

Write-Host "복원 · 컨테이너 배포 대기 중 (최대 $BootTimeoutSeconds 초)..."
$deadline = (Get-Date).AddSeconds($BootTimeoutSeconds)
$record = $null

while ((Get-Date) -lt $deadline) {
    if (Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $bucket, "--key", $bootKey)) {
        $raw = (& aws s3 cp "s3://$bucket/$bootKey" - 2>$null)
        if ($LASTEXITCODE -eq 0 -and $raw) {
            $record = ($raw -join "`n") | ConvertFrom-Json
            break
        }
    }
    Start-Sleep -Seconds 5
}

$tReady = Get-Date

# ---- 실측 ----

function Format-Span {
    param([datetime]$From, [datetime]$To)
    return "{0:N0}초" -f ($To - $From).TotalSeconds
}

Write-Host ""
Write-Host "재기동 실측 (인스턴스 $appId)"
Write-Host "  terraform apply       $(Format-Span $t0 $tApply)"
Write-Host "  running 도달          $(Format-Span $tApply $tRunning)"
if ($record) {
    Write-Host "  부팅 기록 도착        $(Format-Span $tRunning $tReady)"
    Write-Host "  ---"
    Write-Host "  총 소요               $(Format-Span $t0 $tReady)"
    Write-Host "  (내역) 상태 복원      $($record.restoreSeconds)초 / $($record.restoreFiles)개 파일"
    Write-Host "  (내역) NAT 대기       $($record.natWaitSeconds)초"
    Write-Host "  (내역) 회수 감시      $($record.spotWatch)"
    Write-Host "  (내역) 회수 드릴      $($record.spotDrill) / $($record.spotDrillSeconds)초"
    Write-Host "  (내역) 컨테이너 배포  $($record.deployStatus) / $($record.deploySeconds)초 / healthy $($record.containersHealthy)"
    Write-Host "  (내역) 이미지 태그    $($record.imageTag)"
    # 이 회차를 K-6 표에 놓아도 되는지의 답이다(#307). 값은 인스턴스가 IMDS에서 읽은 실제
    # 기동 방식이라 "무엇을 요청했나"가 아니라 "무엇으로 떴나"를 말한다. #307 이전 기록에는
    # 필드가 없어 빈칸으로 나온다.
    Write-Host "  (내역) 기동 방식      $($record.lifecycle)"
    if ($record.lifecycle -and $record.lifecycle -ne "spot") {
        Write-Warning "이 회차는 Spot이 아니다 (lifecycle=$($record.lifecycle)). 비용은 Spot 회차와 갈라 적는다 (ADR-003)."
    }

    $total = ($tReady - $t0).TotalSeconds
    if ($total -gt 180) {
        # ADR-014 3절이 정상 복원을 2~3분으로 산정했다. 실측이 그 위면 산정이 틀린 것이므로
        # 숫자를 고치는 게 아니라 결정 문서를 고친다.
        #
        # NOTE: **#186부터 이 총 소요에는 컨테이너 배포가 들어 있다.** 산정 2~3분에도 그 몫이
        #       들어 있었으므로(ARCHITECTURE.md 7절) 비교 대상은 그대로다 — 다만 실측을 적을
        #       때 배포 몫(deploySeconds)을 함께 적는다.
        Write-Warning "ADR-014 산정(2~3분)을 넘었다. 결정 문서의 재기동 소요 시간 표를 갱신한다."
    }
}
else {
    Write-Warning "부팅 기록이 $BootTimeoutSeconds 초 안에 안 올라왔다. 인스턴스는 떠 있다."
    Write-Warning "나중에 확인: aws s3 cp s3://$bucket/$bootKey -"
}

Write-Host ""
Write-Host "끝나면 반드시 내린다 -> scripts\ops\stop-stack.ps1"
