<#
이 스크립트는 AWS 스택(앞단 + 앱 인스턴스 + AI 인스턴스)을 한 줄로 띄우고 부팅이 끝날 때까지 지켜본다.
AI 인스턴스는 앱과 한 몸이다 — 앱을 켜면 같이 뜬다(#341, infra/terraform/ai.tf).

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1`
하위(협력 모듈): scripts/ops/state-common.ps1, terraform(infra/terraform), aws-cli(대기·상태 조회)
워크플로우 단계: (아무것도 안 떠 있음) -> [기동] -> 상태 복원 -> 개발·시연·측정 -> stop-stack.ps1

BUSINESS: 기동·정지가 스크립트 한 줄이어야 하는 건 편의가 아니라 `K-6`의 설계 요구사항이다.
          절감률 89.0%의 두 축이 Spot 할인과 **가동시간 축소**인데, 손으로 콘솔을 여는
          구성이면 두 번째 축이 지켜지지 않는다(ADR-003, ARCHITECTURE.md 7절).

NOTE: 인스턴스를 `terraform apply -var`로 껐다 켠다. `infra/terraform/README.md`의 "도구
      분담" 표는 운영 액션을 AWS CLI 몫으로 적어 뒀지만, 이 스택의 인스턴스는 Spot
      `one-time`이라 **정지가 곧 terminate = 리소스 삭제**다. CLI로 지우면 Terraform state에
      없어진 인스턴스가 남아 다음 `apply`가 어긋나고, 반대로 CLI로 만들면 그 인스턴스는
      state 밖이라 `destroy`로 안 지워진다(가역성 조건 1·2 위반). 그래서 생성·삭제는
      Terraform이 하고, AWS CLI는 **기다리기와 상태 확인**을 맡는다. edge.tf가 #18에서
      이미 쓰던 규약이다.
#>

[CmdletBinding()]
param(
    # 앞단만 띄운다. 망·NAT·Nginx만 확인할 때 쓴다.
    [switch]$EdgeOnly,

    # 브로커 인스턴스(#197)를 같이 띄운다. **기본은 꺼짐이다** — 2차 큐(`impl=kafka`) 회차와
    # 시연에만 필요하고, 켜면 `c7i-flex.large` Spot 1대가 시간당 약 16원 더 붙는다.
    #
    # NOTE: **Spring이 브로커를 쓰려면 이 스위치만으로는 부족하다.** 큐 구현체는 SSM의
    #       `RECOMMENDATION_DISPATCH_IMPL`이 정하므로(기본 `inmemory`) 2차 회차는
    #       `terraform apply -var 'app_arm_knobs={...RECOMMENDATION_DISPATCH_IMPL="kafka"...}'`로
    #       앱 인스턴스를 다시 만들어야 한다. 브로커만 띄우고 arm을 안 바꾸면 **1차 큐로 돌면서
    #       브로커 요금만 내는 회차**가 된다.
    [switch]$WithBroker,

    # Spot 대신 온디맨드로 띄운다. **기본은 Spot이고, 이건 탈출구다**(#293).
    #
    # NOTE: **`ap-northeast-2d`에 Spot 용량이 없을 때만 쓴다.** 용량이 없으면 `RunInstances`가
    #       `InsufficientInstanceCapacity`로 떨어진다. **이제는 기다리다 알게 되지 않는다**(#307) —
    #       프로바이더 재시도를 5회로 끊어 뒀고, 이 스크립트가 그 에러를 알아보고 여기로
    #       빠져나가라고 말해 준다. 시간당 약 142원(앞단 22원 + 앱 120원)에 AI 인스턴스(#341) 온디맨드 차액이 더 나가고,
    #       **켠 회차는 `K-6` 절감률 근거로 쓰지 않는다** — 그 수치의 한 축이 Spot 할인이다.
    [switch]$OnDemand,

    # 앞단이 `/healthz` 200을 돌려줄 때까지 기다리는 시간.
    #
    # NOTE: **#187이 Nginx를 컨테이너로 옮기면서 420초에서 올렸다.** 앞단 부팅이 이제
    #       `dnf install`(iptables · docker) + Compose 플러그인 내려받기 + Nginx 이미지
    #       pull까지 돈다. 짧게 두면 정상 기동을 "앞단이 안 떴다"로 오해한다.
    [int]$EdgeTimeoutSeconds = 600,

    # 앱 인스턴스가 부팅 기록을 S3에 남길 때까지 기다리는 시간.
    #
    # NOTE: **복원만이 아니라 컨테이너 배포까지 끝나야 기록이 올라온다**(#186). 복원은
    #       앞단이 준비된 뒤로 실측 13초였지만, 배포는 Docker 설치 + 이미지 pull 987 MiB +
    #       헬스체크 대기를 포함한다. 그래서 300초에서 올렸다 — 짧게 두면 정상 기동을
    #       "기록이 안 올라왔다"로 오해한다. **정상 회차 실측은 82초다**(#188).
    [int]$BootTimeoutSeconds = 900,

    # 배포가 끝난 뒤 돌릴 측정 작업(#339) — `ai-capacity` · `embedding-bench`.
    # 자산은 `scripts/ops/run-<작업>.ps1`로 **먼저** 올린다. 비우면 아무것도 안 돈다.
    # 어느 인스턴스에서 도는지는 작업이 정한다(infra/terraform/ai.tf `ai_measure_jobs`) —
    # `embedding-bench`는 AI 인스턴스, `ai-capacity`는 두 인스턴스 모두다 — 앱은 발생기, AI는
    # 코퍼스 · CPU 표본(#344).
    # 그 회차의 arm(스텁 등)은 `-ArmKnobs`로 같이 준다. 에이전트는 아무것도 재기동하지 않는다.
    #
    # NOTE: **SSM 셸에 들어가 에이전트를 띄우던 단계를 대신한다**(ADR-033). 무엇을 돌렸는지가
    #       apply 인자와 부팅 기록(`measureJob`)에 남는다. 값이 바뀌면 앱 인스턴스가 다시 만들어진다.
    [ValidateSet("", "ai-capacity", "embedding-bench")]
    [string]$MeasureJob = "",

    # 측정 에이전트에 넘길 인자. 예: `-MeasureArgs "--label instance"`.
    [string]$MeasureArgs = "",

    # 회차의 arm 노브(`app_arm_knobs`, infra/terraform/ssm.tf). `KEY=VALUE`를 쉼표로 잇는다.
    # 예: `-ArmKnobs "LLM_PROVIDER=stub,EMBEDDING_BACKEND=stub"`. 비우면 변수 기본값(gemini · local)이다.
    #
    # BUSINESS: **두 인스턴스가 같은 SSM `.env`를 읽는다**(ai-user-data.sh.tftpl). 그래서 AI 쪽 노브
    #           (`LLM_PROVIDER` 등)와 Spring 쪽 노브(`SERVER_TOMCAT_THREADS_MAX` 등)를 한 자리에서 준다.
    #           **값은 부팅 때만 읽힌다** — 떠 있는 인스턴스에는 반영되지 않으므로, 측정 작업과 같이
    #           주거나(`-MeasureJob`이 바뀌면 인스턴스가 다시 만들어진다) 스택을 내리고 다시 띄운다.
    #
    # NOTE: HCL 맵을 `-var`로 넘기지 않고 임시 `.tfvars.json`을 `-var-file`로 넘긴다. Windows
    #       PowerShell 5.1은 네이티브 인자 안의 큰따옴표를 깨뜨려 `{KEY="stub"}`이 terraform에
    #       온전히 닿지 않는다.
    [string]$ArmKnobs = "",

    # 두 인스턴스의 파티션 수와 워커 수를 Terraform의 단일 변수로 맞춘다(#289).
    # 24 이상은 진단 회차의 워커 탐색(#460, load-test.md 13절)이다.
    [ValidateSet(3, 6, 12, 20, 24, 40, 48, 80, 96, 100, 192, 200, 384, 400, 800, 1600)]
    [int]$DispatchParallelism = 3,

    # 측정 중 latest가 이동해도 같은 앱을 쓰도록 커밋 태그를 고정한다.
    [string]$ImageTag = "latest",

    # 측정 회차는 실패한 배포를 경고로 넘겨 holding 표식을 기다리지 않는다.
    [switch]$RequireHealthy
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$terraformDir = Join-Path $RepoRoot "infra\terraform"
$appEnabled = if ($EdgeOnly) { "false" } else { "true" }

# 브로커는 앱이 있어야 의미가 있다 — 붙는 쪽이 없으면 요금만 나간다. `-EdgeOnly`와 같이 주면
# 앱이 안 뜨므로 여기서 꺼 버린다.
$brokerEnabled = if ($WithBroker -and -not $EdgeOnly) { "true" } else { "false" }

$useSpot = if ($OnDemand) { "false" } else { "true" }

$armVarArgs = @()
if ($ArmKnobs) {
    $knobs = [ordered]@{}
    foreach ($pair in $ArmKnobs.Split(",")) {
        $key, $value = $pair.Split("=", 2)
        if (-not $key.Trim() -or $null -eq $value) { throw "-ArmKnobs 형식은 KEY=VALUE,KEY=VALUE 다: '$pair'" }
        $knobs[$key.Trim()] = $value.Trim()
    }
    $armVarFile = Join-Path $env:TEMP "start-stack-arm-knobs.tfvars.json"
    # BOM 없는 UTF-8로 쓴다. 5.1의 `Set-Content -Encoding UTF8`은 BOM을 붙인다.
    [System.IO.File]::WriteAllText($armVarFile, (@{ app_arm_knobs = $knobs } | ConvertTo-Json -Compress))
    $armVarArgs = @("-var-file=$armVarFile")
}

function Get-TerraformOutput {
    <#
    .SYNOPSIS
    terraform output 하나를 문자열로 읽는다. 값이 null이면 빈 문자열을 돌려준다.

    .DESCRIPTION
    NOTE: Windows PowerShell 5.1은 $ErrorActionPreference='Stop'에서 네이티브 명령의
          stderr 한 줄을 종료 오류로 승격시킨다. terraform은 경고를 stderr로 낸다.
          state-common.ps1의 Get-StateBucket과 같은 이유로 호출 동안만 Continue로 내린다.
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

function Invoke-StackApply {
    <#
    .SYNOPSIS
    terraform apply를 돌리고, Spot 용량 부족으로 실패했으면 탈출구를 알려 준 뒤 멈춘다.

    .DESCRIPTION
    BUSINESS: **없던 것은 탈출구가 아니라 "언제 탈출구를 쓰는지"를 알려 주는 신호였다**(#307).
              `-OnDemand`는 #293부터 있었지만, Spot 용량이 없을 때 밖에서 보이는 것은
              `Still creating...`뿐이라 "느린 것"과 구분되지 않았다. 실측으로 53분 30초를
              기다린 뒤에야 알았다(#276 회차). 프로바이더 쪽은 `aws_max_retries`가 몇 분으로
              끊고, 여기서는 그렇게 떨어진 에러를 알아보고 다음에 무엇을 치면 되는지 적는다.

    NOTE: `Invoke-Native`를 쓰지 않는 이유는 **출력을 봐야 하기 때문**이다. 그쪽은 종료 코드만
          보고 바로 throw해서, 실패 사유가 용량 부족인지 다른 것인지 가릴 자리가 없다.
          `2>&1`로 합치는 것은 terraform이 에러를 stderr로 내기 때문이고, 호출 동안
          `Continue`로 내리는 것은 Get-TerraformOutput과 같은 이유다(5.1이 stderr 한 줄을
          종료 오류로 승격시킨다).

    Args:
        Arguments: terraform에 그대로 넘길 인자 배열.
    #>
    param([Parameter(Mandatory = $true)][string[]]$Arguments)

    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & terraform @Arguments 2>&1 | Tee-Object -Variable applyLog
        $code = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $previous
    }

    if ($code -eq 0) { return }

    if (($applyLog | Out-String) -match "InsufficientInstanceCapacity") {
        Write-Host ""
        Write-Host "Spot 용량 부족이다 — ap-northeast-2d에 요청한 타입의 Spot이 잡히지 않는다." -ForegroundColor Yellow
        Write-Host "과금 리소스는 하나도 안 생겼다. 여기까지의 지출은 0원이다." -ForegroundColor Yellow
        Write-Host "온디맨드로 다시 띄운다 — 시간당 약 142원 + AI 인스턴스 몫이 더 나가고, 이 회차는 K-6 절감률 근거로 쓰지 않는다:" -ForegroundColor Yellow
        Write-Host "  powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1 -OnDemand" -ForegroundColor Yellow
        Write-Host "AZ를 옮기는 선택지도 있다 — infra/terraform/network.tf의 local.az 하나만 바꾼다(서브넷은 무과금)." -ForegroundColor Yellow
        throw "Spot 용량 부족으로 apply가 실패했다. 위 명령으로 다시 띄운다."
    }

    throw "terraform apply가 종료 코드 $code 로 실패했다."
}

function Format-Lifecycle {
    <#
    .SYNOPSIS
    부팅 기록의 `lifecycle` 값을 화면에 찍을 문자열로 바꾼다.

    .DESCRIPTION
    BUSINESS: **이 값이 "이 회차를 K-6 표에 놓아도 되는가"의 답이다**(#307). 값은 인스턴스가
              IMDS에서 읽은 실제 기동 방식이라, `-OnDemand`를 줬는지가 아니라 실제로 무엇으로
              떴는지를 말한다. 온디맨드 회차의 지출을 Spot 회차와 같은 표에 놓으면 절감률
              89.0%의 근거가 무너진다(ADR-003).

    NOTE: `#307` 이전에 뜬 인스턴스의 기록에는 이 필드가 없다. 그때는 빈칸이 아니라
          "기록 없음"으로 적는다 — 빈칸은 "Spot이었다"로 읽히기 쉽다.

    Args:
        Value: 부팅 기록의 `lifecycle` 필드. 없으면 $null이다.

    Returns:
        화면에 그대로 찍을 한 줄 문자열.
    #>
    param([string]$Value)

    if (-not $Value) { return "기록 없음 (#307 이전 부팅)" }
    if ($Value -eq "spot") { return "spot" }
    return "$Value  <- K-6 절감률 근거로 쓰지 않는다"
}

# ---- 기동 ----

# BUSINESS: **구간별 소요를 재서 마지막에 한 표로 낸다**(#188). `K-6`의 두 축 중 하나가
#           가동시간 축소인데, "재기동에 몇 분"이 한 덩어리면 다음 회차에 무엇을 줄여야
#           하는지가 안 나온다. 인스턴스 안쪽 구간(Docker 설치 · pull · up · 헬스체크)은
#           여기서 볼 수 없으므로 부팅 기록에서 읽어 같은 표에 얹는다.
$timings = [ordered]@{}
function Measure-Step {
    <#
    .SYNOPSIS
    스크립트 블록을 돌리고 걸린 초를 $timings에 이름으로 남긴다.
    #>
    param(
        [Parameter(Mandatory = $true)][string]$Name,
        [Parameter(Mandatory = $true)][scriptblock]$Body
    )

    $started = Get-Date
    & $Body
    $timings[$Name] = [math]::Round(((Get-Date) - $started).TotalSeconds)
}

$previousPref = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $loadgenIds = (& terraform "-chdir=$terraformDir" output -json loadgen_instance_ids 2>$null) -join ""
}
finally {
    $ErrorActionPreference = $previousPref
}
$loadgenNow = if ($loadgenIds -and $loadgenIds.Trim() -ne "{}") { "true" } else { "false" }

# 관측 인스턴스도 현재 상태 그대로 넘긴다(#414). 빼면 기본값(false)이 적용돼, 진단 회차 도중 arm을 바꾸려고
# 이 스크립트를 다시 돌리는 순간 obs가 terminate되고 그 안의 시계열이 함께 사라진다(발생기와 같은 규칙).
$obsNow = if (Get-TerraformOutput -Name "obs_instance_id") { "true" } else { "false" }
$arrivalNow = Get-TerraformOutput -Name 'arrival_runner_enabled'
if ($arrivalNow -ne 'true') { $arrivalNow = 'false' }

Write-Host "스택 기동: 앞단=true, 발생기=$loadgenNow 유지, 앱=$appEnabled, AI=$appEnabled, 브로커=$brokerEnabled, Spot=$useSpot, 측정=$(if ($MeasureJob) { "$MeasureJob $MeasureArgs" } else { '없음' }), arm=$(if ($ArmKnobs) { $ArmKnobs } else { '기본값' })"
if ($OnDemand) {
    Write-Host "  온디맨드로 띄운다 — 시간당 약 142원 + AI 인스턴스 몫이 더 나간다. 이 회차는 K-6 절감률 근거로 쓰지 않는다." -ForegroundColor Yellow
}
Measure-Step "terraform apply" {
    Invoke-StackApply -Arguments (@(
        "-chdir=$terraformDir", "apply", "-auto-approve",
        "-var", "edge_instance_enabled=true",
        "-var", "app_instance_enabled=$appEnabled",
        # 브로커와 같은 이유로 항상 명시한다 — 빼면 기본값(Spot)이 적용돼, 온디맨드로 띄워 둔
        # 스택에 이 스크립트를 다시 돌리는 순간 인스턴스가 통째로 재생성된다.
        "-var", "use_spot=$useSpot",
        # **값을 항상 명시한다.** 빼면 브로커가 떠 있는 상태에서 이 스크립트를 다시 돌릴 때
        # 변수 기본값(false)이 적용돼 브로커가 조용히 내려간다 — 그건 회차 중이라면 측정을
        # 버리는 일이다.
        "-var", "broker_instance_enabled=$brokerEnabled",
        # 측정 작업도 항상 명시한다 — 빼면 기본값("")이 적용돼, 측정 중인 스택에 이 스크립트를
        # 다시 돌리는 순간 인스턴스가 측정 없이 재생성된다.
        "-var", "app_measure_job=$MeasureJob",
        "-var", "app_measure_job_args=$MeasureArgs",
        "-var", "dispatch_parallelism=$DispatchParallelism",
        "-var", "app_image_tag=$ImageTag",
        # 발생기도 현재 상태 그대로 넘긴다(#211). 빼면 기본값(false)이 적용돼, 본 측정 중
        # arm을 바꾸려고 이 스크립트를 다시 돌리는 순간 발생기가 terminate되고 그 안의
        # 앞 arm 결과가 함께 사라진다.
        "-var", "loadgen_instances_enabled=$loadgenNow",
        "-var", "arrival_runner_enabled=$arrivalNow",
        "-var", "obs_instance_enabled=$obsNow"
    ) + $armVarArgs)
}

$region = Get-TerraformOutput -Name "region"
if (-not $region) { throw "리전을 terraform output에서 읽지 못했다." }

$edgeIp = Get-TerraformOutput -Name "edge_public_ip"
Write-Host ""
Write-Host "앞단 Public IP: $edgeIp"

# ---- 앞단이 준비될 때까지 ----
#
# BUSINESS: `/healthz`가 200이면 **NAT도 열렸다.** 앞단 부팅 스크립트가 iptables 규칙을
#           먼저 붙이고 그 다음에 Nginx를 띄우기 때문이다(edge-user-data.sh.tftpl).
#           이걸 안 기다리면 앱 인스턴스가 Private에서 밖으로 못 나가는 동안 스크립트가
#           "복원이 실패했다"고 오해한다 — 실제로는 앞단이 아직 Docker를 깔고 Nginx 이미지를
#           받는 중이다.
#           S3 복원만 먼저 끝나는 이유는 그쪽이 Gateway 엔드포인트라 앞단을 안 거쳐서다.
Write-Host "앞단 준비 대기 중 (NAT + Nginx)..."
$edgeDeadline = (Get-Date).AddSeconds($EdgeTimeoutSeconds)
$edgeReady = $false

Measure-Step "앞단 /healthz" {
    while ((Get-Date) -lt $edgeDeadline) {
        try {
            $response = Invoke-WebRequest -Uri "http://$edgeIp/healthz" -TimeoutSec 5 -UseBasicParsing
            if ($response.StatusCode -eq 200) { $script:edgeReady = $true; break }
        }
        catch {
            # 아직 안 뜬 것이 정상 분기다. 뜰 때까지는 연결 거부·타임아웃이 계속 난다.
        }
        Start-Sleep -Seconds 10
    }
}

if ($edgeReady) {
    Write-Host "  앞단 준비 완료 — curl http://$edgeIp/healthz  ->  200 'edge ok'"
}
else {
    Write-Warning "앞단이 $EdgeTimeoutSeconds 초 안에 응답하지 않았다. 계속 진행하지만 Private 아웃바운드가 아직 안 열렸을 수 있다."
    if ($RequireHealthy) { throw "앞단이 준비되지 않아 측정을 시작할 수 없다." }
}

if ($EdgeOnly) {
    Write-Host ""
    Write-Host "앱 인스턴스는 띄우지 않았다 (-EdgeOnly)."
    exit 0
}

# ---- 앱 인스턴스가 running에 도달할 때까지 ----

$appId = Get-TerraformOutput -Name "app_instance_id"
if (-not $appId) { throw "앱 인스턴스 ID를 읽지 못했다. apply가 실제로 인스턴스를 만들었는지 확인한다." }

Write-Host ""
Write-Host "앱 인스턴스: $appId (Private IP $(Get-TerraformOutput -Name 'app_private_ip'))"
Write-Host "running 대기 중..."
Measure-Step "앱 running" {
    Invoke-Native aws @("ec2", "wait", "instance-running", "--region", $region, "--instance-ids", $appId)
}

# ---- 상태 복원이 끝날 때까지 ----
#
# 부팅 스크립트(app-user-data.sh.tftpl)가 복원을 끝내고 결과를 상태 버킷의
# `boot/<인스턴스 ID>.json`에 쓴다. 이 인스턴스는 접속 수단이 없어 그게 유일한 확인 경로다.
# 인스턴스 태그가 아니라 S3인 이유는 그 파일 머리말에 있다 — 태그는 앞단 NAT을 타고,
# `terraform apply`가 되돌린다.

$bucket = Get-StateBucket

# ---- 브로커 인스턴스 (#197) ----
#
# 앱과 **동시에** 부팅한다. 두 인스턴스가 서로를 Terraform 참조로 모르므로(고정 사설 IP,
# network.tf) 순서가 없고, 그래서 여기서 먼저 기다려도 전체 시간이 늘지 않는다.
#
# BUSINESS: **메모리 실측을 여기서 눈에 보이게 한다.** ADR-010의 남은 위험이 "Kafka가 4 GiB에서
#           경합"이었고, ARCHITECTURE.md 7절 브로커 표가 페이지 캐시로 2.0 GiB를 비워 두라고
#           잡아 놨다. 그게 실제로 남는지는 부팅 기록의 `memAvailableMb`가 말해 준다 —
#           기동이 끝나기 전에 볼 수 있는 경로는 이것뿐이다(셸은 #165, 뜬 뒤에 열린다).
if ($brokerEnabled -eq "true") {
    $brokerId = Get-TerraformOutput -Name "broker_instance_id"
    if (-not $brokerId) { throw "브로커 인스턴스 ID를 읽지 못했다. apply가 실제로 인스턴스를 만들었는지 확인한다." }

    Write-Host ""
    Write-Host "브로커 인스턴스: $brokerId ($(Get-TerraformOutput -Name 'broker_bootstrap_servers'))"
    Write-Host "running 대기 중..."
    Measure-Step "브로커 running" {
        Invoke-Native aws @("ec2", "wait", "instance-running", "--region", $region, "--instance-ids", $brokerId)
    }

    $brokerKey = "boot/$brokerId.json"
    Write-Host "Kafka 기동 · 토픽 생성 대기 중 (최대 $BootTimeoutSeconds 초)..."
    $brokerDeadline = (Get-Date).AddSeconds($BootTimeoutSeconds)
    $brokerRecord = $null

    Measure-Step "브로커 부팅 기록" {
        while ((Get-Date) -lt $brokerDeadline) {
            if (Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $bucket, "--key", $brokerKey)) {
                $raw = (& aws s3 cp "s3://$bucket/$brokerKey" - 2>$null)
                if ($LASTEXITCODE -eq 0 -and $raw) {
                    $script:brokerRecord = ($raw -join "`n") | ConvertFrom-Json
                    break
                }
            }
            Start-Sleep -Seconds 10
        }
    }

    if (-not $brokerRecord) {
        Write-Warning "브로커 부팅 기록이 아직 안 올라왔다. 인스턴스는 떠 있다."
        Write-Warning "나중에 확인: aws s3 cp s3://$bucket/$brokerKey -"
        if ($RequireHealthy) { throw "브로커 부팅 기록이 없어 측정을 시작할 수 없다." }
    }
    else {
        Write-Host ""
        Write-Host "브로커 (#197):"
        Write-Host "  기동 방식     $(Format-Lifecycle $brokerRecord.lifecycle)"
        Write-Host "  상태          $($brokerRecord.deployStatus) (Kafka $($brokerRecord.brokerHealth))"
        Write-Host "  토픽          $($brokerRecord.topicStatus) / 파티션 $($brokerRecord.partitions)"
        Write-Host "  광고 주소     $($brokerRecord.advertisedListener)"
        Write-Host "  배포 소요     $($brokerRecord.deploySeconds)초 (NAT 대기 $($brokerRecord.natWaitSeconds)초)"
        Write-Host "  메모리        총 $($brokerRecord.memTotalMb) MB / 여유 $($brokerRecord.memAvailableMb) MB / Kafka $($brokerRecord.kafkaMemMb) MB"
        Write-Host "  스냅샷 에이전트 $($brokerRecord.kafkaSnapshotAgent)"

        # 회차 스냅샷의 Kafka 확장(#286)이 브로커 상태를 읽을 유일한 길이다. 안 떠 있으면 `--mode deploy`의
        # Kafka 가드가 "결과가 오지 않았다"로 멈추는데, 그 원인을 여기서 먼저 알린다.
        if ($brokerRecord.kafkaSnapshotAgent -ne "active") {
            Write-Warning "Kafka 스냅샷 에이전트가 active가 아니다 (kafkaSnapshotAgent=$($brokerRecord.kafkaSnapshotAgent)). 회차 스냅샷의 Kafka 가드가 브로커를 읽지 못한다."
        }

        if ($brokerRecord.deployStatus -ne "ok") {
            # 실패 지점이 문자열로 들어 있다 — failed-docker-install · failed-pull · unhealthy ·
            # topics-incomplete. 원인 조사의 출발점이고, 더 보려면 SSM 셸로 들어간다(#165).
            Write-Warning "브로커 배포가 정상 종료하지 않았다 (deployStatus=$($brokerRecord.deployStatus))."
            if ($RequireHealthy) { throw "브로커 배포 실패: $($brokerRecord.deployStatus)" }
        }

        # ARCHITECTURE.md 7절 브로커 표가 페이지 캐시로 비워 두라고 잡은 몫이다(2.0 GiB).
        # 모자라면 인스턴스를 늘리지 않고 **배치를 옮기는 쪽**을 검토한다(ADR-010).
        if ($brokerRecord.memAvailableMb -lt 2048) {
            Write-Warning "페이지 캐시 몫이 산정(2,048 MB)보다 적다: $($brokerRecord.memAvailableMb) MB. ARCHITECTURE.md 7절 브로커 표를 다시 본다."
        }
    }
}

# ---- AI 인스턴스 (#341) ----
#
# 앱과 같이 뜬다(스위치 없음 — ai.tf 머리말). 서로를 고정 사설 IP로만 알아 순서가 없으므로
# 여기서 먼저 기다려도 전체 시간이 늘지 않는다. **벡터 복원 결과가 이쪽 기록에 있다.**
$aiId = Get-TerraformOutput -Name "ai_instance_id"
if (-not $aiId) { throw "AI 인스턴스 ID를 읽지 못했다. apply가 실제로 인스턴스를 만들었는지 확인한다." }

Write-Host ""
Write-Host "AI 인스턴스: $aiId ($(Get-TerraformOutput -Name 'ai_base_url'))"
Write-Host "running 대기 중..."
Measure-Step "AI running" {
    Invoke-Native aws @("ec2", "wait", "instance-running", "--region", $region, "--instance-ids", $aiId)
}

$aiKey = "boot/$aiId.json"
Write-Host "AI 배포 · 벡터 복원 대기 중 (최대 $BootTimeoutSeconds 초)..."
$aiDeadline = (Get-Date).AddSeconds($BootTimeoutSeconds)
$aiRecord = $null

Measure-Step "AI 부팅 기록" {
    while ((Get-Date) -lt $aiDeadline) {
        if (Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $bucket, "--key", $aiKey)) {
            $raw = (& aws s3 cp "s3://$bucket/$aiKey" - 2>$null)
            if ($LASTEXITCODE -eq 0 -and $raw) {
                $script:aiRecord = ($raw -join "`n") | ConvertFrom-Json
                break
            }
        }
        Start-Sleep -Seconds 10
    }
}

if (-not $aiRecord) {
    Write-Warning "AI 부팅 기록이 아직 안 올라왔다. 인스턴스는 떠 있다."
    Write-Warning "나중에 확인: aws s3 cp s3://$bucket/$aiKey -"
    if ($RequireHealthy) { throw "AI 부팅 기록이 없어 측정을 시작할 수 없다." }
}
else {
    Write-Host ""
    Write-Host "AI 인스턴스 (#341):"
    Write-Host "  기동 방식     $(Format-Lifecycle $aiRecord.lifecycle)"
    Write-Host "  상태          $($aiRecord.deployStatus) (healthy $($aiRecord.containersHealthy))"
    Write-Host "  벡터          $($aiRecord.vectors)"
    Write-Host "  배포 소요     $($aiRecord.deploySeconds)초 (pull $($aiRecord.pullSeconds)초 · 헬스체크 대기 $($aiRecord.healthWaitSeconds)초)"
    Write-Host "  메모리        총 $($aiRecord.memTotalMb) MB / 여유 $($aiRecord.memAvailableMb) MB"
    if ($aiRecord.measureJob) {
        Write-Host "  측정 작업     $($aiRecord.measureJob) ($($aiRecord.measureStatus))"
    }
    if ($aiRecord.deployStatus -ne "ok") {
        Write-Warning "AI 배포가 정상 종료하지 않았다 (deployStatus=$($aiRecord.deployStatus)). 추천 요청이 전부 실패한다."
        if ($RequireHealthy) { throw "AI 배포 실패: $($aiRecord.deployStatus). boot/$aiId-pull.log를 확인한다." }
    }
}

$bootKey = "boot/$appId.json"

Write-Host "복원 · 컨테이너 배포 대기 중 (최대 $BootTimeoutSeconds 초)..."
$deadline = (Get-Date).AddSeconds($BootTimeoutSeconds)
$record = $null

Measure-Step "부팅 기록 도착" {
    while ((Get-Date) -lt $deadline) {
        if (Test-NativeSucceeds -Command "aws" -Arguments @("s3api", "head-object", "--bucket", $bucket, "--key", $bootKey)) {
            $raw = (& aws s3 cp "s3://$bucket/$bootKey" - 2>$null)
            if ($LASTEXITCODE -eq 0 -and $raw) {
                $script:record = ($raw -join "`n") | ConvertFrom-Json
                break
            }
        }
        Start-Sleep -Seconds 10
    }
}

if (-not $record) {
    # NOTE: 일반 기동은 복원 지연과 실패를 구분할 기록이 없으므로 경고로 남긴다.
    # 측정 기동은 호출자가 실패 시 회수하므로, 시작 불가능 상태를 성공으로 돌려주지 않는다.
    Write-Warning "부팅 기록이 아직 안 올라왔다. 인스턴스는 떠 있다."
    Write-Warning "나중에 확인: aws s3 cp s3://$bucket/$bootKey -"
    if ($RequireHealthy) { throw "앱 부팅 기록이 없어 측정을 시작할 수 없다." }
    exit 0
}

Write-Host ""
Write-Host "기동 방식: $(Format-Lifecycle $record.lifecycle)"
if ($record.lifecycle -and $record.lifecycle -ne "spot") {
    # 회차 리포트에 "이 회차는 온디맨드다" 절을 두라는 신호다. 비용을 Spot 회차와 같은 표에
    # 놓으면 K-6의 절감률 89.0%가 근거를 잃는다(ADR-003, #276 회차 리포트가 선례다).
    Write-Warning "이 회차는 Spot이 아니다 (lifecycle=$($record.lifecycle)). 비용은 Spot 회차와 갈라 적는다."
}

Write-Host ""
Write-Host "복원 결과:"
Write-Host "  상태          $($record.restoreStatus)"
Write-Host "  파일          $($record.restoreFiles)개 / $([math]::Round($record.restoreBytes / 1MB, 1)) MB"
Write-Host "  복원 소요     $($record.restoreSeconds)초"
Write-Host "  NAT 대기      $($record.natWaitSeconds)초"

Write-Host ""
Write-Host "컨테이너 배포 (#186):"
Write-Host "  상태          $($record.deployStatus)"
Write-Host "  이미지 태그   $($record.imageTag)"
Write-Host "  배치 리비전   $($record.composeRevision)"
Write-Host "  배포 소요     $($record.deploySeconds)초 (헬스체크 대기 $($record.healthWaitSeconds)초 포함)"
Write-Host "  healthy       $($record.containersHealthy)"

# ---- 구간별 소요 (#188) ----
#
# 밖에서 잰 구간과 인스턴스 안에서 잰 구간을 한 표에 놓는다. 안쪽 값은 부팅 기록에서
# 오므로 #188 이전 기록에는 없다 — 그때는 빈칸으로 나온다.
Write-Host ""
Write-Host "구간별 소요:"
foreach ($key in $timings.Keys) {
    Write-Host ("  {0,-18} {1,4}초" -f $key, $timings[$key])
}
Write-Host ("  {0,-18} {1,4}초" -f "  ㄴ 복원", $record.restoreSeconds)
Write-Host ("  {0,-18} {1,4}초" -f "  ㄴ Docker 설치", $record.dockerSeconds)
Write-Host ("  {0,-18} {1,4}초" -f "  ㄴ 이미지 pull", $record.pullSeconds)
Write-Host ("  {0,-18} {1,4}초" -f "  ㄴ compose up", $record.upSeconds)
Write-Host ("  {0,-18} {1,4}초" -f "  ㄴ 헬스체크 대기", $record.healthWaitSeconds)

if ($record.pullRxBytes) {
    # 앞단 CloudWatch NetworkOut과 대조하는 값이다. 앞단이 못 본 양은 S3 Gateway로 들어왔다.
    Write-Host ("  pull 수신량        {0} MiB" -f [math]::Round($record.pullRxBytes / 1MB, 1))
}

if ($record.restoreStatus -ne "ok") {
    Write-Warning "복원이 정상 종료하지 않았다 (restoreStatus=$($record.restoreStatus)). 버킷에 원본이 있는지 확인한다."
}

if ($record.deployStatus -ne "ok") {
    # 실패 지점이 문자열로 들어 있다 — failed-docker-install · failed-pull · unhealthy 등.
    # 원인 조사의 출발점이고, 더 보려면 SSM 셸로 들어간다(#165, scripts/ops/README.md).
    Write-Warning "컨테이너 배포가 정상 종료하지 않았다 (deployStatus=$($record.deployStatus))."
    if ($RequireHealthy) { throw "앱 배포 실패: $($record.deployStatus)" }
}

if ($record.secretsUnset) {
    # ssm.tf가 placeholder로 선언만 해 둔 값이다. 사람이 put-parameter로 넣어야 한다(#185).
    Write-Warning "SSM에 값이 아직 안 들어온 비밀값이 있다: $($record.secretsUnset)"
}

Write-Host ""
Write-Host "기동 완료. 끝나면 반드시 내린다 -> scripts\ops\stop-stack.ps1"
