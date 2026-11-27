<#
이 스크립트는 scripts/ops 계층에서 "매일 도는 데이터 파이프라인" 한 회차를 실행하는 래퍼다.
다섯 단계를 순서대로 돌린다 — 관광지 상세 수집(#54) -> 행사 스냅샷 재수집(#56) ->
정제(#55) -> 청킹(#135) -> 적재(#136).

상위(호출자): Windows 작업 스케줄러(register-daily-data-schedule.ps1이 등록) — 또는 등록 없이
              사람이 동작만 확인하고 싶을 때 직접 실행
하위(협력 모듈): apps/ai/.venv의 python, batch.collect_tour_detail ·
                batch.collect_culture · batch.refine · batch.chunk · batch.ingest,
                Docker Desktop · 로컬 compose의 chroma · redis-0~2 (적재 직전에 띄우고 끝나면 내린다)
워크플로우 단계: 스케줄 트리거 -> [다섯 배치를 순서대로 1회씩 실행] -> 표준출력을 날짜별 로그 파일에 남김

BUSINESS: 정제와 행사 재수집을 여기에 붙인 이유는 #99가 상세 수집을 붙인 이유와 같다 —
          사람의 기억에 걸어 두면 안 도는 날이 생긴다. 행사 스냅샷을 열흘 방치했더니
          27.9%가 만료로 빠졌는데, 그건 데이터가 그만큼인 게 아니라 스냅샷이 낡은
          것이었다 (#55 실측, ADR-017 "남은 위험").

BUSINESS: 청킹과 적재가 뒤에 붙은 이유도 같다. **정제본만 매일 새로 써 봐야 검색 대상은
          안 바뀐다** — 어제 새로 받은 상세도, 오늘 올라온 행사도 `rag_documents`에
          들어가야 추천에 나온다. 여기까지가 한 덩어리다 (#135 -> #136 인계).

NOTE: 여행코스 구성 장소 수집(#280)은 2026-09-21~23에 맨 앞 임시 단계로 돌았고, 1,069건을
      다 받아 #284에서 뺐다. 코스 구성은 매일 바뀌는 데이터가 아니라 상설 단계로 둘 이유가 없다.
      다시 받아야 하면 `python -m batch.collect_tour_course`를 사람이 직접 돌린다
      (tour-collection.md 6절).

NOTE: 수집이 실패해도 정제는 돈다. 한도 소진은 계약상 정상 종료이고(culture-collection.md 4절),
      그날 못 받았다고 어제까지 받은 것을 정제하지 않을 이유가 없다.

NOTE: **적재만 외부 컨테이너를 요구한다.** Chroma가 안 떠 있으면 배치가 연결 실패로 죽는데,
      그 트레이스백은 "오늘 데이터가 안 들어갔다"를 알려 주기엔 읽기 어렵다. 그래서 먼저
      heartbeat를 찔러 보고, 안 닿으면 **건너뛰되 실패로 센다** — 조용히 넘기면 며칠째
      낡은 인덱스로 추천이 나가고 아무도 모른다.

BUSINESS: 그 컨테이너를 **사람이 띄워 두기를 기대하지 않는다** (#403). 09-28 재부팅 뒤 Docker
          Desktop이 안 떠서 적재가 6일 연속 건너뛰어졌다. 로그온마다 Docker를 띄우는 건
          하루 몇 분 쓰자고 상시로 메모리를 잡는 일이라, 이 스크립트가 적재 직전에 필요한
          것만 띄우고 끝나면 **자기가 띄운 것만** 내린다. 이미 떠 있던 건 사람이 쓰던
          중일 수 있으니 건드리지 않는다.

NOTE: 활성화 스크립트(Activate.ps1) 대신 venv의 python.exe를 직접 호출한다. 작업 스케줄러 실행은
      비대화형이라 실행 정책 때문에 활성화 스크립트가 막힐 수 있고, 필요한 건 그 인터프리터
      경로 하나뿐이다.
#>

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$AiRoot = Join-Path $RepoRoot "apps\ai"
$PythonExe = Join-Path $AiRoot ".venv\Scripts\python.exe"
$LogDir = Join-Path $RepoRoot "logs\daily-pipeline"
$LogFile = Join-Path $LogDir "$(Get-Date -Format 'yyyy-MM-dd').log"

# 정제 배치가 마지막에 찍는 요약 한 줄. 이 회차의 K-4 판정을 여기서 읽는다.
$RefineSummaryPattern = 'total=(?<total>\d+) k4_threshold=(?<threshold>\d+) k4_satisfied=(?<satisfied>\w+) out=(?<out>.+)'

# 적재 배치가 찍는 요약 한 줄. 컬렉션에 실제로 몇 건이 들어갔고 몇 건을 지웠는지를 여기서 읽는다.
# NOTE: 배치 출력(`batch/ingest.py` main)과 필드 순서가 같아야 한다. #136부터 `pruned=`가 가운데
#       있었는데 여기엔 없어서, 적재가 성공해도 "요약을 내지 못했다"가 찍혔다(#366에서 발견).
$IngestSummaryPattern = 'documents=(?<documents>\d+) collection_count=(?<count>\d+) pruned=(?<pruned>\d+) k4_threshold=\d+ k4_satisfied=(?<satisfied>\w+)'

# 호스트에서 Chroma에 붙는 포트. **컨테이너 안은 8000이지만 로컬 override가 8001로 내보낸다** —
# 8000은 FastAPI가 쓰고 있다 (CONVENTIONS.md 6절). 이 스크립트는 호스트에서 도므로 8001이다.
$ChromaHostPort = 8001

# 호스트에서 캐시 Redis 세 노드에 붙는 목록. 로컬 override가 6379~6381로 연다
# (docker-compose.local.yml). **이름이 컨테이너 안의 목록과 같아야** 같은 노드를 가리킨다(#143).
$CacheRedisHostNodes = "redis-0=localhost:6379,redis-1=localhost:6380,redis-2=localhost:6381"

# 적재 배치가 찍는 캐시 무효화 요약 한 줄(#144). **히트율이 떨어진 시각과 맞춰 볼 원본이다.**
$InvalidationSummaryPattern = 'cache_invalidation=\S+.*'

# 적재가 붙는 로컬 compose. README.md의 로컬 실행 명령과 같은 파일 조합이어야 같은 컨테이너·볼륨을 쓴다.
$ComposeDir = Join-Path $RepoRoot "infra\compose"
$ComposeArgs = @("compose", "--env-file", (Join-Path $RepoRoot ".env"),
    "-f", (Join-Path $ComposeDir "docker-compose.yml"),
    "-f", (Join-Path $ComposeDir "docker-compose.local.yml"))

# 적재에 필요한 서비스만이다. ai · api · postgres는 적재가 안 쓰므로 띄우지 않는다 — 무겁고,
# 이 회차에 필요 없는 걸 띄우면 끄는 시점에 사람이 쓰던 것과 구분하기만 어려워진다.
# redis가 들어가는 건 적재 끝의 캐시 무효화(#144)가 세 노드를 다 비워야 성공으로 치기 때문이다.
$IngestServices = @("chroma", "redis-0", "redis-1", "redis-2")

# Docker 엔진이 응답할 때까지 기다리는 상한. 냉기동(WSL VM부터)이 1분 안팎이라 여유를 둔다.
$DockerStartTimeoutSec = 300

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

function Write-PipelineLog {
    <#
    .SYNOPSIS
    로그 한 줄을 시각과 함께 날짜별 로그 파일에 덧붙인다.
    #>
    param([Parameter(Mandatory)][string]$Message)

    Add-Content -Path $LogFile -Value "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $Message" -Encoding utf8
}

function Invoke-PipelineStep {
    <#
    .SYNOPSIS
    배치 한 단계를 1회 실행하고 표준출력·표준오류를 로그에 남긴다.

    .OUTPUTS
    [pscustomobject] `ExitCode`(종료 코드)와 `Output`(찍힌 줄 전부).
                     호출자가 이 값으로 다음 단계 진행 여부를 정하지는 않는다 — 단계들은
                     서로를 막지 않고, 결과는 회차 전체의 성패 판정과 K-4 보고에만 쓴다.
                     앞 단계가 실패하면 뒤 단계는 어제 산출물을 그대로 쓴다. 그게
                     낡은 채로 도는 것보다 낫고, 낡았다는 사실은 위 실패 줄이 남긴다.
    #>
    param(
        [Parameter(Mandatory)][string]$Label,
        [Parameter(Mandatory)][string[]]$BatchArgs
    )

    Write-PipelineLog "[$Label] 시작"

    # NOTE: 이 함수 안에서만 ErrorActionPreference를 Continue로 내린다(함수 스코프 대입이라
    #       바깥은 Stop 그대로다). Windows PowerShell 5.1은 `2>&1`로 받은 네이티브 stderr를
    #       Stop 아래에서 종료 오류로 올리는데, 그러면 배치가 트레이스백을 한 줄만 찍어도
    #       파이프라인이 그 자리에서 죽는다 — 수집이 정제를 막지 않는다는 조건이 깨진다.
    $ErrorActionPreference = "Continue"

    # NOTE: Tee-Object -Encoding은 Windows PowerShell 5.1에 없다(작업 스케줄러가 이 버전을 부른다).
    #       그대로 두면 기본 인코딩(UTF-16LE)으로 써서 위아래 UTF-8 줄과 한 파일 안에서 깨진다.
    #       그래서 출력을 모았다가 Add-Content -Encoding utf8로 직접 쓴다.
    $output = & $PythonExe @BatchArgs 2>&1
    $exitCode = $LASTEXITCODE
    $output | Add-Content -Path $LogFile -Encoding utf8

    Write-PipelineLog "[$Label] 종료 코드=$exitCode"
    return [pscustomobject]@{ ExitCode = $exitCode; Output = ($output | Out-String) }
}

function Test-ChromaReachable {
    <#
    .SYNOPSIS
    로컬 Chroma가 떠 있는지 heartbeat로 확인한다.

    .OUTPUTS
    [bool] 닿으면 $true. 닿지 않으면 $false이고, 호출자가 적재를 건너뛴다.
    #>
    try {
        Invoke-RestMethod -Uri "http://localhost:$ChromaHostPort/api/v2/heartbeat" `
            -TimeoutSec 5 -ErrorAction Stop | Out-Null
        return $true
    }
    catch {
        return $false
    }
}

function Test-DockerEngine {
    <#
    .SYNOPSIS
    Docker 엔진이 명령을 받는지 확인한다. Docker Desktop 창이 떠 있어도 엔진은 아직일 수 있다.

    .OUTPUTS
    [bool] `docker info`가 성공하면 $true.
    #>
    $ErrorActionPreference = "Continue"
    & docker info --format "{{.ServerVersion}}" *> $null
    return ($LASTEXITCODE -eq 0)
}

function Start-IngestDependencies {
    <#
    .SYNOPSIS
    적재에 필요한 Docker 엔진과 compose 서비스를 띄우고, Chroma heartbeat가 닿을 때까지 기다린다.

    .OUTPUTS
    [pscustomobject] `Ready`(적재해도 되는가), `StartedDesktop`(이 회차가 Docker Desktop을 켰는가),
                     `StartedServices`(이 회차가 띄운 서비스 이름들).
                     **실패해도 뒤의 두 값은 채워서 돌려준다** — 반쯤 띄운 것도 Stop-IngestDependencies가
                     거둬야 하기 때문이다.
    #>
    # NOTE: Invoke-PipelineStep과 같은 이유로 함수 안에서만 Continue다. docker는 진행 상황을
    #       stderr로 찍어서, Stop 아래에선 정상 기동도 종료 오류가 된다.
    $ErrorActionPreference = "Continue"
    $state = [pscustomobject]@{ Ready = $false; StartedDesktop = $false; StartedServices = @() }

    if (-not (Test-DockerEngine)) {
        Write-PipelineLog "[도커] 엔진이 꺼져 있다 — Docker Desktop을 띄운다"
        # 결과와 무관하게 먼저 표시한다. 시작 명령이 시간 초과로 끝나도 Desktop은 뜨고 있을 수 있다.
        $state.StartedDesktop = $true
        & docker desktop start --timeout $DockerStartTimeoutSec 2>&1 |
            ForEach-Object { "$_" } | Add-Content -Path $LogFile -Encoding utf8

        $deadline = (Get-Date).AddSeconds($DockerStartTimeoutSec)
        while (-not (Test-DockerEngine)) {
            if ((Get-Date) -gt $deadline) {
                Write-PipelineLog "!! Docker 엔진이 ${DockerStartTimeoutSec}초 안에 응답하지 않았다"
                return $state
            }
            Start-Sleep -Seconds 5
        }
        Write-PipelineLog "[도커] 엔진 응답 확인"
    }

    $running = & docker @ComposeArgs ps --services --status running 2>&1 | ForEach-Object { "$_".Trim() }
    $toStart = @($IngestServices | Where-Object { $running -notcontains $_ })

    if ($toStart.Count -gt 0) {
        Write-PipelineLog ("[도커] 서비스 기동: " + ($toStart -join ", "))
        $state.StartedServices = $toStart
        # --wait: healthcheck까지 통과해야 돌아온다. 그 전에 적재가 붙으면 첫 요청이 연결 거부로 죽는다.
        & docker @ComposeArgs up -d --wait --wait-timeout 180 @toStart 2>&1 |
            ForEach-Object { "$_" } | Add-Content -Path $LogFile -Encoding utf8
        if ($LASTEXITCODE -ne 0) {
            Write-PipelineLog "!! compose up 종료 코드=$LASTEXITCODE"
        }
    }

    # NOTE: 컨테이너가 healthy여도 호스트 포트 포워딩은 몇 초 늦게 붙는다. 바로 한 번만 찔러 보면
    #       방금 띄운 회차가 거의 매번 "닿지 못했다"로 끝난다.
    $deadline = (Get-Date).AddSeconds(60)
    while (-not (Test-ChromaReachable)) {
        if ((Get-Date) -gt $deadline) { return $state }
        Start-Sleep -Seconds 3
    }
    $state.Ready = $true
    return $state
}

function Stop-IngestDependencies {
    <#
    .SYNOPSIS
    Start-IngestDependencies가 띄운 것만 거꾸로 내린다. 원래 떠 있던 것은 건드리지 않는다.

    .PARAMETER State
    Start-IngestDependencies가 돌려준 값.
    #>
    param([Parameter(Mandatory)]$State)

    $ErrorActionPreference = "Continue"

    # NOTE: Desktop을 끌 거라도 서비스를 먼저 stop한다. `restart: unless-stopped`라 엔진만 끄면
    #       "실행 중"으로 기억돼서, 사람이 다음에 Docker를 켤 때 chroma·redis가 같이 따라 뜬다.
    if ($State.StartedServices.Count -gt 0) {
        & docker @ComposeArgs stop @($State.StartedServices) 2>&1 |
            ForEach-Object { "$_" } | Add-Content -Path $LogFile -Encoding utf8
        Write-PipelineLog ("[도커] 서비스 정지: " + ($State.StartedServices -join ", ") +
            " (종료 코드=$LASTEXITCODE)")
    }

    if ($State.StartedDesktop) {
        # BUSINESS: Desktop을 이 회차가 켰다면 그 안에 사람이 쓰던 컨테이너는 없다. 그런데 켜는
        #           순간 `unless-stopped`인 서비스가 마지막 상태대로 **전부** 되살아난다(#403 검증에서
        #           ai · api · postgres까지 7개). 엔진만 끄면 그 상태가 그대로 기억돼 매일 무거운
        #           스택이 같이 뜨므로, 이 프로젝트 compose를 통째로 stop한 뒤 끈다.
        & docker @ComposeArgs stop 2>&1 |
            ForEach-Object { "$_" } | Add-Content -Path $LogFile -Encoding utf8
        Write-PipelineLog "[도커] compose 전체 정지 — 이 회차가 켠 Docker라 남길 것이 없다 (종료 코드=$LASTEXITCODE)"
        & docker desktop stop --timeout 120 2>&1 |
            ForEach-Object { "$_" } | Add-Content -Path $LogFile -Encoding utf8
        Write-PipelineLog "[도커] Docker Desktop 정지 (종료 코드=$LASTEXITCODE)"
    }
}

if (-not (Test-Path $PythonExe)) {
    Write-PipelineLog ("venv를 찾지 못했다: $PythonExe " +
        "(apps/ai에서 ``python -m venv .venv`` 먼저 실행)")
    exit 1
}

# ---- 배치 python의 표준출력 인코딩을 맞춘다 (#366) ----
# BUSINESS: 표준출력을 파이프로 받으면 python은 로캘 인코딩(cp949)으로 쓰고, cp949에 없는 글자
#           (`—` 등)를 찍는 순간 UnicodeEncodeError로 죽는다. 적재의 "처음부터 넣는다" 폴백이
#           바로 그 글자를 찍어서, 09-18부터 적재가 매일 실패했다 — 폴백이 막으려던 결과 그대로다.
# NOTE: **두 줄이 한 쌍이다.** PYTHONIOENCODING만 utf-8로 바꾸면 안 죽는 대신, PowerShell이 받은
#       바이트를 콘솔 인코딩(cp949)으로 읽어 로그의 한글이 전부 깨진다(#366에서 실측).
#       콘솔 인코딩을 못 바꾸는 환경이면 python 쪽을 콘솔에 맞추고 못 쓰는 글자만 `—`로 남긴다.
try {
    [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding $false
    $env:PYTHONIOENCODING = "utf-8"
}
catch {
    $env:PYTHONIOENCODING = "cp$([Console]::OutputEncoding.CodePage):backslashreplace"
    Write-PipelineLog ("콘솔 인코딩을 UTF-8로 못 바꿨다 — PYTHONIOENCODING=$env:PYTHONIOENCODING 로 " +
        "돈다. 로그에서 cp949에 없는 글자는 \uXXXX로 보인다")
}

# 예외로 try 블록을 벗어나도 회차가 성공으로 보이면 안 된다. 성공 판정에서만 0으로 내린다.
$pipelineExit = 1

# 적재 직전에 채워진다. finally가 이 값으로 "이 회차가 띄운 것"만 내린다.
$deps = $null

Push-Location $AiRoot
try {
    Write-PipelineLog "===== 일일 데이터 파이프라인 시작 ====="

    # ---- 1. 관광지 상세 수집 — 일 1,000콜 한도로 21,103건을 약 21일에 걸쳐 이어받는다 (#54) ----
    $tour = Invoke-PipelineStep -Label "관광지 상세 수집" `
        -BatchArgs @("-m", "batch.collect_tour_detail", "--max-calls", "1000")

    # ---- 2. 행사 스냅샷 재수집 — 전량 2콜이라 매일 통째로 다시 받는다 (#56) ----
    # BUSINESS: 주기를 "매일"로 정한 근거는 비용이 아니라 fetchedAt의 허용 낡음이다. 정제가
    #           만료를 실행일 기준으로 판정하므로(refined-corpus.md 4절), 스냅샷이 하루보다
    #           오래되면 그 사이에 끝난 행사가 추천에 남고 새로 올라온 행사는 빠진다.
    $culture = Invoke-PipelineStep -Label "행사 스냅샷 재수집" `
        -BatchArgs @("-m", "batch.collect_culture", "--max-calls", "5")

    # ---- 3. 정제 — 위 두 수집본을 읽어 적재 후보 JSONL을 다시 쓴다 (#55) ----
    $refine = Invoke-PipelineStep -Label "정제" -BatchArgs @("-m", "batch.refine")

    # ---- K-4 판정을 로그 표면으로 끌어올린다 ----
    # BUSINESS: 자동화가 붙으면서 사람이 정제 결과를 눈으로 보던 자리가 없어졌다. 미달이
    #           로그에 안 보이면 자동화가 낡은 정제본을 매일 덮어 두기만 한다 (#267 위험 항목).
    # NOTE: 판정을 stats.json이 아니라 방금 돈 정제의 출력에서 읽는다. 정제가 트레이스백으로
    #       죽으면 stats.json은 이전 회차 그대로 남아 있어서, 그걸 읽으면 실패한 회차 로그에
    #       `satisfied=True`가 찍힌다 — 조용한 실패보다 나쁜, 틀린 안심이다.
    $summary = [regex]::Match($refine.Output, $RefineSummaryPattern)
    if ($summary.Success) {
        # 스냅샷 이름과 기준일은 출력에 없고 stats.json에만 있다. 정제가 방금 쓴 그 파일을 읽는다.
        $statsFile = Join-Path $summary.Groups["out"].Value.Trim() "stats.json"
        $snapshot = "?"
        $baseDate = "?"
        if (Test-Path $statsFile) {
            $stats = Get-Content -Path $statsFile -Raw -Encoding utf8 | ConvertFrom-Json
            $snapshot = $stats.cultureSnapshot
            $baseDate = $stats.expiryBaseDate
        }

        Write-PipelineLog ("[정제] K-4 total={0} threshold={1} satisfied={2} snapshot={3} 기준일={4}" -f
            $summary.Groups["total"].Value, $summary.Groups["threshold"].Value,
            $summary.Groups["satisfied"].Value, $snapshot, $baseDate)

        if ($summary.Groups["satisfied"].Value -ne "True") {
            $shortfall = "!! K-4 미달 — 정제본 {0}건이 기준 {1}건을 못 채웠다." -f
                $summary.Groups["total"].Value, $summary.Groups["threshold"].Value
            Write-PipelineLog ("$shortfall 기준을 낮추지 말고 수집(#54)으로 " +
                "되돌아간다 (contracts/refined-corpus.md 6절)")
        }
    } else {
        Write-PipelineLog ("!! 정제가 요약을 내지 못했다 — 정제본이 이전 회차 그대로다. " +
            "위의 [정제] 출력에서 원인을 본다")
    }

    # ---- 4. 청킹 — 정제본을 임베딩 입력 한 줄씩으로 자른다 (#135) ----
    # 재실행하면 통째로 다시 쓴다. 정제본이 매일 바뀌므로 청크도 매일 다시 만든다.
    $chunk = Invoke-PipelineStep -Label "청킹" -BatchArgs @("-m", "batch.chunk")

    # ---- 5. 적재 — 청크를 임베딩해 Chroma rag_documents에 upsert한다 (#136) ----
    # NOTE: 같은 청크 ID는 upsert라, 어제 넣은 것을 다시 넣어도 중복이 생기지 않는다.
    #       매일 전량을 다시 넣는 게 낭비로 보이지만 증분 판정을 붙이는 것보다 단순하고,
    #       실측 소요가 수십 분이라 자정 배치에서 감당된다 (#136 회차 기록).
    # NOTE: 적재가 무언가를 바꿨으면 끝에서 캐시 Redis 세 노드와 semantic_cache를 비운다(#144).
    #       못 비우면 적재가 종료 코드 1을 내고, 아래 "적재(1)"로 실패에 잡힌다 — 낡은 답이
    #       TTL(24시간)까지 나가는 상태라 성공으로 보이면 안 된다.
    $ingestExit = 1
    $deps = Start-IngestDependencies
    if ($deps.Ready) {
        $env:CHROMA_PORT = $ChromaHostPort
        $env:CACHE_REDIS_NODES = $CacheRedisHostNodes
        $ingest = Invoke-PipelineStep -Label "적재" -BatchArgs @("-m", "batch.ingest")
        $ingestExit = $ingest.ExitCode

        $invalidation = [regex]::Match($ingest.Output, $InvalidationSummaryPattern)
        if ($invalidation.Success) {
            Write-PipelineLog ("[캐시 무효화] " + $invalidation.Value)
        }

        $ingestSummary = [regex]::Match($ingest.Output, $IngestSummaryPattern)
        if ($ingestSummary.Success) {
            Write-PipelineLog ("[적재] documents={0} collection_count={1} pruned={2} k4_satisfied={3}" -f
                $ingestSummary.Groups["documents"].Value, $ingestSummary.Groups["count"].Value,
                $ingestSummary.Groups["pruned"].Value, $ingestSummary.Groups["satisfied"].Value)
        } else {
            Write-PipelineLog ("!! 적재가 요약을 내지 못했다 — 인덱스가 이전 회차 그대로다. " +
                "중단이면 다음 회차가 이어받는다. 위의 [적재] 출력에서 원인을 본다")
        }
    } else {
        Write-PipelineLog ("!! 적재 건너뜀 — Docker·chroma를 띄웠는데도 localhost:$ChromaHostPort 의 " +
            "Chroma에 닿지 못했다. 위의 [도커] 줄에서 원인을 보고, 고친 뒤 " +
            "``Start-ScheduledTask CBNU-DailyDataPipeline``으로 다시 돌린다. 인덱스가 오늘치로 안 바뀌었다")
    }

    $failed = @()
    if ($tour.ExitCode -ne 0) { $failed += "관광지 상세 수집($($tour.ExitCode))" }
    if ($culture.ExitCode -ne 0) { $failed += "행사 스냅샷 재수집($($culture.ExitCode))" }
    if ($refine.ExitCode -ne 0) { $failed += "정제($($refine.ExitCode))" }
    if ($chunk.ExitCode -ne 0) { $failed += "청킹($($chunk.ExitCode))" }
    if ($ingestExit -ne 0) { $failed += "적재($ingestExit)" }

    if ($failed.Count -gt 0) {
        Write-PipelineLog ("===== 일일 데이터 파이프라인 종료 — 실패 단계: " + ($failed -join ", ") + " =====")
        $pipelineExit = 1
    } else {
        Write-PipelineLog "===== 일일 데이터 파이프라인 종료 — 모든 단계 정상 ====="
        $pipelineExit = 0
    }
}
finally {
    # 예외로 빠져나와도 내린다 — 안 그러면 실패한 날마다 Docker가 켜진 채로 남는다.
    if ($deps) { Stop-IngestDependencies -State $deps }
    Pop-Location
}

exit $pipelineExit
