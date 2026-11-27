<#
이 스크립트는 캐시 효과 회차(#145)를 **기동 → [캐시 초기화 → 워밍업 → 가드 → nGrinder → 원본 수신 →
부하 후 스냅샷 → 집계] × 회차 수 → release**까지 한 줄로 돈다.

상위(호출자): 사람 또는 에이전트 —
              `powershell -ExecutionPolicy Bypass -File scripts\ops\run-cache-round.ps1 -Embedding local`
하위(협력 모듈): run-ai-capacity.ps1(자산 · 표식 정리) · start-stack.ps1(-ArmKnobs · hold 에이전트) ·
                 scripts/measure/cache_effect.py(워밍업 · 가드 · 집계) · scripts/measure/ngrinder_round.py(회차) ·
                 scripts/measure/ai-capacity-agent.sh(AI 쪽 캐시 초기화) · aws-cli(S3 표식)
워크플로우 단계: start-loadgen.ps1 + 포트 포워딩 -> [임베딩 arm마다 이 스크립트] -> stop-loadgen.ps1 -> stop-stack.ps1

BUSINESS: **회차 조건의 정본은 `contracts/load-test.md` 12절이다.** 여기의 `$rounds` 기본값은
          #145에서 정한 회차 구성이다 — 로컬 모델 VUser 75에서 유사 비율 0 · 25 · 50 · 75, 같은
          로컬 모델 p=50에서 부하 수준 VUser 30 · 150 · 300. 임베딩 스텁 arm은 VUser 1,000 p=50
          한 회차다. 임베딩은 부팅 때만 읽혀 arm마다 스택을 다시 띄운다(`-Embedding`).

BUSINESS: **회차 사이에 캐시를 비운다**(계약 12절 "회차 사이"). 앱 인스턴스에 셸 경로가 없고
          (ADR-028) `ssm:SendCommand`도 없어, S3에 `reset-request`를 놓으면 AI 인스턴스의 hold
          에이전트가 AI 컨테이너 안에서 `invalidate_all()`을 부르고 같은 nonce로 답한다.
          비운 뒤 워밍업을 해야 에이전트 가드가 심은 질의도 같이 사라진다.

BUSINESS: **지속시간은 풀과 `semantic_cache` 상한이 정한다**(계약 12절). 미스 몫이 풀을 한 번씩만
          쓰고, 미스는 전부 `semantic_cache`에 쌓인다. 상한 10,000 · 축출 목표 90%라 미스 저장을
          9,000건 안으로 묶어야 워밍업에서 심은 원문이 밀려나지 않는다 — `think 3초`로 잡은 미스
          유입 상한 `(1 − p) × VU / 3`으로 나눠 8분과 작은 쪽을 쓴다.

NOTE: `-OnDemand`로 띄울 때는 **발생기를 스택 뒤에** 띄운다(`-StartOnly` -> start-loadgen.ps1 ->
      `-SkipStart`). start-stack.ps1은 `use_spot`을 발생기에도 넘겨서, Spot으로 먼저 뜬 발생기가
      온디맨드로 다시 만들어진다. start-loadgen.ps1은 발생기만 `-target`으로 건드린다.

NOTE: 발생기는 이 스크립트가 띄우지 않는다. 먼저 `start-loadgen.ps1`로 띄우고 Controller 포트
      포워딩을 열어 둔다(`-NgrinderBase`). 비용은 run-queue-round.ps1과 같은 인스턴스 구성이다.

NOTE: 같은 날 같은 회차를 다시 돌면 원본 접두사가 `yyMMdd-2`, `-3` ...이 된다(#361, Get-FreeRawStamp).
#>

[CmdletBinding()]
param(
    # 임베딩 arm. local = L1 히트 · 조회 지연을 재는 본 arm, stub = K-1 구간 절감 환산용(-embstub).
    [ValidateSet("local", "stub")]
    [string]$Embedding = "local",

    # 돌 회차. `s<p>-vu<N>` 모양이고 `-embstub`은 -Embedding stub이 붙인다. 비우면 arm의 기본 구성이다.
    [string[]]$Rounds = @(),

    [string]$NgrinderBase = "http://localhost:18080",

    # 한 기동에서 여러 회차를 도는 동안 hold 에이전트가 기다리는 상한(초).
    [int]$HoldSeconds = 14400,

    # 스택이 이미 이 arm으로 떠 있으면 기동을 건너뛴다.
    [switch]$SkipStart,

    # 회차를 다 돈 뒤 hold를 풀지 않는다. 같은 기동에 회차를 더 붙일 때 쓴다.
    [switch]$KeepHolding,

    # Spot 용량이 없을 때 start-stack.ps1 -OnDemand로 띄운다. 캐시 회차는 K-6 절감률 근거가 아니라 무관하다.
    [switch]$OnDemand,

    # 기동만 하고 끝낸다. 발생기를 스택 뒤에 띄울 때 쓴다 — 머리말 NOTE.
    [switch]$StartOnly
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")

$python = Join-Path $RepoRoot "apps\ai\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"

# `powershell -File`로 부르면 `-Rounds a,b`가 문자열 하나로 온다 — 쉼표로 다시 가른다.
$Rounds = @($Rounds | ForEach-Object { $_ -split "," } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
if (-not $Rounds -or $Rounds.Count -eq 0) {
    $Rounds = if ($Embedding -eq "local") {
        @("s0-vu75", "s25-vu75", "s50-vu75", "s75-vu75", "s50-vu30", "s50-vu150", "s50-vu300")
    } else {
        @("s50-vu1000")
    }
}

# ---- arm 노브 ----
# 큐 회차 arm B(blocking · 스레드 400)를 바탕에 둔다 — 캐시 미스가 큐 포화에 걸려 저하로 끝나면
# 히트율이 아니라 큐 한계를 잰다. 캐시는 조회 · 쓰기 둘 다 켠다.
$armKnobs = @(
    "LLM_PROVIDER=stub", "LLM_STUB_LATENCY_MS=1100",
    "EMBEDDING_BACKEND=$Embedding", "EMBEDDING_MAX_CONCURRENCY=2",
    "RECOMMENDATION_CACHE_LOOKUP_ENABLED=true", "CACHE_WRITE_ENABLED=true",
    "RETRIEVAL_MAX_DISTANCE=2.0",
    "RECOMMENDATION_DISPATCH_IMPL=blocking", "SERVER_TOMCAT_THREADS_MAX=400",
    "SPRING_THREADS_VIRTUAL_ENABLED=false"
) -join ","
$label = "c145-$Embedding"

$roundSuffix = if ($Embedding -eq "stub") { "-embstub" } else { "" }

# 원본 날짜 접두사는 기동 전에 한 번 고른다 — 같은 날 재회차가 앞 원본을 덮지 않게(#361).
$stamp = Get-FreeRawStamp -RoundKeys @($Rounds | ForEach-Object { "cache-$_$roundSuffix" }) -Label $label
$rawDir = Join-Path $RepoRoot "_docs\reports\raw"

$bucket = Get-StateBucket
$resultPrefix = "s3://$bucket/measure/ai-capacity/result/$label"
Write-Host "캐시 회차 arm=$Embedding label=$label 회차=$($Rounds -join ' ') 원본 접두사=$stamp"
Write-Host "arm 노브 $armKnobs"

function Test-S3Object([string]$Uri) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & aws s3 ls $Uri 2>$null | Out-Null
    $found = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $previous
    return $found
}

function Read-S3Text([string]$Uri) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $text = & aws s3 cp $Uri - 2>$null
    $ErrorActionPreference = $previous
    return $text
}

function Invoke-CacheReset {
    $nonce = [string][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    $nonce | & aws s3 cp - "$resultPrefix/reset-request" --only-show-errors
    $deadline = (Get-Date).AddSeconds(240)
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 10
        $lines = @(Read-S3Text "$resultPrefix/ai/reset-done")
        if ($lines.Count -ge 2 -and $lines[0].Trim() -eq $nonce) {
            Write-Host "캐시 초기화: $($lines[1])"
            if (-not $lines[1].StartsWith("ok")) { throw "캐시 초기화 실패 — $($lines[1])" }
            return
        }
    }
    throw "캐시 초기화 응답이 240초 안에 오지 않았다 -> $resultPrefix/ai/$label-ai-agent.log"
}

# ---- 1. 기동 ----
if (-not $SkipStart) {
    & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "run-ai-capacity.ps1") -Label $label | Out-Null
    # `powershell -File`은 `-OnDemand:$true` 꼴을 못 받는다 — 스위치는 붙이거나 빼거나다.
    $startArgs = @(
        "-ExecutionPolicy", "Bypass", "-File", (Join-Path $PSScriptRoot "start-stack.ps1"),
        "-MeasureJob", "ai-capacity",
        "-MeasureArgs", "--label $label --targets hold --embedding $Embedding --hold-seconds $HoldSeconds",
        "-ArmKnobs", $armKnobs
    )
    if ($OnDemand) { $startArgs += "-OnDemand" }
    & powershell @startArgs
    if ($LASTEXITCODE -ne 0) { throw "start-stack.ps1 실패 ($LASTEXITCODE)" }
}
if ($StartOnly) {
    Write-Host "기동만 했다. 발생기 · 포트 포워딩 뒤에 -SkipStart로 다시 부른다."
    exit 0
}

# ---- 2. hold 에이전트의 holding 표식 ----
Write-Host "holding 표식 대기 (코퍼스 적재 · 가드)..."
$deadline = (Get-Date).AddSeconds(2400)
while (-not (Test-S3Object "$resultPrefix/holding")) {
    if ((Get-Date) -gt $deadline) { throw "holding이 40분 안에 오지 않았다 -> $resultPrefix/*-agent.log" }
    Start-Sleep -Seconds 15
}

$edgeIp = (& terraform "-chdir=$(Join-Path $RepoRoot 'infra\terraform')" output -raw edge_public_ip).Trim()
$targetUrl = "http://$edgeIp/api/v1/recommendations"
& $python (Join-Path $RepoRoot "scripts\measure\ngrinder_round.py") --base $NgrinderBase upload --scenario cache
if ($LASTEXITCODE -ne 0) { throw "시나리오 업로드 실패" }

$failed = @()

foreach ($round in $Rounds) {
    if ($round -notmatch '^s(0|25|50|75)-vu(\d+)$') { throw "회차 이름 형식이 아니다: $round (예: s50-vu75)" }
    $pct = [int]$Matches[1]
    $vusers = [int]$Matches[2]
    $roundKey = "cache-$round$roundSuffix"

    # 프로세스당 스레드 100 이하 · 나눠떨어지게. 한 JVM이 수백 연결을 들면 GC가 회차를 흔든다(#211).
    $processes = [Math]::Max(1, [Math]::Ceiling($vusers / 100))
    while ($vusers % $processes -ne 0) { $processes++ }

    # 지속시간 — 머리말 BUSINESS. 스텁 arm은 풀을 돌려 쓰므로(recyclePool) 풀 제약이 없다.
    $missRate = (100 - $pct) / 100.0 * $vusers / 3.0
    if ($Embedding -eq "stub") {
        $duration = 300
    } elseif ($missRate -gt 0) {
        $duration = [int][Math]::Min(480, [Math]::Floor(9000 / $missRate))
    } else {
        $duration = 480
    }

    Write-Host ""
    Write-Host "==== $roundKey · VUser $vusers ($processes 프로세스) · $duration 초 ====" -ForegroundColor Cyan
    try {
        Invoke-CacheReset

        & $python (Join-Path $RepoRoot "scripts\measure\cache_effect.py") warmup --target-url $targetUrl
        if ($LASTEXITCODE -ne 0) { throw "워밍업 실패 — 저장되지 않는 원문이 있다" }

        & $python (Join-Path $RepoRoot "scripts\measure\cache_effect.py") capture --round-key $roundKey --phase before --mode deploy --date $stamp
        if ($LASTEXITCODE -ne 0) { throw "프리플라이트 가드에 걸렸다 ($LASTEXITCODE). 부하를 걸지 않는다." }

        $runArgs = @(
            (Join-Path $RepoRoot "scripts\measure\ngrinder_round.py"), "--base", $NgrinderBase,
            "run", "--scenario", "cache", "--round-key", $roundKey, "--target-host", $edgeIp,
            "--vusers", $vusers, "--processes", $processes, "--duration-sec", $duration,
            "--similar-pct", $pct, "--stamp", $stamp
        )
        if ($Embedding -eq "stub") { $runArgs += "--recycle-pool" }
        $runLog = & $python @runArgs 2>&1
        $runLog | ForEach-Object { Write-Host $_ }
        $testId = ($runLog | Select-String -Pattern "test id=(\d+)" | Select-Object -First 1).Matches.Groups[1].Value
        if (-not $testId) { throw "nGrinder 테스트를 만들지 못했다." }

        & $python (Join-Path $RepoRoot "scripts\measure\ngrinder_round.py") --base $NgrinderBase `
            fetch --scenario cache --test-id $testId --round-key $roundKey --stamp $stamp

        # 마지막 요청의 캐시 쓰기(비동기 upsert)가 지표에 닿을 틈을 둔다.
        Start-Sleep -Seconds 20
        & $python (Join-Path $RepoRoot "scripts\measure\cache_effect.py") capture --round-key $roundKey --phase after --mode deploy --date $stamp

        & $python (Join-Path $RepoRoot "scripts\measure\cache_effect.py") report --round-key $roundKey `
            --date $stamp --duration-seconds $duration `
            --outcome-csv (Join-Path $rawDir "$stamp-outcome-$roundKey.csv") `
            --latency-csv (Join-Path $rawDir "$stamp-latency-$roundKey.csv")
        if ($LASTEXITCODE -ne 0) { throw "집계 실패" }

        # 시간대 · 유사 질의별 분해(#357). 입력은 부하 후 스냅샷에 붙은 Spring 조회 로그다.
        # 합계 집계는 이것 없이도 성립하므로 실패해도 회차를 실패로 치지 않는다.
        & $python (Join-Path $RepoRoot "scripts\measure\cache_timeline.py") --round-key $roundKey --date $stamp
        if ($LASTEXITCODE -ne 0) { Write-Warning "$roundKey 시간대 분해를 못 했다 — 조회 로그를 확인한다" }
    } catch {
        Write-Warning "$roundKey 실패: $_"
        $failed += $roundKey
    }
}

# ---- 3. hold 해제 · 에이전트 표본 수신 ----
if (-not $KeepHolding) {
    (Get-Date).ToUniversalTime().ToString("o") | & aws s3 cp - "$resultPrefix/release" --only-show-errors
    Start-Sleep -Seconds 60
    & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "run-ai-capacity.ps1") -Fetch -Label $label -Stamp $stamp | Out-Null
}
Write-Host ""
if ($failed) {
    Write-Warning "실패한 회차: $($failed -join ' ')"
    exit 1
}
Write-Host "끝: $($Rounds -join ' ') ($Embedding)"
