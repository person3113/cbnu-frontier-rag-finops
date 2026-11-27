<#
이 스크립트는 큐 부하 회차의 arm 하나를 **기동 → 가드 → nGrinder → 원본 수신 → 부하 후 스냅샷**까지 한 줄로 돈다 (#211).

상위(호출자): 사람 또는 에이전트 — `powershell -ExecutionPolicy Bypass -File scripts\ops\run-queue-round.ps1 -Arm b`
하위(협력 모듈): run-ai-capacity.ps1(자산 · 표식 정리) · start-stack.ps1(-ArmKnobs · hold 에이전트) ·
                 scripts/measure/round_snapshot.py(가드 · 스냅샷) · scripts/measure/ngrinder_round.py(회차) · aws-cli(release 표식)
워크플로우 단계: start-loadgen.ps1 + 포트 포워딩 -> [arm마다 이 스크립트] -> stop-loadgen.ps1 -> stop-stack.ps1

BUSINESS: **arm 노브는 부팅 때만 읽힌다**(start-stack.ps1 `-ArmKnobs`). 그래서 arm마다 앱 · AI
          인스턴스를 다시 만들고, 빈 `rag_documents`를 채우는 일은 hold 모드의 측정 에이전트가
          맡는다(`ai-capacity-agent.sh --targets hold`). 에이전트가 올리는 `holding`이 "스텁 가드를
          통과했고 코퍼스가 찼다"는 신호이고, 부하 후 스냅샷을 뜬 뒤 이 스크립트가 `release`를 올린다.

BUSINESS: **arm 표의 정본은 `contracts/load-test.md` 3절이다.** 아래 `$armKnobs`는 그 표를
          환경변수로 옮긴 것이고, 실제로 무엇으로 떴는지는 `round_snapshot.py --phase before`가
          측정 원본에서 확인한다(가드에 걸리면 부하를 걸지 않고 멈춘다).

NOTE: 발생기는 이 스크립트가 띄우지 않는다. 먼저 `start-loadgen.ps1`로 띄우고 Controller 포트
      포워딩을 열어 둔다(`-NgrinderBase`). 발생기를 arm마다 새로 띄우면 앞 arm의 결과가 사라진다.

BUSINESS: **`-Impl kafka`는 arm C의 큐 구현만 Kafka로 바꾼 2차 회차다**(#287). `-WithBroker`로 브로커 인스턴스가
          같이 뜨고 `RECOMMENDATION_DISPATCH_IMPL=kafka`가 노브로 간다. 그 밖의 값(스텁 · Tomcat 200 · 캐시 off)은
          arm C와 같다 — `K-7`의 "차이는 큐 구현 때문"이 이 동일성에 기댄다. 브로커 주소 · 파티션 수는 노브가 아니라
          Terraform이 넣는다(`ssm.tf` · `broker.tf`).

BUSINESS: **`-Smoke`는 경로가 뚫렸는지만 보는 축소 회차다**(#287). VUser 10 · 120초 · ramp-up 없음이고 회차 키가
          `<impl>-c-vu10`이라 본 회차(`vu1000`) 원본과 섞이지 않는다. 가드는 본 회차와 똑같이 돈다.
          **이 수치는 증빙이 아니다** — `K-1`~`K-3`에 올리지 않는다.

NOTE: 같은 날 같은 arm을 다시 돌면 원본 접두사가 `yyMMdd-2`, `-3` ...이 된다(#361, Get-FreeRawStamp).
      부하 후 스냅샷이 7분 뒤라 자정을 넘길 수 있어서, 접두사는 시작할 때 한 번 골라 전 단계에 넘긴다.

BUSINESS: **`-Diag`는 진단·튜닝 회차다**(#458, load-test.md 13절 · ADR-044). arm 문자 대신 노브 값으로
          회차 키(`dx-<impl>-t<N|virt>[-p<K>]-vu<N>-obs<0|1>-imp<0|1>-r<N>`)를 만들고, 과거 판정 회차의
          arm A=200 · B=400 이름과 섞지 않는다. 본회차는 manifest(`diag_manifest.py build`)와 회차 상한 장부를
          통과해야 걸리고, 부하 직전에 장부에 한 줄을 남긴다 — 실패한 회차도 상한에 들어간다.
          `-DryRun`은 키 · 노브 · 상한만 확인하고 아무것도 띄우지 않는다.
#>

[CmdletBinding()]
param(
    # 판정 회차의 arm. `-Diag`면 비우고 `-Impl` · `-Threads`로 정한다.
    [ValidateSet("", "a", "b", "c", "d")]
    [string]$Arm = "",

    [int]$VUsers = 1000,

    # 판정 회차는 3 · 6 · 12, 진단 회차의 워커 탐색(#460)은 12 -> 384다.
    [ValidateSet(3, 6, 12, 20, 24, 40, 48, 80, 96, 192, 384)]
    [int]$Parallelism = 3,

    [string]$ImageTag = "latest",

    # 새 비교군은 모든 점을 같은 청크로 재적재한다. 회차 전용 Chroma만 초기화한다.
    [switch]$FreshCorpus,

    # 재시도 원본과 이전 S3 표본이 섞이지 않도록 실행별 label을 지정할 수 있다.
    [ValidatePattern('^[a-zA-Z0-9-]*$')]
    [string]$RunLabel = "",

    # 다른 날 재개할 때도 앞 점과 같은 파일을 적재하도록 보존된 청크 경로를 넘긴다.
    [string]$ChunkDir = "",

    # arm C의 큐 구현을 바꾼다(#287). 비우면 arm 표의 구현이다. `kafka`는 arm C에서만 허용한다.
    # `-Diag`에서는 필수다 — blocking · inmemory · kafka.
    [ValidateSet("", "blocking", "inmemory", "kafka")]
    [string]$Impl = "",

    # ---- 진단·튜닝 회차 (#458) ----
    [switch]$Diag,

    # #474 전용: 검색까지 생략하고 서킷을 끈다. 제품·판정 회차에는 적용하지 않는다.
    [switch]$AiFixedDelay,
    [ValidateRange(1, 2147483647)][int]$AiFixedDelayMs = 1100,

    # SERVER_TOMCAT_THREADS_MAX 값, 또는 `virt`(가상 스레드 — blocking에서만).
    [ValidatePattern('^(|virt|[1-9][0-9]*)$')]
    [string]$Threads = "",

    # 같은 조건의 반복 번호. 장부에 같은 키가 있으면 거부되므로 반복이면 올린다.
    [ValidateRange(1, 99)]
    [int]$Rep = 1,

    # 시계열 관측 스택(obs)을 켜고 도는 회차인가 · 개선(#461)이 적용된 이미지인가. 키에 실린다.
    [switch]$Obs,
    [switch]$Improved,

    # 회차 상한의 귀속 이슈(416 · 459 · 460 · 406 · 461).
    [int]$Issue = 0,

    # 실행 전 고정 manifest 경로. 본회차는 필수다.
    [string]$Manifest = "",

    # 키 · 노브 · 상한만 확인하고 아무것도 띄우지 않는다.
    [switch]$DryRun,

    # 경로 확인용 축소 회차(#287) — VUser 10 · 120초 · ramp-up 없음. 증빙이 아니다.
    [switch]$Smoke,

    # 진단 스모크 전용: 이 초가 지나면 중단 경로(stop API)를 강제로 탄다(#463 실측). 0이면 끈다.
    [int]$ForceAbortAfterSec = 0,

    # 포트 포워딩된 nGrinder Controller 주소.
    [string]$NgrinderBase = "http://localhost:18080",

    # 부하 종료 뒤 부하 후 스냅샷까지 기다리는 시간. CloudWatch 기본 모니터링이 5분 주기다(계약 7절).
    [int]$AfterWaitSeconds = 420,

    # 스택이 이미 이 arm으로 떠 있으면 기동을 건너뛴다.
    [switch]$SkipStart,

    # 앞단이 `start-stack.ps1 -OnDemand`로 떠 있으면 같이 준다(Spot 용량 부족 탈출구, #293).
    # NOTE: 안 주면 이 스크립트의 start-stack이 `use_spot=true` 기본값으로 앞단을 교체하려 든다.
    [switch]$OnDemand
)

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "state-common.ps1")
. (Join-Path $PSScriptRoot "queue-round-config.ps1")
if ($AiFixedDelay -and -not $Diag) { throw '-AiFixedDelay는 -Diag에서만 쓴다.' }
if ($Manifest -and (Test-Path -LiteralPath $Manifest)) {
    $providedProfile=(Get-Content $Manifest -Raw|ConvertFrom-Json).profile
    if ($providedProfile.engine -like 'vegeta*') {throw '0초 고정 유입률 manifest는 run-arrival-round.ps1로 실행한다.'}
}

$python = Join-Path $RepoRoot "apps\ai\.venv\Scripts\python.exe"
$env:PYTHONIOENCODING = "utf-8"

# ---- arm 표 (contracts/load-test.md 3절) ----
$common = @(
    "LLM_PROVIDER=stub", "LLM_STUB_LATENCY_MS=1100",
    "EMBEDDING_BACKEND=stub", "EMBEDDING_MAX_CONCURRENCY=2",
    "RECOMMENDATION_CACHE_LOOKUP_ENABLED=false", "CACHE_WRITE_ENABLED=false",
    "RETRIEVAL_MAX_DISTANCE=2.0"
)
$armTable = @{
    # arm D에는 SERVER_TOMCAT_THREADS_MAX를 넣지 않는다 — 가상 스레드에서는 읽히지 않는다(계약 3절).
    "a" = @{ impl = "blocking"; knobs = @("RECOMMENDATION_DISPATCH_IMPL=blocking", "SERVER_TOMCAT_THREADS_MAX=200", "SPRING_THREADS_VIRTUAL_ENABLED=false") }
    "b" = @{ impl = "blocking"; knobs = @("RECOMMENDATION_DISPATCH_IMPL=blocking", "SERVER_TOMCAT_THREADS_MAX=400", "SPRING_THREADS_VIRTUAL_ENABLED=false") }
    "c" = @{ impl = "inmemory"; knobs = @("RECOMMENDATION_DISPATCH_IMPL=inmemory", "SERVER_TOMCAT_THREADS_MAX=200", "SPRING_THREADS_VIRTUAL_ENABLED=false") }
    "d" = @{ impl = "blocking"; knobs = @("RECOMMENDATION_DISPATCH_IMPL=blocking", "SPRING_THREADS_VIRTUAL_ENABLED=true") }
}
if ($Smoke) { $VUsers = 10 }
if ($Diag) {
    # ---- 진단 회차 키와 노브 (load-test.md 13절) ----
    if ($Arm) { throw "-Diag에는 -Arm을 주지 않는다 — arm 문자는 과거 판정 회차의 이름이다(ADR-044)." }
    if (-not $Impl -or -not $Threads) { throw "-Diag에는 -Impl과 -Threads가 필요하다." }
    if ($Threads -eq "virt" -and $Impl -ne "blocking") { throw "가상 스레드(-Threads virt)는 blocking에서만 쓴다(계약 3절)." }
    $knobs = @("RECOMMENDATION_DISPATCH_IMPL=$Impl")
    if ($Threads -eq "virt") { $knobs += "SPRING_THREADS_VIRTUAL_ENABLED=true" }
    else { $knobs += @("SERVER_TOMCAT_THREADS_MAX=$Threads", "SPRING_THREADS_VIRTUAL_ENABLED=false") }
    $spec = @{ impl = $Impl; knobs = $knobs }
    $roundKey = "dx-$Impl-t$Threads"
    if ($Impl -ne "blocking") { $roundKey += "-p$Parallelism" }
    elseif ($Parallelism -ne 3) { throw "blocking에는 큐가 없다 — -Parallelism을 주지 않는다." }
    $roundKey += "-vu$VUsers-obs$([int][bool]$Obs)-imp$([int][bool]$Improved)-r$Rep"
    $label = "i$Issue-$roundKey"
}
else {
    if (-not $Arm) { throw "-Arm이 필요하다 (진단 회차면 -Diag)." }
    if ($Impl -in @("blocking", "inmemory")) { throw "판정 회차의 -Impl은 kafka만 쓴다 — 구현은 arm 표가 정한다." }
    if ($Parallelism -notin @(3, 6, 12)) { throw "판정 회차의 병렬도는 3 · 6 · 12다 — 그 밖은 -Diag 워커 탐색이다." }
    $spec = $armTable[$Arm]
    if ($Impl -eq "kafka") {
        if ($Arm -ne "c") { throw "-Impl kafka는 arm c에서만 쓴다 — Kafka 회차는 arm C와 같은 값에서 큐 구현만 바꾼 것이다(계약 3절)." }
        $spec = @{ impl = "kafka"; knobs = @("RECOMMENDATION_DISPATCH_IMPL=kafka", "SERVER_TOMCAT_THREADS_MAX=200", "SPRING_THREADS_VIRTUAL_ENABLED=false") }
    }
    if ($Parallelism -ne 3 -and $Arm -ne "c") { throw "병렬도 스윕은 arm C에서만 허용한다." }
    $roundKey = "$($spec.impl)-$Arm-vu$VUsers"
    if ($Parallelism -ne 3) { $roundKey += "-p$Parallelism" }
    $label = "q211-$roundKey"
}
if ($RunLabel) { $label = $RunLabel }
$armKnobs = ($common + $spec.knobs) -join ","
if ($Diag) { $armKnobs = ($common + $spec.knobs + (Get-FixedDelayKnobs -Enabled ([bool]$AiFixedDelay) -LatencyMs $AiFixedDelayMs)) -join ',' }
# parallelism은 arm C에서만 의미가 있다. Terraform 적용값과 회차 기록을 같은 입력으로 만든다.
$recordedParallelism = if ($spec.impl -in @("inmemory", "kafka")) { "$Parallelism" } else { "unset" }

# ---- 진단 회차의 사전 확인: 키 형식 · manifest · 상한 ----
$budgetArgs = @()
if ($Diag) {
    & $python -c "import sys; sys.path.insert(0, r'$(Join-Path $RepoRoot 'scripts\measure')'); import round_snapshot as r; r.parse_round_key('$roundKey')"
    if ($LASTEXITCODE -ne 0) { throw "회차 키 $roundKey 가 계약 13절 형식이 아니다." }
    $budgetArgs = @("--issue", "$Issue", "--round-key", $roundKey)
    if ($Smoke) { $budgetArgs += @("--smoke", "--vusers", "10", "--duration-sec", "120") }
    else {
        if (-not $Manifest -or -not (Test-Path $Manifest)) { throw "진단 본회차는 -Manifest가 필요하다 (diag_manifest.py build)." }
        if (-not $FreshCorpus) { throw "진단 본회차는 -FreshCorpus로 manifest의 청크를 새로 적재한다(ADR-043)." }
        $manifestJson = Get-Content $Manifest -Raw | ConvertFrom-Json
        if ($manifestJson.profile.engine -like 'vegeta*') { throw '고정 유입률 manifest는 run-arrival-round.ps1로 실행한다. 기존3초 경로로 실행하지 않는다.' }
        & $python (Join-Path $RepoRoot 'scripts/measure/diag_manifest.py') preflight-watch --manifest $Manifest
        if ($LASTEXITCODE -ne 0) { throw '호스트 감시 기준이 manifest와 다르다. 기동하지 않는다.' }
        $expectedMode = $manifestJson.stub.aiFixedDelay
        if (($AiFixedDelay -and -not $expectedMode) -or ($expectedMode -and ($expectedMode.enabled -ne ([bool]$AiFixedDelay).ToString().ToLowerInvariant() -or ($AiFixedDelay -and "$($expectedMode.latency_ms)" -ne "$AiFixedDelayMs")))) {
            throw 'AI 고정 지연 요청이 manifest와 다르다. 실행하지 않는다.'
        }
        if ($ImageTag -ne $manifestJson.images.api.tag) { throw "-ImageTag $ImageTag 가 manifest의 $($manifestJson.images.api.tag) 와 다르다." }
        if (-not $manifestJson.images.api.digest -or -not $manifestJson.images.ai.digest) { throw "manifest에 이미지 digest가 없다 — --skip-aws manifest로는 본회차를 돌리지 않는다." }
        if (-not $ChunkDir) { $ChunkDir = $manifestJson.inputs.chunks.dir }
        $budgetArgs += @("--manifest", (Split-Path $Manifest -Leaf))
    }
    & $python (Join-Path $RepoRoot "scripts\measure\diag_manifest.py") budget @budgetArgs
    if ($LASTEXITCODE -ne 0) { throw "회차 상한에 걸렸다 ($LASTEXITCODE). 늘려야 하면 근거를 들고 사용자에게 묻는다." }
}
if ($DryRun) {
    Write-Host "dry-run: 회차 $roundKey (label $label)"
    Write-Host "arm 노브 $armKnobs"
    Write-Host "parallelism $recordedParallelism · ImageTag $ImageTag · ChunkDir $ChunkDir"
    exit 0
}

$stamp = Get-FreeRawStamp -RoundKeys @($roundKey) -Label $label

$bucket = Get-StateBucket
$resultPrefix = "s3://$bucket/measure/ai-capacity/result/$label"
Write-Host "회차 $roundKey (label $label · 원본 접두사 $stamp)"
Write-Host "arm 노브 $armKnobs"

# 발생기 ID는 부하 전에 고정한다. 다른 회차/교체 전 호스트의 표본을 쓰지 않는다.
$loadgenSources = @()
if ($Diag) {
    $idsText = & terraform "-chdir=$(Join-Path $RepoRoot 'infra\terraform')" output -json loadgen_instance_ids
    if ($LASTEXITCODE -ne 0) { throw '발생기 ID 조회 실패. 부하를 걸지 않는다.' }
    $loadgenIds = ($idsText -join "`n") | ConvertFrom-Json
    foreach ($role in @('controller', 'agent')) {
        $instanceId = $loadgenIds.$role
        if (-not $instanceId) { throw "발생기 $role ID가 없다. 부하를 걸지 않는다." }
        $loadgenSources += "loadgen-$role=s3://$bucket/measure/loadgen/$instanceId/host.csv"
    }
}

# ---- 1. 기동 ----
if (-not $SkipStart) {
    $assetArgs = @()
    if ($ChunkDir) { $assetArgs += @("-ChunkDir", $ChunkDir) }
    & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "run-ai-capacity.ps1") -Label $label @assetArgs | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "회차 자산 업로드 실패 ($LASTEXITCODE)" }
    $stackArgs = @()
    if ($spec.impl -eq "kafka") { $stackArgs += "-WithBroker" }
    if ($OnDemand) { $stackArgs += "-OnDemand" }
    $measureArgs = "--label $label --targets hold"
    if ($FreshCorpus) { $measureArgs += " --fresh-corpus" }
    & powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "start-stack.ps1") `
        -MeasureJob ai-capacity -MeasureArgs $measureArgs -ArmKnobs $armKnobs `
        -DispatchParallelism $Parallelism -ImageTag $ImageTag -RequireHealthy @stackArgs
    if ($LASTEXITCODE -ne 0) { throw "start-stack.ps1 실패 ($LASTEXITCODE)" }
}

# ---- 2. hold 에이전트의 holding 표식 ----
Write-Host "holding 표식 대기 (코퍼스 적재 · 스텁 가드)..."
$deadline = (Get-Date).AddSeconds(1800)
while ($true) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    & aws s3 ls "$resultPrefix/holding" 2>$null | Out-Null
    $found = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $previous
    if ($found) { break }
    if ((Get-Date) -gt $deadline) { throw "holding이 30분 안에 오지 않았다 -> $resultPrefix/*-agent.log" }
    Start-Sleep -Seconds 15
}

# ---- 3. 부하 전 스냅샷 · 가드 ----
& $python (Join-Path $RepoRoot "scripts\measure\round_snapshot.py") --round-key $roundKey --phase before --mode deploy --date $stamp
if ($LASTEXITCODE -ne 0) { throw "프리플라이트 가드에 걸렸다 ($LASTEXITCODE). 부하를 걸지 않는다." }
if ($Diag) {
    $modeConfig = Get-Content (Join-Path $RepoRoot "_docs/reports/raw/$stamp-config-$roundKey.json") -Raw | ConvertFrom-Json
    Assert-FixedDelayConfig -Applied $modeConfig.before.applied -Enabled ([bool]$AiFixedDelay) -LatencyMs $AiFixedDelayMs
}
if ($spec.impl -in @("inmemory", "kafka")) {
    $configPath = Join-Path $RepoRoot "_docs/reports/raw/$stamp-config-$roundKey.json"
    $applied = (Get-Content $configPath -Raw | ConvertFrom-Json).before.applied.dispatch
    if ($applied.parallelism -ne "$Parallelism") {
        throw "실제 병렬도 $($applied.parallelism)가 요청 $Parallelism 과 다르다. 부하를 걸지 않는다."
    }
}

$edgeIp = (& terraform "-chdir=$(Join-Path $RepoRoot 'infra\terraform')" output -raw edge_public_ip).Trim()

# ---- 3b. 진단 회차 장부 — 부하 직전에 남긴다. 이 뒤에 실패해도 상한에 들어간다 ----
if ($Diag) {
    & $python (Join-Path $RepoRoot "scripts\measure\diag_manifest.py") budget @budgetArgs --record --stamp $stamp
    if ($LASTEXITCODE -ne 0) { throw "장부 기록 실패 ($LASTEXITCODE). 부하를 걸지 않는다." }
}

# ---- 4. 회차 ----
$runExtra = @()
if ($Smoke) { $runExtra = @("--vusers", "10", "--processes", "1", "--duration-sec", "120", "--no-ramp") }
# 진단 회차는 도중에 중단 조건을 본다(#463). 메모리 · 컨테이너 표본은 hold 에이전트가 S3에 올린 것이다.
if ($Diag) {
    $runExtra += @('--watch-s3', $resultPrefix, '--watch-hosts')
    foreach ($source in $loadgenSources) { $runExtra += @('--loadgen-host-source', $source) }
}
if ($ForceAbortAfterSec -gt 0) {
    if (-not ($Diag -and $Smoke)) { throw "-ForceAbortAfterSec는 진단 스모크에서만 쓴다." }
    $runExtra += @("--force-abort-after-sec", "$ForceAbortAfterSec")
}
$runLogPath = Join-Path $RepoRoot "_docs/reports/raw/$stamp-run-$roundKey.txt"
# NOTE: PowerShell 5.1은 stderr를 Stop 오류로 승격한다. 원래 traceback 전체를 먼저 보존한다.
$previousPreference = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    & $python (Join-Path $RepoRoot "scripts\measure\ngrinder_round.py") --base $NgrinderBase `
        run --round-key $roundKey --target-host $edgeIp --parallelism $recordedParallelism --stamp $stamp @runExtra *> $runLogPath
    $runExit = $LASTEXITCODE
}
finally { $ErrorActionPreference = $previousPreference }
$runLog = Get-Content $runLogPath
$runLog | Set-Content $runLogPath -Encoding UTF8
# 4 = 중단 조건으로 멈춘 회차(#463). 원본 · 부하 후 스냅샷은 그대로 받는다 — 장부에는 이미 1회로 들어가 있다.
$aborted = ($runExit -eq 4)
if ($runExit -ne 0 -and -not $aborted) { throw "nGrinder 실행 실패 ($runExit). 회차 로그를 확인한다." }
if ($aborted) { Write-Warning "$roundKey 는 중단 조건으로 멈췄다 — 이유는 요약 JSON의 abort · 회차 로그에 있다." }
$runLog | Where-Object { $_ -match "test id|최종|요약|중단|stop" } | ForEach-Object { Write-Host $_ }
$testId = ($runLog | Select-String -Pattern "test id=(\d+)" | Select-Object -First 1).Matches.Groups[1].Value
if (-not $testId) { throw "nGrinder 테스트를 만들지 못했다." }

# ---- 5. 원본 수신 (발생기를 내리기 전에) ----
& $python (Join-Path $RepoRoot "scripts\measure\ngrinder_round.py") --base $NgrinderBase `
    fetch --test-id $testId --round-key $roundKey --stamp $stamp
if ($LASTEXITCODE -ne 0) { throw "원본 수신 실패 ($LASTEXITCODE)" }
foreach ($source in $loadgenSources) {
    $role, $uri = $source -split '=', 2
    & aws s3 cp $uri (Join-Path $RepoRoot "_docs/reports/raw/$stamp-$role-host-$roundKey.csv") --only-show-errors
    if ($LASTEXITCODE -ne 0) { throw "발생기 호스트 원본 수신 실패: $role" }
}

# ---- 6. 부하 후 스냅샷 ----
Write-Host "부하 후 스냅샷까지 $AfterWaitSeconds 초 대기 (CloudWatch 5분 주기)"
Start-Sleep -Seconds $AfterWaitSeconds
& $python (Join-Path $RepoRoot "scripts\measure\round_snapshot.py") --round-key $roundKey --phase after --mode deploy --date $stamp
if ($LASTEXITCODE -ne 0) { throw "부하 후 스냅샷 실패 ($LASTEXITCODE)" }

# ---- 7. hold 해제 · 에이전트 표본 수신 ----
(Get-Date).ToUniversalTime().ToString("o") | & aws s3 cp - "$resultPrefix/release" --only-show-errors
Start-Sleep -Seconds 60
& powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "run-ai-capacity.ps1") -Fetch -Label $label -Stamp $stamp | Out-Null

# ---- 8. 진단 회차 — manifest 대조. 어긋나도 원본은 지우지 않고 비교군에서 뺀다 ----
if ($Diag -and -not $Smoke) {
    $checkArgs = @("check", "--manifest", $Manifest,
        "--config", (Join-Path $RepoRoot "_docs/reports/raw/$stamp-config-$roundKey.json"),
        "--host-dir", (Join-Path $RepoRoot "_docs/reports/raw/$stamp-ai-capacity-$label"))
    if (-not (Get-Content $Manifest -Raw | ConvertFrom-Json).runtime.jvmVersion) { $checkArgs += "--pin-jvm" }
    & $python (Join-Path $RepoRoot "scripts\measure\diag_manifest.py") @checkArgs
    if ($LASTEXITCODE -ne 0) { Write-Warning "$roundKey 가 manifest와 어긋난다 — 비교군에서 빼고 이유를 리포트에 적는다." }
}
if ($aborted) { Write-Host "끝(중단): $roundKey (nGrinder test $testId)"; exit 4 }
else { Write-Host "끝: $roundKey (nGrinder test $testId)" }
