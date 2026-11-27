<#
#459 전용 실행 기록: 같은 manifest의 blocking 회차 하나를 준비·측정·수신합니다.
상위: 이번 탐색 실행자. 하위: 기존 start-stack/run-queue-round/diag_obs_export 도구.
단계: 상한 확인 -> 새 앱·AI 및 코퍼스 -> 관측 up 확인 -> 부하 -> 시계열 보존.
BUSINESS: 제품 기본값과 시나리오는 바꾸지 않습니다. AZ 복구와 전체 정지는 묶음 종료 때 수행합니다.
#>
param(
    [ValidateSet(200,300,400,500,600,700,800)][int]$Threads,
    [ValidateRange(1,99)][int]$Rep = 1,
    [string]$PlanPath = '_docs/reports/raw/261106-thread-sweep-plan.json'
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$python = Join-Path $repo 'apps/ai/.venv/Scripts/python.exe'
$env:PYTHONIOENCODING = 'utf-8'
$manifest = '_docs/reports/raw/261101-diag-manifest-m1.json'
$chunkDir = 'data/raw/measurement-459-m1-261106'
$tag = 'a18170ae688199d299c0fc827e5079f0db88f4b9'
$key = "dx-blocking-t$Threads-vu1000-obs1-imp0-r$Rep"
$label = "i459-$key"
$plan = Get-Content $PlanPath -Raw | ConvertFrom-Json
$script:forwardProcesses = @()
if ((Get-Date).ToUniversalTime().AddMinutes(40) -gt [datetime]::Parse($plan.cleanupDeadlineUTC).ToUniversalTime()) {
    throw '시간 가드: 새 회차와 수신·정리를 마칠 시간이 부족합니다.'
}

function Invoke-Checked {
    param([string]$Command, [string[]]$Arguments)
    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Command 실패: 종료 코드 $LASTEXITCODE" }
}

function Ensure-Forward {
    param([string]$Kind, [string]$Phase)
    $port = if ($Kind -eq 'obs') {19091} else {18081}
    $route = if ($Kind -eq 'obs') {'/-/ready'} else {'/login'}
    try {
        $response = Invoke-WebRequest "http://localhost:$port$route" -UseBasicParsing -TimeoutSec 3
        if ($response.StatusCode -eq 200) { return }
    } catch { Write-Host "$Kind 포워딩을 다시 엽니다." }
    $forwardArgs = @('-ExecutionPolicy','Bypass','-File',(Join-Path $repo "scripts/ops/$Kind-ui.ps1"))
    if ($Kind -eq 'obs') { $forwardArgs += @('-LocalPort','19091','-RemotePort','9090') }
    else { $forwardArgs += @('-LocalPort','18081') }
    $prefix = "_docs/reports/raw/261106-forward-$Kind-t$Threads-r$Rep-$Phase"
    $process = Start-Process powershell -ArgumentList $forwardArgs -WindowStyle Hidden `
        -RedirectStandardOutput "$prefix.log" -RedirectStandardError "$prefix.err" -PassThru
    $script:forwardProcesses += $process
    Write-Host "$Kind 포워딩 PID=$($process.Id)"
    $ready = $false
    for ($attempt = 0; $attempt -lt 15; $attempt++) {
        Start-Sleep -Seconds 1
        try {
            $response = Invoke-WebRequest "http://localhost:$port$route" -UseBasicParsing -TimeoutSec 3
            if ($response.StatusCode -eq 200) { $ready = $true; break }
        } catch { }
    }
    if (-not $ready) { throw "$Kind 포워딩 연결 실패. $prefix.log 및 .err를 확인합니다." }
}

try {
    Invoke-Checked $python @('scripts/measure/diag_manifest.py','budget','--issue','459','--round-key',$key)
    Invoke-Checked $python @('scripts/measure/thread_sweep.py','--manifest',$manifest,
        '--check-inputs','--chunk-dir',$chunkDir)
    $knobs = "LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,RECOMMENDATION_DISPATCH_IMPL=blocking,SERVER_TOMCAT_THREADS_MAX=$Threads,SPRING_THREADS_VIRTUAL_ENABLED=false"
    Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1',
        '-Label',$label,'-ChunkDir',$chunkDir)
    Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1',
        '-MeasureJob','ai-capacity','-MeasureArgs',"--label $label --targets hold --fresh-corpus",
        '-ArmKnobs',$knobs,'-DispatchParallelism','3','-ImageTag',$tag,'-RequireHealthy','-OnDemand')
    Ensure-Forward 'obs' 'before'
    $up = Invoke-RestMethod 'http://localhost:19091/api/v1/query?query=up' -TimeoutSec 10
    $up | ConvertTo-Json -Depth 12 | Set-Content "_docs/reports/raw/261106-thread-sweep-up-t$Threads-r$Rep.json" -Encoding UTF8
    foreach ($job in @('app','ai','prometheus')) {
        $matching = @($up.data.result | Where-Object {$_.metric.job -eq $job})
        if ($matching.Count -ne 1 -or [double]$matching[0].value[1] -ne 1) {
            throw "관측 프리플라이트 실패: $job 이 up=1이 아닙니다."
        }
    }
    Ensure-Forward 'loadgen' 'before'
    Invoke-Checked $python @('scripts/measure/ngrinder_round.py','--base','http://localhost:18081','upload')
    Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-queue-round.ps1',
        '-Diag','-Issue','459','-Impl','blocking','-Threads',"$Threads",'-Rep',"$Rep",'-Obs',
        '-FreshCorpus','-Manifest',$manifest,'-ImageTag',$tag,'-OnDemand','-SkipStart',
        '-NgrinderBase','http://localhost:18081','-ChunkDir',$chunkDir,'-AfterWaitSeconds','300')
    Ensure-Forward 'obs' 'after'
    $ledger = Get-Content '_docs/reports/raw/diag-ledger.jsonl' | ForEach-Object {$_ | ConvertFrom-Json}
    $stamp = ($ledger | Where-Object {$_.roundKey -eq $key} | Select-Object -Last 1).stamp
    & $python scripts/measure/diag_obs_export.py export --round-key $key --date $stamp --issue 459 --prom-url http://localhost:19091
    if ($LASTEXITCODE -notin @(0,3)) { throw '시계열 추출 실패. 다음 회차를 시작하지 않습니다.' }
    Invoke-Checked $python @('scripts/measure/diag_manifest.py','check','--manifest',$manifest,
        '--config',"_docs/reports/raw/$stamp-config-$key.json",'--host-dir',
        "_docs/reports/raw/$stamp-ai-capacity-$label")
    Invoke-Checked $python @('scripts/measure/thread_sweep.py','--out',
        '_docs/reports/raw/261106-thread-sweep-summary.json','--figures',
        '_docs/reports/figures/261106-thread-sweep')
    $summary = Get-Content '_docs/reports/raw/261106-thread-sweep-summary.json' -Raw | ConvertFrom-Json
    $current = $summary.rounds | Where-Object {$_.roundKey -eq $key} | Select-Object -Last 1
    if ($current.abort) { Write-Warning '안전 중단한 회차입니다. 더 큰 점을 실행하지 않습니다.'; exit 4 }
    if ($current.status -eq 'incomplete') {
        $current.problems | ForEach-Object { Write-Warning $_ }
        throw '핵심 원본 검사를 통과하지 못했습니다. 다음 회차를 시작하지 않습니다.'
    }
    Write-Host "회차 수신 완료: $key"
} finally {
    # 포워딩 자식이 상위 회차의 출력 핸들을 상속하면 완료 뒤에도 호출자가 EOF를 기다린다.
    # 이 회차에서 만든 연결만 원본 수신 뒤 닫고, 다음 회차는 새 연결을 연다.
    foreach ($forward in $script:forwardProcesses) {
        $forward.Refresh()
        if (-not $forward.HasExited) {
            & taskkill /T /F /PID $forward.Id | Out-Null
        }
    }
}
