<#
#406 전용 실행 기록: 같은 manifest(m3)의 blocking 회차 하나(A200 · B400 · D 가상 스레드)를 준비·측정·수신합니다.
상위: 이번 대표 비교 실행자. 하위: 기존 start-stack/start-obs/start-loadgen/run-queue-round/diag_obs_export 도구.
단계: 상한 확인 -> 새 앱·AI 및 코퍼스 -> 관측·발생기 기동 확인 -> 관측 up 확인 -> 부하 -> 시계열 보존.
BUSINESS: 제품 기본값과 시나리오는 바꾸지 않습니다. 가상 스레드(virt)는 SPRING_THREADS_VIRTUAL_ENABLED 하나만 켜고
          SERVER_TOMCAT_THREADS_MAX는 넘기지 않습니다(계약 3절). #460 드라이버에서 blocking 전용으로 줄였습니다.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^(200|400|virt)$')][string]$Threads,
    [ValidateRange(1,99)][int]$Rep = 1,
    [string]$PlanPath = '_docs/reports/raw/261110-representatives-plan.json'
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$python = Join-Path $repo 'apps/ai/.venv/Scripts/python.exe'
$env:PYTHONIOENCODING = 'utf-8'
$manifest = '_docs/reports/raw/261110-diag-manifest-m3.json'
$chunkDir = 'data/raw/measurement-459-m1-261106'
$tag = '78773861ef2fd021eaf100c390611d8506644f0a'
$key = "dx-blocking-t$Threads-vu1000-obs1-imp0-r$Rep"
$label = "i406-$key"
$plan = Get-Content $PlanPath -Raw | ConvertFrom-Json
$script:forwardProcesses = @()
if ((Get-Date).ToUniversalTime().AddMinutes(35) -gt [datetime]::Parse($plan.cleanupDeadlineUTC).ToUniversalTime()) {
    throw '시간 가드: 새 회차와 수신·정리를 마칠 시간이 부족합니다.'
}

function Invoke-Checked {
    param([string]$Command, [string[]]$Arguments)
    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Command 실패: 종료 코드 $LASTEXITCODE" }
}

function Get-TfOutputRaw {
    param([string]$Name)
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $v = (& terraform -chdir=infra/terraform output -raw $Name 2>$null)
    } finally {
        $ErrorActionPreference = $prev
    }
    if ($LASTEXITCODE -ne 0 -or -not $v) { return '' }
    return "$v".Trim()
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
    $prefix = "_docs/reports/raw/261110-forward-$Kind-t$Threads-r$Rep-$Phase"
    $process = Start-Process powershell -ArgumentList $forwardArgs -WindowStyle Hidden `
        -RedirectStandardOutput "$prefix.log" -RedirectStandardError "$prefix.err" -PassThru
    $script:forwardProcesses += $process
    Write-Host "$Kind 포워딩 PID=$($process.Id)"
    $ready = $false
    for ($attempt = 0; $attempt -lt 20; $attempt++) {
        Start-Sleep -Seconds 1
        try {
            $response = Invoke-WebRequest "http://localhost:$port$route" -UseBasicParsing -TimeoutSec 3
            if ($response.StatusCode -eq 200) { $ready = $true; break }
        } catch { }
    }
    if (-not $ready) { throw "$Kind 포워딩 연결 실패. $prefix.log 및 .err를 확인합니다." }
}

try {
    Invoke-Checked $python @('scripts/measure/diag_manifest.py','budget','--issue','406','--round-key',$key)
    Invoke-Checked $python @('scripts/measure/thread_sweep.py','--manifest',$manifest,
        '--check-inputs','--chunk-dir',$chunkDir)

    $common = "LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,RECOMMENDATION_DISPATCH_IMPL=blocking"
    if ($Threads -eq 'virt') { $knobs = "$common,SPRING_THREADS_VIRTUAL_ENABLED=true" }
    else { $knobs = "$common,SERVER_TOMCAT_THREADS_MAX=$Threads,SPRING_THREADS_VIRTUAL_ENABLED=false" }
    Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1',
        '-Label',$label,'-ChunkDir',$chunkDir)
    Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1',
        '-MeasureJob','ai-capacity','-MeasureArgs',"--label $label --targets hold --fresh-corpus",
        '-ArmKnobs',$knobs,'-DispatchParallelism','3','-ImageTag',$tag,'-RequireHealthy','-OnDemand')

    if (-not (Get-TfOutputRaw 'obs_instance_id')) {
        Write-Host '관측 인스턴스를 기동합니다.'
        Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-obs.ps1','-OnDemand')
    }
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $lgJson = (& terraform -chdir=infra/terraform output -json loadgen_instance_ids 2>$null) -join ''
    } finally {
        $ErrorActionPreference = $prev
    }
    if (-not $lgJson -or $lgJson.Trim() -eq '{}') {
        Write-Host '부하 발생기 인스턴스를 기동합니다.'
        Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-loadgen.ps1','-OnDemand')
    }

    Ensure-Forward 'obs' 'before'
    $upOk = $false
    for ($tryUp = 0; $tryUp -lt 18; $tryUp++) {
        $up = Invoke-RestMethod 'http://localhost:19091/api/v1/query?query=up' -TimeoutSec 10
        $allUp = $true
        foreach ($job in @('app','ai','prometheus')) {
            $matching = @($up.data.result | Where-Object {$_.metric.job -eq $job})
            if ($matching.Count -ne 1 -or [double]$matching[0].value[1] -ne 1) {
                $allUp = $false
            }
        }
        if ($allUp) {
            $up | ConvertTo-Json -Depth 12 | Set-Content "_docs/reports/raw/261110-representatives-up-t$Threads-r$Rep.json" -Encoding UTF8
            $upOk = $true
            break
        }
        Start-Sleep -Seconds 5
    }
    if (-not $upOk) {
        throw "관측 프리플라이트 실패: app/ai/prometheus 중 일부가 up=1이 아닙니다."
    }

    Ensure-Forward 'loadgen' 'before'
    Invoke-Checked $python @('scripts/measure/ngrinder_round.py','--base','http://localhost:18081','upload')
    Invoke-Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-queue-round.ps1',
        '-Diag','-Issue','406','-Impl','blocking','-Threads',"$Threads",'-Rep',"$Rep",'-Obs',
        '-FreshCorpus','-Manifest',$manifest,'-ImageTag',$tag,'-OnDemand','-SkipStart',
        '-NgrinderBase','http://localhost:18081','-ChunkDir',$chunkDir,'-AfterWaitSeconds','300')

    Ensure-Forward 'obs' 'after'
    Ensure-Forward 'loadgen' 'after'
    $ledger = Get-Content '_docs/reports/raw/diag-ledger.jsonl' | ForEach-Object {$_ | ConvertFrom-Json}
    $stamp = ($ledger | Where-Object {$_.roundKey -eq $key} | Select-Object -Last 1).stamp
    Invoke-Checked $python @('scripts/measure/worker_sweep.py','--recover-rolled-logs',
        '--round-key',$key,'--stamp',$stamp,'--base','http://localhost:18081')
    & $python scripts/measure/diag_obs_export.py export --round-key $key --date $stamp --issue 406 --prom-url http://localhost:19091
    if ($LASTEXITCODE -notin @(0,3)) { throw '시계열 추출 실패. 다음 회차를 시작하지 않습니다.' }
    Invoke-Checked $python @('scripts/measure/diag_manifest.py','check','--manifest',$manifest,
        '--config',"_docs/reports/raw/$stamp-config-$key.json",'--host-dir',
        "_docs/reports/raw/$stamp-ai-capacity-$label")
    $run = Get-Content "_docs/reports/raw/$stamp-ngrinder-$key.json" -Raw | ConvertFrom-Json
    if ($run.abort) { Write-Warning '안전 중단한 회차입니다. 다음 회차를 시작하지 않습니다.'; exit 4 }
    Write-Host "회차 수신 완료: $key (stamp=$stamp)"
} finally {
    foreach ($forward in $script:forwardProcesses) {
        $forward.Refresh()
        if (-not $forward.HasExited) {
            & taskkill /T /F /PID $forward.Id | Out-Null
        }
    }
}
