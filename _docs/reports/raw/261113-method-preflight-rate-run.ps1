<#
#483 전용 실행 기록. 상위: 승인된 준비 실행, 하위: 기존 IaC·부하·관측 도구.
단계: 입력 대조 -> Linux 연결1600건 -> VUser10 스모크 -> 원본 대조 -> 전체 종료.
본회차는 시작하지 않는다. 한 팔이 실패하면 다음 팔을 시작하지 않고 finally에서 종료한다.
#>
param([switch]$OnDemand, [int]$Attempt=1)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$python = Join-Path $repo 'apps/ai/.venv/Scripts/python.exe'
$env:PYTHONIOENCODING = 'utf-8'
$plan = Get-Content '_docs/reports/raw/261113-method-preflight-plan-v4.json' -Raw | ConvertFrom-Json
$env:TF_VAR_availability_zone = $plan.availabilityZone
$manifest = $plan.manifest
$progress = '_docs/reports/raw/261113-method-preflight-progress.jsonl'
$script:forwards = @()
$started = (Get-Date).ToUniversalTime()
if (Test-Path $progress) { $started=[datetime]::Parse((Get-Content $progress -First 1 | ConvertFrom-Json).utc).ToUniversalTime() }
$deadline = $started.AddHours(2)
$modeArgs = @()
if ($OnDemand) { $modeArgs += '-OnDemand' }

function Event($Phase, $Detail) {
    $event = @{utc=(Get-Date).ToUniversalTime().ToString('o'); phase=$Phase; detail=$Detail}
    $event | ConvertTo-Json -Compress | Add-Content $progress -Encoding UTF8
    Write-Host "[PHASE] $Phase $Detail"
}

function Checked([string]$Command, [string[]]$Arguments) {
    if ((Get-Date).ToUniversalTime() -gt $deadline) { throw '이번 실행2시간 상한에 닿았다.' }
    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Command 실패: 종료코드 $LASTEXITCODE. 로그를 확인하고 다음 팔은 시작하지 않는다." }
}

function Forward([string]$Kind, [int]$Port) {
    $arguments = @('-ExecutionPolicy','Bypass','-File',"scripts/ops/$Kind-ui.ps1",'-LocalPort',"$Port")
    if ($Kind -eq 'obs') { $arguments += @('-RemotePort','9090') }
    $prefix = "_docs/reports/raw/261113-i483-forward-$Kind-$($script:forwards.Count)"
    $p = Start-Process powershell -ArgumentList $arguments -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput "$prefix.log" -RedirectStandardError "$prefix.err"
    $script:forwards += $p
    $path = if ($Kind -eq 'obs') {'/-/ready'} else {'/login'}
    for ($pollTry=0; $pollTry -lt 30; $pollTry++) {
        Start-Sleep -Seconds 1
        try { if ((Invoke-WebRequest "http://localhost:$Port$path" -UseBasicParsing -TimeoutSec 3).StatusCode -eq 200) { return } } catch { }
    }
    throw "$Kind 포워딩이 열리지 않았다: $prefix.log/.err"
}

try {
    Event 'begin' "attempt=$Attempt; OnDemand=$OnDemand; deadline=$($deadline.ToString('o'))"
    Checked $python @('scripts/measure/diag_manifest.py','preflight-watch','--manifest',$manifest)
    $watchArgs=@('-ExecutionPolicy','Bypass','-File','_docs/reports/raw/261113-method-preflight-deadline.ps1','-Attempt',"$Attempt",'-DeadlineUtc',$deadline.ToString('o'))+$modeArgs
    Start-Process powershell -ArgumentList $watchArgs -WindowStyle Hidden | Out-Null
    $bucket = (& terraform -chdir=infra/terraform output -raw state_bucket_name).Trim()
    if ($LASTEXITCODE -ne 0) { throw '버킷 조회 실패' }
    $index=0
    foreach ($smoke in $plan.smokes) {
        if ((Get-Date).ToUniversalTime().AddMinutes(35) -gt $deadline) { throw '새 팔과 정리를 마칠 시간이 부족하다.' }
        $threads = $smoke.threads
        $key = $smoke.roundKey
        $label = "$($smoke.label)-a$Attempt"
        Checked $python @('scripts/measure/diag_manifest.py','budget','--issue','483','--round-key',$key,'--smoke','--vusers','10','--duration-sec','120')
        $probePath = "_docs/reports/raw/261113-$label-connection.json"
        if (Test-Path $probePath) { throw "기존 프로브 원본이 있다. 자동 재실행하지 않는다: $probePath" }
        Event 'prepare' $key
        Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Label',$label,'-ChunkDir',$plan.chunkDir)
        $knobs = 'LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,RECOMMENDATION_DISPATCH_IMPL=blocking,AI_FIXED_DELAY_ENABLED=true,AI_FIXED_DELAY_MS=1100,RECOMMENDATION_AI_CIRCUIT_ENABLED=false'
        if ($threads -eq 'virt') { $knobs += ',SPRING_THREADS_VIRTUAL_ENABLED=true' }
        else { $knobs += ",SERVER_TOMCAT_THREADS_MAX=$threads,SPRING_THREADS_VIRTUAL_ENABLED=false" }
        Event 'start-stack' $threads
        Checked powershell (@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1',
            '-MeasureJob','ai-capacity','-MeasureArgs',"--label $label --targets hold --fresh-corpus --connection-smoke --connection-smoke-requests 400 --connection-smoke-rate 244 --connection-smoke-metric-samples 20 --hold-seconds 3600",
            '-ArmKnobs',$knobs,'-DispatchParallelism','3','-ImageTag',$plan.imageTag,'-RequireHealthy') + $modeArgs)
        if ($index -eq 0) {
            Event 'start-observability' 'obs+loadgen'
            Checked powershell (@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-obs.ps1') + $modeArgs)
            Checked powershell (@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-loadgen.ps1') + $modeArgs)
            Forward 'obs' 19091
            Forward 'loadgen' 18081
        }
        $upReady=$false
        for ($pollTry=0; $pollTry -lt 24; $pollTry++) {
            $up = Invoke-RestMethod 'http://localhost:19091/api/v1/query?query=up' -TimeoutSec 10
            $allUp=$true
            foreach ($job in @('app','ai','prometheus')) {
                $matching=@($up.data.result | Where-Object {$_.metric.job -eq $job})
                if ($matching.Count -ne 1 -or [double]$matching[0].value[1] -ne 1) { $allUp=$false }
            }
            if ($allUp) { $upReady=$true; break }
            Start-Sleep -Seconds 5
        }
        if (-not $upReady) { throw 'app/ai/prometheus 모두 up=1이 아니다.' }
        $up | ConvertTo-Json -Depth 15 | Set-Content "_docs/reports/raw/261113-$label-up.json" -Encoding UTF8
        $resultUri = "s3://$bucket/measure/ai-capacity/result/$label/$label-connection-smoke.json"
        $probeDeadline=(Get-Date).AddMinutes(10)
        do {
            $previous=$ErrorActionPreference; $ErrorActionPreference='Continue'
            & aws s3 cp $resultUri $probePath --only-show-errors 2>$null
            $received=($LASTEXITCODE -eq 0)
            $ErrorActionPreference=$previous
            if ($received) { break }
            Start-Sleep -Seconds 10
        } while ((Get-Date) -lt $probeDeadline)
        if (-not $received) { throw "연결 프로브 결과가 오지 않았다: $resultUri" }
        $probe = Get-Content $probePath -Raw | ConvertFrom-Json
        if (-not $probe.passed -or $probe.completedRequests -ne 400 -or $probe.counts.ANSWERED -ne 400) {
            throw "연결 프로브 실패. 원본=$probePath. 재시도하지 않는다."
        }
        Event 'connection-passed' "$threads ANSWERED=400 rate=244"
        if (-not $smoke.runNgrinder) {
            $stamp="261113-rate-t$threads"
            Checked $python @('scripts/measure/round_snapshot.py','--round-key',$key,'--phase','before','--mode','deploy','--date',$stamp)
            Start-Sleep -Seconds 5
            Checked $python @('scripts/measure/round_snapshot.py','--round-key',$key,'--phase','after','--mode','deploy','--date',$stamp)
            (Get-Date).ToUniversalTime().ToString('o') | & aws s3 cp - "s3://$bucket/measure/ai-capacity/result/$label/release" --only-show-errors
            if ($LASTEXITCODE -ne 0) { throw 'hold 해제 실패' }
            Start-Sleep -Seconds 60
            Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$stamp)
            $hostDir="_docs/reports/raw/$stamp-ai-capacity-$label"
            $config="_docs/reports/raw/$stamp-config-$key.json"
            $check=@('scripts/measure/diag_manifest.py','check','--manifest',$manifest,'--config',$config,'--host-dir',$hostDir)
            if (-not (Get-Content $manifest -Raw | ConvertFrom-Json).runtime.jvmVersion) { $check += '--pin-jvm' }
            Checked $python $check
            Event 'rate-only-verified' "$key stamp=$stamp hostDir=$hostDir; nGrinder not run for this arm"
            $index++
            continue
        }
        Checked $python @('scripts/measure/ngrinder_round.py','--base','http://localhost:18081','upload')
        Event 'ngrinder-smoke' $key
        $rep=($key -split '-r')[-1]
        Checked powershell (@('-ExecutionPolicy','Bypass','-File','scripts/ops/run-queue-round.ps1',
            '-Diag','-Smoke','-Issue','483','-Impl','blocking','-Threads',$threads,'-Rep',$rep,'-Obs',
            '-AiFixedDelay','-AiFixedDelayMs','1100','-FreshCorpus','-Manifest',$manifest,
            '-ImageTag',$plan.imageTag,'-SkipStart','-RunLabel',$label,'-NgrinderBase','http://localhost:18081',
            '-ChunkDir',$plan.chunkDir,'-AfterWaitSeconds','60') + $modeArgs)
        $entry=Get-Content '_docs/reports/raw/diag-ledger.jsonl' | ForEach-Object {$_ | ConvertFrom-Json} | Where-Object {$_.roundKey -eq $key -and $_.smoke} | Select-Object -Last 1
        $stamp=$entry.stamp
        $config="_docs/reports/raw/$stamp-config-$key.json"
        $hostDir="_docs/reports/raw/$stamp-ai-capacity-$label"
        $check=@('scripts/measure/diag_manifest.py','check','--manifest',$manifest,'--config',$config,'--host-dir',$hostDir)
        if (-not (Get-Content $manifest -Raw | ConvertFrom-Json).runtime.jvmVersion) { $check += '--pin-jvm' }
        Checked $python $check
        $run = Get-Content "_docs/reports/raw/$stamp-ngrinder-$key.json" -Raw | ConvertFrom-Json
        if ($run.abort) { throw '스모크 자동중단. 다음 팔은 시작하지 않는다.' }
        Event 'verified' "$key stamp=$stamp hostDir=$hostDir"
        $index++
    }
    Event 'all-smokes-passed' '본회차 실행0회'
} catch {
    Event 'failed' $_.Exception.Message
    & powershell -ExecutionPolicy Bypass -File scripts/ops/run-ai-capacity.ps1 -Fetch -Label $label -Stamp "261113-diagnostic-a$Attempt" | Out-Null
    throw
} finally {
    Event 'cleanup' 'managed stack, loadgen, obs 종료'
    & powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1 @modeArgs
    $cleanupExit=$LASTEXITCODE
    foreach ($p in $script:forwards) {
        $p.Refresh()
        if (-not $p.HasExited) { & taskkill /T /F /PID $p.Id | Out-Null }
    }
    $active = & aws ec2 describe-instances --region ap-northeast-2 --filters Name=instance-state-name,Values=running,pending --query 'Reservations[].Instances[].{Id:InstanceId,Type:InstanceType,State:State.Name}' --output json
    @{utc=(Get-Date).ToUniversalTime().ToString('o'); cleanupExit=$cleanupExit; active=($active | ConvertFrom-Json); elapsedSeconds=((Get-Date).ToUniversalTime()-$started).TotalSeconds} | ConvertTo-Json -Depth 8 | Set-Content "_docs/reports/raw/261113-method-preflight-shutdown-a$Attempt.json" -Encoding UTF8
    if ($cleanupExit -ne 0) { throw '스택 종료 실패. 종료 로그를 확인해야 한다.' }
    (Get-Date).ToUniversalTime().ToString('o') | Set-Content "_docs/reports/raw/261113-method-preflight-cleaned-a$Attempt.marker" -Encoding UTF8
}
