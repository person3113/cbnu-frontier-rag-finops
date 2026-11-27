<#
독립 관측 포트를 최대900건 한 묶음으로 검증하고 관리 스택을 종료한다(#474).
상위: 준비 실행자. 하위: 고정 manifest·기존IaC·connection-smoke·Prometheus 검증.
입력/한도 -> obs준비 -> 고정 trigger1회 -> 원본 검증 -> 종료. 본회차16회는 실행하지 않는다.
-Execute 없이는 입력과 장부 한도만 확인하며 실리소스/부하를 만들지 않는다.
#>
param([Parameter(Mandatory=$true)][string]$Manifest,
      [Parameter(Mandatory=$true)][string]$CostPlan,
      [ValidatePattern('^[a-z0-9-]+$')][string]$RunId='261113-management-proof-r1',
      [switch]$Execute,
      # 중간에 끊긴 같은 RunId를 이미 뜬 스택에서 이어 간다. 장부 기록·기동·종료장치 재등록을 건너뛴다.
      [switch]$Resume)
$ErrorActionPreference='Stop'
if($PSVersionTable.PSVersion.Major -eq 5) {
    $env:PSModulePath="$env:USERPROFILE\Documents\WindowsPowerShell\Modules;$env:ProgramFiles\WindowsPowerShell\Modules;$PSHOME\Modules"
    Import-Module "$PSHOME/Modules/Microsoft.PowerShell.Utility/Microsoft.PowerShell.Utility.psd1" -Force
}
. (Join-Path $PSScriptRoot 'state-common.ps1')
Set-Location $RepoRoot
$env:PYTHONIOENCODING='utf-8';$env:AWS_PAGER=''
$m=Get-Content $Manifest -Raw -Encoding UTF8|ConvertFrom-Json
$plan=Get-Content $CostPlan -Raw -Encoding UTF8|ConvertFrom-Json
if($m.observability.managementPort -ne 8081 -or $plan.maxMinutes -gt 25 -or $plan.maxKrw -gt 600 -or $plan.projectedMonthUpperKrw -gt 50000) {throw '승인된 관측 준비 한도가 아니다.'}
if((Get-FileHash $Manifest -Algorithm SHA256).Hash.ToLowerInvariant() -ne $plan.manifestSha256) {throw '입력 manifest SHA 불일치'}
$env:TF_VAR_availability_zone=$m.hosts.availabilityZone
$env:TF_VAR_app_management_port='8081'
$python=Join-Path $RepoRoot 'apps/ai/.venv/Scripts/python.exe'
$key='dx-blocking-t100-vu900-obs1-imp0-r91'
$label="i474-$RunId"
$ledgerKey="management-isolated-$RunId"
$reserve=@('scripts/measure/management_saturation.py','reserve','--key',$ledgerKey,'--requests','900')
if(-not $Execute) {Invoke-Native $python $reserve;Write-Host 'dry-run only; no main rounds or resources';exit 0}
# NOTE: PS5.1은 "[]"를 ConvertFrom-Json하면 빈 배열 1개를 돌려줘 Count가 1이 된다(실측). 텍스트로 판정한다.
if(-not $Resume) {
$live=@(& aws ec2 describe-instances --filters 'Name=tag:Project,Values=cbnu-frontier-rag-finops' 'Name=instance-state-name,Values=running,pending' --query 'Reservations[].Instances[].InstanceId' --region ap-northeast-2 --output text)
if($LASTEXITCODE -ne 0 -or @($live|Where-Object {$_ -and $_.Trim()}).Count -ne 0) {throw '기존 측정 스택부터 확인해야 한다. 중복 기동하지 않는다.'}
}
$prefix="_docs/reports/raw/$RunId"
if(Test-Path "$prefix-cleaned.marker") {throw '이미 종료한 검증이다. 같은 부하를 다시 보내지 않는다.'}
if(-not $Resume) {Invoke-Native $python ($reserve+@('--record'))}
$forward=$null
function Event([string]$Phase,[string]$Detail) {
    @{utc=(Get-Date).ToUniversalTime().ToString('o');phase=$Phase;detail=$Detail}|ConvertTo-Json -Compress|ForEach-Object {try {[IO.File]::AppendAllText((Join-Path $RepoRoot "$prefix-progress.jsonl"),$_+"`n")} catch {Write-Warning "progress 기록 실패(무시): $_"}}
}
function WaitMarker([string]$Marker,[int]$Seconds) {
    $until=(Get-Date).AddSeconds($Seconds)
    do {
        if(Test-NativeSucceeds aws @('s3api','head-object','--bucket',$bucket,'--key',"measure/ai-capacity/result/$label/$Marker")) {return}
        Start-Sleep -Seconds 5
    } while((Get-Date) -lt $until)
    throw "marker timeout:$Marker"
}
try {
    Event 'begin' $(if($Resume){'resume on live stack'}else{'900 finite requests; max25minutes/600KRW; main0'})
    if(-not $Resume) {
    $guard=@('-ExecutionPolicy','Bypass','-File','scripts/ops/stack-deadline.ps1','-DeadlineUtc',(Get-Date).ToUniversalTime().AddMinutes(25).ToString('o'),'-Marker',"$prefix-cleaned.marker",'-Log',"$prefix-deadline.log",'-OnDemand')
    Start-Process powershell -ArgumentList $guard -WindowStyle Hidden|Out-Null
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Label',$label,'-ChunkDir',$m.inputs.chunks.dir)
    $knobs='LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,RECOMMENDATION_DISPATCH_IMPL=blocking,SERVER_TOMCAT_THREADS_MAX=100,SPRING_THREADS_VIRTUAL_ENABLED=false,AI_FIXED_DELAY_ENABLED=true,AI_FIXED_DELAY_MS=1100,RECOMMENDATION_AI_CIRCUIT_ENABLED=false'
    $measureArgs="--label $label --targets hold --fresh-corpus --hold-seconds 1200 --connection-smoke-on-trigger --connection-smoke-requests 900 --connection-smoke-metric-samples 60"
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1','-MeasureJob','ai-capacity','-MeasureArgs',$measureArgs,'-ArmKnobs',$knobs,'-DispatchParallelism','3','-ImageTag',$m.images.api.tag,'-RequireHealthy','-OnDemand')
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-obs.ps1','-OnDemand')
    }
    $bucket=Get-StateBucket
    if(-not $Resume) {WaitMarker 'smoke-ready' 600}
    $forward=Start-Process powershell -ArgumentList @('-ExecutionPolicy','Bypass','-File','scripts/ops/obs-ui.ps1','-LocalPort','19091','-RemotePort','9090') -WindowStyle Hidden -PassThru -RedirectStandardOutput "$prefix-forward.log" -RedirectStandardError "$prefix-forward.err"
    Invoke-Native $python @('scripts/measure/management_saturation.py','ready')
    Event 'before' 'private8081 targets up; confirm fixed inputs'
    Invoke-Native $python @('scripts/measure/round_snapshot.py','--round-key',$key,'--phase','before','--mode','deploy','--date',$RunId)
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$RunId)
    $hostDir="_docs/reports/raw/$RunId-ai-capacity-$label"
    $config="_docs/reports/raw/$RunId-config-$key.json"
    Invoke-Native $python @('scripts/measure/diag_manifest.py','check','--manifest',$Manifest,'--config',$config,'--host-dir',$hostDir)
    Event 'saturate' 'single900-request trigger; no retry'
    (Get-Date).ToUniversalTime().ToString('o')|& aws s3 cp - "s3://$bucket/measure/ai-capacity/result/$label/smoke-run" --only-show-errors
    if($LASTEXITCODE -ne 0){throw 'trigger upload failed'}
    WaitMarker 'holding' 300
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$RunId)
    Invoke-Native $python @('scripts/measure/management_saturation.py','verify','--host-dir',$hostDir,'--label',$label,'--requests','900','--output',"$prefix-result.json")
    Invoke-Native $python @('scripts/measure/round_snapshot.py','--round-key',$key,'--phase','after','--mode','deploy','--date',$RunId)
    (Get-Date).ToUniversalTime().ToString('o')|& aws s3 cp - "s3://$bucket/measure/ai-capacity/result/$label/release" --only-show-errors
    if($LASTEXITCODE -ne 0){throw 'release failed'}
    Start-Sleep -Seconds 60
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$RunId)
    Invoke-Native $python @('scripts/measure/diag_manifest.py','check','--manifest',$Manifest,'--config',$config,'--host-dir',$hostDir)
    Event 'verified' 'saturation observation passed; main0'
} catch {
    Event 'failed' $_.Exception.Message
    throw
} finally {
    if($forward){$forward.Refresh();if(-not $forward.HasExited){& taskkill /T /F /PID $forward.Id|Out-Null}}
    Event 'cleanup' 'IaC stop; preserve results'
    Invoke-Native powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/stop-stack.ps1','-OnDemand')
    (Get-Date).ToUniversalTime().ToString('o')|Set-Content "$prefix-cleaned.marker" -Encoding UTF8
    Event 'cleanup-complete' 'managed stack stopped'
}
