<#
0초 고정 유입률 방식 비교의 한 회차 실행기 (#485).
상위: 실행자/직렬 배치. 하위: 고정 manifest·IaC·arrival_round·관측 수집.
입력 검증 -> 대상/발생기 -> 유한 부하 -> 원본 -> 종료. 기존 KPI 실행기를 대체하지 않는다.
#>
param([Parameter(Mandatory=$true)][string]$Manifest,
      [Parameter(Mandatory=$true)][ValidateSet('blocking','inmemory','kafka')][string]$Impl,
      [Parameter(Mandatory=$true)][ValidatePattern('^(virt|[1-9][0-9]*)$')][string]$Threads,
      [ValidateSet(20,40,80,100,200,400,800,1600)][int]$Parallelism=40,
      [int]$Issue=474,[int]$Rep=1,[string]$Stamp=(Get-Date -Format yyMMdd),[switch]$OnDemand,[switch]$DryRun)
$ErrorActionPreference='Stop'
. (Join-Path $PSScriptRoot 'state-common.ps1')
$python=Join-Path $RepoRoot 'apps/ai/.venv/Scripts/python.exe'
$env:PYTHONIOENCODING='utf-8'
$m=Get-Content $Manifest -Raw|ConvertFrom-Json
$managementPort=8080
if($m.observability.managementPort) {$managementPort=[int]$m.observability.managementPort}
if($managementPort -notin @(8080,8081)){throw '지원하지 않는 관측 포트다.'}
$env:TF_VAR_app_management_port="$managementPort"
if ($m.profile.engine -ne 'vegeta-fixed-arrival-v1' -or -not $m.generator.python -or -not $m.profile.arrivalRate) {throw '요청률/실제 발생기 런타임이 고정된0초 manifest가 필요하다.'}
if ($env:TF_VAR_availability_zone -and $env:TF_VAR_availability_zone -ne $m.hosts.availabilityZone) {throw '실행 AZ와 manifest가 다르다.'}
$env:TF_VAR_availability_zone=$m.hosts.availabilityZone
if ($Threads -eq 'virt' -and $Impl -ne 'blocking') {throw '가상 스레드는 blocking에서만 사용한다.'}
$rate=$m.profile.arrivalRate
$key="dx-$Impl-t$Threads"
if ($Impl -ne 'blocking') {$key+="-p$Parallelism"}
$key+="-rps$rate-obs1-imp0-r$Rep"
$label="i$Issue-$key"
& $python scripts/measure/diag_manifest.py budget --issue $Issue --round-key $key --arrival-rate $rate --duration-sec 870
if ($LASTEXITCODE -ne 0) {throw '실행 한도 거부'}
if ($DryRun) {Write-Host "dry-run $key; think=0; AI=1100; rate=$rate; AZ=$($m.hosts.availabilityZone)";exit 0}
$stamp=$Stamp
$marker="_docs/reports/raw/$stamp-arrival-$key-cleaned.marker"
$deadlineLog="_docs/reports/raw/$stamp-arrival-$key-deadline.log"
$mode=@();if ($OnDemand) {$mode+='-OnDemand'}
$success=$false
$forward=$null
function Checked([string]$Command,[string[]]$Arguments) {& $Command @Arguments;if ($LASTEXITCODE -ne 0) {throw "$Command 실패:$LASTEXITCODE"}}
try {
    $guard=@('-ExecutionPolicy','Bypass','-File','scripts/ops/stack-deadline.ps1','-DeadlineUtc',(Get-Date).ToUniversalTime().AddMinutes(42).ToString('o'),'-Marker',$marker,'-Log',$deadlineLog)+$mode
    Start-Process powershell -ArgumentList $guard -WindowStyle Hidden|Out-Null
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Label',$label,'-ChunkDir',$m.inputs.chunks.dir)
    $knobs='LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,AI_FIXED_DELAY_ENABLED=true,AI_FIXED_DELAY_MS=1100,RECOMMENDATION_AI_CIRCUIT_ENABLED=false'
    $knobs+=",RECOMMENDATION_DISPATCH_IMPL=$Impl"
    # #502 manifest만 연결 한도를 올린다. 없으면 기본 8192 그대로다.
    if ($m.runtime.tomcatMaxConnections) {$knobs+=",SERVER_TOMCAT_MAXCONNECTIONS=$($m.runtime.tomcatMaxConnections)"}
    if ($m.runtime.aiUvicornWorkers) {$knobs+=",AI_UVICORN_WORKERS=$($m.runtime.aiUvicornWorkers)"}
    if ($Threads -eq 'virt') {$knobs+=',SPRING_THREADS_VIRTUAL_ENABLED=true'} else {$knobs+=",SERVER_TOMCAT_THREADS_MAX=$Threads,SPRING_THREADS_VIRTUAL_ENABLED=false"}
    $stack=@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1','-MeasureJob','ai-capacity','-MeasureArgs',"--label $label --targets hold --fresh-corpus",'-ArmKnobs',$knobs,'-DispatchParallelism',$(if ($Impl -eq 'blocking') {'3'} else {"$Parallelism"}),'-ImageTag',$m.images.api.tag,'-RequireHealthy')+$mode
    if ($Impl -eq 'kafka') {$stack+='-WithBroker'}
    Checked powershell $stack
    Checked powershell (@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-obs.ps1')+$mode)
    Checked powershell (@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-loadgen.ps1','-ArrivalRunner')+$mode)
    $assets='_docs/reports/raw/261113-arrival-assets.json'
    Checked $python @('scripts/measure/arrival_round.py','run','--manifest',$Manifest,'--assets',$assets,'--label',$label,'--round-key',$key,'--issue',"$Issue",'--stamp',$stamp)
    $forward=Start-Process powershell -ArgumentList @('-ExecutionPolicy','Bypass','-File','scripts/ops/obs-ui.ps1','-LocalPort','19091','-RemotePort','9090') -WindowStyle Hidden -PassThru -RedirectStandardOutput "_docs/reports/raw/$stamp-arrival-$key-forward.log" -RedirectStandardError "_docs/reports/raw/$stamp-arrival-$key-forward.err"
    $promReady=$false
    for ($probeTry=0;$probeTry -lt 30;$probeTry++) {
        Start-Sleep -Seconds 1
        try {if ((Invoke-WebRequest 'http://localhost:19091/-/ready' -UseBasicParsing -TimeoutSec 3).StatusCode -eq 200) {$promReady=$true;break}} catch {}
    }
    if (-not $promReady) {throw '관측 포워딩 준비 실패'}
    Checked $python @('scripts/measure/arrival_round.py','export','--manifest',$Manifest,'--assets',$assets,'--label',$label,'--round-key',$key,'--issue',"$Issue",'--stamp',$stamp)
    $success=$true
} finally {
    if ($forward) {$forward.Refresh();if (-not $forward.HasExited) {& taskkill /T /F /PID $forward.Id|Out-Null}}
    & powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1 @mode
    if ($LASTEXITCODE -eq 0) {(Get-Date).ToUniversalTime().ToString('o')|Set-Content $marker -Encoding UTF8} else {throw '관리 스택 종료 실패'}
}
if ($success) {Write-Host "arrival complete:$key"}
