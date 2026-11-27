<#
#502 실행 전 확인 한 번. 앱 8080 직행으로 1600건/초를 120초 쏴서 발생기·AI 스텁·연결 한도를 본다.
상위: 실행자. 하위: start-stack · start-loadgen · arrival_round pilot · run-ai-capacity -Fetch · stop-stack.
본회차가 아니라 장부에는 스모크(#502 예비)로 남는다. 끝나면 스택을 내린다.
#>
param([ValidateSet('inmemory','kafka')][string]$Impl='inmemory',[int]$Parallelism=1600,[int]$Rep=1,[string]$Stamp=(Get-Date -Format yyMMdd),[string]$ExtraKnobs='',[string]$Manifest='_docs/reports/raw/261124-zero-manifest-m10-direct-preflight.json',[switch]$WithObs)
$ErrorActionPreference='Stop'
$repo=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$env:PYTHONIOENCODING='utf-8'
$env:AWS_PAGER=''
$env:TF_VAR_availability_zone='ap-northeast-2b'
$env:TF_VAR_app_management_port='8081'
$manifest=$Manifest
$m=Get-Content $manifest -Raw|ConvertFrom-Json
$python=Join-Path $repo 'apps/ai/.venv/Scripts/python.exe'
$key="arrival-preflight-i502-$Impl-p$Parallelism-r$Rep"
$label="i502-pre-$Impl-p$Parallelism-r$Rep"
$marker="_docs/reports/raw/$Stamp-$key-cleaned.marker"
function Checked([string]$Command,[string[]]$Arguments) {& $Command @Arguments;if ($LASTEXITCODE -ne 0) {throw "$Command 실패:$LASTEXITCODE"}}
try {
    $guard=@('-ExecutionPolicy','Bypass','-File','scripts/ops/stack-deadline.ps1','-DeadlineUtc',(Get-Date).ToUniversalTime().AddMinutes(40).ToString('o'),'-Marker',$marker,'-Log',"_docs/reports/raw/$Stamp-$key-deadline.log",'-OnDemand')
    Start-Process powershell -ArgumentList $guard -WindowStyle Hidden|Out-Null
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Label',$label,'-ChunkDir',$m.inputs.chunks.dir)
    $knobs='LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,AI_FIXED_DELAY_ENABLED=true,AI_FIXED_DELAY_MS=1100,RECOMMENDATION_AI_CIRCUIT_ENABLED=false'
    $knobs+=",RECOMMENDATION_DISPATCH_IMPL=$Impl,SERVER_TOMCAT_MAXCONNECTIONS=$($m.runtime.tomcatMaxConnections),SERVER_TOMCAT_THREADS_MAX=200,SPRING_THREADS_VIRTUAL_ENABLED=false"
    if ($ExtraKnobs) {$knobs+=",$ExtraKnobs"}
    $stack=@('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1','-MeasureJob','ai-capacity','-MeasureArgs',"--label $label --targets hold --fresh-corpus",'-ArmKnobs',$knobs,'-DispatchParallelism',"$Parallelism",'-ImageTag',$m.images.api.tag,'-RequireHealthy','-OnDemand')
    if ($Impl -eq 'kafka') {$stack+='-WithBroker'}
    Checked powershell $stack
    if ($WithObs) {Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-obs.ps1','-OnDemand')}
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-loadgen.ps1','-ArrivalRunner','-OnDemand')
    # 예비가 중간에 멈춰도 그 순간의 호스트 기록과 관측을 받은 뒤 실패로 끝낸다.
    & $python scripts/measure/arrival_round.py pilot --manifest $manifest --assets _docs/reports/raw/261113-arrival-assets.json --label $label --round-key $key --issue 502 --stamp $Stamp
    $pilotExit=$LASTEXITCODE
    $bucket=(terraform -chdir=infra/terraform output -raw state_bucket_name)
    $release="_docs/reports/raw/$Stamp-arrival-$key/release.txt"
    (Get-Date).ToUniversalTime().ToString('o')|Set-Content $release -Encoding UTF8
    aws s3 cp $release "s3://$bucket/measure/ai-capacity/result/$label/release" --only-show-errors
    Start-Sleep -Seconds 60
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$Stamp)
    if ($WithObs) {
        # 2차 예비는 JVM 쪽 원인을 보려고 관측을 켠다. 예비 전체 구간을 5초 간격으로 받는다.
        $forward=Start-Process powershell -ArgumentList @('-ExecutionPolicy','Bypass','-File','scripts/ops/obs-ui.ps1','-LocalPort','19091','-RemotePort','9090') -WindowStyle Hidden -PassThru
        Start-Sleep -Seconds 15
        $out="_docs/reports/raw/$Stamp-arrival-$key"
        $py="import json,glob,sys;sys.path.insert(0,'scripts/measure');import diag_obs_export as o;s=[json.load(open(f)) for f in sorted(glob.glob('$out/rps*/summary.json'))];a=min(x['admissionOriginNs'] for x in s)//10**9;b=max(x['epoch'] for x in s);json.dump({'targets':o.fetch_targets('http://localhost:19091'),'queries':o.fetch_queries('http://localhost:19091',start=int(a)-30,end=int(b)+30,step=5)},open('$out/prom.json','w'),ensure_ascii=False)"
        try {Checked $python @('-c',$py)} finally {& taskkill /T /F /PID $forward.Id|Out-Null}
    }
    if ($pilotExit -ne 0) {throw "pilot 실패:$pilotExit"}
    Write-Host "preflight complete:$key"
} finally {
    & powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1 -OnDemand
    if ($LASTEXITCODE -eq 0) {(Get-Date).ToUniversalTime().ToString('o')|Set-Content $marker -Encoding UTF8} else {throw '관리 스택 종료 실패'}
}
