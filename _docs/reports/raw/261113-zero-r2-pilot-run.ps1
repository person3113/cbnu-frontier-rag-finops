<#
#485의 새 고정 유입률 예비 검증 실행 기록. 서버 모드/이미지는 유지하고 별도 Agent만 부하를 만든다.
입력/한도 -> IaC -> source ready -> 유한 후보 -> 원본/manifest -> 전체 종료.
본회차16회는 실행하지 않는다. 최대45분/500원/준비5000건이며 실패도 정리한다.
#>
param([Parameter(Mandatory=$true)][string]$Manifest,[string]$RunId='261113-zero-r2')
$ErrorActionPreference='Stop'
$repo=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$python=Join-Path $repo 'apps/ai/.venv/Scripts/python.exe'
$env:PYTHONIOENCODING='utf-8'
$m=Get-Content $Manifest -Raw -Encoding UTF8|ConvertFrom-Json
if ($m.profile.engine -ne 'vegeta-fixed-arrival-v1' -or $m.profile.purpose -ne 'rate-selection') {throw '예비 선정 manifest가 아니다.'}
$env:TF_VAR_availability_zone=$m.hosts.availabilityZone
$label='i485-zero-r2'
$key='dx-blocking-tvirt-rps300-obs1-imp0-r90'
$progress="_docs/reports/raw/$RunId-progress.jsonl"
$marker="_docs/reports/raw/$RunId-cleaned.marker"
$deadlineLog="_docs/reports/raw/$RunId-deadline.log"
if (Test-Path $marker) {throw '이미 정리된 실행이다. 같은 작업을 다시 보내지 않는다.'}
function Event([string]$Phase,[string]$Detail) {
    @{utc=(Get-Date).ToUniversalTime().ToString('o');phase=$Phase;detail=$Detail}|ConvertTo-Json -Compress|Add-Content $progress -Encoding UTF8
    Write-Host "[PHASE] $Phase $Detail"
}
function Checked([string]$Command,[string[]]$Arguments) {& $Command @Arguments;if ($LASTEXITCODE -ne 0) {throw "$Command 실패:$LASTEXITCODE"}}
try {
    Event 'begin' '0초·고정 유입률 후보50/150/300, 본회차0회'
    $guard=@('-ExecutionPolicy','Bypass','-File','scripts/ops/stack-deadline.ps1','-DeadlineUtc',(Get-Date).ToUniversalTime().AddMinutes(27).ToString('o'),'-Marker',$marker,'-Log',$deadlineLog)
    Start-Process powershell -ArgumentList $guard -WindowStyle Hidden|Out-Null
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Label',$label,'-ChunkDir',$m.inputs.chunks.dir)
    $knobs='LLM_PROVIDER=stub,LLM_STUB_LATENCY_MS=1100,EMBEDDING_BACKEND=stub,EMBEDDING_MAX_CONCURRENCY=2,RECOMMENDATION_CACHE_LOOKUP_ENABLED=false,CACHE_WRITE_ENABLED=false,RETRIEVAL_MAX_DISTANCE=2.0,RECOMMENDATION_DISPATCH_IMPL=blocking,SPRING_THREADS_VIRTUAL_ENABLED=true,AI_FIXED_DELAY_ENABLED=true,AI_FIXED_DELAY_MS=1100,RECOMMENDATION_AI_CIRCUIT_ENABLED=false'
    Event 'start-stack' '기존2b·보존이미지·AI1100ms·서킷끔'
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-stack.ps1','-MeasureJob','ai-capacity','-MeasureArgs',"--label $label --targets hold --fresh-corpus --hold-seconds 1800",'-ArmKnobs',$knobs,'-DispatchParallelism','3','-ImageTag',$m.images.api.tag,'-RequireHealthy')
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-obs.ps1')
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/start-loadgen.ps1','-ArrivalRunner')
    $bucket=(& terraform -chdir=infra/terraform output -raw state_bucket_name).Trim()
    $readyBy=(Get-Date).AddMinutes(10)
    do {
        $previous=$ErrorActionPreference;$ErrorActionPreference='Continue'
        & aws s3 ls "s3://$bucket/measure/ai-capacity/result/$label/holding" 2>$null|Out-Null
        $holding=($LASTEXITCODE -eq 0);$ErrorActionPreference=$previous
        if ($holding) {break}
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $readyBy)
    if (-not $holding) {throw '코퍼스/스텁 가드 준비가 끝나지 않았다.'}
    Event 'snapshot-before' $key
    Checked $python @('scripts/measure/round_snapshot.py','--round-key',$key,'--phase','before','--mode','deploy','--date',$RunId)
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$RunId)
    $hostDir="_docs/reports/raw/$RunId-ai-capacity-$label"
    $config="_docs/reports/raw/$RunId-config-$key.json"
    Checked $python @('scripts/measure/diag_manifest.py','check','--manifest',$Manifest,'--config',$config,'--host-dir',$hostDir,'--pin-jvm')
    Event 'fixed-arrival-pilot' '유한4703건 경계, 실제 시작률·스케줄 지연 확인'
    Checked $python @('scripts/measure/arrival_round.py','pilot','--manifest',$Manifest,'--assets','_docs/reports/raw/261113-arrival-assets.json','--label',$label,'--stamp',$RunId)
    Event 'snapshot-after' $key
    Checked $python @('scripts/measure/round_snapshot.py','--round-key',$key,'--phase','after','--mode','deploy','--date',$RunId)
    (Get-Date).ToUniversalTime().ToString('o')|& aws s3 cp - "s3://$bucket/measure/ai-capacity/result/$label/release" --only-show-errors
    if ($LASTEXITCODE -ne 0) {throw 'hold 해제 실패'}
    Start-Sleep -Seconds 60
    Checked powershell @('-ExecutionPolicy','Bypass','-File','scripts/ops/run-ai-capacity.ps1','-Fetch','-Label',$label,'-Stamp',$RunId)
    Checked $python @('scripts/measure/diag_manifest.py','check','--manifest',$Manifest,'--config',$config,'--host-dir',$hostDir)
    Event 'verified' '새 프로파일 검증·선정 원본 수신, 본회차0회'
} catch {
    Event 'failed' $_.Exception.Message
    & powershell -ExecutionPolicy Bypass -File scripts/ops/run-ai-capacity.ps1 -Fetch -Label $label -Stamp $RunId|Out-Null
    throw
} finally {
    Event 'cleanup' '관리 스택·관측·발생기 종료'
    & powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1
    $cleanupExit=$LASTEXITCODE
    @{utc=(Get-Date).ToUniversalTime().ToString('o');cleanupExit=$cleanupExit}|ConvertTo-Json|Set-Content "_docs/reports/raw/$RunId-shutdown.json" -Encoding UTF8
    if ($cleanupExit -ne 0) {throw '관리 스택 종료 실패'}
    (Get-Date).ToUniversalTime().ToString('o')|Set-Content $marker -Encoding UTF8
}
