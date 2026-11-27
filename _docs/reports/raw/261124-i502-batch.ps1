<#
#502 실험 3의 12회(다리 2 + 본회차 10)를 기존 회차 실행기로 직렬 실행하는 실행 기록이다.
상위: 본 측정 실행자. 하위: m10 manifest(앱 8080 직행), run-arrival-round, S3 원본, IaC 종료 장치.
다리 회차 -> 72.4건/초 대조 -> 본회차. 회차가 실패하면 다음 회차를 시작하지 않는다.
재실행하면 검증된 체크포인트만 건너뛴다. 실패한 키는 같은 이름으로 다시 보내지 않는다(장부가 막는다).
#>
param([switch]$DryRun,[string[]]$Only=@(),[switch]$ContinueOnFail)
$ErrorActionPreference='Stop'
# NOTE: PS7에서 Start-Process한 PS5는 PS7 모듈 경로를 물려받아 Get-FileHash를 잃는다.
if($PSVersionTable.PSVersion.Major -eq 5) {
    $env:PSModulePath="$env:USERPROFILE\Documents\WindowsPowerShell\Modules;$env:ProgramFiles\WindowsPowerShell\Modules;$PSHOME\Modules"
    Import-Module "$PSHOME/Modules/Microsoft.PowerShell.Utility/Microsoft.PowerShell.Utility.psd1" -Force
}
$repo=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$env:PYTHONIOENCODING='utf-8'
$env:AWS_PAGER=''
$env:TF_VAR_availability_zone='ap-northeast-2b'
$prefix='_docs/reports/raw/261124-i502'
$manifests=@{
    '300'=@{path='_docs/reports/raw/261124-zero-manifest-m10-direct-rps300.json';sha='73404c2a0befb3920fbe9051ec1d54ceb25b1855f0953acd540991879424254a'};
    '1600'=@{path='_docs/reports/raw/261124-zero-manifest-m10-direct-rps1600.json';sha='a2e737d6e093e46f9b3355db2e71e37b145260ca0b0ebedd3ef9c3db958245a5'}
}
$keys=@('dx-inmemory-t200-p80-rps300-obs1-imp0-r2','dx-kafka-t200-p80-rps300-obs1-imp0-r2')
foreach($impl in 'inmemory','kafka') {foreach($p in 100,200,400,800,1600) {$keys+="dx-$impl-t200-p$p-rps1600-obs1-imp0-r1"}}
if($Only.Count) {$keys=@($keys|Where-Object {$_ -in $Only})+@($Only|Where-Object {$_ -notin $keys})}
$keyPattern='^dx-(inmemory|kafka)-t200-p(80|100|200|400|800|1600)-rps(300|1600)-obs1-imp0-r([1-3])$'
# 실험 2 자체 큐 p80 정상 답변/초. 다리 회차가 이 값에서 5% 넘게 벗어나면 경로 변경이 결과를 바꾼 것으로 보고 멈춘다.
$bridgeExpected=72.42
$python=Join-Path $repo 'apps/ai/.venv/Scripts/python.exe'
$batchMarker="$prefix-batch-$PID-cleaned.marker"
$lock=$null
function Event([string]$Phase,[string]$Key,[string]$Detail) {
    $line=(@{utc=(Get-Date).ToUniversalTime().ToString('o');phase=$Phase;key=$Key;detail=$Detail}|ConvertTo-Json -Compress)+"`n"
    try {[IO.File]::AppendAllText((Join-Path $repo "$prefix-progress.jsonl"),$line,[Text.UTF8Encoding]::new($false))} catch {Write-Warning "progress 기록 실패(무시): $_"}
}
function SaveStatus([string]$State,[string]$Key,[string]$Detail) {
    try {
        @{utc=(Get-Date).ToUniversalTime().ToString('o');pid=$PID;state=$State;key=$Key;detail=$Detail}|ConvertTo-Json|Set-Content "$prefix-status.json.pending" -Encoding UTF8
        Move-Item -LiteralPath "$prefix-status.json.pending" -Destination "$prefix-status.json" -Force
    } catch {Write-Warning "status 기록 실패(무시): $_"}
}
function CheckedProcess([string[]]$Arguments,[string]$Name) {
    $process=Start-Process powershell -ArgumentList $Arguments -WindowStyle Hidden -PassThru -RedirectStandardOutput "$prefix-$Name-$PID.log" -RedirectStandardError "$prefix-$Name-$PID.err"
    # NOTE: PS5는 Handle을 먼저 열지 않으면 종료 후 ExitCode가 null이다.
    $retainedHandle=$process.Handle
    $process.WaitForExit()
    if ($process.ExitCode -ne 0) {throw "$Name failed:exit=$($process.ExitCode)"}
}
function ManifestFor([string]$Key) {
    if($Key -notmatch $keyPattern) {throw "Unexpected key:$Key"}
    $entry=$manifests[$Matches[3]]
    if((Get-FileHash $entry.path -Algorithm SHA256).Hash.ToLowerInvariant() -ne $entry.sha) {throw "고정 manifest가 바뀌었다:$($entry.path)"}
    return $entry
}
function CheckBridge {
    $path="$prefix-dx-inmemory-t200-p80-rps300-obs1-imp0-r2-complete.json"
    if(-not(Test-Path $path)) {return}
    $saved=Get-Content $path -Raw|ConvertFrom-Json
    $summary=Get-Content "$($saved.folder)/job/summary.json" -Raw|ConvertFrom-Json
    $gap=[math]::Abs($summary.answeredPerSec-$bridgeExpected)/$bridgeExpected
    if($gap -gt 0.05) {throw "다리 회차 자체 큐 $($summary.answeredPerSec)건/초가 실험 2 $bridgeExpected에서 $([math]::Round($gap*100,1))% 벗어났다. 본회차 전에 원인부터 본다"}
}
if ($DryRun) {
    foreach($key in $keys) {
        $entry=ManifestFor $key
        $null=$key -match $keyPattern
        if(Test-Path "$prefix-$key-complete.json") {Write-Host "completed key skipped:$key";continue}
        & $python scripts/measure/diag_manifest.py budget --issue 502 --round-key $key --arrival-rate $Matches[3] --duration-sec 870
        if($LASTEXITCODE -ne 0){throw "budget:$key"}
    }
    Write-Host "keys valid: $($keys.Count); no infrastructure or requests started"
    exit 0
}
try {
    $lock=[IO.File]::Open((Join-Path $repo "$prefix-batch.lock"),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
    # 12회 x 약 40분에 여유를 더한 가동 상한이다. 넘으면 stack-deadline이 스택을 내린다.
    $deadline=(Get-Date).ToUniversalTime().AddHours(10)
    $guard=@('-ExecutionPolicy','Bypass','-File','scripts/ops/stack-deadline.ps1','-DeadlineUtc',$deadline.ToString('o'),'-Marker',$batchMarker,'-Log',"$prefix-batch-$PID-deadline.log",'-OnDemand')
    Start-Process powershell -ArgumentList $guard -WindowStyle Hidden|Out-Null
    Event 'batch-begin' '' "$($keys.Count) keys; fail stops batch; m10 app-direct; OnDemand"
    foreach($key in $keys) {
        $entry=ManifestFor $key
        $null=$key -match $keyPattern
        $impl=$Matches[1];$workers=$Matches[2];$rate=$Matches[3];$rep=$Matches[4]
        $checkpoint="$prefix-$key-complete.json"
        if(Test-Path $checkpoint) {Event 'skip-complete' $key 'existing checkpoint';continue}
        if($rate -eq '1600') {CheckBridge}
        if((Get-Date).ToUniversalTime().AddMinutes(42) -gt $deadline) {throw 'batch wall-clock cannot cover another bounded round'}
        $stamp=Get-Date -Format yyMMdd
        SaveStatus 'running' $key 'round runner owns monitoring, final collection and cleanup'
        Event 'round-begin' $key "stamp=$stamp; impl=$impl; threads=200; workers=$workers; rate=$rate; rep=$rep"
        $arguments=@('-ExecutionPolicy','Bypass','-File','scripts/ops/run-arrival-round.ps1','-Manifest',$entry.path,'-Impl',$impl,'-Threads','200','-Parallelism',$workers,'-Issue','502','-Rep',$rep,'-Stamp',$stamp,'-OnDemand')
        # NOTE: 1600건/초 Kafka는 앱 OOM으로 끝날 수 있다. 그것도 관측값이라 -ContinueOnFail이면 기록하고 다음 키로 간다.
        try {CheckedProcess $arguments $key} catch {
            if(-not $ContinueOnFail) {throw}
            Event 'round-failed' $key $_.Exception.Message
            SaveStatus 'between-rounds' $key "failed and recorded: $($_.Exception.Message)"
            continue
        }
        $folder="_docs/reports/raw/$stamp-arrival-$key"
        $summary=Get-Content "$folder/job/summary.json" -Raw|ConvertFrom-Json
        $done=Get-Content "$folder/job/done.json" -Raw|ConvertFrom-Json
        $promPath="_docs/reports/raw/$stamp-prom-$key.json"
        $prom=Get-Content $promPath -Raw|ConvertFrom-Json
        if(-not $summary.sourceValid -or $done.status.state -ne 'complete' -or @($prom.missingHealthyTargets).Count -ne 0 -or @($prom.observationProblems).Count -ne 0) {throw "incomplete round:$key"}
        if(-not(Test-Path "$folder-cleaned.marker")) {throw "round cleanup marker missing:$key"}
        @{utc=(Get-Date).ToUniversalTime().ToString('o');key=$key;stamp=$stamp;folder=$folder;manifestSha256=$entry.sha;answeredPerSec=$summary.answeredPerSec;summarySha256=(Get-FileHash "$folder/job/summary.json" -Algorithm SHA256).Hash.ToLowerInvariant();promSha256=(Get-FileHash $promPath -Algorithm SHA256).Hash.ToLowerInvariant()}|ConvertTo-Json|Set-Content $checkpoint -Encoding UTF8
        Event 'round-complete' $key "answeredPerSec=$($summary.answeredPerSec)"
        SaveStatus 'between-rounds' $key 'validated checkpoint saved'
    }
    SaveStatus 'complete' '' 'all keys complete; report pending'
    Event 'batch-complete' '' 'all keys complete'
} catch {
    Event 'batch-failed' $key $_.Exception.Message
    SaveStatus 'failed' $key $_.Exception.Message
    throw
} finally {
    if($lock) {
        try {
            CheckedProcess @('-ExecutionPolicy','Bypass','-File','scripts/ops/stop-stack.ps1','-OnDemand') 'final-cleanup'
            (Get-Date).ToUniversalTime().ToString('o')|Set-Content $batchMarker -Encoding UTF8
            Event 'cleanup-complete' '' 'IaC shutdown completed'
        } finally {$lock.Dispose()}
    }
}
