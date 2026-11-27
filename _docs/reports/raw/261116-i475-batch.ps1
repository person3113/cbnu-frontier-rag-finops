<#
#475의 승인된 신규 4회(p20, p80 x inmemory, kafka)를 기존 실행기로 직렬 실행하는 실행 기록이다.
상위: 본 측정 실행자. 하위: m9 manifest(8081 관측 분리), 회차 실행기, S3 원본, IaC 종료 장치.
고정 입력/한도 -> 회차 -> 원본 검증 -> 체크포인트. 실패하면 후속 회차를 시작하지 않는다.
모델 대화와 별개로 로그를 남긴다. 재실행 시 완료 기록만 건너뛰며 실패 키는 재전송하지 않는다.
#>
param([switch]$DryRun)
$ErrorActionPreference='Stop'
# NOTE: PS7에서 Start-Process한 PS5는 PS7 모듈 경로를 물려받아 Get-FileHash를 잃는다.
# 이 프로세스와 자식에만 Windows PowerShell 모듈 경로를 적용한다.
if($PSVersionTable.PSVersion.Major -eq 5) {
    $env:PSModulePath="$env:USERPROFILE\Documents\WindowsPowerShell\Modules;$env:ProgramFiles\WindowsPowerShell\Modules;$PSHOME\Modules"
    Import-Module "$PSHOME/Modules/Microsoft.PowerShell.Utility/Microsoft.PowerShell.Utility.psd1" -Force
}
$repo=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$env:PYTHONIOENCODING='utf-8'
$env:AWS_PAGER=''
$env:TF_VAR_availability_zone='ap-northeast-2b'
$prefix='_docs/reports/raw/261116-i475'
$manifest='_docs/reports/raw/261113-zero-manifest-m9-mgmt8081.json'
$plan=Get-Content '_docs/reports/raw/261116-i475-ondemand-plan.json' -Raw -Encoding UTF8|ConvertFrom-Json
$pinned='0c8c3ffcbf1098ac524ef0757dd837676742a0f53bf763e66ac5a7739edcf659'
$keys=@($plan.mainRoundKeys)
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
    # NOTE: PS5는 Handle을 먼저 열지 않으면 종료 후 ExitCode가 null이다. 0/7 실검증으로 고정했다.
    $retainedHandle=$process.Handle
    # NOTE: -Wait는 종료 장치까지 포함한 프로세스 트리를 기다린다. 직접 실행기 종료만 기다린다.
    $process.WaitForExit()
    if ($process.ExitCode -ne 0) {throw "$Name failed:exit=$($process.ExitCode)"}
}
if ((Get-FileHash $manifest -Algorithm SHA256).Hash.ToLowerInvariant() -ne $pinned) {throw '고정 manifest가 바뀌었다.'}
if($plan.purchase -ne 'OnDemand' -or $plan.cost.monthCeilingKrw -ne 50000) {throw '승인된 온디맨드/월5만원 계획이 아니다.'}
if ($keys.Count -ne 4) {throw '4개 고정 키가 아니다.'}
foreach($reused in @($plan.reusedFrom474)) {
    $rPath="_docs/reports/raw/261113-i474-$reused-complete.json"
    if(-not(Test-Path $rPath)) {throw "재사용할 #474 체크포인트가 없다: $reused"}
    $rSaved=Get-Content $rPath -Raw|ConvertFrom-Json
    if($rSaved.manifestSha256 -ne $pinned) {throw "재사용 체크포인트 manifest 불일치: $reused"}
}
if ($DryRun) {
    foreach($key in $keys) {
        if($key -notmatch '^dx-(inmemory|kafka)-t200-p(20|80)-rps300-obs1-imp0-r([12])$') {throw "Unexpected key:$key"}
        if(Test-Path "$prefix-$key-complete.json") {
            $saved=Get-Content "$prefix-$key-complete.json" -Raw|ConvertFrom-Json
            if($saved.manifestSha256 -ne $pinned) {throw "checkpoint manifest mismatch:$key"}
            Write-Host "completed key skipped:$key";continue
        }
        & $python scripts/measure/diag_manifest.py budget --issue 475 --round-key $key --arrival-rate 300 --duration-sec 870
        if($LASTEXITCODE -ne 0){throw "budget:$key"}
    }
    Write-Host 'Remaining fixed keys: valid; completed keys skipped; no infrastructure or requests started'
    exit 0
}
try {
    $lock=[IO.File]::Open((Join-Path $repo "$prefix-batch.lock"),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
    $usedSeconds=0.0;$opened=$null
    if(Test-Path "$prefix-progress.jsonl") {
        foreach($event in (Get-Content "$prefix-progress.jsonl"|ForEach-Object {$_|ConvertFrom-Json})) {
            if($event.phase -eq 'batch-begin') {
                if($null -ne $opened) {throw 'prior batch has no cleanup record; recover originals and shutdown first'}
                $opened=[datetime]::Parse($event.utc).ToUniversalTime()
            } elseif($event.phase -eq 'cleanup-complete' -and $null -ne $opened) {
                $usedSeconds+=([datetime]::Parse($event.utc).ToUniversalTime()-$opened).TotalSeconds
                $opened=$null
            }
        }
        if($null -ne $opened) {throw 'prior batch has no cleanup record; recover originals and shutdown first'}
    }
    # BUSINESS: 정리된 실행 사이의 대기 시간은 가동 시간이 아니다. 재개 시 남은 가동 한도만 쓴다.
    $begin=(Get-Date).ToUniversalTime()
    $deadline=$begin.AddSeconds(10800-$usedSeconds)
    @{utc=$begin.ToString('o');deadline=$deadline.ToString('o');previousActiveSeconds=$usedSeconds;manifestSha256=$pinned;pid=$PID}|ConvertTo-Json|Set-Content "$prefix-start-$PID.json" -Encoding UTF8
    $guard=@('-ExecutionPolicy','Bypass','-File','scripts/ops/stack-deadline.ps1','-DeadlineUtc',$deadline.ToString('o'),'-Marker',$batchMarker,'-Log',"$prefix-batch-$PID-deadline.log",'-OnDemand')
    Start-Process powershell -ArgumentList $guard -WindowStyle Hidden|Out-Null
    Event 'batch-begin' '' '4 new attempts maximum (reusing 2 p40 rounds from #474); fail stops batch; fixed m9 (mgmt8081); all OnDemand; monthly50000KRW'
    foreach($key in $keys) {
        $checkpoint="$prefix-$key-complete.json"
        if(Test-Path $checkpoint) {
            $saved=Get-Content $checkpoint -Raw|ConvertFrom-Json
            if($saved.manifestSha256 -ne $pinned) {throw "checkpoint manifest mismatch:$key"}
            foreach($pair in @(@("$($saved.folder)/job/summary.json",$saved.summarySha256),@("$($saved.folder)/job/done.json",$saved.doneSha256),@("_docs/reports/raw/$($saved.stamp)-prom-$key.json",$saved.promSha256))) {
                if((Get-FileHash $pair[0] -Algorithm SHA256).Hash.ToLowerInvariant() -ne $pair[1]) {throw "checkpoint source changed:$key"}
            }
            Event 'skip-complete' $key 'existing validated checkpoint hashes match';continue
        }
        if((Get-Date).ToUniversalTime().AddMinutes(42) -gt $deadline) {throw '3-hour budget cannot cover another bounded round'}
        if((Get-FileHash $manifest -Algorithm SHA256).Hash.ToLowerInvariant() -ne $pinned) {throw 'manifest changed during batch'}
        $cost=$plan.cost
        $upper=[math]::Ceiling(($cost.allSevenHostsHourlyUsd*3+$cost.ancillaryUsd)*$cost.fx*$cost.contingency)
        if($upper -gt $cost.additionalKrw -or $cost.observedNovemberGrossUsd*$cost.fx+$cost.otherReservedKrw+$cost.preparationKrw+$upper -gt $cost.monthCeilingKrw) {throw 'cost exceeds approved OnDemand guardrail'}
        $entries=Get-Content '_docs/reports/raw/diag-ledger.jsonl'|ForEach-Object {$_|ConvertFrom-Json}
        if($entries|Where-Object {$_.roundKey -eq $key -and -not $_.smoke}) {throw "attempt already recorded; recover existing originals:$key"}
        if($key -notmatch '^dx-(inmemory|kafka)-t200-p(20|80)-rps300-obs1-imp0-r([12])$') {throw "Unexpected key:$key"}
        $impl=$Matches[1];$workers=$Matches[2];$rep=$Matches[3]
        $stamp=Get-Date -Format yyMMdd
        $oldMarker="_docs/reports/raw/$stamp-arrival-$key-cleaned.marker"
        if(Test-Path -LiteralPath $oldMarker) {
            Move-Item -LiteralPath $oldMarker -Destination "$prefix-$key-prior-cleanup-$PID.marker"
        }
        SaveStatus 'running' $key 'existing round runner owns monitoring, final collection and cleanup'
        Event 'round-begin' $key "stamp=$stamp; impl=$impl; threads=200; workers=$workers; rep=$rep"
        $arguments=@('-ExecutionPolicy','Bypass','-File','scripts/ops/run-arrival-round.ps1','-Manifest',$manifest,'-Impl',$impl,'-Threads','200','-Parallelism',$workers,'-Issue','475','-Rep',$rep,'-Stamp',$stamp,'-OnDemand')
        CheckedProcess $arguments $key
        $folder="_docs/reports/raw/$stamp-arrival-$key"
        $summary=Get-Content "$folder/job/summary.json" -Raw|ConvertFrom-Json
        $done=Get-Content "$folder/job/done.json" -Raw|ConvertFrom-Json
        $promPath="_docs/reports/raw/$stamp-prom-$key.json"
        $prom=Get-Content $promPath -Raw|ConvertFrom-Json
        if(-not $summary.sourceValid -or $done.status.state -ne 'complete' -or @($prom.missingHealthyTargets).Count -ne 0 -or @($prom.observationProblems).Count -ne 0) {throw "incomplete round:$key"}
        if(-not(Test-Path "$folder-cleaned.marker")) {throw "round cleanup marker missing:$key"}
        @{utc=(Get-Date).ToUniversalTime().ToString('o');key=$key;stamp=$stamp;folder=$folder;manifestSha256=$pinned;summarySha256=(Get-FileHash "$folder/job/summary.json" -Algorithm SHA256).Hash.ToLowerInvariant();doneSha256=(Get-FileHash "$folder/job/done.json" -Algorithm SHA256).Hash.ToLowerInvariant();promSha256=(Get-FileHash $promPath -Algorithm SHA256).Hash.ToLowerInvariant()}|ConvertTo-Json|Set-Content $checkpoint -Encoding UTF8
        Event 'round-complete' $key 'source, before/after inputs, host, Prom and cleanup passed'
        SaveStatus 'between-rounds' $key 'validated checkpoint saved'
    }
    SaveStatus 'complete' '' '4 validated new rounds (+ 2 reused p40 rounds); report and final review pending'
    Event 'batch-complete' '' 'all 4 new keys complete'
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
