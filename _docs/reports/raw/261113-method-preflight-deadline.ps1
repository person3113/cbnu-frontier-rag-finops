<#
#483 실행 시간 안전장치. 상위: 준비 실행자, 하위: IaC 종료 스크립트.
대화나 주 실행 프로세스와 독립적으로 기다렸다가2시간 상한에서 스택을 종료한다.
완료 표식이 있으면 작업하지 않는다. 다른 스택/계정의 리소스는 건드리지 않는다.
#>
param([switch]$OnDemand, [int]$Attempt=1, [Parameter(Mandatory=$true)][string]$DeadlineUtc)
$repo=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$log="_docs/reports/raw/261113-method-preflight-deadline-a$Attempt.log"
$marker="_docs/reports/raw/261113-method-preflight-cleaned-a$Attempt.marker"
$deadline=[datetime]::Parse($DeadlineUtc).ToUniversalTime()
"started=$((Get-Date).ToUniversalTime().ToString('o')) deadline=$($deadline.ToString('o'))" | Set-Content $log -Encoding UTF8
while ((Get-Date).ToUniversalTime() -lt $deadline) {
    if (Test-Path $marker) { 'cleanup marker received' | Add-Content $log; exit 0 }
    Start-Sleep -Seconds 15
}
'deadline reached: stopping managed stack' | Add-Content $log
$stopArgs=@()
if ($OnDemand) { $stopArgs += '-OnDemand' }
& powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1 @stopArgs *>> $log
exit $LASTEXITCODE
