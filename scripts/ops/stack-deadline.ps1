<#
유한 진단 작업의 독립 종료 장치. 상위: 작업 실행기, 하위: stop-stack IaC.
대화/주 실행기와 별개로 기다리며 완료 표식이 없으면 정해진 시각에 관리 스택을 종료한다.
#>
param([Parameter(Mandatory=$true)][string]$DeadlineUtc,
      [Parameter(Mandatory=$true)][string]$Marker,
      [Parameter(Mandatory=$true)][string]$Log,
      [switch]$OnDemand)
$repo=(Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
Set-Location $repo
foreach ($path in @($Marker,$Log)) {
    $absolute=$ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($path)
    if (-not $absolute.StartsWith($repo+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)) {throw '종료 장치 경로는 저장소 안이어야 한다.'}
}
$deadline=[datetime]::Parse($DeadlineUtc).ToUniversalTime()
"deadline=$($deadline.ToString('o'))" | Set-Content $Log -Encoding UTF8
while ((Get-Date).ToUniversalTime() -lt $deadline) {
    if (Test-Path -LiteralPath $Marker) {'cleanup marker received'|Add-Content $Log;exit 0}
    Start-Sleep -Seconds 10
}
'deadline reached'|Add-Content $Log
$env:TF_CLI_ARGS_apply='-lock-timeout=180s'
$mode=@();if ($OnDemand) {$mode+='-OnDemand'}
& powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1 @mode *>> $Log
exit $LASTEXITCODE
