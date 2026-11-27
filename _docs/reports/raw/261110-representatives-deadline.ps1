param(
  [int]$MaxMinutes = 240,
  [string]$StopMarker = "_docs/reports/raw/261110-representatives-keepalive.stop",
  [string]$TriggeredLog = "_docs/reports/raw/261110-representatives-deadline.log"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Continue"
$root = (Resolve-Path (Join-Path $PSScriptRoot "../../..")).Path
$markerPath = Join-Path $root $StopMarker
$logPath = Join-Path $root $TriggeredLog
$deadline = (Get-Date).ToUniversalTime().AddMinutes($MaxMinutes)

"startedAt=$((Get-Date).ToUniversalTime().ToString('o')) deadline=$($deadline.ToString('o'))" | Set-Content -Path $logPath -Encoding UTF8

while ((Get-Date).ToUniversalTime() -lt $deadline) {
  if (Test-Path $markerPath) {
    "stoppedByMarker=$((Get-Date).ToUniversalTime().ToString('o'))" | Add-Content -Path $logPath -Encoding UTF8
    exit 0
  }
  Start-Sleep -Seconds 30
}

"deadlineReached=$((Get-Date).ToUniversalTime().ToString('o')) stopping stack" | Add-Content -Path $logPath -Encoding UTF8
& (Join-Path $root "scripts/ops/stop-stack.ps1") -OnDemand *>> $logPath
