<#
#459의 가동시간 가드입니다. 실행자가 늦어져도 이 묶음의 과금 인스턴스를 남기지 않습니다.
상위: 이번 측정 실행자. 하위: 고정 실행 계획·기존 stop-stack.ps1.
단계: 묶음 시작 -> [종료 표식 또는 마감 3분 전 대기] -> 필요한 경우 IaC 정지.
#>
param(
    [string]$PlanPath = '_docs/reports/raw/261106-thread-sweep-plan.json',
    [string]$LogPath = '_docs/reports/raw/261106-thread-sweep-deadline-stop.log'
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
Set-Location $repo
$plan = Get-Content $PlanPath -Raw | ConvertFrom-Json
$stopAt = [DateTime]::Parse($plan.cleanupDeadlineUTC).ToUniversalTime().AddMinutes(-3)
$stopFile = Join-Path $repo 'data/raw/measurement-459-m1-261106/keepalive.stop'
Write-Output "가동시간 가드: $($stopAt.ToString('o')) 에 정리 시작, PID=$PID"
while ([DateTime]::UtcNow -lt $stopAt -and -not (Test-Path -LiteralPath $stopFile)) {
    Start-Sleep -Seconds 30
}
if (Test-Path -LiteralPath $stopFile) { Write-Output '정상 정리 완료 표식 확인'; exit 0 }
Write-Warning '가동시간 상한에 도달했습니다. 측정 묶음의 인스턴스를 IaC로 정지합니다.'
& powershell -ExecutionPolicy Bypass -File scripts/ops/stop-stack.ps1 -OnDemand `
    *> $LogPath
exit $LASTEXITCODE
