<#
이 스크립트는 checkpoint.json·quota.json을 읽어 상세 수집 진행 상황을 한 줄 요약으로 보여준다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\show-tour-detail-progress.ps1`
하위(협력 모듈): data/raw/tour/tour-detail/checkpoint.json, data/raw/tour/quota.json
                (batch.collect_tour_detail이 실행마다 남기는 상태 파일)
워크플로우 단계: (스케줄 실행과는 별도 경로) 며칠 돌린 뒤 실제로 이어받고 있는지 한 번에 확인하는 자리 (#99)

NOTE: batch.collect_tour_detail._progress_line과 같은 값을 보여주지만, 배치를 실행하지 않고
      저장된 상태 파일만 읽는다. 수집기 로직을 건드리지 않는 것이 이 이슈의 범위다.
#>

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$CheckpointPath = Join-Path $RepoRoot "data\raw\tour\tour-detail\checkpoint.json"
$QuotaPath = Join-Path $RepoRoot "data\raw\tour\quota.json"

if (-not (Test-Path $CheckpointPath)) {
    Write-Host "아직 상세 수집이 시작되지 않았다: $CheckpointPath 없음"
    exit 0
}

$checkpoint = Get-Content $CheckpointPath -Raw | ConvertFrom-Json
$percent = if ($checkpoint.target_count -gt 0) {
    [math]::Round(100 * $checkpoint.next_index / $checkpoint.target_count, 1)
} else {
    0
}

$quotaLine = "quota_remaining=(quota.json 없음)"
if (Test-Path $QuotaPath) {
    $quota = Get-Content $QuotaPath -Raw | ConvertFrom-Json
    $remaining = [math]::Max($quota.limit - $quota.used, 0)
    $quotaLine = "quota_remaining=$remaining (date=$($quota.date))"
}

Write-Host ("progress {0}/{1} ({2}%) with_overview={3} not_found={4} completed={5} updated_at={6}" -f `
    $checkpoint.next_index, $checkpoint.target_count, $percent, `
    $checkpoint.with_overview, $checkpoint.not_found, $checkpoint.completed, $checkpoint.updated_at)
Write-Host $quotaLine
