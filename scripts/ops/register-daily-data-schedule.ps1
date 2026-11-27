<#
이 스크립트는 scripts/ops 계층에서 일일 데이터 파이프라인의 "매일 실행"을 Windows 작업
스케줄러에 등록하는 역할을 한다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\register-daily-data-schedule.ps1`
하위(협력 모듈): run-daily-data-pipeline.ps1(실제 실행 래퍼), Windows 작업 스케줄러
워크플로우 단계: [스케줄 등록] -> 매일 00:05 트리거 -> run-daily-data-pipeline.ps1
                 -> 관광지 상세 수집 -> 행사 스냅샷 재수집 -> 정제

BUSINESS: EC2 상시 가동 대신 로컬 스케줄을 쓰는 이유는 #99 본문·ADR-003 참고. StartWhenAvailable이
          "PC가 꺼져 있어 실행 시각을 놓쳐도 다음 기동 때 그날 몫이 돈다"는 완료 조건의 실제 구현이다.

NOTE: 작업 이름이 #99의 `CBNU-TourDetailCollect`에서 바뀌었다(#267). 스케줄이 하는 일이
      수집 하나에서 셋으로 늘었기 때문이다. 옛 이름으로 남아 있는 작업은 이제 없는 파일을
      가리키므로 등록 전에 먼저 지운다 — 남겨 두면 매일 조용히 실패한다.
#>

$ErrorActionPreference = "Stop"

$TaskName = "CBNU-DailyDataPipeline"
$LegacyTaskName = "CBNU-TourDetailCollect"
$RunnerPath = Join-Path $PSScriptRoot "run-daily-data-pipeline.ps1"

if (Get-ScheduledTask -TaskName $LegacyTaskName -ErrorAction SilentlyContinue) {
    Unregister-ScheduledTask -TaskName $LegacyTaskName -Confirm:$false
    Write-Host "옛 작업 해제됨: $LegacyTaskName (#267에서 $TaskName 으로 대체)"
}

$action = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$RunnerPath`""

# KST 자정에 일일 한도가 초기화되므로(batch.state) 00:05를 첫 시도 시각으로 둔다.
$trigger = New-ScheduledTaskTrigger -Daily -At 00:05

# StartWhenAvailable: 트리거 시각에 PC가 꺼져 있었으면 다음 부팅/로그온 때 곧바로 실행한다.
# ExecutionTimeLimit: 뒤에 붙은 두 단계는 행사 2콜과 로컬 정제 1.7초라 상한에 영향이 없다.
# 여유는 여전히 상세 수집의 네트워크 재시도를 위한 것이다.
$settings = New-ScheduledTaskSettingsSet `
    -StartWhenAvailable `
    -DontStopOnIdleEnd `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Description "매일 00:05에 관광지 상세 수집(#54) · 행사 스냅샷 재수집(#56) · 정제(#55)를 이어서 돌린다 (#99, #267)." `
    -Force | Out-Null

Write-Host "등록됨: $TaskName (매일 00:05, 놓치면 다음 기동 때 실행)"
