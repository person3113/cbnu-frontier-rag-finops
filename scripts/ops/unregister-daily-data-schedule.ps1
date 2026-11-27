<#
이 스크립트는 register-daily-data-schedule.ps1이 등록한 작업 스케줄러 항목을 해제한다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\unregister-daily-data-schedule.ps1`
하위(협력 모듈): Windows 작업 스케줄러
워크플로우 단계: (스케줄 등록의 역방향) 수집·정제 자동 실행을 멈춘다

NOTE: run-daily-data-pipeline.ps1 파일 자체는 지우지 않는다. 로그·상태 파일과 별개로,
      필요하면 register 스크립트로 다시 등록할 수 있게 남겨 둔다.

NOTE: #99가 쓰던 옛 이름(`CBNU-TourDetailCollect`)도 같이 지운다. 이름이 바뀐 게 #267이라,
      그 전에 등록해 둔 사람의 PC에는 두 작업이 남아 있을 수 있다.
#>

$ErrorActionPreference = "Stop"

$TaskNames = @("CBNU-DailyDataPipeline", "CBNU-TourDetailCollect")

foreach ($taskName in $TaskNames) {
    if (Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $taskName -Confirm:$false
        Write-Host "해제됨: $taskName"
    } else {
        Write-Host "등록된 작업이 없다: $taskName"
    }
}
