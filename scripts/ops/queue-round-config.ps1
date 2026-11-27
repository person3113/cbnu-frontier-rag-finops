<#
진단 회차의 고정 지연 설정을 만들고 부하 전 실제 적용값을 검사한다 (#481).
상위: run-queue-round.ps1. 하위: round_snapshot.py의 applied 설정.
단계: 실행 입력 -> 부팅 노브 -> 스냅샷 대조 -> 부하 허용.
제품 기본값은 유지하며, manifest와 어긋난 모드로 부하를 걸지 않는다.
#>
function Get-FixedDelayKnobs {
    param([bool]$Enabled, [ValidateRange(1, 2147483647)][int]$LatencyMs = 1100)
    if ($Enabled) {
        return @('AI_FIXED_DELAY_ENABLED=true', "AI_FIXED_DELAY_MS=$LatencyMs", 'RECOMMENDATION_AI_CIRCUIT_ENABLED=false')
    }
    return @('AI_FIXED_DELAY_ENABLED=false')
}

function Assert-FixedDelayConfig {
    param($Applied, [bool]$Enabled, [int]$LatencyMs = 1100)
    if ($Enabled) {
        if ($Applied.aiFixedDelay.enabled -ne 'true' -or "$($Applied.aiFixedDelay.latency_ms)" -ne "$LatencyMs" -or $Applied.aiCircuit.enabled -ne 'false') {
            throw 'AI 고정 지연 모드·지연·서킷 실제 설정이 요청과 다르다. 부하를 걸지 않는다.'
        }
    } elseif ($Applied.aiFixedDelay.enabled -eq 'true') {
        throw '요청하지 않은 AI 고정 지연 모드가 켜져 있다. 부하를 걸지 않는다.'
    }
}
