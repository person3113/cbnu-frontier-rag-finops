/**
 * 이 파일은 기동에 적용된 <b>서킷 설정</b>을 측정 원본에 남기는 계측 지점입니다.
 *
 * <p>상위(호출자): config/AiConfig(기동 시 1회 등록)
 * <p>하위(협력 모듈): AiProperties.Circuit(적용값) · Micrometer 레지스트리 ·
 * observability/RecommendationMetricNames(이름)
 * <p>워크플로우 단계: [앱 조립 · 적용 설정 계측] -&gt; {@code /actuator/prometheus} 노출 -&gt;
 * 회차 스냅샷(#210) -&gt; 장애 주입 리포트(#37)
 *
 * <p>BUSINESS: <b>{@code enabled=false}로 돈 회차가 #37의 대조군입니다.</b> 스냅샷에 그 사실이
 * 남지 않으면 "서킷이 있어서 살아남았다"를 비교할 상대가 원본에 없습니다. {@code env} ·
 * {@code configprops}를 닫아 뒀으므로(#109) 적용값을 사후에 되짚을 수단이 이 지표뿐입니다.
 *
 * <p>BUSINESS: <b>{@code recommendation.dispatch.config.info}에 얹지 않고 별도로 둡니다.</b>
 * 그 라벨은 큐 노브로 고정돼 있고 서킷 키는 접두사부터 {@code recommendation.ai.*}로 다릅니다 —
 * 한 지표에 섞으면 "이것도 라벨에 들어가나"를 매 회차 다시 논의하게 됩니다
 * (contracts/queue.md 11.6).
 *
 * <p>NOTE: 임계값은 <b>전부 잠정치</b>입니다(contracts/queue.md 10절). 실측 조정이 #205 · #37이라,
 * 회차 결과가 그 숫자의 함수인지 아닌지를 나중에 따지려면 회차마다 적용값이 같이 남아야 합니다.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;

public final class AiCircuitConfigMetrics {

    /**
     * 적용된 서킷 설정을 라벨로 싣는 Gauge를 등록합니다 — 기동 시 1회입니다.
     *
     * @param circuit 기동에 적용된 {@code recommendation.ai.circuit.*}
     * @param meterRegistry 노출 레지스트리. Prometheus 쪽에서 이름이
     *     {@code recommendation_ai_circuit_config_info}로 나옵니다
     */
    public AiCircuitConfigMetrics(AiProperties.Circuit circuit, MeterRegistry meterRegistry) {
        Gauge.builder(RecommendationMetricNames.AI_CIRCUIT_CONFIG_INFO, () -> 1)
                .description("기동에 적용된 AI 호출 서킷 설정. 값은 항상 1이고 정보는 라벨에 있다")
                .tags(labelsOf(circuit))
                .register(meterRegistry);
    }

    private static Tags labelsOf(AiProperties.Circuit circuit) {
        return Tags.of(
                RecommendationMetricNames.TAG_CIRCUIT_ENABLED,
                String.valueOf(circuit.enabled()),
                RecommendationMetricNames.TAG_FAILURE_RATE_THRESHOLD,
                String.valueOf(circuit.failureRateThreshold()),
                RecommendationMetricNames.TAG_MINIMUM_NUMBER_OF_CALLS,
                String.valueOf(circuit.minimumNumberOfCalls()),
                RecommendationMetricNames.TAG_SLIDING_WINDOW_SIZE,
                String.valueOf(circuit.slidingWindowSize()),
                RecommendationMetricNames.TAG_WAIT_DURATION_IN_OPEN_STATE,
                circuit.waitDurationInOpenState().toString(),
                RecommendationMetricNames.TAG_PERMITTED_CALLS_IN_HALF_OPEN,
                String.valueOf(circuit.permittedCallsInHalfOpen()));
    }
}
