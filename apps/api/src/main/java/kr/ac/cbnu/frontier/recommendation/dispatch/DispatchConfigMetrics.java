/**
 * 이 파일은 기동에 적용된 큐 설정을 측정 원본에 남기는 계측 지점입니다.
 *
 * <p>상위(호출자): config/DispatchConfig(기동 시 1회 등록)
 * <p>하위(협력 모듈): DispatchProperties(적용값) · Micrometer 레지스트리 ·
 * observability/RecommendationMetricNames(이름)
 * <p>워크플로우 단계: [앱 조립 · 적용 설정 계측] -&gt; {@code /actuator/prometheus} 노출 -&gt;
 * 회차 스냅샷(#210) -&gt; 부하 테스트 · 큐 비교 리포트
 *
 * <p>BUSINESS: <b>회차 스냅샷의 입력이라 설정 파일이 아니라 측정 원본에서 확인돼야 합니다.</b>
 * {@code env} · {@code configprops}는 설정값과 비밀을 그대로 뱉어 닫아 뒀으므로(#109), 적용값을
 * 사후에 되짚을 수단이 이 지표뿐입니다. 없으면 {@code K-7}이 비교하는 두 회차가 같은 노브로
 * 돌았다는 근거가 남지 않습니다 (contracts/load-test.md 7절, ARCHITECTURE.md 8절).
 *
 * <p>BUSINESS: <b>구현이 읽지 않는 키는 라벨을 비웁니다.</b> {@code blocking}에는 큐가 없어
 * {@code parallelism} · {@code capacity} · {@code retry} · {@code dlq-capacity}를 읽는 코드가
 * 없는데, 설정에 값이 있다는 이유로 채우면 리포트에서 "용량 {@code 0}인 큐" 같은 있지도 않은
 * 조건으로 읽힙니다 (contracts/load-test.md 3절).
 *
 * <p>NOTE: 값은 항상 {@code 1}이고 정보는 라벨에 있습니다. AI 서버의
 * {@code recommendation_llm_config_info}(#175) · {@code recommendation_embedding_config_info}
 * (#177)와 같은 모양이고 같은 이유입니다 — 두 서버의 원본을 같은 방식으로 읽습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.util.Locale;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;

public final class DispatchConfigMetrics {

    /** 읽지 않는 키의 라벨 값. 빈 문자열이라 Prometheus에서는 라벨이 없는 것과 같게 읽힙니다. */
    private static final String UNUSED = "";

    /**
     * 적용된 큐 설정을 라벨로 싣는 Gauge를 등록합니다 — 기동 시 1회입니다.
     *
     * @param dispatch 기동에 적용된 {@code recommendation.dispatch.*}. 값의 확정 시점은 #212라,
     *     회차 간 비교가 나중에 "그때 이 값이 얼마였나"를 묻습니다
     * @param meterRegistry 노출 레지스트리. Prometheus 쪽에서 이름이
     *     {@code recommendation_dispatch_config_info}로 나옵니다
     */
    public DispatchConfigMetrics(DispatchProperties dispatch, MeterRegistry meterRegistry) {
        Gauge.builder(RecommendationMetricNames.DISPATCH_CONFIG_INFO, () -> 1)
                .description("기동에 적용된 큐 설정 (회차 스냅샷의 입력). 값은 항상 1이고 정보는 라벨에 있다")
                .tags(labelsOf(dispatch))
                .register(meterRegistry);
    }

    private static Tags labelsOf(DispatchProperties dispatch) {
        // 세 구현이 모두 읽는 것들. 대기 예산은 컨트롤러(DeferredResult)와 AI 클라이언트가
        // 구현체와 무관하게 쓰므로 impl과 상관없이 값이 있다.
        Tags common = Tags.of(
                RecommendationMetricNames.TAG_IMPL,
                dispatch.impl().name().toLowerCase(Locale.ROOT),
                RecommendationMetricNames.TAG_WAIT_TIMEOUT,
                dispatch.waitTimeout().toString(),
                RecommendationMetricNames.TAG_AI_REQUEST_TIMEOUT,
                dispatch.aiRequestTimeout().toString());
        return common.and(queueLabelsOf(dispatch));
    }

    /**
     * 큐 노브 라벨을 구현별로 만듭니다. 어느 키가 어느 구현에 대응하는지는
     * contracts/queue.md 6절의 표가 이미 정해 뒀고, 여기서 새로 정하지 않습니다.
     */
    private static Tags queueLabelsOf(DispatchProperties dispatch) {
        return switch (dispatch.impl()) {
            case INMEMORY ->
                Tags.of(
                        RecommendationMetricNames.TAG_PARALLELISM,
                        String.valueOf(dispatch.parallelism()),
                        RecommendationMetricNames.TAG_CAPACITY,
                        String.valueOf(dispatch.capacity()),
                        RecommendationMetricNames.TAG_RETRY,
                        String.valueOf(dispatch.retry()),
                        RecommendationMetricNames.TAG_DLQ_CAPACITY,
                        String.valueOf(dispatch.dlqCapacity()));
            // NOTE: Kafka는 로그가 디스크라 bounded queue와 같은 자리에서 백프레셔가 걸리지 않고
            //       DLQ도 별도 토픽이라, 두 키가 대응하지 않는다(contracts/queue.md 6절).
            //       구현체는 #29이고, 그때 이 분기가 실제 코드와 맞는지 같이 본다.
            case KAFKA ->
                Tags.of(
                        RecommendationMetricNames.TAG_PARALLELISM,
                        String.valueOf(dispatch.parallelism()),
                        RecommendationMetricNames.TAG_CAPACITY,
                        UNUSED,
                        RecommendationMetricNames.TAG_RETRY,
                        String.valueOf(dispatch.retry()),
                        RecommendationMetricNames.TAG_DLQ_CAPACITY,
                        UNUSED);
            // 큐가 없는 기준선이라 네 키를 읽는 코드가 하나도 없다 (#35 arm A · B).
            case BLOCKING ->
                Tags.of(
                        RecommendationMetricNames.TAG_PARALLELISM,
                        UNUSED,
                        RecommendationMetricNames.TAG_CAPACITY,
                        UNUSED,
                        RecommendationMetricNames.TAG_RETRY,
                        UNUSED,
                        RecommendationMetricNames.TAG_DLQ_CAPACITY,
                        UNUSED);
        };
    }
}
