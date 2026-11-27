/**
 * 이 파일은 추천 결과를 외부 응답 본문으로 조립하고 저하 사유를 표기합니다.
 *
 * <p>상위(호출자): recommendation.web의 RecommendationDeferredResults
 * <p>하위(협력 모듈): RecommendationResponse 등 외부 응답 DTO · Micrometer MeterRegistry
 * <p>워크플로우 단계: 결과 수신 -> [응답 조립 · 저하 표기 · 저하 계측] -> HTTP 응답
 *
 * <p>NOTE: 저하 표기가 이 한 곳인 이유는, 큐 구현체가 각자 사용자 응답을 만들기 시작하면
 * 두 구현의 응답이 갈려 K-7 비교가 기울기 때문입니다 (contracts/queue.md 4절).
 *
 * <p>NOTE: 항목 내용에는 손대지 않습니다. 여기가 하는 일은 {@code outcome}과
 * {@code degradedReason}을 붙이는 포장까지입니다 — 재가공하면 {@code S-02} 검증의 대조
 * 원본이 사라집니다 (contracts/recommend-public-api.md 6절).
 *
 * <p>NOTE: 세 메서드 전부 {@code RecommendationDeferredResults} 한 곳에서만 불립니다(#130).
 * 저하를 만드는 계층이 자기 응답 형태를 직접 만들지 못하게 하려는 것이고, 그래서
 * {@code dispatch}의 구현체 셋은 이 타입을 아예 참조하지 않습니다.
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import org.springframework.stereotype.Component;

@Component
public class RecommendationResponseAssembler {

    private final MeterRegistry meterRegistry;

    public RecommendationResponseAssembler(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    /**
     * 답변이 만들어진 정상 결과를 응답으로 조립합니다.
     *
     * @param answer LLM이 생성한 답변 한 단락. {@code null}이 아니어야 합니다
     * @param items 답변의 근거 항목 1~5건 (SPEC.md {@code S-01})
     */
    public RecommendationResponse answered(String answer, List<RecommendationItem> items) {
        return new RecommendationResponse(RecommendationOutcome.ANSWERED, answer, List.copyOf(items), null);
    }

    /**
     * 근거를 찾지 못한 결과를 응답으로 조립합니다.
     *
     * <p>저하가 아니므로 {@code degradedReason}이 없습니다. 검색은 했고 LLM은 호출하지
     * 않았습니다 (SPEC.md {@code S-03}).
     */
    public RecommendationResponse noEvidence() {
        return new RecommendationResponse(RecommendationOutcome.NO_EVIDENCE, null, List.of(), null);
    }

    /**
     * 답변을 포기한 저하 결과를 응답으로 조립하고 사유별로 계측합니다.
     *
     * @param reason 저하 사유. 메트릭 태그와 응답 본문이 같은 값을 씁니다
     * @param items 손에 남아 있는 근거 항목. 큐 포화·대기 초과처럼 아무것도 없으면 빈 목록입니다
     */
    public RecommendationResponse degraded(DegradedReason reason, List<RecommendationItem> items) {
        // 저하 응답 수를 사유별로 센다 (ARCHITECTURE.md 8절). K-1 에러율과 섞지 않으려면
        // 저하가 200으로 나가는 이 자리에서 세는 수밖에 없다 — HTTP 상태로는 구분되지 않는다.
        meterRegistry
                .counter(RecommendationMetricNames.DEGRADED, RecommendationMetricNames.TAG_REASON, reason.name())
                .increment();
        return new RecommendationResponse(RecommendationOutcome.DEGRADED, null, List.copyOf(items), reason);
    }
}
