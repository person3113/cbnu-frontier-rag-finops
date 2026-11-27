/**
 * 이 파일은 워커가 돌려주는 <b>결과 메시지</b>입니다. 대기 레지스트리가 이 값으로 대기 객체를
 * 완료시키고, 그 다음 단계가 응답 조립입니다.
 *
 * <p>상위(호출자): 각 구현체의 결과 수신 지점(자체 큐 워커 · Kafka reply 컨슈머)
 * <p>하위(협력 모듈): assembly의 RecommendationOutcome · DegradedReason · RecommendationItem
 * <p>워크플로우 단계: 워커 처리 -&gt; [결과 메시지 생성] -&gt; 대기 객체 완료 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>측정값을 싣지 않습니다.</b> 토큰 수 · 프로바이더 · 지연 같은 값은 AI 호출
 * 계약의 {@code meta}에 있고(contracts/recommend-api.md 8절) 워커가 <b>메트릭과 로그로만</b>
 * 흘립니다. 결과 객체는 응답을 만드는 데 필요한 것만 갖습니다 (contracts/queue.md 3절).
 *
 * <p>NOTE: 항목 타입을 {@code assembly}에서 재사용합니다. 필드 구성이 계약상 같아서
 * (contracts/recommend-api.md 6절) 따로 두면 의미 없는 매핑 계층이 하나 늘어납니다.
 * 나눠야 할 이유가 드러나면 그때 쪼갭니다.
 *
 * <p>NOTE: {@code NO_EVIDENCE}는 저하가 아닙니다. 세 {@code outcome}의 조합 규칙을 생성자가
 * 강제하는 이유는, 이 구분이 흐려지면 #37이 "큐에서 막힌 것"과 "추천할 데이터가 없는 것"을
 * 같은 줄에 세우기 때문입니다 ({@code S-03}, contracts/recommend-api.md 7절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import java.util.List;
import java.util.Objects;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;

public record RecommendationResult(
        String correlationId,
        RecommendationOutcome outcome,
        String answer,
        List<RecommendationItem> items,
        DegradedReason degradedReason) {

    public RecommendationResult {
        Objects.requireNonNull(correlationId, "correlationId");
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(items, "items");
        items = List.copyOf(items);
        requireShapeOf(outcome, answer, items, degradedReason);
    }

    /**
     * AI 호출 자체가 성립하지 않은 요청의 결과를 만듭니다 — 근거 항목이 <b>비는</b> 저하입니다.
     *
     * <p>BUSINESS: 이 팩터리가 한 곳에 있어야 세 구현체가 같은 모양의 저하를 냅니다. 각자
     * 조립하면 {@code items}가 어느 arm에서만 비는 일이 생기고, 그 차이는 #37이 저하를 사유별로
     * 분해할 때 <b>사유가 아니라 구현체의 차이</b>로 나타납니다 (contracts/recommend-api.md 10절).
     *
     * @param correlationId 실패한 작업의 짝짓기 키. 재시도해도 바뀌지 않은 그 값입니다
     */
    public static RecommendationResult aiPathFailed(String correlationId) {
        return new RecommendationResult(
                correlationId, RecommendationOutcome.DEGRADED, null, List.of(), DegradedReason.AI_PATH_FAILED);
    }

    private static void requireShapeOf(
            RecommendationOutcome outcome, String answer, List<RecommendationItem> items, DegradedReason reason) {
        switch (outcome) {
            case ANSWERED -> {
                require(answer != null, "ANSWERED 에는 answer 가 있어야 한다");
                require(reason == null, "ANSWERED 는 저하가 아니라 degradedReason 이 없다");
            }
            case NO_EVIDENCE -> {
                require(answer == null, "NO_EVIDENCE 에는 answer 가 없다");
                require(items.isEmpty(), "NO_EVIDENCE 의 근거 항목은 빈 목록이다");
                require(reason == null, "NO_EVIDENCE 는 저하가 아니라 degradedReason 이 없다 (S-03)");
            }
            case DEGRADED -> {
                require(answer == null, "DEGRADED 는 답변을 포기한 것이라 answer 가 없다");
                require(reason != null, "DEGRADED 에는 사유가 있어야 한다 — 없으면 #37이 저하를 분해할 수 없다");
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}
