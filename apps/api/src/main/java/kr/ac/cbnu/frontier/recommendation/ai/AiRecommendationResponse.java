/**
 * 이 파일은 {@code POST /internal/recommend}의 <b>응답 본문</b>입니다 (contracts/recommend-api.md 5절).
 *
 * <p>상위(호출자): AiRecommendationClient
 * <p>하위(협력 모듈): assembly의 RecommendationItem · RecommendationOutcome · DegradedReason
 * <p>워크플로우 단계: AI 호출 -&gt; [응답 역직렬화] -&gt; RecommendationResult 매핑 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>{@code meta}는 여기까지만 옵니다.</b> 프로바이더 · 토큰 수 · 지연은
 * {@code RecommendationResult}로 넘어가지 않고 로그로만 흐릅니다 (contracts/queue.md 3절).
 * 그래도 이 타입에 두는 이유는, 받아서 버리면 FinOps 리포트가 단가를 곱할 원본이 사라지기
 * 때문입니다 (contracts/recommend-api.md 8절).
 *
 * <p>NOTE: 항목 타입을 {@code assembly}에서 재사용합니다. 내부 계약(6절)과 외부 응답의 필드
 * 구성이 같아서, 따로 두면 의미 없는 매핑 계층이 하나 늘어납니다 — {@code RecommendationResult}가
 * 같은 판단을 이미 했습니다.
 *
 * <p>NOTE: 쓰는 주체는 Python(#88)이고 읽는 주체는 여기(Java)입니다. 계약 스키마에 손으로 맞춘
 * 타입이라 어긋나면 컴파일이 아니라 런타임에 드러납니다 — 그래서 왕복 테스트의 JSON을 계약
 * 문서에서 그대로 복사해 옵니다 (AiRecommendationClientTest).
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import java.util.List;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;

public record AiRecommendationResponse(
        String correlationId,
        RecommendationOutcome outcome,
        String answer,
        List<RecommendationItem> items,
        DegradedReason degradedReason,
        Meta meta) {

    /**
     * 측정 필드입니다 (contracts/recommend-api.md 8절).
     *
     * <p>NOTE: 전부 래퍼 타입입니다. 호출이 없었거나({@code NO_EVIDENCE}) 전부 실패했으면 계약이
     * {@code null}을 싣도록 정해 뒀고, 원시 타입으로 두면 그 {@code null}이 조용히 {@code 0}이나
     * {@code false}가 되어 "호출이 없었다"와 "0토큰이었다"가 같은 값이 됩니다.
     */
    public record Meta(
            String provider,
            String model,
            Integer inputTokens,
            Integer outputTokens,
            String promptVersion,
            Boolean fallbackUsed,
            Integer retrievedCount,
            Integer searchLatencyMs,
            Integer llmLatencyMs) {}
}
