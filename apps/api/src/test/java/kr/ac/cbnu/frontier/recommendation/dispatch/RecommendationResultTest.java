/**
 * 이 파일은 결과 메시지의 <b>세 가지 모양</b>이 섞이지 않는지 확인하는 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): dispatch/RecommendationResult · assembly의 outcome · 저하 사유 enum
 * <p>워크플로우 단계: [결과 모양 검사] -&gt; 워커 구현(#27 · #29 · #88) -&gt; 저하 리포트(#37)
 *
 * <p>BUSINESS: {@code NO_EVIDENCE}와 저하가 <b>사용자에게는 똑같이 빈 목록으로 보입니다.</b>
 * 구분은 {@code outcome} 하나가 하고, 이 구분이 흐려지면 #37이 "큐에서 막힌 것"과 "추천할
 * 데이터가 없는 것"을 같은 줄에 세웁니다 ({@code S-03}, contracts/queue.md 4절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import kr.ac.cbnu.frontier.recommendation.assembly.ContentType;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import org.junit.jupiter.api.Test;

class RecommendationResultTest {

    private static final String CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31";

    private static final List<RecommendationItem> ITEMS = List.of(new RecommendationItem(
            "126508", ContentType.TOURIST_SPOT, "국립중앙과학관", "검색된 청크 원문", "대전광역시 유성구 대덕대로 481", null));

    @Test
    void carriesAnswerAndItemsAsOneUnit() {
        RecommendationResult result =
                new RecommendationResult(CORRELATION_ID, RecommendationOutcome.ANSWERED, "답변", ITEMS, null);

        assertThat(result.items()).isEqualTo(ITEMS);
        assertThat(result.degradedReason()).isNull();
    }

    @Test
    void refusesAnAnsweredResultWithNoAnswer() {
        assertThatThrownBy(() ->
                        new RecommendationResult(CORRELATION_ID, RecommendationOutcome.ANSWERED, null, ITEMS, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesTreatingNoEvidenceAsADegradedResponse() {
        // NO_EVIDENCE는 저하가 아니다. 검색은 했는데 근거가 없었던 것이라 사유가 없다 (S-03).
        assertThatThrownBy(() -> new RecommendationResult(
                        CORRELATION_ID,
                        RecommendationOutcome.NO_EVIDENCE,
                        null,
                        List.of(),
                        DegradedReason.AI_PATH_FAILED))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesADegradedResultWithNoReason() {
        assertThatThrownBy(() ->
                        new RecommendationResult(CORRELATION_ID, RecommendationOutcome.DEGRADED, null, ITEMS, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void keepsTheEvidenceOfADegradedResponse() {
        // 200으로 온 저하는 근거가 채워져 있다. 500 뒤의 저하만 비어 있다
        // (contracts/recommend-api.md 10절).
        RecommendationResult degraded = new RecommendationResult(
                CORRELATION_ID, RecommendationOutcome.DEGRADED, null, ITEMS, DegradedReason.AI_PATH_FAILED);

        assertThat(degraded.items()).hasSize(1);
    }
}
