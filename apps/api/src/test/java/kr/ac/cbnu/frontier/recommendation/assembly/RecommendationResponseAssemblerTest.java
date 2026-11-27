/**
 * 이 파일은 응답 조립과 저하 표기가 계약대로 나오는지 확인하는 단위 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): RecommendationResponseAssembler
 * <p>워크플로우 단계: 결과 수신 -> [응답 조립 · 저하 표기 검증] -> HTTP 응답
 *
 * <p>NOTE: 저하 경로는 아직 호출자가 없습니다(#27). 그래도 여기서 고정해 두는 이유는,
 * 저하 표기와 사유별 계측이 큐 구현체가 아니라 이 자리의 책임이라는 것을
 * 코드로 남겨 두기 위해서입니다 (contracts/queue.md 4절).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import org.junit.jupiter.api.Test;

class RecommendationResponseAssemblerTest {

    private final MeterRegistry registry = new SimpleMeterRegistry();
    private final RecommendationResponseAssembler assembler = new RecommendationResponseAssembler(registry);

    @Test
    void noEvidenceIsNotADegradedResponse() {
        RecommendationResponse response = assembler.noEvidence();

        assertThat(response.outcome()).isEqualTo(RecommendationOutcome.NO_EVIDENCE);
        assertThat(response.degradedReason()).isNull();
        assertThat(response.answer()).isNull();
        assertThat(response.items()).isEmpty();
    }

    @Test
    void degradedKeepsTheEvidenceItAlreadyHas() {
        RecommendationItem item =
                new RecommendationItem("126508", ContentType.TOURIST_SPOT, "국립중앙과학관", "청크 원문", null, null);

        RecommendationResponse response = assembler.degraded(DegradedReason.AI_PATH_FAILED, List.of(item));

        assertThat(response.outcome()).isEqualTo(RecommendationOutcome.DEGRADED);
        assertThat(response.degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        assertThat(response.answer()).isNull();
        assertThat(response.items()).containsExactly(item);
    }

    @Test
    void degradedIsCountedByReason() {
        assembler.degraded(DegradedReason.QUEUE_SATURATED, List.of());
        assembler.degraded(DegradedReason.QUEUE_SATURATED, List.of());
        assembler.degraded(DegradedReason.WAIT_TIMEOUT, List.of());

        assertThat(counted(DegradedReason.QUEUE_SATURATED)).isEqualTo(2.0);
        assertThat(counted(DegradedReason.WAIT_TIMEOUT)).isEqualTo(1.0);
    }

    private double counted(DegradedReason reason) {
        return registry.counter(RecommendationMetricNames.DEGRADED, RecommendationMetricNames.TAG_REASON, reason.name())
                .count();
    }
}
