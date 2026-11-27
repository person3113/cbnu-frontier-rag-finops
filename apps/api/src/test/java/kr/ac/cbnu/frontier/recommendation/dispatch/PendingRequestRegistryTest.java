/**
 * 이 파일은 <b>correlation ID 매칭과 누수</b>를 고정하는 대기 레지스트리 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): dispatch/PendingRequestRegistry · Micrometer SimpleMeterRegistry
 * <p>워크플로우 단계: [대기 등록 · 완료 · 제거 검사] -&gt; 큐 구현체(#27 · #29) -&gt; 부하 측정(#35)
 *
 * <p>BUSINESS: 여기서 고정하는 두 가지는 <b>부하 중에만 드러나는 종류</b>입니다 — 늦게 온
 * 결과가 조용히 사라지는 것과, 대기 객체가 남아 {@code recommendation.pending}이 0으로
 * 돌아오지 않는 것(ADR-011의 남은 위험). 둘 다 컴파일도 되고 평시에는 정상으로 보입니다.
 *
 * <p>NOTE: 스프링 컨텍스트를 띄우지 않습니다. 이 클래스가 의존하는 것은 MeterRegistry 하나라
 * {@code SimpleMeterRegistry}로 충분하고, 그 편이 검증 시간에 Docker를 요구하지 않습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PendingRequestRegistryTest {

    private static final String CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31";

    private MeterRegistry meterRegistry;
    private PendingRequestRegistry registry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        registry = new PendingRequestRegistry(meterRegistry);
    }

    @Test
    void handsTheResultToTheRequestThatIsWaiting() {
        CompletableFuture<RecommendationResult> waiter = registry.register(CORRELATION_ID);
        RecommendationResult result = noEvidence(CORRELATION_ID);

        assertThat(registry.complete(result)).isTrue();
        assertThat(waiter).isCompletedWithValue(result);
    }

    @Test
    void discardsAndCountsAResultNobodyIsWaitingFor() {
        // 대기 시간을 넘겨 이미 저하 응답이 나간 요청의 결과가 이 경로로 온다. 조용히 버리면
        // "늦게 오는 결과가 얼마나 되는가"를 아무도 모르고, 그 값이 Q-8 초기값의 근거다.
        assertThat(registry.complete(noEvidence(CORRELATION_ID))).isFalse();

        assertThat(orphanedCount()).as("폐기한 결과는 세어져 있어야 한다").isEqualTo(1.0);
    }

    @Test
    void keepsTheGaugeOnTheRegistrySize() {
        assertThat(pendingGauge()).isZero();

        registry.register(CORRELATION_ID);
        assertThat(pendingGauge()).as("등록을 따라와야 한다").isEqualTo(1.0);

        registry.complete(noEvidence(CORRELATION_ID));
        // 누수 지표라 부하가 끝나면 0으로 돌아와야 한다 (ARCHITECTURE.md 8절).
        assertThat(pendingGauge()).as("완료 뒤에는 0으로 돌아와야 한다").isZero();
    }

    @Test
    void removesTheWaiterWhenNobodyWillReceiveTheResult() {
        registry.register(CORRELATION_ID);

        // 타임아웃 · 클라이언트 이탈 · 발행 거부가 이 경로다. 무엇이 먼저 오든 제거한다.
        assertThat(registry.remove(CORRELATION_ID)).isTrue();
        assertThat(registry.remove(CORRELATION_ID)).as("이미 없으면 제거할 것도 없다").isFalse();
        assertThat(registry.size()).isZero();
    }

    @Test
    void refusesToRegisterTheSameCorrelationIdTwice() {
        registry.register(CORRELATION_ID);

        // 계약 위반이 아니라 correlation ID 생성이 깨졌다는 뜻이라 예외 완료가 아니라 즉시 던진다.
        assertThatThrownBy(() -> registry.register(CORRELATION_ID)).isInstanceOf(IllegalStateException.class);
    }

    private RecommendationResult noEvidence(String correlationId) {
        return new RecommendationResult(correlationId, RecommendationOutcome.NO_EVIDENCE, null, List.of(), null);
    }

    private double pendingGauge() {
        return meterRegistry.get(RecommendationMetricNames.PENDING).gauge().value();
    }

    private double orphanedCount() {
        return meterRegistry
                .get(RecommendationMetricNames.RESULT_ORPHANED)
                .counter()
                .count();
    }
}
