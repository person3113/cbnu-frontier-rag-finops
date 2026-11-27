/**
 * 이 파일은 <b>"서킷을 끄는 것도 설정 한 줄"</b>이 문장이 아니라 사실인지 확인합니다 —
 * {@code recommendation.ai.circuit.enabled}가 워커에게 무엇을 주는지 (#203).
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): config/AiConfig · AiProperties · CircuitBreakingAiGateway · AiCircuitConfigMetrics
 * <p>워크플로우 단계: [앱 조립 · 서킷 선택 검증] -&gt; 장애 주입 회차 전환(#205 · #37)
 *
 * <p>BUSINESS: <b>서킷 없는 경로가 #37의 대조군입니다.</b> 이게 깨지면 "서킷이 있어서 살아남았다"를
 * 보일 비교 대상이 없어지고, 그 사실이 드러나는 시점은 장애 주입 당일입니다
 * (contracts/queue.md 11.6).
 *
 * <p>BUSINESS: <b>진입점 타입이 하나라는 것도 여기서 봅니다.</b> {@code AiRecommendationGateway}
 * 빈이 둘이면 구현체마다 다른 것을 주입받을 수 있고, 그 순간 세 구현체가 같은 서킷을 지나간다는
 * 전제(11.5)가 배선 단계에서 깨집니다.
 *
 * <p>NOTE: 전체 컨텍스트를 띄우지 않습니다. 여기서 보는 것은 <b>빈 선택</b>이라 DB도 서블릿
 * 컨테이너도 필요 없습니다 (DispatcherSwitchTest와 같은 방식).
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;
import kr.ac.cbnu.frontier.config.AiConfig;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.web.client.RestClient;

class AiCircuitWiringTest {

    /** {@code application.yml}이 채우는 나머지 키들. 여기서 값의 의미를 다시 정하지 않습니다. */
    private static final String[] CIRCUIT = {
        "recommendation.ai.base-url=http://localhost:8000",
        "recommendation.ai.circuit.failure-rate-threshold=50",
        "recommendation.ai.circuit.minimum-number-of-calls=5",
        "recommendation.ai.circuit.sliding-window-size=10",
        "recommendation.ai.circuit.wait-duration-in-open-state=PT10S",
        "recommendation.ai.circuit.permitted-calls-in-half-open=3"
    };

    private final ApplicationContextRunner contexts = new ApplicationContextRunner()
            .withUserConfiguration(AiConfig.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(RestClient.Builder.class, RestClient::builder)
            .withBean(DispatchProperties.class, AiCircuitWiringTest::budget)
            .withPropertyValues(CIRCUIT);

    @Test
    void putsTheCircuitInFrontOfTheClientWhenItIsOn() {
        contexts.withPropertyValues("recommendation.ai.circuit.enabled=true").run(context -> {
            assertThat(context.getBean(AiRecommendationGateway.class)).isInstanceOf(CircuitBreakingAiGateway.class);
            assertThat(context.getBeansOfType(AiRecommendationGateway.class))
                    .as("진입점이 둘이면 구현체마다 다른 서킷을 받을 수 있다 (11.5)")
                    .hasSize(1);
        });
    }

    @Test
    void handsTheBareClientToTheWorkerWhenTheCircuitIsOff() {
        contexts.withPropertyValues("recommendation.ai.circuit.enabled=false").run(context -> {
            // BUSINESS: 서킷이 없으면 첫 실패에서 곧바로 접는 기존 동작이다 — 호출자 코드는
            //           하나도 바뀌지 않는다. 이 구성이 #37의 대조군이다.
            assertThat(context.getBean(AiRecommendationGateway.class)).isInstanceOf(AiRecommendationClient.class);
            assertThat(context.getBeansOfType(AiRecommendationGateway.class)).hasSize(1);
        });
    }

    @Test
    void reportsTheCircuitKnobsTheProcessActuallyStartedWith() {
        contexts.withPropertyValues("recommendation.ai.circuit.enabled=true")
                .run(context -> assertThat(circuitLabelsOf(context))
                        .containsEntry(RecommendationMetricNames.TAG_CIRCUIT_ENABLED, "true")
                        .containsEntry(RecommendationMetricNames.TAG_FAILURE_RATE_THRESHOLD, "50")
                        .containsEntry(RecommendationMetricNames.TAG_MINIMUM_NUMBER_OF_CALLS, "5")
                        .containsEntry(RecommendationMetricNames.TAG_SLIDING_WINDOW_SIZE, "10")
                        .containsEntry(RecommendationMetricNames.TAG_WAIT_DURATION_IN_OPEN_STATE, "PT10S")
                        .containsEntry(RecommendationMetricNames.TAG_PERMITTED_CALLS_IN_HALF_OPEN, "3"));
    }

    @Test
    void leavesTheSameLabelBehindOnTheRunThatHadNoCircuitAtAll() {
        // 대조군 회차를 원본에서 식별할 수단이 이 라벨뿐이다 — env·configprops는 닫혀 있다(#109).
        contexts.withPropertyValues("recommendation.ai.circuit.enabled=false")
                .run(context -> assertThat(circuitLabelsOf(context))
                        .containsEntry(RecommendationMetricNames.TAG_CIRCUIT_ENABLED, "false"));
    }

    private static Map<String, String> circuitLabelsOf(AssertableApplicationContext context) {
        Meter configInfo = context.getBean(MeterRegistry.class)
                .find(RecommendationMetricNames.AI_CIRCUIT_CONFIG_INFO)
                .meter();
        assertThat(configInfo).as("이 이름이 없으면 회차 스냅샷에 서킷 설정이 남지 않는다").isNotNull();
        return configInfo.getId().getTags().stream().collect(Collectors.toMap(Tag::getKey, Tag::getValue));
    }

    /** AI 호출 타임아웃을 소유한 쪽입니다. 값의 의미는 여기서 다시 정하지 않습니다 (#128). */
    private static DispatchProperties budget() {
        return new DispatchProperties(
                DispatchProperties.Impl.INMEMORY, 3, 10, Duration.ofSeconds(5), Duration.ofSeconds(4), 1, 100);
    }
}
