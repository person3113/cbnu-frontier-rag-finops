/**
 * 이 파일은 AI 호출 서킷이 <b>계약이 정한 판정대로</b> 열리고 닫히는지 확인합니다 —
 * contracts/queue.md 11.1 · 11.2 · 11.7 (#203).
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): CircuitBreakingAiGateway · Resilience4j CircuitBreaker · SimpleMeterRegistry
 * <p>워크플로우 단계: [실패 판정 · 오픈 시 차단 · 복구 · 계측 확인] -&gt; 장애 주입 시나리오(#205 · #37)
 *
 * <p>BUSINESS: <b>여기서 제일 중요한 것은 "{@code 200} + {@code DEGRADED}로는 열리지 않는다"입니다.</b>
 * LLM 벤더가 전부 죽은 상황은 AI 서버가 근거 항목과 함께 {@code 200}으로 내보내는 정상 경로인데,
 * 그걸 실패로 세면 이 서킷이 열려 <b>근거가 채워진 저하가 근거가 빈 저하로 바뀝니다</b> —
 * {@code S-04}가 설정 한 줄 없이 사라지고, 증상은 예외가 아니라 "추천 근거가 안 보인다"입니다.
 *
 * <p>NOTE: 목·스텁 단위입니다. 장애 주입 스위치와 시나리오 실행은 별도 Issue(#205)이고, 실제
 * 벤더를 때려 서킷을 열지 않습니다.
 *
 * <p>NOTE: half-open 전이를 시간이 아니라 {@code transitionToHalfOpenState()}로 만듭니다.
 * {@code wait-duration-in-open-state}를 기다리면 테스트가 시계에 의존하고, 여기서 보려는 것은
 * <b>half-open에서 성공하면 닫힌다</b>는 판정이지 대기 시간의 정확도가 아닙니다.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.ContentType;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CircuitBreakingAiGatewayTest {

    /** 판정에 필요한 최소 호출 수입니다. 테스트가 짧게 끝나도록 운영값(5)보다 작게 잡습니다. */
    private static final int MINIMUM_CALLS = 3;

    private MeterRegistry meterRegistry;
    private AiRecommendationGateway delegate;
    private CircuitBreaker breaker;
    private CircuitBreakingAiGateway gateway;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        delegate = mock(AiRecommendationGateway.class);
        breaker = CircuitBreaker.of(
                "test",
                CircuitBreakerConfig.custom()
                        .failureRateThreshold(50)
                        .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                        .slidingWindowSize(MINIMUM_CALLS * 2)
                        .minimumNumberOfCalls(MINIMUM_CALLS)
                        .waitDurationInOpenState(Duration.ofSeconds(10))
                        .permittedNumberOfCallsInHalfOpenState(1)
                        .automaticTransitionFromOpenToHalfOpenEnabled(false)
                        .recordExceptions(AiCallFailedException.class)
                        .build());
        gateway = new CircuitBreakingAiGateway(delegate, breaker, meterRegistry);
    }

    @Test
    void countsAiExpiryAsASuccessfulCallWithoutAResult() {
        when(delegate.recommend(any())).thenReturn(Optional.empty());

        assertThat(gateway.recommend(command())).isEmpty();

        assertThat(calls("success")).isEqualTo(1.0);
        assertThat(calls("failure")).isZero();
        assertThat(breaker.getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(1);
        assertThat(gateway.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void opensAfterEnoughCallsFailedInARow() {
        failEveryCall();

        failAndGiveUp(MINIMUM_CALLS);

        assertThat(gateway.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(transitions("open")).isEqualTo(1.0);
        assertThat(state()).isEqualTo(2.0);
    }

    @Test
    void doesNotCallTheAiServerAtAllWhileOpen() {
        failEveryCall();
        failAndGiveUp(MINIMUM_CALLS);
        reset(delegate);

        for (int i = 0; i < 5; i++) {
            gateway.recommend(command());
        }

        // BUSINESS: 서킷의 존재 이유가 이 한 줄이다. 호출이 나가면 장애 구간에서도 요청마다
        //           ai-request-timeout(4초)을 전부 쓰고, 그동안 워커 슬롯이 묶인다.
        verify(delegate, never()).recommend(any());
        assertThat(calls("short_circuited")).isEqualTo(5.0);
    }

    @Test
    void foldsAnOpenCircuitIntoADegradedWithNoEvidenceItems() {
        failEveryCall();
        failAndGiveUp(MINIMUM_CALLS);

        RecommendationResult result = gateway.recommend(command()).orElseThrow();

        assertThat(result.outcome()).isEqualTo(RecommendationOutcome.DEGRADED);
        assertThat(result.degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        // BUSINESS: 벡터 검색이 AI 서버 안쪽이라 호출을 걸지 않으면 손에 항목이 없다. 같은
        //           AI_PATH_FAILED라도 200으로 온 저하는 근거가 채워져 있다 (11.2).
        assertThat(result.items()).isEmpty();
    }

    @Test
    void staysClosedWhenTheAiServerKeepsAnsweringWithADegradedTwoHundred() {
        // 벤더가 전부 죽어 AI 서버가 근거 항목과 함께 저하를 내보내는 상황이다 (#87).
        when(delegate.recommend(any())).thenAnswer(invocation -> {
            RecommendationCommand command = invocation.getArgument(0);
            return Optional.of(new RecommendationResult(
                    command.correlationId(),
                    RecommendationOutcome.DEGRADED,
                    null,
                    List.of(new RecommendationItem(
                            "126508",
                            ContentType.TOURIST_SPOT,
                            "국립중앙과학관",
                            "대전의 대표 실내 전시 공간",
                            "대전광역시 유성구 대덕대로 481",
                            null)),
                    DegradedReason.AI_PATH_FAILED));
        });

        for (int i = 0; i < MINIMUM_CALLS * 3; i++) {
            assertThat(gateway.recommend(command())).isPresent();
        }

        // 열리면 위 결과의 근거 항목이 그때부터 통째로 빈다 — S-04가 설정 없이 죽는다.
        assertThat(gateway.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(calls("success")).isEqualTo((double) MINIMUM_CALLS * 3);
        assertThat(calls("failure")).isZero();
    }

    @Test
    void countsARetriedRequestOnlyOnceBecauseTheCallerReportsTheGiveUp() {
        failEveryCall();

        // 같은 요청을 두 번 시도했지만 포기는 한 번이다 (contracts/queue.md 11.1).
        for (int attempt = 0; attempt < MINIMUM_CALLS * 2; attempt++) {
            assertThatThrownBy(() -> gateway.recommend(command())).isInstanceOf(AiCallFailedException.class);
        }

        // 시도마다 셌다면 이미 열렸을 횟수다. 포기 신호가 없으면 실패율은 오르지 않는다.
        assertThat(gateway.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(calls("failure")).isZero();
    }

    @Test
    void closesAgainWhenTheProbeSucceedsInHalfOpen() {
        failEveryCall();
        failAndGiveUp(MINIMUM_CALLS);
        breaker.transitionToHalfOpenState();

        // NOTE: when(...)이 아니라 doAnswer(...)다. when(delegate.recommend(any()))는 스텁을
        //       거는 과정에서 목을 **실제로 한 번 호출**하는데, 앞 단계에서 걸어 둔 thenThrow가
        //       그 자리에서 터진다 — 증상이 "half-open 테스트가 AiCallFailedException으로 죽는다"다.
        doAnswer(invocation -> Optional.of(answered(invocation.getArgument(0))))
                .when(delegate)
                .recommend(any());
        gateway.recommend(command());

        assertThat(gateway.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(transitions("half_open")).isEqualTo(1.0);
        assertThat(transitions("closed")).isEqualTo(1.0);
        assertThat(state()).isZero();
    }

    @Test
    void registersEveryCircuitMetricBeforeAnyTrafficArrives() {
        // 트래픽이 없어도 이름이 있어야 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분된다
        // (contracts/queue.md 11.7).
        assertThat(meterRegistry
                        .find(RecommendationMetricNames.AI_CIRCUIT_STATE)
                        .gauge())
                .isNotNull();
        for (String outcome : List.of("success", "failure", "short_circuited")) {
            assertThat(calls(outcome))
                    .as("recommendation.ai.call{outcome=%s}", outcome)
                    .isZero();
        }
        for (String to : List.of("open", "half_open", "closed")) {
            assertThat(transitions(to))
                    .as("recommendation.ai.circuit.transition{to=%s}", to)
                    .isZero();
        }
    }

    /** 호출자가 재시도까지 끝내고 포기하는 흐름입니다 — 서킷의 실패율은 이때만 올라갑니다. */
    private void failAndGiveUp(int times) {
        for (int i = 0; i < times; i++) {
            AiCallFailedException failure = null;
            try {
                gateway.recommend(command());
            } catch (AiCallFailedException e) {
                failure = e;
            }
            assertThat(failure).as("호출이 성립하지 않으면 예외가 그대로 올라와야 한다").isNotNull();
            gateway.recordFinalFailure(failure);
        }
    }

    private void failEveryCall() {
        when(delegate.recommend(any())).thenThrow(new AiCallFailedException("호출 실패", new IllegalStateException("503")));
    }

    private double calls(String outcome) {
        return meterRegistry
                .get(RecommendationMetricNames.AI_CALL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .counter()
                .count();
    }

    private double transitions(String to) {
        return meterRegistry
                .get(RecommendationMetricNames.AI_CIRCUIT_TRANSITION)
                .tag(RecommendationMetricNames.TAG_TO, to)
                .counter()
                .count();
    }

    private double state() {
        return meterRegistry
                .get(RecommendationMetricNames.AI_CIRCUIT_STATE)
                .gauge()
                .value();
    }

    private static RecommendationCommand command() {
        return RecommendationCommand.create("대전 실내 여행지", Instant.parse("2026-11-01T12:00:00Z"), Duration.ofSeconds(5));
    }

    private static RecommendationResult answered(RecommendationCommand command) {
        return new RecommendationResult(
                command.correlationId(), RecommendationOutcome.ANSWERED, "국립중앙과학관이 무난합니다.", List.of(), null);
    }
}
