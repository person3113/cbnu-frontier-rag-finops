/**
 * 이 파일은 기준선 구현체가 <b>등록 순서와 계측을 지키는지</b> 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): BlockingRecommendationDispatcher · PendingRequestRegistry · SimpleMeterRegistry
 * <p>워크플로우 단계: [등록 순서 · 결과 전달 · 누수 확인] -&gt; 부하 측정(#35 arm A · B)
 *
 * <p>BUSINESS: <b>레지스트리에 아무것도 남지 않는지를 봅니다.</b> {@code recommendation.pending}은
 * 누수 지표라 부하가 끝나면 0으로 돌아와야 하는데(ADR-011의 남은 위험), 그 성질이 깨져도
 * 정상 응답은 그대로 나가므로 측정 회차에서야 드러납니다.
 *
 * <p>NOTE: AI 클라이언트를 목으로 세웁니다. 실제 호출 매핑은 {@code AiRecommendationClientTest}가
 * 이미 여섯 갈래로 고정해 뒀습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.blocking;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class BlockingRecommendationDispatcherTest {

    private MeterRegistry meterRegistry;
    private PendingRequestRegistry registry;
    private AiRecommendationGateway aiClient;
    private BlockingRecommendationDispatcher dispatcher;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        registry = new PendingRequestRegistry(meterRegistry);
        aiClient = mock(AiRecommendationGateway.class);
        dispatcher = new BlockingRecommendationDispatcher(registry, aiClient, meterRegistry);
    }

    @Test
    void returnsAFutureThatIsAlreadyDoneBecauseItWaitedOnTheRequestThread() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(command)));

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        // 요청 스레드가 AI 호출을 그대로 기다렸다는 사실이 여기서 드러난다 (#35 arm A · B).
        assertThat(waiter).isDone();
        assertThat(waiter.getNow(null).outcome()).isEqualTo(RecommendationOutcome.ANSWERED);
    }

    @Test
    void leavesNothingInTheRegistryAfterTheResultArrives() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(command)));

        dispatcher.dispatch(command);

        assertThat(registry.size()).isZero();
    }

    @Test
    void keepsWaitingWhenTheAiServerDroppedAnExpiredJob() {
        RecommendationCommand command = command();
        // 만료 가드가 발동한 경우다(204). 결과가 없으므로 완료시킬 것도 없고, 그 요청은
        // 호출자 쪽 대기 초과로 끝난다 (contracts/recommend-api.md 3절).
        when(aiClient.recommend(any())).thenReturn(Optional.empty());

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        assertThat(waiter).isNotDone();
        assertThat(registry.size()).isOne();
    }

    @Test
    void countsEveryDispatchAsAcceptedBecauseThereIsNoQueueToReject() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(command)));

        dispatcher.dispatch(command);

        assertThat(dispatchCount("accepted")).isEqualTo(1.0);
        // 행이 통째로 비면 "거부가 0이었다"와 "재지 않았다"가 구분되지 않는다.
        assertThat(dispatchCount("rejected")).isZero();
    }

    @Test
    void foldsAFailedCallIntoADegradedRightAwayBecauseThereIsNoQueueToRetryOn() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenThrow(new AiCallFailedException("호출 실패", new IllegalStateException("503")));

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        // BUSINESS: 예외를 위로 올리면 그 요청이 K-1(에러율 <1%)에 실패로 섞여 장애 격리가
        //           동작한 것이 지표상 실패로 집계된다 (ADR-007, S-04).
        assertThat(waiter).isCompleted();
        assertThat(waiter.getNow(null).outcome()).isEqualTo(RecommendationOutcome.DEGRADED);
        assertThat(waiter.getNow(null).degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        // 재시도는 ack/nack이 있는 큐의 기능이다. 기준선에 넣으면 arm A·B와 arm C의 유료 호출
        // 수가 달라져 K-5가 큐가 아니라 재시도 정책을 비교하게 된다 (계약 5절).
        verify(aiClient).recommend(any());
        assertThat(registry.size()).isZero();
    }

    private double dispatchCount(String outcome) {
        return meterRegistry
                .get(RecommendationMetricNames.DISPATCH)
                .tag(RecommendationMetricNames.TAG_IMPL, BlockingRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .counter()
                .count();
    }

    private static RecommendationCommand command() {
        return RecommendationCommand.create("대전 실내 여행지", Instant.parse("2026-11-01T12:00:00Z"), Duration.ofSeconds(5));
    }

    private static RecommendationResult answered(RecommendationCommand command) {
        return new RecommendationResult(
                command.correlationId(), RecommendationOutcome.ANSWERED, "국립중앙과학관이 무난합니다.", List.of(), null);
    }
}
