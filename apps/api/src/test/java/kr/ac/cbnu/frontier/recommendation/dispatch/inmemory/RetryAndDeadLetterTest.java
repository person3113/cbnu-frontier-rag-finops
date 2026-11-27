/**
 * 이 파일은 자체 큐의 <b>nack 경로</b>가 계약대로 도는지 확인합니다 — 1회 재시도 · DLQ 격리 ·
 * 만료 작업 제외 · DLQ 상한.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): RecommendationWorkerPool · DeadLetterQueue · PendingRequestRegistry ·
 *     SimpleMeterRegistry
 * <p>워크플로우 단계: [AI 호출 실패 · 재시도 · 격리 확인] -&gt; Kafka 대응 구현(#29) -&gt; 부하 측정(#35)
 *
 * <p>BUSINESS: <b>여기가 깨져도 평상시에는 아무 증상이 없습니다.</b> AI 서버가 멀쩡한 동안
 * nack 경로는 한 번도 돌지 않고, 그 사실은 12월 장애 주입(#33 · #37)에서야 드러납니다. 그때
 * 재시도가 없으면 {@code K-7}이 큐 성능이 아니라 전달 보장을 비교하게 됩니다
 * (contracts/queue.md 5절).
 *
 * <p>NOTE: 실패 횟수를 목이 세도록 해서 재시도를 확인합니다. 슬립으로 타이밍을 맞추면 느린
 * 머신에서 조용히 통과하는 테스트가 됩니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.inmemory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RetryAndDeadLetterTest {

    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration PATIENCE = Duration.ofSeconds(5);
    private static final int RETRY_LIMIT = 1;
    private static final int DLQ_CAPACITY = 2;

    private MeterRegistry meterRegistry;
    private PendingRequestRegistry registry;
    private AiRecommendationGateway aiClient;
    private RecommendationWorkerPool workers;
    private InMemoryRecommendationDispatcher dispatcher;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        registry = new PendingRequestRegistry(meterRegistry);
        aiClient = mock(AiRecommendationGateway.class);
        // capacity를 넉넉히 둔다. 재시도가 큐에 다시 들어갈 자리를 못 찾아 격리되는 경우와
        // 2회 실패해서 격리되는 경우가 섞이면 무엇을 확인한 테스트인지 알 수 없다.
        workers = new RecommendationWorkerPool(8, 1, RETRY_LIMIT, DLQ_CAPACITY, registry, aiClient, meterRegistry);
        dispatcher = new InMemoryRecommendationDispatcher(registry, workers, meterRegistry);
    }

    @AfterEach
    void tearDown() {
        workers.stop();
    }

    @Test
    void retriesOnceWithTheSameCorrelationIdAndSucceeds() {
        RecommendationCommand command = command();
        AtomicInteger calls = new AtomicInteger();
        when(aiClient.recommend(any())).thenAnswer(invocation -> {
            if (calls.incrementAndGet() == 1) {
                throw new AiCallFailedException("첫 호출 실패", new IllegalStateException("503"));
            }
            return Optional.of(answered(invocation.getArgument(0, RecommendationCommand.class)));
        });
        workers.start();

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        await().atMost(PATIENCE).until(waiter::isDone);
        // correlationId를 새로 만들면 대기 레지스트리가 결과를 못 찾는다 (계약 5절).
        assertThat(waiter.getNow(null).correlationId()).isEqualTo(command.correlationId());
        assertThat(waiter.getNow(null).outcome()).isEqualTo(RecommendationOutcome.ANSWERED);
        assertThat(counter(RecommendationMetricNames.RETRY)).isEqualTo(1.0);
        assertThat(counter(RecommendationMetricNames.DLQ)).isZero();
        assertThat(workers.deadLetters().size()).isZero();
    }

    @Test
    void isolatesTheJobInTheDeadLetterQueueAfterTheSecondFailure() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenThrow(new AiCallFailedException("계속 실패", new IllegalStateException("503")));
        workers.start();

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        await().atMost(PATIENCE).until(waiter::isDone);
        // BUSINESS: 격리된 작업의 요청은 저하 응답으로 끝난다. 완료시키지 않으면 AI 실패가
        //           근거를 내보내는 AI_PATH_FAILED가 아니라 근거가 비는 WAIT_TIMEOUT으로 잡혀
        //           #37이 두 사유를 구분하지 못한다.
        assertThat(waiter.getNow(null).outcome()).isEqualTo(RecommendationOutcome.DEGRADED);
        assertThat(waiter.getNow(null).degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        workers.stop();
        assertThat(meterRegistry
                        .get(RecommendationMetricNames.QUEUE_PROCESS)
                        .timer()
                        .count())
                .isZero();
        assertThat(meterRegistry
                        .get(RecommendationMetricNames.QUEUE_WAIT)
                        .timer()
                        .count())
                .isEqualTo(2);
        assertThat(counter(RecommendationMetricNames.RETRY)).isEqualTo(1.0);
        // DLQ 적재는 K-1 에러율이 아니라 별도 카운터다 (계약 5·7절).
        assertThat(counter(RecommendationMetricNames.DLQ)).isEqualTo(1.0);
        assertThat(workers.deadLetters().entries())
                .singleElement()
                .extracting(DeadLetterQueue.DeadLetter::correlationId)
                .isEqualTo(command.correlationId());
    }

    /**
     * #205 시나리오 ①의 자리입니다 — 4초를 다 쓴 타임아웃을 남은 1초에 다시 걸지 않습니다.
     * 걸면 사용자는 근거 항목이 비는 {@code WAIT_TIMEOUT}을 받고 그 호출은 받는 쪽이 없습니다.
     */
    @Test
    void isolatesATimeoutRightAwayInsteadOfRetryingIt() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any()))
                .thenThrow(new AiCallFailedException("타임아웃", new SocketTimeoutException("read timed out")));
        workers.start();

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        await().atMost(PATIENCE).until(waiter::isDone);
        assertThat(waiter.getNow(null).degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        verify(aiClient).recommend(any());
        assertThat(counter(RecommendationMetricNames.RETRY)).isZero();
        assertThat(counter(RecommendationMetricNames.DLQ)).isEqualTo(1.0);
        // 재시도하지 않았어도 "더 시도하지 않기로 판정한 자리"라 서킷은 실패 하나를 센다 (11.1).
        verify(aiClient).recordFinalFailure(any());
    }

    /** 큐에서 기다린 뒤라도 빠르게 끝난 실패는 예산이 남아 있으므로 재시도합니다. */
    @Test
    void stillRetriesAFastFailureAfterTheJobWaitedInTheQueue() {
        RecommendationCommand blocker = command();
        RecommendationCommand waited = command();
        AtomicInteger waitedCalls = new AtomicInteger();
        when(aiClient.recommend(any())).thenAnswer(invocation -> {
            RecommendationCommand received = invocation.getArgument(0, RecommendationCommand.class);
            if (received.equals(blocker)) {
                // 워커가 하나라 이 동안 waited가 큐에서 기다린다.
                Thread.sleep(500);
                return Optional.of(answered(received));
            }
            if (waitedCalls.incrementAndGet() == 1) {
                throw new AiCallFailedException("빠른 실패", new IllegalStateException("503"));
            }
            return Optional.of(answered(received));
        });
        workers.start();

        dispatcher.dispatch(blocker);
        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(waited);

        await().atMost(PATIENCE).until(waiter::isDone);
        assertThat(waiter.getNow(null).outcome()).isEqualTo(RecommendationOutcome.ANSWERED);
        assertThat(counter(RecommendationMetricNames.RETRY)).isEqualTo(1.0);
    }

    /**
     * 마감 직전 경합입니다 — 재시도로 큐에 다시 들어간 사이에 마감이 지나면, 꺼낸 워커가 AI를
     * 부르지 않고 버립니다. 마감 뒤에는 새 AI 호출을 시작하지 않습니다.
     */
    @Test
    void dropsARetryWhoseDeadlinePassedWhileItWaitedInTheQueue() {
        RecommendationCommand racing = RecommendationCommand.create("대전 실내 여행지", Instant.now(), Duration.ofSeconds(1));
        RecommendationCommand blocker = command();
        when(aiClient.recommend(any())).thenAnswer(invocation -> {
            RecommendationCommand received = invocation.getArgument(0, RecommendationCommand.class);
            if (received.equals(racing)) {
                // blocker가 큐에 들어온 뒤에 실패해야 재시도가 그 뒤에 선다.
                await().atMost(PATIENCE).until(() -> workers.depth() == 1);
                throw new AiCallFailedException("빠른 실패", new IllegalStateException("503"));
            }
            // racing의 마감(1초)을 넘길 때까지 워커를 붙잡는다.
            Thread.sleep(1_200);
            return Optional.of(answered(received));
        });
        workers.start();

        dispatcher.dispatch(racing);
        dispatcher.dispatch(blocker);

        await().atMost(PATIENCE).until(() -> counter(RecommendationMetricNames.RETRY) == 1.0);
        await().atMost(PATIENCE).until(() -> workers.depth() == 0 && workers.inFlight() == 0);
        // racing 1회 + blocker 1회. 재시도는 큐에 섰지만 꺼낼 때 만료라 호출하지 않았다.
        verify(aiClient, times(2)).recommend(any());
        assertThat(counter(RecommendationMetricNames.DLQ)).isZero();
    }

    @Test
    void neverRetriesAnExpiredJobBecauseNobodyIsWaitingForIt() {
        // 만료는 AI 호출 뒤에 걸린다 — 수신 시점에는 살아 있었고 호출이 실패하는 사이에 넘겼다.
        // 예산과 실패 지연을 넉넉히 벌려 두는 이유는, 붙으면 느린 머신에서 수신 시점 만료
        // 폐기(handle의 가드)로 빠져 재시도 판정을 한 번도 지나지 않는 테스트가 되기 때문이다.
        RecommendationCommand almostExpired =
                RecommendationCommand.create("대전 실내 여행지", Instant.now(), Duration.ofSeconds(1));
        when(aiClient.recommend(any())).thenAnswer(invocation -> {
            Thread.sleep(1_200);
            throw new AiCallFailedException("느리게 실패", new IllegalStateException("read timed out"));
        });
        workers.start();

        dispatcher.dispatch(almostExpired);

        await().atMost(PATIENCE).until(() -> workers.depth() == 0 && workers.inFlight() == 0);
        // 재시도는 만료 전에만 의미가 있다. 늘리면 이미 응답이 나간 요청에 유료 호출을 더 쓴다.
        verify(aiClient).recommend(any());
        assertThat(counter(RecommendationMetricNames.RETRY)).isZero();
        assertThat(counter(RecommendationMetricNames.DLQ)).isZero();
    }

    @Test
    void dropsTheOldestEntryWhenTheDeadLetterQueueIsFull() {
        when(aiClient.recommend(any())).thenThrow(new AiCallFailedException("계속 실패", new IllegalStateException("503")));
        workers.start();
        RecommendationCommand first = command();

        dispatcher.dispatch(first);
        await().atMost(PATIENCE).until(() -> workers.deadLetters().size() == 1);
        for (int i = 0; i < DLQ_CAPACITY; i++) {
            dispatcher.dispatch(command());
        }

        // 상한 없는 리스트는 인메모리에서 OOM의 다른 이름이다 — 넘치면 가장 오래된 것부터 버린다.
        await().atMost(PATIENCE).until(() -> counter(RecommendationMetricNames.DLQ) == DLQ_CAPACITY + 1.0);
        assertThat(workers.deadLetters().size()).isEqualTo(DLQ_CAPACITY);
        assertThat(workers.deadLetters().entries())
                .extracting(DeadLetterQueue.DeadLetter::correlationId)
                .doesNotContain(first.correlationId());
    }

    @Test
    void doesNotRetryAFailureThatIsNotACallFailure() {
        RecommendationCommand command = command();
        // 200으로 온 결과를 레지스트리에 넘기다 깨진 경우다. 다시 걸어도 같은 자리에서 깨진다.
        when(aiClient.recommend(any())).thenThrow(new IllegalStateException("코드가 깨졌다"));
        workers.start();

        dispatcher.dispatch(command);

        await().atMost(PATIENCE).until(() -> workers.depth() == 0 && workers.inFlight() == 0);
        assertThat(counter(RecommendationMetricNames.RETRY)).isZero();
        assertThat(counter(RecommendationMetricNames.DLQ)).isZero();
    }

    private double counter(String name) {
        return meterRegistry
                .get(name)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .counter()
                .count();
    }

    private static RecommendationCommand command() {
        return RecommendationCommand.create("대전 실내 여행지", Instant.now(), WAIT_TIMEOUT);
    }

    private static RecommendationResult answered(RecommendationCommand command) {
        return new RecommendationResult(
                command.correlationId(), RecommendationOutcome.ANSWERED, "국립중앙과학관이 무난합니다.", List.of(), null);
    }
}
