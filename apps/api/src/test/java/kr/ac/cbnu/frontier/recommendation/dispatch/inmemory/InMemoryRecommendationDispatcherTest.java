/**
 * 이 파일은 자체 큐가 <b>백프레셔 · 만료 폐기 · ack 순서</b>를 지키는지 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): InMemoryRecommendationDispatcher · RecommendationWorkerPool ·
 *     PendingRequestRegistry · SimpleMeterRegistry
 * <p>워크플로우 단계: [발행 · 거부 · 워커 처리 · 누수 확인] -&gt; 부하 측정(#119 · #35 arm C)
 *
 * <p>BUSINESS: <b>세 가지가 깨져도 정상 응답은 그대로 나갑니다.</b> 큐가 자리를 안 비우는 것,
 * 만료된 작업에 유료 호출을 쓰는 것, 결과 전달 전에 ack하는 것 — 셋 다 증상이 12월 측정
 * 회차에서야 드러납니다 (contracts/queue.md 4·5절).
 *
 * <p>NOTE: 워커를 띄우지 않은 채로 큐를 채워 포화를 만듭니다. 슬립으로 타이밍을 맞추면 느린
 * 머신에서 조용히 통과하는 테스트가 됩니다.
 *
 * <p>NOTE: AI 클라이언트는 목입니다. 실제 호출 매핑은 {@code AiRecommendationClientTest}가
 * 이미 고정해 뒀습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.inmemory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class InMemoryRecommendationDispatcherTest {

    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration PATIENCE = Duration.ofSeconds(5);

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
        // capacity 1이면 워커를 띄우지 않은 상태에서 두 번째 발행이 반드시 거부된다.
        // 재시도·DLQ 동작은 RetryAndDeadLetterTest가 따로 본다.
        workers = new RecommendationWorkerPool(1, 1, 1, 10, registry, aiClient, meterRegistry);
        dispatcher = new InMemoryRecommendationDispatcher(registry, workers, meterRegistry);
    }

    @AfterEach
    void tearDown() {
        workers.stop();
    }

    @Test
    void deliversTheResultThroughTheWorkerWithoutHoldingTheCallingThread() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(command)));
        workers.start();

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);

        // 발행한 스레드가 아니라 워커가 채운다 — blocking 기준선과 달리 반환 시점에 완료를
        // 보장하지 않는다 (contracts/queue.md 1절).
        await().atMost(PATIENCE).until(waiter::isDone);
        assertThat(waiter.getNow(null).outcome()).isEqualTo(RecommendationOutcome.ANSWERED);
    }

    @Test
    void rejectsImmediatelyInsteadOfWaitingForARoomInTheQueue() {
        // 워커를 띄우지 않아 큐가 비지 않는다. 첫 발행이 하나뿐인 자리를 차지한다.
        dispatcher.dispatch(command());

        CompletableFuture<RecommendationResult> rejected = dispatcher.dispatch(command());

        // 붙잡히지 않고 그 자리에서 예외 완료로 돌아온다 (contracts/queue.md 4절).
        assertThat(rejected).isCompletedExceptionally();
        Assertions.assertThatThrownBy(rejected::join).hasCauseInstanceOf(QueueSaturatedException.class);
        assertThat(dispatchCount("rejected")).isEqualTo(1.0);
        assertThat(dispatchCount("accepted")).isEqualTo(1.0);
    }

    @Test
    void leavesNoPendingEntryBehindWhenItRejects() {
        dispatcher.dispatch(command());

        dispatcher.dispatch(command());

        // 거부된 요청까지 남으면 recommendation.pending이 영구히 올라가 누수 지표가 못 쓰게 된다.
        assertThat(registry.size()).isOne();
    }

    @Test
    void dropsAnExpiredJobWithoutSpendingAnAiCall() {
        // 이미 대기 예산을 넘긴 작업이다. 저하 응답은 벌써 나갔고 받을 사람이 없다.
        RecommendationCommand expired =
                RecommendationCommand.create("대전 실내 여행지", Instant.now().minus(Duration.ofMinutes(1)), WAIT_TIMEOUT);
        workers.start();

        dispatcher.dispatch(expired);

        await().atMost(PATIENCE).until(() -> expiredCount(RecommendationMetricNames.STAGE_QUEUE) == 1.0);
        verify(aiClient, never()).recommend(any());
    }

    @Test
    void keepsTheSlotUntilTheResultReachesTheRegistry() throws Exception {
        RecommendationCommand command = command();
        CountDownLatch insideAiCall = new CountDownLatch(1);
        CountDownLatch releaseAiCall = new CountDownLatch(1);
        when(aiClient.recommend(any())).thenAnswer(invocation -> {
            insideAiCall.countDown();
            releaseAiCall.await(PATIENCE.toSeconds(), TimeUnit.SECONDS);
            return Optional.of(answered(command));
        });
        workers.start();

        dispatcher.dispatch(command);

        assertThat(insideAiCall.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)).isTrue();
        // 처리 중에는 슬롯을 쥐고 있다. 큐에서는 빠졌지만 아직 ack하지 않은 상태다.
        assertThat(workers.depth()).isZero();
        assertThat(workers.inFlight()).isOne();
        // 워커 탐색(#460)이 읽는 게이지가 같은 값을 내야 한다.
        assertThat(activeGauge()).isOne();

        releaseAiCall.countDown();

        // 결과가 레지스트리에 닿은 뒤에야 반납한다 (contracts/queue.md 5절).
        await().atMost(PATIENCE).until(() -> workers.inFlight() == 0);
        assertThat(registry.size()).isZero();
        assertThat(activeGauge()).isZero();
    }

    @Test
    void comesBackToZeroOnEveryLeakGaugeAfterTheLoadStops() {
        when(aiClient.recommend(any()))
                .thenAnswer(
                        invocation -> Optional.of(answered(invocation.getArgument(0, RecommendationCommand.class))));
        workers.start();

        for (int i = 0; i < 20; i++) {
            dispatcher.dispatch(command());
        }

        // 거부된 요청이 섞여 있어도 레지스트리와 큐는 둘 다 0으로 돌아와야 한다
        // (ADR-011이 남긴 위험 — ARCHITECTURE.md 8절).
        await().atMost(PATIENCE).until(() -> registry.size() == 0 && workers.depth() == 0);
        assertThat(queueDepthGauge()).isZero();
    }

    @Test
    void measuresWaitingAndProcessingSeparatelySoThatK7CanTellThemApart() {
        RecommendationCommand command = command();
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(command)));
        workers.start();

        dispatcher.dispatch(command);

        await().atMost(PATIENCE).until(() -> timerCount(RecommendationMetricNames.QUEUE_PROCESS) == 1);
        // 합치면 파티션을 늘렸을 때 줄어든 것이 대기인지 처리인지 나눌 수 없다 (계약 7절).
        assertThat(timerCount(RecommendationMetricNames.QUEUE_WAIT)).isEqualTo(1);
    }

    @Test
    void excludesAiExpiryFromProcessingWithoutCompletingTheWaiter() {
        when(aiClient.recommend(any())).thenReturn(Optional.empty());
        workers.start();

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command());
        // NOTE: 워커를 종료해 handle이 끝난 뒤 검사한다. 큐가 빈 순간만 보면 처리 중일 수 있다.
        await().atMost(PATIENCE).until(() -> timerCount(RecommendationMetricNames.QUEUE_WAIT) == 1);
        workers.stop();

        verify(aiClient).recommend(any());
        assertThat(timerCount(RecommendationMetricNames.QUEUE_PROCESS)).isZero();
        assertThat(waiter).isNotDone();
        assertThat(workers.inFlight()).isZero();
        assertThat(expiredCount(RecommendationMetricNames.STAGE_AI)).isEqualTo(1.0);
        assertThat(expiredCount(RecommendationMetricNames.STAGE_QUEUE)).isZero();
    }

    private double dispatchCount(String outcome) {
        return meterRegistry
                .get(RecommendationMetricNames.DISPATCH)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .counter()
                .count();
    }

    private long timerCount(String name) {
        return meterRegistry
                .get(name)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .timer()
                .count();
    }

    private double expiredCount(String stage) {
        return meterRegistry
                .get(RecommendationMetricNames.QUEUE_EXPIRED)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_STAGE, stage)
                .counter()
                .count();
    }

    private double activeGauge() {
        return meterRegistry
                .get(RecommendationMetricNames.QUEUE_ACTIVE)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .gauge()
                .value();
    }

    private double queueDepthGauge() {
        return meterRegistry
                .get(RecommendationMetricNames.QUEUE_DEPTH)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .gauge()
                .value();
    }

    private static RecommendationCommand command() {
        return RecommendationCommand.create("대전 실내 여행지", Instant.now(), WAIT_TIMEOUT);
    }

    private static RecommendationResult answered(RecommendationCommand command) {
        return new RecommendationResult(
                command.correlationId(), RecommendationOutcome.ANSWERED, "국립중앙과학관이 무난합니다.", List.of(), null);
    }
}
