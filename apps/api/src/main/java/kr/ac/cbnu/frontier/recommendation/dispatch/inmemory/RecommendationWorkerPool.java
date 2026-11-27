/**
 * 이 파일은 자체 큐의 <b>대기열과 워커</b>입니다 — bounded queue 하나와 그것을 소비하는
 * {@code parallelism}개의 스레드로 이뤄집니다.
 *
 * <p>상위(호출자): InMemoryRecommendationDispatcher(발행) · config/DispatchConfig(기동 · 종료)
 * <p>하위(협력 모듈): recommendation.ai의 AiRecommendationGateway · dispatch의 PendingRequestRegistry
 * <p>워크플로우 단계: 큐 발행 -&gt; [워커 수신 · 만료 확인 · AI 호출 · 결과 완료 · ack/nack] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>{@code parallelism}이 prefetch에 해당하는 병렬성 노브입니다.</b> RabbitMQ의
 * prefetch가 "컨슈머가 동시에 손에 쥐는 미확인 메시지 수"이듯, 여기서는 동시에 처리 중일 수 있는
 * 작업 수가 워커 수입니다. 12월에 이 값을 3 → 6 → 12로 바꿔가며 Kafka 파티션 수 곡선과 나란히
 * 그립니다 — 그것이 {@code K-7}의 대응축입니다 (contracts/queue.md 6절).
 *
 * <p>BUSINESS: <b>결과를 레지스트리에 넘긴 뒤에 슬롯을 반납합니다(ack).</b> 순서를 뒤집으면
 * 워커가 죽었을 때 작업이 조용히 사라지고, Kafka의 offset commit 시점과 어긋나 전달 보장이
 * 달라집니다 — 그러면 {@code K-7}이 큐가 아니라 전달 보장을 비교하게 됩니다
 * (contracts/queue.md 5절).
 *
 * <p>BUSINESS: <b>만료된 작업은 AI를 호출하지 않고 버립니다.</b> 대기 시간을 넘긴 요청은 이미
 * 저하 응답이 나갔으므로 아무도 받지 않을 응답에 유료 호출을 쓰지 않습니다 — {@code S-04}와
 * {@code K-5}가 같은 방향을 가리키는 지점입니다 (contracts/queue.md 2절).
 *
 * <p>BUSINESS: <b>nack은 슬롯을 반납한 뒤 같은 {@code correlationId}로 1회 재시도합니다</b>(#132).
 * Kafka에는 offset commit과 재처리가 있으므로, 자체 큐에 실패 처리가 없으면 {@code K-7}이 큐
 * 성능이 아니라 <b>전달 보장</b>을 비교하게 됩니다. 2회 실패한 작업은 {@link DeadLetterQueue}로
 * 격리하고, 그 요청은 {@code AI_PATH_FAILED} 저하로 끝냅니다 (contracts/queue.md 5절).
 *
 * <p>BUSINESS: <b>재시도 대상은 호출 자체가 성립하지 않은 경우뿐입니다</b>
 * ({@link kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException}). AI 서버가 {@code 200}으로
 * 준 {@code DEGRADED}는 정상 결과라 재시도하지 않습니다 — 넓게 잡으면 장애 중에 유료 호출이
 * 두 배가 됩니다 ({@code K-5}).
 *
 * <p>BUSINESS: <b>재시도가 대기 예산을 늘리지 않습니다.</b> {@code expiresAt}은 발행 시점에
 * 한 번 정해지고 재시도가 그 값을 건드리지 않으므로, 재시도 도중 만료되면 그대로 버려집니다 —
 * 늘리면 이미 {@code WAIT_TIMEOUT} 응답이 나간 요청에 유료 호출을 한 번 더 쓰게 됩니다.
 *
 * <p>BUSINESS: <b>서킷이 열려 있으면 재시도 경로 자체가 돌지 않습니다</b>(#203). 그때
 * {@code recommend}는 예외가 아니라 {@code AI_PATH_FAILED} 저하 <b>결과</b>를 돌려주므로 nack이
 * 아니라 정상 완료로 흘러갑니다 — 열린 서킷에 재시도를 걸면 그건 서킷이 아닙니다
 * (contracts/queue.md 11.2). 서킷 자체는 이 클래스가 아니라 AI 클라이언트 계층에 있고, 세
 * 구현체가 <b>같은 것</b>을 지나갑니다 (11.5).
 *
 * <p>NOTE: <b>큐가 나르는 것은 계약 메시지 그 자체({@code RecommendationCommand})입니다.</b>
 * 래퍼 타입을 하나 두면 자체 큐만 Kafka에 없는 페이로드를 나르게 되고, 그 차이는 메시지 크기와
 * 직렬화 비용으로 {@code K-7}의 입력에 남습니다 (contracts/queue.md 2절).
 *
 * <p>NOTE: 워커 스레드 이름을 {@code recommendation-queue-worker-N}으로 고정합니다. 측정 회차의
 * 스레드 스냅샷에서 <b>이 스레드가 무엇인지 이름만으로 식별돼야</b> Tomcat 스레드 점유와 큐 워커
 * 점유를 나눠 읽을 수 있습니다 (ARCHITECTURE.md 8절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.inmemory;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RecommendationWorkerPool implements AutoCloseable {

    /** 회차 스냅샷에서 워커를 이름으로 골라내기 위한 접두사입니다. */
    static final String THREAD_NAME_PREFIX = "recommendation-queue-worker-";

    /**
     * 워커가 큐를 기다리는 단위 시간입니다.
     *
     * <p>NOTE: {@code take()}가 아니라 {@code poll(...)}인 이유는 <b>종료 절차</b> 때문입니다.
     * {@code take()}로 막혀 있으면 인터럽트 말고는 깨울 방법이 없고, 인터럽트는 처리 중이던
     * AI 호출까지 같이 끊습니다. 이 간격만큼 늦게 멈추는 대신 처리 중인 작업을 온전히 끝냅니다.
     */
    private static final long POLL_INTERVAL_MILLIS = 200;

    /** 종료할 때 <b>처리 중인</b> 작업을 기다려 주는 한도입니다. 아래 {@link #stop()} 참고. */
    private static final long SHUTDOWN_GRACE_SECONDS = 5;

    private static final Logger log = LoggerFactory.getLogger(RecommendationWorkerPool.class);

    private final BlockingQueue<RecommendationCommand> queue;
    private final ExecutorService workers;
    private final int parallelism;
    private final PendingRequestRegistry registry;
    private final AiRecommendationGateway aiClient;
    private final Timer queueWait;
    private final Timer queueProcess;
    private final Counter retries;
    private final Counter expiredInQueue;
    private final Counter expiredAtAi;
    private final Counter expiredAtRetry;
    private final DeadLetterQueue deadLetters;

    /** 재시도 허용 횟수입니다 — {@code recommendation.dispatch.retry}, ADR-010이 자른 값이라 1입니다. */
    private final int retryLimit;

    /**
     * 실패 횟수를 {@code correlationId}별로 셉니다.
     *
     * <p>NOTE: <b>시도 횟수를 큐 메시지에 싣지 않는 이유</b>는 계약이 정한 메시지가
     * {@code RecommendationCommand} 그 자체이기 때문입니다(contracts/queue.md 2절). 래퍼를 두면
     * 자체 큐만 Kafka에 없는 필드를 나르게 되고, 그 차이가 메시지 크기와 직렬화 비용으로
     * {@code K-7}의 입력에 남습니다 — Kafka는 같은 값을 레코드 헤더로 나르게 됩니다(#29).
     *
     * <p>NOTE: 성공 · 만료 폐기 · DLQ 격리 <b>어느 쪽으로 끝나든 항목을 지웁니다.</b> 남기면
     * 이 맵이 요청 수만큼 자라 인메모리 큐가 재려던 한계가 엉뚱한 곳에서 먼저 옵니다.
     */
    private final Map<String, Integer> failureCounts = new ConcurrentHashMap<>();

    /**
     * 큐에서 꺼냈지만 아직 ack하지 않은 작업 수입니다 — RabbitMQ의 unacked에 해당합니다.
     *
     * <p>결과 전달이 끝나야 줄어들기 때문에, 이 값이 곧 "워커가 손에 쥐고 있는 작업"입니다.
     */
    private final AtomicInteger inFlight = new AtomicInteger();

    private volatile boolean running;

    public RecommendationWorkerPool(
            int capacity,
            int parallelism,
            int retryLimit,
            int dlqCapacity,
            PendingRequestRegistry registry,
            AiRecommendationGateway aiClient,
            MeterRegistry meterRegistry) {
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.parallelism = parallelism;
        this.retryLimit = retryLimit;
        this.registry = registry;
        this.aiClient = aiClient;
        this.workers = Executors.newFixedThreadPool(parallelism, namedThreads());
        this.deadLetters = new DeadLetterQueue(dlqCapacity, meterRegistry);

        Gauge.builder(RecommendationMetricNames.QUEUE_DEPTH, queue, BlockingQueue::size)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .description("큐에서 워커를 기다리는 작업 수. 부하가 끝나면 0으로 돌아와야 한다")
                .register(meterRegistry);
        // NOTE: 두 타이머를 기동 시점에 미리 등록한다. 트래픽이 없으면 이름이 아예 나타나지
        //       않는데, 그러면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분되지 않는다
        //       (contracts/queue.md 7절).
        this.queueWait = Timer.builder(RecommendationMetricNames.QUEUE_WAIT)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .description("발행에서 워커 수신까지. enqueuedAt 기준이다")
                .register(meterRegistry);
        this.queueProcess = Timer.builder(RecommendationMetricNames.QUEUE_PROCESS)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .description("워커 수신에서 결과 발행까지. queue.wait과 합치지 않는다")
                .register(meterRegistry);
        this.retries = Counter.builder(RecommendationMetricNames.RETRY)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .description("재시도 수. 같은 correlationId로 최대 retry회까지다")
                .register(meterRegistry);
        Gauge.builder(RecommendationMetricNames.QUEUE_ACTIVE, inFlight, AtomicInteger::get)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .description("워커가 꺼내 ack 전인 작업 수. parallelism에 붙어 있으면 워커가 다 찬 것이다")
                .register(meterRegistry);
        this.expiredInQueue = expiredCounter(meterRegistry, RecommendationMetricNames.STAGE_QUEUE);
        this.expiredAtAi = expiredCounter(meterRegistry, RecommendationMetricNames.STAGE_AI);
        this.expiredAtRetry = expiredCounter(meterRegistry, RecommendationMetricNames.STAGE_RETRY);
    }

    private static Counter expiredCounter(MeterRegistry meterRegistry, String stage) {
        return Counter.builder(RecommendationMetricNames.QUEUE_EXPIRED)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_STAGE, stage)
                .description("이미 응답이 나간 작업을 워커가 만나 버린 수. stage가 버린 자리다")
                .register(meterRegistry);
    }

    /** 워커 스레드를 띄웁니다. 앱 조립 단계에서 한 번 호출합니다 (config/DispatchConfig). */
    public void start() {
        running = true;
        for (int i = 0; i < parallelism; i++) {
            workers.submit(this::consume);
        }
        log.info("자체 큐 워커 {}개를 띄웠다. capacity={}", parallelism, queue.remainingCapacity());
    }

    /**
     * 큐에 작업 하나를 넣습니다 — 백프레셔가 걸리는 자리입니다.
     *
     * <p><b>기다리지 않습니다.</b> 자리가 날 때까지 붙잡으면 백프레셔가 호출 스레드 점유로
     * 되돌아와 ADR-011이 푼 상한이 다시 걸립니다 (contracts/queue.md 4절).
     *
     * @return 큐에 들어갔으면 {@code true}, 가득 차 거부했으면 {@code false}
     */
    public boolean offer(RecommendationCommand command) {
        return queue.offer(command);
    }

    /** {@code recommendation.queue.depth} 게이지가 보는 것과 같은 값입니다. */
    public int depth() {
        return queue.size();
    }

    /** 꺼냈지만 아직 ack하지 않은 작업 수입니다. 테스트가 ack 시점을 확인하는 데 씁니다. */
    public int inFlight() {
        return inFlight.get();
    }

    /** 재시도까지 실패해 격리된 작업들입니다. 상한과 격리 동작을 테스트가 확인하는 데 씁니다. */
    public DeadLetterQueue deadLetters() {
        return deadLetters;
    }

    /**
     * 워커를 정리합니다 — <b>대기 중인 작업은 버리고, 처리 중인 작업은 끝나기를 기다립니다.</b>
     *
     * <p>BUSINESS: 이 선택을 코드에 고정해 두는 이유는 온디맨드 재기동(ADR-003) 때문입니다.
     * 종료 절차가 정해져 있지 않으면 재기동마다 남은 작업의 운명이 달라지고, 그 차이가 회차
     * 간 수치 차이로 나타나도 원인을 되짚을 수 없습니다.
     *
     * <p>BUSINESS: <b>버리는 쪽이 기본인 이유</b>는 대기 중이던 작업이 이미 대기 예산({@code Q-8},
     * 5초)을 넘겼을 가능성이 높기 때문입니다 — 처리해 봤자 받을 대기 객체가 없습니다. 반대로
     * 처리 중인 작업은 AI 호출이 이미 나갔으므로, 끊으면 <b>비용은 쓰고 결과만 버리게</b> 됩니다.
     */
    public void stop() {
        running = false;

        List<RecommendationCommand> discarded = new ArrayList<>();
        queue.drainTo(discarded);
        if (!discarded.isEmpty()) {
            log.warn("종료: 대기 중이던 작업 {}건을 버린다 — 이미 대기 예산을 넘겼을 작업들이다", discarded.size());
        }
        // 버린 작업의 시도 횟수는 셀 대상이 없어졌다. DLQ 목록은 그대로 둔다 — 무엇이 실패해서
        // 격리됐는지가 종료 직후 스냅샷에서 읽혀야 한다.
        failureCounts.clear();

        workers.shutdown();
        try {
            if (!workers.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS)) {
                // 유예를 넘긴 경우다. 여기서 끊는 AI 호출은 비용을 이미 쓴 것이라 로그로 남긴다.
                log.warn("종료: {}초 안에 끝나지 않은 워커를 인터럽트한다", SHUTDOWN_GRACE_SECONDS);
                workers.shutdownNow();
            }
        } catch (InterruptedException e) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        stop();
    }

    /** 워커 한 개의 수명 전체입니다. {@link #stop()}이 {@code running}을 내리면 빠져나옵니다. */
    private void consume() {
        while (running) {
            RecommendationCommand command;
            try {
                command = queue.poll(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (command == null) {
                continue;
            }
            // 여기부터 ack/nack까지가 이 작업을 "손에 쥐고 있는" 구간이다 (prefetch 슬롯).
            inFlight.incrementAndGet();
            AiCallFailedException failure = null;
            try {
                handle(command);
            } catch (AiCallFailedException e) {
                // nack이다. 판정은 슬롯을 반납한 뒤에 한다 — 재시도 대상을 손에 쥔 채로
                // 다시 큐에 넣으면 그 순간 슬롯을 두 번 세게 된다.
                failure = e;
            } catch (RuntimeException e) {
                // NOTE: 재시도 대상이 아니다. 계약이 정한 실패는 "호출이 성립하지 않은 것"
                //       하나이고(5절), 그 밖의 예외는 코드가 깨진 것이라 다시 걸어도 같은
                //       자리에서 같은 이유로 실패한다. 그 요청은 대기 초과로 끝난다.
                log.error("작업 처리가 예상 밖의 이유로 실패했다 — 재시도하지 않는다. correlationId={}", command.correlationId(), e);
            } finally {
                // ack — 결과를 레지스트리에 넘긴 뒤에만 여기에 도달한다.
                inFlight.decrementAndGet();
            }

            if (failure == null) {
                failureCounts.remove(command.correlationId());
            } else {
                retryOrDeadLetter(command, failure);
            }
        }
    }

    /**
     * nack 뒤의 판정입니다 — <b>재시도 · 만료 폐기 · DLQ 격리</b> 셋 중 하나로 끝납니다.
     *
     * <p>BUSINESS: <b>만료됐으면 재시도하지 않습니다.</b> 재시도는 만료 전에만 의미가 있고,
     * 이미 {@code WAIT_TIMEOUT} 응답이 나간 요청에 유료 호출을 한 번 더 쓰지 않습니다
     * ({@code K-5}, contracts/queue.md 5절).
     *
     * <p>BUSINESS: <b>타임아웃은 재시도하지 않고 바로 격리합니다</b>(#241). 첫 시도가
     * {@code ai-request-timeout}(4초)을 다 썼으므로 대기 예산(5초)에 남은 1초 안에 같은 호출이
     * 끝날 수 없습니다. 재시도를 걸면 사용자는 {@code WAIT_TIMEOUT}을 받고, 그 호출은 받는 쪽이
     * 없는 유료 호출이 됩니다. 빠르게 끝난 실패(5xx · 연결 거부)는 예산이 남아 있으므로
     * 재시도합니다 — {@code retry}는 반드시 한 번 더 하라는 명령이 아니라 상한입니다.
     *
     * <p>BUSINESS: <b>DLQ로 보낸 요청은 저하 응답으로 끝냅니다.</b> 완료시키지 않으면 대기
     * 객체가 타임아웃까지 남아, AI 실패가 근거를 내보내는 {@code AI_PATH_FAILED}가 아니라
     * 근거가 비는 {@code WAIT_TIMEOUT}으로 잡힙니다 — #37이 두 사유를 구분하지 못하게 됩니다.
     *
     * <p>NOTE: 재시도를 큐 <b>뒤</b>에 다시 넣습니다. 앞에 꽂으면 실패한 작업이 아직 만료되지
     * 않은 새 작업을 계속 밀어내고, 그러면 장애 중에 성공할 수 있었던 요청까지 같이 늦어집니다.
     * 그 사이에 큐가 가득 차면 재시도할 자리가 없으므로 바로 격리합니다.
     */
    private void retryOrDeadLetter(RecommendationCommand command, AiCallFailedException cause) {
        String correlationId = command.correlationId();
        int failureCount = failureCounts.merge(correlationId, 1, Integer::sum);

        if (command.hasExpired(Instant.now())) {
            failureCounts.remove(correlationId);
            expiredAtRetry.increment();
            // 더 시도하지 않기로 판정한 자리다 — 서킷은 여기서 실패 하나를 센다 (11.1).
            aiClient.recordFinalFailure(cause);
            log.info("실패했지만 이미 만료된 작업이라 재시도하지 않고 버린다. correlationId={}", correlationId);
            return;
        }
        if (!cause.timedOut() && failureCount <= retryLimit && queue.offer(command)) {
            retries.increment();
            log.warn("AI 호출 실패로 재시도한다 ({}/{}). correlationId={}", failureCount, retryLimit, correlationId);
            return;
        }
        if (cause.timedOut()) {
            log.warn("AI 호출이 타임아웃이라 재시도하지 않고 격리한다. correlationId={}", correlationId);
        }

        failureCounts.remove(correlationId);
        // 재시도까지 끝났다. 시도마다 세면 실패한 요청 하나가 서킷에 둘로 잡혀 실패율이 실제의
        // 두 배가 된다 (contracts/queue.md 11.1).
        aiClient.recordFinalFailure(cause);
        deadLetters.add(command, cause);
        registry.complete(RecommendationResult.aiPathFailed(correlationId));
    }

    /** 작업 하나를 처리하는 단계입니다 — 수신 계측 · 만료 확인 · AI 호출 · 결과 완료. */
    private void handle(RecommendationCommand command) {
        Instant receivedAt = Instant.now();
        queueWait.record(Duration.between(command.enqueuedAt(), receivedAt));

        if (command.hasExpired(receivedAt)) {
            // BUSINESS: 이미 저하 응답이 나간 요청이다. 유료 호출을 쓰지 않고 ack만 하고 버린다.
            expiredInQueue.increment();
            log.info(
                    "만료된 작업이라 AI를 호출하지 않고 버린다. correlationId={} expiresAt={}",
                    command.correlationId(),
                    command.expiresAt());
            return;
        }

        var result = aiClient.recommend(command);
        // BUSINESS: AI 서버에서 만료된 204도 폐기다. 호출 성립과 결과 발행은 다른 지표다.
        if (result.isEmpty()) {
            expiredAtAi.increment();
            return;
        }
        registry.complete(result.get());
        // NOTE: 만료로 버린 작업은 이 타이머에 넣지 않는다. 처리 시간이 아니라 폐기 시간이라,
        //       섞으면 0에 가까운 표본이 분포를 끌어내려 K-7의 처리 지연 비교가 흐려진다.
        queueProcess.record(Duration.between(receivedAt, Instant.now()));
    }

    private ThreadFactory namedThreads() {
        AtomicInteger sequence = new AtomicInteger(1);
        return runnable -> {
            Thread thread = new Thread(runnable, THREAD_NAME_PREFIX + sequence.getAndIncrement());
            // NOTE: 데몬 스레드다. 종료 절차는 stop()이 담당하고, 그게 불리지 않은 경우에도
            //       JVM 종료를 막지 않게 한다 — 막으면 증상이 "테스트가 끝나지 않는다"로 나온다.
            thread.setDaemon(true);
            return thread;
        };
    }
}
