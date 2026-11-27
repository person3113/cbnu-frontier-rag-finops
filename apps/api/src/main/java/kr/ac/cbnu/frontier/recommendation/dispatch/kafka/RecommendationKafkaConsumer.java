/**
 * 이 파일은 Kafka 구현체의 <b>소비 지점</b>입니다 — 요청 토픽을 파티션 병렬로 읽어 AI 서버를
 * 부르고, 결과를 reply 토픽으로 냅니다. 자체 큐의 {@code RecommendationWorkerPool}과 <b>같은
 * 자리</b>입니다.
 *
 * <p>상위(호출자): config/DispatchConfig가 조립 · 기동 · 종료
 * <p>하위(협력 모듈): recommendation.ai의 AiRecommendationGateway · KafkaTemplate(reply 발행) ·
 *     Jackson · spring-kafka의 ConcurrentMessageListenerContainer
 * <p>워크플로우 단계: 토픽 발행 -&gt; [컨슈머 수신 · 만료 확인 · AI 호출 · 재시도/DLQ · reply 발행 ·
 *     commit] -&gt; reply 수신(RecommendationReplyConsumer) -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>컨슈머 동시성이 {@code recommendation.dispatch.parallelism}입니다.</b> 계약이
 * "파티션 수와 같은 값으로 맞춘다"로 정했고, 두 구현이 <b>같은 키</b>를 읽어야 측정 회차 스크립트가
 * 하나로 유지됩니다 — 키가 갈리면 회차마다 설정을 손으로 맞추게 되고 그때 {@code K-7}의 입력
 * 동일성이 조용히 깨집니다 (contracts/queue.md 6절).
 *
 * <p>BUSINESS: <b>ack은 수동이고 reply를 낸 뒤에 합니다.</b> 수신 즉시 커밋하면 컨슈머가 죽었을 때
 * 작업이 조용히 사라지고, 자체 큐의 "결과를 레지스트리에 넘긴 뒤 슬롯 반납"과 전달 보장이 어긋나
 * {@code K-7}이 큐가 아니라 전달 보장을 비교하게 됩니다 (contracts/queue.md 5절).
 *
 * <p>BUSINESS: <b>만료된 작업은 AI를 호출하지 않고 ack하고 버립니다.</b> 대기 시간을 넘긴 요청은
 * 이미 저하 응답이 나갔으므로 아무도 받지 않을 응답에 유료 호출을 쓰지 않습니다 — {@code S-04}와
 * {@code K-5}가 같은 방향을 가리키는 지점입니다 (contracts/queue.md 2절). <b>만료 시각을 여기서
 * 계산하지 않습니다</b> — 발행자가 실어 보낸 값을 그대로 씁니다.
 *
 * <p>BUSINESS: <b>AI 호출 진입점은 {@code AiRecommendationGateway} 하나입니다.</b> 자기 클라이언트를
 * 만들면 형제 구현체가 서로 다른 호출 경로와 서킷을 갖게 돼 {@code K-7} 비교가 기웁니다
 * (contracts/queue.md 11.5). HTTP 타임아웃({@code ai-request-timeout})도 그 배선이 이미 쥐고
 * 있습니다 (config/AiConfig).
 *
 * <p>BUSINESS: <b>호출이 성립하지 않으면 1회 재시도하고, 두 번째 실패는 DLQ 토픽으로 격리합니다</b>
 * (#194). 자체 큐({@code RecommendationWorkerPool})의 nack 경로와 <b>같은 판정</b>입니다 — 갈리면
 * {@code K-7}이 큐가 아니라 재시도 정책을 비교하게 됩니다. 재시도 대상은 {@code AiCallFailedException}
 * 하나이고, {@code 200} + {@code DEGRADED}는 정상 결과라 재시도하지 않습니다. 넓게 잡으면 장애
 * 중에 유료 호출이 두 배가 됩니다 ({@code K-5}, contracts/queue.md 5절).
 *
 * <p>BUSINESS: <b>실패 신호가 요청 경로 밖으로 새지 않습니다.</b> 새면 그 요청이 {@code K-1}
 * (에러율 &lt;1%)에 실패로 섞여 <b>장애 격리가 동작한 사실이 지표상 실패로 집계됩니다.</b> 그래서
 * DLQ로 격리한 작업도 그 자리에서 {@code AI_PATH_FAILED} 저하를 reply로 내보내 요청을 끝냅니다 —
 * 내보내지 않으면 대기 객체가 타임아웃까지 남아, AI 실패가 <b>근거 항목이 비는</b>
 * {@code WAIT_TIMEOUT}으로 잡혀 계약 4절이 나눠 둔 두 사유를 #37이 구분하지 못합니다.
 *
 * <p>BUSINESS: <b>재시도가 {@code expiresAt}을 늘리지 않습니다.</b> 만료 시각은 발행 시점에 한 번
 * 정해지고 재시도 레코드도 같은 본문을 그대로 나릅니다 — 늘리면 이미 {@code WAIT_TIMEOUT} 응답이
 * 나간 요청에 유료 호출을 한 번 더 씁니다. 재시도 도중 만료되면 그대로 버립니다.
 *
 * <p>BUSINESS: <b>큐 지표를 자체 큐와 <u>같은 이름</u>으로 냅니다</b>(#195). {@code impl=kafka}
 * 태그만 다르고 이름은 나누지 않습니다 — {@code kafka.consumer.lag} 같은 이름을 그대로 쓰면
 * ARCHITECTURE.md 8절의 "큐 대기 길이 · 처리 지연"이 한 표에 들어가지 않아 {@code K-7} 비교표가
 * 만들어지지 않습니다 (contracts/queue.md 7절). Kafka가 내는 자체 메트릭을 지우는 것이 아니라
 * <b>계약의 이름으로 다시 노출</b>하는 것입니다.
 *
 * <p>BUSINESS: <b>{@code queue.wait}과 {@code queue.process}를 합치지 않습니다.</b> 합치면 파티션을
 * 늘렸을 때 줄어든 것이 대기인지 처리인지 나눌 수 없고, {@code K-7}이 보려는 것은 대기 쪽입니다.
 *
 * <p>NOTE: <b>시도 횟수를 레코드 헤더로 나릅니다</b>({@link #HEADER_RETRY_ATTEMPT}). 본문에 실으면
 * 계약 2절이 정한 메시지({@code RecommendationCommand} 그 자체)에 래퍼가 생기고, 자체 큐에 없는
 * 필드를 Kafka만 나르게 돼 그 차이가 메시지 크기로 {@code K-7}의 입력에 남습니다 — 자체 큐는 같은
 * 값을 {@code correlationId}별 맵으로 셉니다 (contracts/queue.md 5절).
 *
 * <p>NOTE: <b>reply 수신은 이 클래스가 하지 않습니다</b> — {@link RecommendationReplyConsumer}입니다.
 * 한 클래스에 두면 요청 토픽과 reply 토픽이 같은 컨슈머 그룹·같은 리밸런스에 묶입니다.
 *
 * <p>NOTE: <b>컨슈머 랙을 Admin API로 계산하지 않습니다.</b> 주기 호출이 붙으면 그 호출이 브로커
 * 부하에 섞여 측정 대상 위에 관측 비용을 얹게 됩니다 — 리스너 컨테이너가 이미 들고 있는 Kafka
 * 클라이언트 메트릭({@code records-lag})을 스크레이프 시점에 읽어 합칩니다. 파티션별 값은 Kafka
 * 자체 메트릭에 그대로 남아 있고, 계약이 요구하는 것은 <b>합</b>입니다 (contracts/queue.md 7절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.ObjectMapper;

public class RecommendationKafkaConsumer implements AcknowledgingMessageListener<String, String>, AutoCloseable {

    /**
     * 회차 스냅샷에서 컨슈머 스레드를 이름으로 골라내기 위한 접두사입니다.
     *
     * <p>NOTE: 자체 큐의 {@code recommendation-queue-worker-N}과 같은 이유입니다 — 스레드 스냅샷에서
     * 이름만으로 식별돼야 Tomcat 점유와 나눠 읽을 수 있습니다 (ARCHITECTURE.md 8절).
     * 이걸 두지 않으면 spring-kafka가 컨테이너 이름으로 스레드를 지어 회차마다 이름이 달라집니다.
     */
    public static final String THREAD_NAME_PREFIX = "recommendation-kafka-consumer-";

    /** 종료할 때 <b>처리 중인</b> 작업을 기다려 주는 한도입니다. 아래 {@link #stop()} 참고. */
    static final Duration SHUTDOWN_GRACE = Duration.ofSeconds(5);

    /**
     * 지금까지 <b>실패한 횟수</b>를 싣는 레코드 헤더 이름입니다. 값은 10진수 문자열입니다.
     *
     * <p>헤더가 <b>없으면 0</b>입니다 — 최초 발행({@link KafkaRecommendationDispatcher})은 붙이지
     * 않고, 재시도 레코드에만 붙습니다. 본문에 싣지 않는 이유는 위 클래스 주석에 있습니다.
     * <b>이 이름은 contracts/queue.md 5절에 기록돼 있습니다.</b>
     */
    public static final String HEADER_RETRY_ATTEMPT = "retryAttempt";

    /**
     * DLQ 레코드에 마지막 실패 사유를 싣는 헤더 이름입니다.
     *
     * <p>자체 큐의 {@code DeadLetterQueue}가 원인 <b>메시지만</b> 보관하는 것과 같은 자리입니다 —
     * 재처리·조회 도구가 없으므로(ADR-010) 격리된 레코드를 브로커 쪽에서 들여다볼 때 무엇 때문에
     * 갔는지가 남아 있어야 합니다. <b>이 이름도 계약 5절에 있습니다.</b>
     */
    public static final String HEADER_DLQ_REASON = "dlqReason";

    /**
     * 파티션별 컨슈머 랙을 담고 있는 Kafka 클라이언트 메트릭 이름입니다.
     *
     * <p>NOTE: {@code records-lag-avg} · {@code records-lag-max}가 아니라 <b>정확히 이 이름</b>만
     * 셉니다. 셋을 섞으면 같은 파티션의 랙을 여러 번 더하게 되고, 게이지가 실제 대기 길이보다
     * 큰 값을 냅니다 — 그 값으로 자체 큐의 큐 원소 수와 비교하면 {@code K-7}이 틀립니다.
     */
    private static final String LAG_METRIC = "records-lag";

    private static final Logger log = LoggerFactory.getLogger(RecommendationKafkaConsumer.class);

    private final ConcurrentMessageListenerContainer<String, String> container;
    private final KafkaTemplate<String, String> producer;
    private final ObjectMapper objectMapper;
    private final AiRecommendationGateway aiClient;
    private final String commandTopic;
    private final String replyTopic;
    private final String dlqTopic;

    /** 재시도 허용 횟수입니다 — {@code recommendation.dispatch.retry}. 자체 큐와 <b>같은 키</b>입니다. */
    private final int retryLimit;

    private final Timer queueWait;
    private final Timer queueProcess;
    private final Counter retries;
    private final Counter deadLettered;
    private final Counter expiredInQueue;
    private final Counter expiredAtAi;
    private final Counter expiredAtRetry;

    /** 리스너 안에서 처리 중인 레코드 수입니다 — {@code recommendation.queue.active}가 읽습니다. */
    private final AtomicInteger active = new AtomicInteger();

    public RecommendationKafkaConsumer(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTemplate<String, String> producer,
            ObjectMapper objectMapper,
            AiRecommendationGateway aiClient,
            String commandTopic,
            String replyTopic,
            String dlqTopic,
            String consumerGroup,
            int parallelism,
            int retryLimit,
            MeterRegistry meterRegistry) {
        this.producer = producer;
        this.objectMapper = objectMapper;
        this.aiClient = aiClient;
        this.commandTopic = commandTopic;
        this.replyTopic = replyTopic;
        this.dlqTopic = dlqTopic;
        this.retryLimit = retryLimit;
        this.container = containerOf(consumerFactory, commandTopic, consumerGroup, parallelism);

        Gauge.builder(RecommendationMetricNames.QUEUE_DEPTH, container, RecommendationKafkaConsumer::consumerLag)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .description("컨슈머 랙 합. 자체 큐의 큐 원소 수와 같은 자리다")
                .register(meterRegistry);
        // NOTE: 네 지표를 기동 시점에 미리 등록한다. 트래픽이 없거나 장애가 나지 않으면 이름이
        //       아예 나타나지 않는데, 그러면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가
        //       구분되지 않는다 (contracts/queue.md 7절). 자체 큐가 하는 것과 같은 방식이다.
        this.queueWait = Timer.builder(RecommendationMetricNames.QUEUE_WAIT)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .description("발행에서 컨슈머 수신까지. enqueuedAt 기준이다")
                .register(meterRegistry);
        this.queueProcess = Timer.builder(RecommendationMetricNames.QUEUE_PROCESS)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .description("컨슈머 수신에서 결과 발행까지. queue.wait과 합치지 않는다")
                .register(meterRegistry);
        this.retries = Counter.builder(RecommendationMetricNames.RETRY)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .description("재시도 수. 같은 correlationId로 최대 retry회까지다")
                .register(meterRegistry);
        this.deadLettered = Counter.builder(RecommendationMetricNames.DLQ)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .description("재시도까지 실패해 격리한 작업 수. K-1 에러율이 아니다")
                .register(meterRegistry);
        Gauge.builder(RecommendationMetricNames.QUEUE_ACTIVE, active, AtomicInteger::get)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .description("리스너가 처리 중인 레코드 수. 자체 큐의 ack 전 작업과 같은 자리다")
                .register(meterRegistry);
        this.expiredInQueue = expiredCounter(meterRegistry, RecommendationMetricNames.STAGE_QUEUE);
        this.expiredAtAi = expiredCounter(meterRegistry, RecommendationMetricNames.STAGE_AI);
        this.expiredAtRetry = expiredCounter(meterRegistry, RecommendationMetricNames.STAGE_RETRY);
    }

    private static Counter expiredCounter(MeterRegistry meterRegistry, String stage) {
        return Counter.builder(RecommendationMetricNames.QUEUE_EXPIRED)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_STAGE, stage)
                .description("이미 응답이 나간 작업을 컨슈머가 만나 버린 수. stage가 버린 자리다")
                .register(meterRegistry);
    }

    /**
     * 지금 할당된 파티션들의 컨슈머 랙 합입니다 — {@code recommendation.queue.depth}가 읽는 값입니다.
     *
     * <p>BUSINESS: <b>합으로 냅니다.</b> 파티션 편중은 이 값에서 사라지지만, 계약이 요구하는 것이
     * 합이고(7절) 편중은 Kafka 자체 메트릭에 파티션별로 그대로 남아 있습니다. 이름을 나누면
     * 자체 큐와 한 표에 못 놓습니다.
     *
     * <p>NOTE: 컨테이너가 떠 있지 않으면 {@code metrics()}가 비어 있어 {@code 0}입니다. 랙이 실제로
     * 0인 것과 구분되지 않지만, 컨테이너가 멈춘 회차는 다른 지표에서 먼저 드러납니다.
     *
     * <p>NOTE: 예외를 밖으로 내보내지 않습니다. 게이지 하나가 던지면 {@code /actuator/prometheus}
     * 응답 전체가 실패해 <b>그 회차의 스냅샷을 통째로 잃습니다.</b>
     */
    static double consumerLag(ConcurrentMessageListenerContainer<String, String> container) {
        double sum = 0;
        try {
            for (Map<MetricName, ? extends Metric> perClient :
                    container.metrics().values()) {
                for (Map.Entry<MetricName, ? extends Metric> metric : perClient.entrySet()) {
                    if (!LAG_METRIC.equals(metric.getKey().name())) {
                        continue;
                    }
                    // 할당이 풀린 파티션은 NaN을 낸다. 더하면 합 전체가 NaN이 된다.
                    if (metric.getValue().metricValue() instanceof Double lag && !lag.isNaN()) {
                        sum += lag;
                    }
                }
            }
        } catch (RuntimeException unreadable) {
            log.warn("컨슈머 랙을 읽지 못했다 — 이번 스크레이프는 0으로 낸다", unreadable);
            return 0;
        }
        return sum;
    }

    /** 컨슈머 스레드를 띄웁니다. 앱 조립 단계에서 한 번 호출합니다 (config/DispatchConfig). */
    public void start() {
        container.start();
        log.info(
                "Kafka 컨슈머 {}개를 띄웠다. topic={} group={}",
                container.getConcurrency(),
                container.getContainerProperties().getTopics()[0],
                container.getContainerProperties().getGroupId());
    }

    /**
     * 컨슈머를 정리합니다 — <b>대기 중인 작업은 버리고, 처리 중인 작업은 최대 5초 기다립니다.</b>
     *
     * <p>BUSINESS: 자체 큐({@code RecommendationWorkerPool#stop()})와 <b>같은 규칙</b>입니다.
     * 온디맨드 재기동(ADR-003)마다 남은 작업의 운명이 달라지면, 회차 간 수치 차이의 원인이 종료
     * 절차였다는 사실을 나중에 되짚을 수 없습니다 (contracts/queue.md 5절).
     *
     * <p>NOTE: <b>"대기 중인 작업을 버린다"가 구현으로는 다릅니다.</b> 자체 큐는 큐에 남은 원소를
     * 실제로 비우지만, 여기서는 폴해 두고 아직 처리하지 않은 레코드를 <b>커밋하지 않고 나가는
     * 것</b>이 그에 해당합니다({@code stopImmediate}). 재기동 후 다시 폴되지만 그 작업은 이미
     * 만료됐으므로 만료 가드가 AI를 부르지 않고 버립니다 — <b>결과가 같습니다</b>(계약 5절).
     *
     * <p>NOTE: 유예를 넘기면 spring-kafka가 컨슈머를 끊습니다. 그 경우를 로그로 남기는 이유는
     * 조용히 끊으면 회차 간 차이의 원인을 되짚을 수 없기 때문입니다 — 자체 큐가 인터럽트를
     * 로그로 남기는 것과 같은 자리입니다.
     */
    public void stop() {
        Instant startedAt = Instant.now();
        container.stop();
        Duration elapsed = Duration.between(startedAt, Instant.now());
        if (elapsed.compareTo(SHUTDOWN_GRACE) >= 0) {
            log.warn("종료: {}초 안에 끝나지 않은 컨슈머를 끊었다 (소요 {})", SHUTDOWN_GRACE.toSeconds(), elapsed);
        }
    }

    @Override
    public void close() {
        stop();
    }

    /** 테스트가 동시성 · ack 모드 · 종료 유예를 설정과 대조하는 데 씁니다. */
    ConcurrentMessageListenerContainer<String, String> container() {
        return container;
    }

    /**
     * 레코드 하나를 처리합니다 — 만료 확인 · AI 호출 · reply 발행 · commit 순서입니다.
     *
     * <p>BUSINESS: <b>ack이 마지막입니다.</b> 어느 경로로 끝나든(만료 폐기 · 정상 결과 · 저하)
     * 결과를 reply로 낸 뒤에만 커밋합니다 (contracts/queue.md 5절).
     *
     * <p>NOTE: <b>발행 결과를 기다리지 않습니다</b>(계약 8절). 기다리지 않아도 되는 이유는
     * 재전달이 의미를 갖는 창이 없기 때문입니다 — reply 발행이 실패해 이 레코드가 재처리되더라도
     * 그때는 {@code expiresAt}(발행 + 5초)이 지나 있어 만료 가드가 버립니다. 커밋을 미뤄서 얻는
     * 것이 없고, 미루면 그 파티션의 뒤 레코드까지 같이 막힙니다.
     *
     * @param record 요청 토픽의 레코드. 본문은 {@code RecommendationCommand} 그 자체입니다
     * @param ack offset commit 수단. {@code AckMode.MANUAL}이라 부르지 않으면 커밋되지 않습니다
     */
    @Override
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        RecommendationCommand command;
        try {
            command = objectMapper.readValue(record.value(), RecommendationCommand.class);
        } catch (RuntimeException malformed) {
            // 계약이 정한 모양이 아닌 메시지다. 재처리해도 같은 자리에서 같은 이유로 실패하므로
            // 커밋하고 넘어간다 — 커밋하지 않으면 이 레코드 하나가 파티션을 영영 막는다.
            log.error("요청 메시지를 읽지 못했다 — 커밋하고 넘어간다. offset={}", record.offset(), malformed);
            ack.acknowledge();
            return;
        }

        active.incrementAndGet();
        try {
            handle(command, failureCountOf(record));
        } finally {
            active.decrementAndGet();
            // ack — 결과를 reply(또는 재시도 · DLQ)로 낸 뒤에만 여기에 도달한다.
            ack.acknowledge();
        }
    }

    /**
     * 작업 하나를 처리하는 단계입니다 — 만료 확인 · AI 호출 · reply 발행.
     *
     * @param priorFailures 이 레코드가 오기까지 실패한 횟수. 최초 레코드는 {@code 0}입니다
     */
    private void handle(RecommendationCommand command, int priorFailures) {
        Instant receivedAt = Instant.now();
        queueWait.record(Duration.between(command.enqueuedAt(), receivedAt));

        if (command.hasExpired(receivedAt)) {
            // BUSINESS: 이미 저하 응답이 나간 요청이다. 유료 호출을 쓰지 않고 버린다.
            expiredInQueue.increment();
            log.info(
                    "만료된 작업이라 AI를 호출하지 않고 버린다. correlationId={} expiresAt={}",
                    command.correlationId(),
                    command.expiresAt());
            return;
        }

        Optional<RecommendationResult> result;
        try {
            result = aiClient.recommend(command);
        } catch (AiCallFailedException failed) {
            // nack이다 — 재시도 · 만료 폐기 · DLQ 격리 셋 중 하나로 끝난다.
            retryOrDeadLetter(command, priorFailures, failed);
            return;
        } catch (RuntimeException broken) {
            // 계약이 정한 실패는 "호출이 성립하지 않은 것" 하나이고(5절), 그 밖의 예외는 코드가
            // 깨진 것이다. 그 요청은 대기 초과로 끝난다 — 자체 큐 워커와 같은 판단이다.
            log.error("작업 처리가 예상 밖의 이유로 실패했다. correlationId={}", command.correlationId(), broken);
            return;
        }

        // 비어 있으면 AI 서버가 만료로 버린 요청이다(204). 받을 대기 객체가 없으므로 내보내지 않는다.
        if (result.isEmpty()) {
            expiredAtAi.increment();
            return;
        }
        publishReply(result.get());
        // NOTE: 만료로 버린 작업과 실패한 작업은 이 타이머에 넣지 않는다. 처리 시간이 아니라
        //       폐기 시간이라, 섞으면 0에 가까운 표본이 분포를 끌어내려 K-7의 처리 지연 비교가
        //       흐려진다 — 자체 큐 워커와 같은 경계다.
        queueProcess.record(Duration.between(receivedAt, Instant.now()));
    }

    /**
     * nack 뒤의 판정입니다 — <b>재시도 · 만료 폐기 · DLQ 격리</b> 셋 중 하나로 끝납니다. 자체 큐의
     * {@code RecommendationWorkerPool#retryOrDeadLetter}와 <b>같은 순서로 같은 판정</b>을 합니다.
     *
     * <p>BUSINESS: <b>만료됐으면 재시도하지 않습니다.</b> 재시도는 만료 전에만 의미가 있고, 이미
     * {@code WAIT_TIMEOUT} 응답이 나간 요청에 유료 호출을 한 번 더 쓰지 않습니다 ({@code K-5}).
     * <b>이때 reply를 내지 않습니다</b> — 받을 대기 객체가 이미 없어서, 내면 reply 토픽을 지나
     * 폐기 카운터({@code recommendation.result.orphaned})만 올립니다.
     *
     * <p>BUSINESS: <b>타임아웃은 재시도하지 않고 바로 격리합니다</b>(#241). 4초를 다 쓴 호출을 남은
     * 1초에 다시 걸 수 없어서, 걸면 사용자는 {@code WAIT_TIMEOUT}을 받고 그 호출은 받는 쪽이 없는
     * 유료 호출이 됩니다. 자체 큐와 같은 판정입니다 (contracts/queue.md 5절).
     *
     * <p>BUSINESS: <b>서킷은 "더 시도하지 않기로 판정한 자리"에서 실패 하나를 셉니다</b>
     * (contracts/queue.md 11.1). 시도마다 세면 요청 하나가 서킷에 둘로 잡혀 실패율이 실제의 두
     * 배가 됩니다 — 그래서 재시도로 넘길 때는 세지 않습니다.
     */
    private void retryOrDeadLetter(RecommendationCommand command, int priorFailures, AiCallFailedException cause) {
        String correlationId = command.correlationId();
        int failureCount = priorFailures + 1;

        if (command.hasExpired(Instant.now())) {
            expiredAtRetry.increment();
            aiClient.recordFinalFailure(cause);
            log.info("실패했지만 이미 만료된 작업이라 재시도하지 않고 버린다. correlationId={}", correlationId);
            return;
        }
        if (!cause.timedOut() && failureCount <= retryLimit) {
            publishRetry(command, failureCount);
            retries.increment();
            log.warn("AI 호출 실패로 재시도한다 ({}/{}). correlationId={}", failureCount, retryLimit, correlationId, cause);
            return;
        }
        if (cause.timedOut()) {
            log.warn("AI 호출이 타임아웃이라 재시도하지 않고 격리한다. correlationId={}", correlationId);
        }

        log.warn("재시도까지 실패해 DLQ로 격리한다. correlationId={}", correlationId, cause);
        aiClient.recordFinalFailure(cause);
        publishDeadLetter(command, failureCount, cause);
        deadLettered.increment();
        // 격리한 작업의 요청을 여기서 끝낸다. 끝내지 않으면 AI 실패가 근거 항목이 비는
        // WAIT_TIMEOUT으로 잡혀 #37이 두 사유를 구분하지 못한다 (contracts/queue.md 5절).
        publishReply(RecommendationResult.aiPathFailed(correlationId));
    }

    /**
     * 같은 작업을 요청 토픽에 다시 넣습니다 — <b>{@code correlationId}를 새로 만들지 않습니다.</b>
     * 바꾸면 대기 레지스트리가 결과를 못 찾습니다 (contracts/queue.md 5절).
     *
     * <p>BUSINESS: <b>큐 "뒤"에 넣는 것이 로그 append로 성립합니다.</b> 앞에 꽂으면 실패한 작업이
     * 아직 만료되지 않은 새 작업을 계속 밀어내는데, Kafka는 오프셋을 되돌리지 않는 한 뒤에만
     * 붙습니다 — 자체 큐의 {@code queue.offer(command)}와 같은 자리입니다.
     *
     * <p>NOTE: <b>파티션 키가 {@code correlationId} 그대로라 원래 레코드와 같은 파티션에 붙습니다</b>
     * (#194 확인 항목). 키가 UUID라 새 요청과 같은 분포를 갖고, 재시도가 특정 파티션에 몰리지
     * 않습니다. 다만 "뒤"는 <b>전역 순서가 아니라 그 파티션의 뒤</b>입니다 — 다른 파티션이 비어
     * 있으면 그쪽 작업이 먼저 처리됩니다. 파티션이 여럿인 이상 이건 재시도의 성질이 아니라
     * 토픽의 성질이고, {@code K-7}이 재는 것이 그 병렬성 자체입니다 (계약 6절).
     *
     * <p>NOTE: 본문을 <b>다시 직렬화하지 않고</b> 원본을 그대로 옮길 수도 있지만, 그러려면 원본
     * 문자열을 여기까지 들고 와야 합니다. 같은 레코드를 다시 쓰는 비용보다 인자 하나가 늘어나는
     * 쪽이 읽기 나빠서 다시 씁니다 — {@code expiresAt}은 값이 그대로라 늘어나지 않습니다.
     */
    private void publishRetry(RecommendationCommand command, int failureCount) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(commandTopic, command.correlationId(), objectMapper.writeValueAsString(command));
        addCorrelationId(record, command.correlationId());
        record.headers().add(HEADER_RETRY_ATTEMPT, String.valueOf(failureCount).getBytes(StandardCharsets.UTF_8));
        send(record, "재시도 레코드를 요청 토픽에 내지 못했다", command.correlationId());
    }

    /**
     * 재시도까지 실패한 작업을 DLQ 토픽으로 격리합니다.
     *
     * <p>NOTE: <b>상한이 없습니다.</b> 자체 큐의 {@code dlq-capacity}에 대응하는 값이 Kafka에는
     * 없고, 상한은 디스크와 토픽 보존 기간입니다 (contracts/queue.md 6절). 대응하지 않는다는
     * 사실을 숨기지 않는 자리가 이 주석입니다.
     *
     * <p>NOTE: 본문은 <b>실패한 작업 그 자체</b>이고 결과가 아닙니다. 무엇이 실패했는지가 남아야
     * 하고, 사유는 {@link #HEADER_DLQ_REASON} 헤더로 나릅니다.
     */
    private void publishDeadLetter(RecommendationCommand command, int failureCount, Throwable cause) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(dlqTopic, command.correlationId(), objectMapper.writeValueAsString(command));
        addCorrelationId(record, command.correlationId());
        record.headers().add(HEADER_RETRY_ATTEMPT, String.valueOf(failureCount).getBytes(StandardCharsets.UTF_8));
        record.headers()
                .add(HEADER_DLQ_REASON, String.valueOf(cause.getMessage()).getBytes(StandardCharsets.UTF_8));
        send(record, "작업을 DLQ 토픽으로 격리하지 못했다", command.correlationId());
    }

    /**
     * 레코드의 {@link #HEADER_RETRY_ATTEMPT} 헤더를 읽습니다 — <b>없으면 0</b>입니다.
     *
     * <p>NOTE: 값이 숫자가 아니면 0으로 봅니다. 우리가 쓴 헤더가 아니라는 뜻이고, 여기서 던지면
     * 계약이 정하지 않은 실패 하나가 파티션을 막습니다 — 최악의 결과는 재시도를 한 번 더 하는
     * 것인데, 그건 {@code expiresAt}이 막습니다.
     */
    private static int failureCountOf(ConsumerRecord<String, String> record) {
        Header header = record.headers().lastHeader(HEADER_RETRY_ATTEMPT);
        if (header == null || header.value() == null) {
            return 0;
        }
        try {
            return Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8));
        } catch (NumberFormatException notOurs) {
            log.warn("{} 헤더를 숫자로 읽지 못했다 — 0으로 본다. offset={}", HEADER_RETRY_ATTEMPT, record.offset());
            return 0;
        }
    }

    /**
     * 결과를 reply 토픽으로 냅니다 — {@code correlationId}를 <b>헤더와 키에 같이</b> 싣습니다.
     *
     * <p>NOTE: reply 경로(#194)가 <b>본문을 열지 않고</b> 짝을 찾을 수 있어야 합니다
     * (contracts/queue.md 2절). 발행 지점({@link KafkaRecommendationDispatcher})이 요청 레코드에
     * 같은 규칙을 쓰므로 상수를 그쪽과 공유합니다.
     */
    private void publishReply(RecommendationResult result) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(replyTopic, result.correlationId(), objectMapper.writeValueAsString(result));
        addCorrelationId(record, result.correlationId());
        send(record, "결과를 reply 토픽에 내지 못했다", result.correlationId());
    }

    private static void addCorrelationId(ProducerRecord<String, String> record, String correlationId) {
        record.headers()
                .add(
                        KafkaRecommendationDispatcher.HEADER_CORRELATION_ID,
                        correlationId.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 레코드 하나를 내보냅니다 — <b>발행 결과를 기다리지 않습니다</b>(계약 8절).
     *
     * <p>실패하면 로그만 남깁니다. 이 요청은 대기 예산 안에 결과를 못 받고, 커밋은 이미 됐으며
     * 재전달해도 만료 가드가 버리므로(위 {@link #onMessage} 주석) 여기서 할 수 있는 것이 그것뿐입니다.
     * <b>예외를 위로 던지지 않는 이유</b>는 그러면 호출 실패 신호가 요청 경로 밖으로 새어
     * {@code K-1} 에러율에 섞이기 때문입니다 (contracts/queue.md 5절).
     */
    private void send(ProducerRecord<String, String> record, String failureMessage, String correlationId) {
        producer.send(record).whenComplete((ignored, failure) -> {
            if (failure != null) {
                log.error("{}. correlationId={}", failureMessage, correlationId, failure);
            }
        });
    }

    /**
     * 리스너 컨테이너를 만듭니다 — <b>동시성 · ack 모드 · 종료 유예 · 스레드 이름</b>이 여기 모여
     * 있습니다.
     *
     * <p>BUSINESS: 동시성이 {@code parallelism}이고 그 값이 곧 파티션 수입니다 — 같은 환경변수
     * 하나({@code RECOMMENDATION_DISPATCH_PARALLELISM})가 여기와 compose의 {@code --partitions}를
     * 동시에 움직입니다 (contracts/queue.md 10절).
     */
    private ConcurrentMessageListenerContainer<String, String> containerOf(
            ConsumerFactory<String, String> consumerFactory,
            String commandTopic,
            String consumerGroup,
            int parallelism) {
        ContainerProperties properties = new ContainerProperties(commandTopic);
        properties.setMessageListener(this);
        // 그룹을 컨슈머 팩토리가 아니라 여기에 둔다. 파티션 배분의 단위라 동시성 · ack 모드와
        // 같은 자리에서 읽히는 편이, 회차 스냅샷을 되짚을 때 짚을 곳이 하나다.
        properties.setGroupId(consumerGroup);
        // 수동 ack이다. 부르지 않으면 커밋되지 않는다 — 이 한 줄이 전달 보장의 기준선이다.
        properties.setAckMode(ContainerProperties.AckMode.MANUAL);
        // 종료 시 "폴해 뒀지만 아직 처리하지 않은 레코드"를 버리는 자리다. 위 stop() 주석 참고.
        properties.setStopImmediate(true);
        properties.setShutdownTimeout(SHUTDOWN_GRACE.toMillis());
        properties.setListenerTaskExecutor(new SimpleAsyncTaskExecutor(THREAD_NAME_PREFIX));

        ConcurrentMessageListenerContainer<String, String> listeners =
                new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
        listeners.setConcurrency(parallelism);
        // 기동을 config/DispatchConfig의 start()가 맡는다. 자체 큐 워커 풀과 같은 방식이라
        // "언제 뜨고 언제 멈추는가"가 두 구현에서 같은 자리에 있다.
        listeners.setAutoStartup(false);
        return listeners;
    }
}
