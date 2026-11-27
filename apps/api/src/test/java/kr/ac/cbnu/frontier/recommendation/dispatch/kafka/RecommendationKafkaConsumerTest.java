/**
 * 이 파일은 Kafka 소비 지점이 <b>만료 가드 · ack 순서 · 재시도 경계 · DLQ · 동시성 · 종료 절차</b>를
 * 지키는지 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): RecommendationKafkaConsumer · AiRecommendationGateway · KafkaTemplate
 * <p>워크플로우 단계: [수신 · 만료 확인 · 호출 · 재시도/DLQ · reply · commit 검증] -&gt;
 *     reply 수신(RecommendationReplyConsumerTest) -&gt; 큐 비교 회차(#38 {@code K-7})
 *
 * <p>BUSINESS: <b>여기서 보는 것들은 깨져도 평상시 증상이 없습니다.</b> 만료된 작업에 유료 호출이
 * 나가는 것({@code K-5}), 결과를 내기 전에 커밋하는 것(전달 보장), 동시성이 파티션 수와 갈리는
 * 것({@code K-7}) — 전부 드러나는 시점이 12월 측정 회차이고 그때는 이미 두 회차 수치를 같은
 * 표에 놓을 수 없습니다 (contracts/queue.md 2·5·6절).
 *
 * <p>BUSINESS: <b>재시도 경계가 특히 그렇습니다</b>(#194). 넓게 잡아도 테스트는 통과하고 응답도
 * 정상으로 보이지만, 장애 중에 유료 호출이 두 배가 됩니다 — {@code K-5}가 재려는 것이 그
 * 숫자입니다. 그래서 "{@code 200} + {@code DEGRADED}는 재시도하지 않는다"를 따로 봅니다.
 *
 * <p>NOTE: <b>브로커를 띄우지 않습니다.</b> 리스너에 레코드를 직접 넣어 보는 편이 싸고, 여기서
 * 보는 것은 브로커가 아니라 <b>리스너 하나의 처리 순서</b>입니다. 재시도 레코드도 실제로 토픽을
 * 한 바퀴 돌리는 대신 <b>시도 횟수 헤더가 붙은 레코드를 직접 넣어</b> 두 번째 실패를 만듭니다 —
 * 브로커를 지나는 것은 그 헤더 하나뿐이라 재현할 것이 없습니다.
 *
 * <p>NOTE: 종료 절차는 <b>컨테이너 설정으로</b> 확인합니다. 실제 유예 초과를 재현하려면 브로커와
 * 5초가 필요해 CI 시간(#181)에 그대로 들어옵니다. 계약이 요구하는 것은 "대기 중인 것은 버리고
 * 처리 중인 것은 5초 기다린다"이고, 그 둘을 집행하는 값이 {@code stopImmediate} ·
 * {@code shutdownTimeout}입니다 (contracts/queue.md 5절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class RecommendationKafkaConsumerTest {

    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);
    private static final String COMMAND_TOPIC = "recommendation-command";
    private static final String REPLY_TOPIC = "recommendation-result";
    private static final String DLQ_TOPIC = "recommendation-dlq";
    private static final String GROUP = "recommendation-api";
    private static final int PARALLELISM = 3;

    /** {@code recommendation.dispatch.retry} — ADR-010이 "단순 형태만"으로 자른 값이라 1입니다. */
    private static final int RETRY_LIMIT = 1;

    private ObjectMapper objectMapper;
    private AiRecommendationGateway aiClient;

    /** 이름과 태그가 계약 7절대로 나오는지만 본다 — 노출 자체는 MetricsExposureTest가 본다. */
    private SimpleMeterRegistry meterRegistry;

    /** 발행과 ack이 일어난 순서를 그대로 적습니다. 순서 자체가 전달 보장이라 값이 아니라 순서를 봅니다. */
    private List<String> order;

    @BeforeEach
    void setUp() {
        objectMapper = JsonMapper.builder().build();
        aiClient = mock(AiRecommendationGateway.class);
        meterRegistry = new SimpleMeterRegistry();
        order = new ArrayList<>();
    }

    @Test
    void dropsAnExpiredJobWithoutCallingTheAiServerAndStillCommits() {
        // 발행 시점이 대기 예산보다 앞선다 — 이미 저하 응답이 나간 요청이다.
        RecommendationCommand expired = commandEnqueuedAt(Instant.now().minusSeconds(10));
        KafkaTemplate<String, String> producer = producerRecordingOrder();
        Acknowledgment ack = ackRecordingOrder();

        consumer(producer).onMessage(recordOf(expired), ack);

        // 아무도 받지 않을 응답에 유료 호출을 쓰지 않는다 (K-5, contracts/queue.md 2절).
        verify(aiClient, never()).recommend(any());
        verify(producer, never()).send(any(ProducerRecord.class));
        // 그래도 커밋은 한다. 하지 않으면 재기동 때마다 같은 레코드를 다시 읽는다.
        assertThat(order).containsExactly("ack");
    }

    @Test
    void publishesTheReplyBeforeItCommits() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(fresh.correlationId())));
        KafkaTemplate<String, String> producer = producerRecordingOrder();

        consumer(producer).onMessage(recordOf(fresh), ackRecordingOrder());

        // 뒤집히면 컨슈머가 죽었을 때 작업이 조용히 사라지고, 자체 큐의 "결과를 넘긴 뒤 슬롯
        // 반납"과 전달 보장이 어긋난다 — 그러면 K-7이 큐가 아니라 전달 보장을 비교한다.
        assertThat(order).containsExactly("send", "ack");
    }

    @Test
    void carriesTheCorrelationIdInTheReplyHeaderAndKey() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(fresh.correlationId())));
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        KafkaTemplate<String, String> producer = producerRecordingOrder(published);

        consumer(producer).onMessage(recordOf(fresh), ackRecordingOrder());

        ProducerRecord<String, String> reply = published.getFirst();
        assertThat(reply.topic()).isEqualTo(REPLY_TOPIC);
        assertThat(reply.key()).isEqualTo(fresh.correlationId());
        // reply 경로(#194)가 본문을 열지 않고 짝을 찾을 수 있어야 한다 (계약 2절).
        assertThat(new String(
                        reply.headers()
                                .lastHeader(KafkaRecommendationDispatcher.HEADER_CORRELATION_ID)
                                .value(),
                        StandardCharsets.UTF_8))
                .isEqualTo(fresh.correlationId());
        assertThat(objectMapper.readValue(reply.value(), RecommendationResult.class))
                .isEqualTo(answered(fresh.correlationId()));
    }

    /**
     * 호출이 성립하지 않은 첫 번째 경우입니다 — <b>저하로 접지 않고 요청 토픽에 다시 넣습니다</b>.
     * 여기서 바로 접으면 {@code retry: 1}이 Kafka arm에서만 0이 되고, 그 차이가 {@code K-1} ·
     * {@code K-5}로 나타납니다 (contracts/queue.md 5·6절).
     */
    @Test
    void retriesOnceOnTheRequestTopicInsteadOfReplyingDegradedRightAway() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        AiCallFailedException failed = new AiCallFailedException("AI 서버가 500을 냈다", new IllegalStateException());
        when(aiClient.recommend(any())).thenThrow(failed);
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        KafkaTemplate<String, String> producer = producerRecordingOrder(published);

        consumer(producer).onMessage(recordOf(fresh), ackRecordingOrder());

        ProducerRecord<String, String> retried = published.getFirst();
        assertThat(retried.topic()).isEqualTo(COMMAND_TOPIC);
        // 같은 키라 원래 레코드와 같은 파티션에 붙고, 로그 append라 그 파티션의 "뒤"다.
        assertThat(retried.key()).isEqualTo(fresh.correlationId());
        // correlationId를 새로 만들면 대기 레지스트리가 결과를 못 찾는다 (계약 5절).
        assertThat(objectMapper.readValue(retried.value(), RecommendationCommand.class))
                .isEqualTo(fresh);
        assertThat(headerOf(retried, RecommendationKafkaConsumer.HEADER_RETRY_ATTEMPT))
                .isEqualTo("1");
        // 아직 "더 시도하지 않기로 판정한 자리"가 아니다. 시도마다 세면 요청 하나가 서킷에
        // 둘로 잡혀 실패율이 실제의 두 배가 된다 (contracts/queue.md 11.1).
        verify(aiClient, never()).recordFinalFailure(any());
        assertThat(order).containsExactly("send", "ack");
    }

    /**
     * 두 번째 실패입니다 — DLQ로 격리하고 <b>그 요청을 저하로 끝냅니다</b>. 끝내지 않으면 대기
     * 객체가 타임아웃까지 남아, AI 실패가 근거 항목이 비는 {@code WAIT_TIMEOUT}으로 잡혀 계약
     * 4절이 나눠 둔 두 사유를 #37이 구분하지 못합니다.
     */
    @Test
    void deadLettersTheSecondFailureAndStillClosesTheRequestWithAiPathFailed() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        AiCallFailedException failed = new AiCallFailedException("AI 서버가 또 500을 냈다", new IllegalStateException());
        when(aiClient.recommend(any())).thenThrow(failed);
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        KafkaTemplate<String, String> producer = producerRecordingOrder(published);

        consumer(producer).onMessage(retriedRecordOf(fresh, 1), ackRecordingOrder());

        ProducerRecord<String, String> deadLetter = published.getFirst();
        assertThat(deadLetter.topic()).isEqualTo(DLQ_TOPIC);
        // 격리된 레코드를 브로커 쪽에서 들여다볼 때 무엇 때문에 갔는지가 남아 있어야 한다 —
        // 재처리·조회 도구가 없기 때문이다 (ADR-010).
        assertThat(headerOf(deadLetter, RecommendationKafkaConsumer.HEADER_DLQ_REASON))
                .isEqualTo(failed.getMessage());
        assertThat(headerOf(deadLetter, RecommendationKafkaConsumer.HEADER_RETRY_ATTEMPT))
                .isEqualTo("2");

        ProducerRecord<String, String> reply = published.get(1);
        assertThat(reply.topic()).isEqualTo(REPLY_TOPIC);
        RecommendationResult result = objectMapper.readValue(reply.value(), RecommendationResult.class);
        assertThat(result.outcome()).isEqualTo(RecommendationOutcome.DEGRADED);
        assertThat(result.degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        // 재시도가 끝난 자리다 — 여기서 한 번만 센다 (contracts/queue.md 11.1).
        verify(aiClient).recordFinalFailure(failed);
        assertThat(order).containsExactly("send", "send", "ack");
    }

    /**
     * 첫 실패라도 <b>타임아웃이면 재시도하지 않고 격리합니다</b>(#241) — 4초를 다 쓴 호출을 남은
     * 1초에 다시 걸면 사용자는 {@code WAIT_TIMEOUT}을 받습니다. 자체 큐와 같은 판정입니다.
     */
    @Test
    void deadLettersATimeoutOnTheFirstFailureInsteadOfRetrying() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        AiCallFailedException timedOut =
                new AiCallFailedException("AI 호출 타임아웃", new SocketTimeoutException("read timed out"));
        when(aiClient.recommend(any())).thenThrow(timedOut);
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        KafkaTemplate<String, String> producer = producerRecordingOrder(published);

        consumer(producer).onMessage(recordOf(fresh), ackRecordingOrder());

        assertThat(published).extracting(ProducerRecord::topic).containsExactly(DLQ_TOPIC, REPLY_TOPIC);
        assertThat(headerOf(published.getFirst(), RecommendationKafkaConsumer.HEADER_RETRY_ATTEMPT))
                .isEqualTo("1");
        RecommendationResult result = objectMapper.readValue(published.get(1).value(), RecommendationResult.class);
        assertThat(result.degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        verify(aiClient).recordFinalFailure(timedOut);
    }

    /**
     * {@code 200} + {@code DEGRADED}는 <b>정상 결과</b>라 재시도하지 않습니다. 넓게 잡으면 장애
     * 중에 유료 호출이 두 배가 됩니다 ({@code K-5}, contracts/queue.md 5절의 경계 표).
     */
    @Test
    void neverRetriesAResultTheAiServerActuallyReturned() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any())).thenReturn(Optional.of(degraded(fresh.correlationId())));
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        KafkaTemplate<String, String> producer = producerRecordingOrder(published);

        consumer(producer).onMessage(recordOf(fresh), ackRecordingOrder());

        assertThat(published).singleElement().extracting(ProducerRecord::topic).isEqualTo(REPLY_TOPIC);
        verify(aiClient, never()).recordFinalFailure(any());
    }

    /**
     * 재시도가 {@code expiresAt}을 늘리지 않는다는 것의 반대편입니다 — 재시도 도중 만료되면 그대로
     * 버립니다. 이미 {@code WAIT_TIMEOUT} 응답이 나간 요청에 유료 호출을 한 번 더 쓰지 않습니다.
     */
    @Test
    void neverRetriesAJobThatExpiredWhileTheCallWasFailing() throws InterruptedException {
        // 수신 시점에는 살아 있었고 호출이 실패하는 사이에 예산을 넘겼다. 붙여 두면 느린 머신에서
        // 수신 시점 만료 폐기(handle의 가드)로 빠져 재시도 판정을 한 번도 지나지 않는다.
        RecommendationCommand almostExpired =
                RecommendationCommand.create("대전 실내 여행지", Instant.now(), Duration.ofMillis(500));
        when(aiClient.recommend(any())).thenAnswer(invocation -> {
            Thread.sleep(700);
            throw new AiCallFailedException("느리게 실패", new IllegalStateException("read timed out"));
        });
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        KafkaTemplate<String, String> producer = producerRecordingOrder(published);

        consumer(producer).onMessage(recordOf(almostExpired), ackRecordingOrder());

        // 재시도도 DLQ도 없고 reply도 없다 — 받을 대기 객체가 이미 없어서, 내면 폐기 카운터만 올린다.
        assertThat(published).isEmpty();
        assertThat(order).containsExactly("ack");
    }

    /** 계약이 정한 모양이 아닌 메시지 하나가 파티션을 영영 막지 않아야 합니다. */
    @Test
    void commitsAMalformedRecordInsteadOfBlockingThePartition() {
        KafkaTemplate<String, String> producer = producerRecordingOrder();
        ConsumerRecord<String, String> garbage = new ConsumerRecord<>(COMMAND_TOPIC, 0, 7L, "key", "{ 깨진 JSON");

        consumer(producer).onMessage(garbage, ackRecordingOrder());

        verify(aiClient, never()).recommend(any());
        assertThat(order).containsExactly("ack");
    }

    /**
     * 계약 6절이 "컨슈머 동시성 = 파티션 수 = {@code parallelism}"으로 정한 자리입니다. 두 구현이
     * 같은 키를 읽어야 회차 스크립트가 하나로 유지됩니다.
     */
    @Test
    void readsItsConcurrencyFromTheSharedParallelismKnob() {
        assertThat(consumer(producerRecordingOrder()).container().getConcurrency())
                .isEqualTo(PARALLELISM);
    }

    @Test
    void commitsManuallyAndKeepsTheSameShutdownRuleAsTheInMemoryQueue() {
        ContainerProperties properties =
                consumer(producerRecordingOrder()).container().getContainerProperties();

        // 수동 ack — 부르지 않으면 커밋되지 않는다. 이 한 줄이 전달 보장의 기준선이다.
        assertThat(properties.getAckMode()).isEqualTo(ContainerProperties.AckMode.MANUAL);
        // 대기 중인 작업(폴해 뒀지만 처리하지 않은 레코드)을 버리는 자리다. 커밋하지 않고 나가면
        // 재기동 후 다시 읽히지만 그때는 만료돼 있어 자체 큐가 버리는 것과 결과가 같다.
        assertThat(properties.isStopImmediate()).isTrue();
        // 처리 중인 작업을 기다려 주는 한도 — 자체 큐의 5초와 같은 값이다 (contracts/queue.md 5절).
        assertThat(properties.getShutdownTimeout()).isEqualTo(RecommendationKafkaConsumer.SHUTDOWN_GRACE.toMillis());
        assertThat(properties.getGroupId()).isEqualTo(GROUP);
    }

    /**
     * 계약 7절이 "합치지 않는다"로 못박은 자리입니다 — 대기와 처리가 <b>다른 타이머</b>에
     * 들어가야 파티션을 늘렸을 때 줄어든 것이 어느 쪽인지 나눌 수 있습니다. {@code K-7}이 보려는
     * 것은 대기 쪽입니다.
     */
    @Test
    void timesTheWaitAndTheProcessingSeparately() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any())).thenReturn(Optional.of(answered(fresh.correlationId())));

        consumer(producerRecordingOrder()).onMessage(recordOf(fresh), ackRecordingOrder());

        assertThat(timerCount(RecommendationMetricNames.QUEUE_WAIT)).isEqualTo(1);
        assertThat(timerCount(RecommendationMetricNames.QUEUE_PROCESS)).isEqualTo(1);
    }

    /**
     * 만료로 버린 작업은 <b>처리 시간이 아니라 폐기 시간</b>이라 처리 타이머에 넣지 않습니다.
     * 섞으면 0에 가까운 표본이 분포를 끌어내려 {@code K-7}의 처리 지연 비교가 흐려집니다 —
     * 자체 큐 워커와 같은 경계입니다. 대기 쪽은 실제로 기다린 시간이라 그대로 셉니다.
     */
    @Test
    void keepsTheDiscardOfAnExpiredJobOutOfTheProcessingTimer() {
        RecommendationCommand expired = commandEnqueuedAt(Instant.now().minusSeconds(10));

        consumer(producerRecordingOrder()).onMessage(recordOf(expired), ackRecordingOrder());

        assertThat(timerCount(RecommendationMetricNames.QUEUE_WAIT)).isEqualTo(1);
        assertThat(timerCount(RecommendationMetricNames.QUEUE_PROCESS)).isZero();
        assertThat(expiredCount(RecommendationMetricNames.STAGE_QUEUE)).isEqualTo(1);
        assertThat(activeGauge()).isZero();
    }

    /** 재시도와 격리가 계약 7절의 이름으로 세어지는 자리입니다 — 값은 장애가 나야 붙습니다. */
    @Test
    void countsTheRetryAndTheDeadLetterUnderTheContractNames() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any()))
                .thenThrow(new AiCallFailedException("AI 서버가 500을 냈다", new IllegalStateException()));
        RecommendationKafkaConsumer consumer = consumer(producerRecordingOrder());

        consumer.onMessage(recordOf(fresh), ackRecordingOrder());

        assertThat(counterValue(RecommendationMetricNames.RETRY)).isEqualTo(1);
        assertThat(counterValue(RecommendationMetricNames.DLQ)).isZero();

        // 두 번째 실패다 — 여기서 격리로 넘어간다.
        consumer.onMessage(retriedRecordOf(fresh, 1), ackRecordingOrder());

        assertThat(counterValue(RecommendationMetricNames.RETRY)).isEqualTo(1);
        assertThat(counterValue(RecommendationMetricNames.DLQ)).isEqualTo(1);
    }

    @Test
    void excludesAiExpiryFromProcessingAndCommitsWithoutPublishing() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any())).thenReturn(Optional.empty());
        KafkaTemplate<String, String> producer = producerRecordingOrder();

        consumer(producer).onMessage(recordOf(fresh), ackRecordingOrder());

        verify(aiClient).recommend(any());
        verify(producer, never()).send(any(ProducerRecord.class));
        assertThat(order).containsExactly("ack");
        assertThat(timerCount(RecommendationMetricNames.QUEUE_WAIT)).isEqualTo(1);
        assertThat(timerCount(RecommendationMetricNames.QUEUE_PROCESS)).isZero();
        assertThat(expiredCount(RecommendationMetricNames.STAGE_AI)).isEqualTo(1);
    }

    @Test
    void excludesFailedAttemptsEvenWhenDeadLetterPublishesADegradedResult() {
        RecommendationCommand fresh = commandEnqueuedAt(Instant.now());
        when(aiClient.recommend(any())).thenThrow(new AiCallFailedException("503", new IllegalStateException("503")));
        List<ProducerRecord<String, String>> published = new ArrayList<>();
        RecommendationKafkaConsumer consumer = consumer(producerRecordingOrder(published));

        consumer.onMessage(recordOf(fresh), ackRecordingOrder());
        consumer.onMessage(retriedRecordOf(fresh, 1), ackRecordingOrder());

        assertThat(timerCount(RecommendationMetricNames.QUEUE_WAIT)).isEqualTo(2);
        assertThat(timerCount(RecommendationMetricNames.QUEUE_PROCESS)).isZero();
        assertThat(published).extracting(ProducerRecord::topic).containsExactly(COMMAND_TOPIC, DLQ_TOPIC, REPLY_TOPIC);
    }

    private double timerCount(String name) {
        return meterRegistry
                .get(name)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .timer()
                .count();
    }

    private double expiredCount(String stage) {
        return meterRegistry
                .get(RecommendationMetricNames.QUEUE_EXPIRED)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_STAGE, stage)
                .counter()
                .count();
    }

    private double activeGauge() {
        return meterRegistry
                .get(RecommendationMetricNames.QUEUE_ACTIVE)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .gauge()
                .value();
    }

    private double counterValue(String name) {
        return meterRegistry
                .get(name)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .counter()
                .count();
    }

    @SuppressWarnings("unchecked")
    private RecommendationKafkaConsumer consumer(KafkaTemplate<String, String> producer) {
        // 컨슈머 팩토리는 기동하지 않는다 — 여기서 보는 것은 리스너 하나의 처리 순서다.
        return new RecommendationKafkaConsumer(
                mock(ConsumerFactory.class),
                producer,
                objectMapper,
                aiClient,
                COMMAND_TOPIC,
                REPLY_TOPIC,
                DLQ_TOPIC,
                GROUP,
                PARALLELISM,
                RETRY_LIMIT,
                meterRegistry);
    }

    private KafkaTemplate<String, String> producerRecordingOrder() {
        return producerRecordingOrder(new ArrayList<>());
    }

    /** 보낸 레코드를 모으고 {@link #order}에 {@code send}를 적는 목입니다. 브로커를 띄우지 않습니다. */
    @SuppressWarnings("unchecked")
    private KafkaTemplate<String, String> producerRecordingOrder(List<ProducerRecord<String, String>> published) {
        KafkaTemplate<String, String> producer = mock(KafkaTemplate.class);
        when(producer.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            published.add(invocation.getArgument(0));
            order.add("send");
            return CompletableFuture.completedFuture(null);
        });
        return producer;
    }

    private Acknowledgment ackRecordingOrder() {
        Acknowledgment ack = mock(Acknowledgment.class);
        org.mockito.Mockito.doAnswer(invocation -> order.add("ack")).when(ack).acknowledge();
        return ack;
    }

    private ConsumerRecord<String, String> recordOf(RecommendationCommand command) {
        return new ConsumerRecord<>(
                COMMAND_TOPIC, 0, 0L, command.correlationId(), objectMapper.writeValueAsString(command));
    }

    /** 시도 횟수 헤더가 붙은 재시도 레코드입니다 — 본문은 최초 레코드와 <b>같습니다</b>. */
    private ConsumerRecord<String, String> retriedRecordOf(RecommendationCommand command, int failureCount) {
        ConsumerRecord<String, String> record = recordOf(command);
        record.headers()
                .add(
                        RecommendationKafkaConsumer.HEADER_RETRY_ATTEMPT,
                        String.valueOf(failureCount).getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private static String headerOf(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private static RecommendationCommand commandEnqueuedAt(Instant enqueuedAt) {
        return RecommendationCommand.create("대전 실내 여행지", enqueuedAt, WAIT_TIMEOUT);
    }

    private static RecommendationResult answered(String correlationId) {
        return new RecommendationResult(
                correlationId, RecommendationOutcome.ANSWERED, "대전에는 실내 여행지가 여럿 있다", List.of(), null);
    }

    /** AI 서버가 {@code 200}으로 준 저하입니다 — 검색은 됐고 생성만 실패한 <b>정상 결과</b>입니다. */
    private static RecommendationResult degraded(String correlationId) {
        return new RecommendationResult(
                correlationId, RecommendationOutcome.DEGRADED, null, List.of(), DegradedReason.AI_PATH_FAILED);
    }
}
