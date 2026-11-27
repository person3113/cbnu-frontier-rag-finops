/**
 * 이 파일은 reply 수신 지점이 <b>correlation ID 매칭 · 폐기 · 완료 순서 · 컨슈머 그룹</b>을
 * 지키는지 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): RecommendationReplyConsumer · PendingRequestRegistry
 * <p>워크플로우 단계: reply 발행 -&gt; [수신 · 대기 객체 완료 · 폐기 · commit 검증] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>이게 깨지면 Kafka arm의 모든 요청이 {@code WAIT_TIMEOUT}으로 끝납니다.</b>
 * 근거 항목이 비는 저하라 증상이 "느리다"로 보이고, 계약 4절이 나눠 둔 두 사유를 #37이
 * 구분하지 못합니다 (contracts/queue.md 4절).
 *
 * <p>NOTE: <b>브로커를 띄우지 않습니다.</b> 리스너에 레코드를 직접 넣어 보는 편이 싸고, 여기서
 * 보는 것은 브로커가 아니라 대기 객체를 찾아 완료시키는 <b>한 번의 판정</b>입니다 — 요청 컨슈머
 * 테스트와 같은 판단입니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class RecommendationReplyConsumerTest {

    private static final String REPLY_TOPIC = "recommendation-result";
    private static final String GROUP = "recommendation-api";
    private static final int PARALLELISM = 3;

    private ObjectMapper objectMapper;
    private MeterRegistry meterRegistry;
    private PendingRequestRegistry registry;

    @BeforeEach
    void setUp() {
        objectMapper = JsonMapper.builder().build();
        meterRegistry = new SimpleMeterRegistry();
        registry = new PendingRequestRegistry(meterRegistry);
    }

    @Test
    void completesTheWaitingRequestThatMatchesTheCorrelationId() {
        CompletableFuture<RecommendationResult> waiter = registry.register("corr-1");
        RecommendationResult result = answered("corr-1");

        consumer().onMessage(recordOf(result), mock(Acknowledgment.class));

        assertThat(waiter).isCompletedWithValue(result);
        // 완료된 항목은 레지스트리에서 빠진다 — 남으면 recommendation.pending 이 누수 지표가 아니게 된다.
        assertThat(registry.size()).isZero();
    }

    /**
     * 짝이 없는 결과는 대기 시간을 넘겨 <b>이미 저하 응답이 나간</b> 요청의 것입니다. 조용히
     * 버리면 그 양을 아무도 모르고, 그 값이 {@code Q-8} 초기값이 맞았는지의 근거입니다.
     */
    @Test
    void discardsAResultNobodyIsWaitingForAndCountsIt() {
        consumer().onMessage(recordOf(answered("아무도-안-기다리는-키")), mock(Acknowledgment.class));

        assertThat(registry.size()).isZero();
        assertThat(meterRegistry
                        .get(RecommendationMetricNames.RESULT_ORPHANED)
                        .counter()
                        .count())
                .isEqualTo(1.0);
    }

    /**
     * 다른 요청의 결과가 섞여 들어와도 이 요청은 계속 기다립니다 — 짝이 맞아야만 완료됩니다.
     * 여기가 무너지면 응답이 요청끼리 뒤바뀌고, 그 사실은 부하 회차의 수치에 나타나지 않습니다.
     */
    @Test
    void leavesOtherRequestsWaitingWhenAnUnrelatedResultArrives() {
        CompletableFuture<RecommendationResult> waiter = registry.register("corr-1");

        consumer().onMessage(recordOf(answered("corr-2")), mock(Acknowledgment.class));

        assertThat(waiter).isNotDone();
        assertThat(registry.size()).isEqualTo(1);
    }

    /** 계약이 정한 모양이 아닌 결과 하나가 파티션을 영영 막지 않아야 합니다 (계약 5절). */
    @Test
    void commitsAMalformedReplyInsteadOfBlockingThePartition() {
        CompletableFuture<RecommendationResult> waiter = registry.register("corr-1");
        Acknowledgment ack = mock(Acknowledgment.class);

        consumer().onMessage(new ConsumerRecord<>(REPLY_TOPIC, 0, 7L, "corr-1", "{ 깨진 JSON"), ack);

        org.mockito.Mockito.verify(ack).acknowledge();
        // 그 요청은 대기 초과로 끝난다 — 여기서 저하를 만들지 않는 이유는 계약 8절이다.
        assertThat(waiter).isNotDone();
    }

    /**
     * reply 그룹이 요청 그룹과 <b>달라야</b> 합니다. 같으면 요청 컨슈머가 뜨고 지는 리밸런스가
     * reply 수신까지 멈추고, 그 정지 구간이 대기 예산을 먹어 {@code WAIT_TIMEOUT}으로 나타납니다.
     */
    @Test
    void readsTheReplyTopicUnderItsOwnConsumerGroup() {
        ContainerProperties properties = consumer().container().getContainerProperties();

        assertThat(properties.getTopics()).containsExactly(REPLY_TOPIC);
        assertThat(properties.getGroupId()).isEqualTo(GROUP + RecommendationReplyConsumer.REPLY_GROUP_SUFFIX);
        // 수신이 한 스레드로 좁아지면 그 병목이 K-7의 파티션 곡선에 섞인다 (계약 6절).
        assertThat(consumer().container().getConcurrency()).isEqualTo(PARALLELISM);
        // 수동 ack — 완료시킨 뒤에만 커밋한다. 요청 컨슈머와 같은 규칙이다.
        assertThat(properties.getAckMode()).isEqualTo(ContainerProperties.AckMode.MANUAL);
        assertThat(properties.getShutdownTimeout()).isEqualTo(RecommendationKafkaConsumer.SHUTDOWN_GRACE.toMillis());
    }

    @SuppressWarnings("unchecked")
    private RecommendationReplyConsumer consumer() {
        // 컨슈머 팩토리는 기동하지 않는다 — 여기서 보는 것은 리스너 하나의 판정이다.
        return new RecommendationReplyConsumer(
                mock(ConsumerFactory.class), registry, objectMapper, REPLY_TOPIC, GROUP, PARALLELISM);
    }

    private ConsumerRecord<String, String> recordOf(RecommendationResult result) {
        return new ConsumerRecord<>(
                REPLY_TOPIC, 0, 0L, result.correlationId(), objectMapper.writeValueAsString(result));
    }

    private static RecommendationResult answered(String correlationId) {
        return new RecommendationResult(
                correlationId, RecommendationOutcome.ANSWERED, "대전에는 실내 여행지가 여럿 있다", List.of(), null);
    }
}
