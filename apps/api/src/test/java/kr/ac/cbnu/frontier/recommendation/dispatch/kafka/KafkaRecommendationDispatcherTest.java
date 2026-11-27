/**
 * 이 파일은 Kafka 발행 지점이 <b>호출 순서 · 백프레셔 신호 · 메시지 모양</b>을 지키는지
 * 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): KafkaRecommendationDispatcher · PendingRequestRegistry · KafkaTemplate
 * <p>워크플로우 단계: [발행 · 거부 · 누수 확인] -&gt; 컨슈머 연결(#197) -&gt; 큐 비교 회차(#35 · #38)
 *
 * <p>BUSINESS: <b>여기서 보는 셋은 깨져도 평상시 증상이 없습니다.</b> 등록보다 발행이 먼저인 것,
 * 거부가 저하가 아닌 {@code 500}으로 나가는 것, 거부된 요청이 레지스트리에 남는 것 — 셋 다
 * 드러나는 시점이 12월 측정 회차입니다 (contracts/queue.md 1·4절).
 *
 * <p>NOTE: <b>버퍼 포화 자체는 재현하지 못했습니다.</b> {@code buffer.memory}를 채우려면 브로커가
 * 레코드를 받지 않는 상태에서 그 크기만큼 발행해야 하는데, 로컬에서 그 상태를 안정적으로 만들려면
 * 브로커를 띄우고 멈춰야 해서 CI 시간(#181)에 그대로 들어옵니다. 대신 <b>같은 노브가 거는
 * 상한</b>({@code max.block.ms} 만료)을 붙지 않는 브로커 주소로 재현합니다 — 계약 4절이 "걸리는
 * 자리는 프로듀서 버퍼"라고 정한 그 경로이고, 거부가 나오는 예외 타입도 같습니다. 이 한계는
 * contracts/queue.md 4절에 적어 뒀습니다.
 *
 * <p>NOTE: 실제 브로커를 띄우지 않습니다. 발행이 브로커에 실제로 닿는지는 컨슈머가 생긴 뒤
 * (#197) 양쪽을 한 번에 보는 편이 싸고, 지금 그것만 위해 브로커를 띄우면 CI가 매번 그 값을 냅니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class KafkaRecommendationDispatcherTest {

    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);
    private static final String TOPIC = "recommendation-command";

    private MeterRegistry meterRegistry;
    private PendingRequestRegistry registry;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        registry = new PendingRequestRegistry(meterRegistry);
        objectMapper = JsonMapper.builder().build();
    }

    @Test
    void registersTheWaiterBeforeItPublishes() {
        AtomicInteger pendingAtPublish = new AtomicInteger(-1);
        KafkaTemplate<String, String> producer = producerThat(record -> {
            // 발행 시점에 이미 대기 객체가 있어야 한다. 뒤집히면 아주 빨리 처리된 결과가
            // 도착했을 때 받을 곳이 없다 (contracts/queue.md 1절).
            pendingAtPublish.set(registry.size());
            return new CompletableFuture<>();
        });
        KafkaRecommendationDispatcher dispatcher = dispatcher(producer);

        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command());

        assertThat(pendingAtPublish).hasValue(1);
        assertThat(waiter).isNotDone();
        assertThat(dispatchCount("accepted")).isEqualTo(1.0);
    }

    @Test
    void carriesTheCommandItselfAsTheBodyAndTheCorrelationIdInAHeader() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> published = ArgumentCaptor.forClass(ProducerRecord.class);
        KafkaTemplate<String, String> producer = producerThat(record -> new CompletableFuture<>());
        RecommendationCommand command = command();

        dispatcher(producer).dispatch(command);

        verify(producer).send(published.capture());
        ProducerRecord<String, String> record = published.getValue();
        assertThat(record.topic()).isEqualTo(TOPIC);
        assertThat(record.key()).isEqualTo(command.correlationId());
        // 래퍼 타입을 두지 않는다 — 두면 구현별로 메시지 크기가 달라져 K-7의 입력에 남는다
        // (contracts/queue.md 2절). 본문은 Command의 네 필드 그대로다.
        assertThat(objectMapper.readValue(record.value(), Map.class))
                .containsOnlyKeys("correlationId", "query", "enqueuedAt", "expiresAt");
        assertThat(objectMapper.readValue(record.value(), RecommendationCommand.class))
                .isEqualTo(command);
        // reply 경로(#197)가 본문을 열지 않고 짝을 찾을 수 있어야 한다.
        assertThat(new String(
                        record.headers()
                                .lastHeader(KafkaRecommendationDispatcher.HEADER_CORRELATION_ID)
                                .value(),
                        StandardCharsets.UTF_8))
                .isEqualTo(command.correlationId());
    }

    @Test
    void signalsAFullProducerBufferAsAnExceptionallyCompletedFutureInsteadOfThrowing() {
        // 아무도 듣지 않는 주소다. max.block.ms가 만료되면 프로듀서가 Kafka의 TimeoutException을
        // 내는데, **버퍼에 자리가 없어 기다리다 만료된 경우와 같은 예외이고 같은 노브다.**
        DefaultKafkaProducerFactory<String, String> factory = producerFactoryPointedAtNothing();
        try {
            KafkaRecommendationDispatcher dispatcher = dispatcher(new KafkaTemplate<>(factory));

            CompletableFuture<RecommendationResult> rejected = dispatcher.dispatch(command());

            // 붙잡히지 않고 그 자리에서 예외 완료로 돌아온다 (contracts/queue.md 4절).
            assertThat(rejected).isCompletedExceptionally();
            assertThatThrownBy(rejected::join).hasCauseInstanceOf(QueueSaturatedException.class);
            assertThat(dispatchCount("rejected")).isEqualTo(1.0);
            assertThat(dispatchCount("accepted")).isZero();
            // 거부된 요청까지 남으면 recommendation.pending 이 영구히 올라가 누수 지표가 못 쓰게 된다.
            assertThat(registry.size()).isZero();
        } finally {
            factory.destroy();
        }
    }

    @Test
    void doesNotDressOtherPublishFailuresUpAsBackpressure() {
        IllegalStateException brokenWiring = new IllegalStateException("직렬화기가 잘못 꽂혔다");
        KafkaTemplate<String, String> producer = producerThat(record -> CompletableFuture.failedFuture(brokenWiring));

        CompletableFuture<RecommendationResult> failed = dispatcher(producer).dispatch(command());

        // 계약이 정의하지 않은 실패를 QUEUE_SATURATED 저하로 덮으면 #37이 "큐가 막혔다"와
        // "발행이 깨졌다"를 같은 줄에 세운다. 덮지 않은 실패는 그대로 500이 된다.
        assertThatThrownBy(failed::join).hasRootCause(brokenWiring);
        assertThat(dispatchCount("rejected")).isZero();
        assertThat(registry.size()).isZero();
    }

    private KafkaRecommendationDispatcher dispatcher(KafkaTemplate<String, String> producer) {
        return new KafkaRecommendationDispatcher(registry, producer, objectMapper, TOPIC, meterRegistry);
    }

    /** 보낸 레코드를 받아 원하는 future를 돌려주는 목입니다. 브로커를 띄우지 않습니다. */
    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> producerThat(
            java.util.function.Function<ProducerRecord<String, String>, CompletableFuture<Object>> behaviour) {
        KafkaTemplate<String, String> producer = mock(KafkaTemplate.class);
        when(producer.send(any(ProducerRecord.class)))
                .thenAnswer(invocation -> behaviour.apply(invocation.getArgument(0)));
        return producer;
    }

    private static DefaultKafkaProducerFactory<String, String> producerFactoryPointedAtNothing() {
        Map<String, Object> configs = new HashMap<>();
        // 포트 1에는 아무것도 없다. 연결은 프로듀서 생성이 아니라 첫 발행에서 시도된다.
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:1");
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // 테스트가 기다리는 시간이다. 운영값(500ms)보다 짧게 둬서 CI 시간(#181)에 얹히지 않게 한다.
        configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 200);
        return new DefaultKafkaProducerFactory<>(configs);
    }

    private double dispatchCount(String outcome) {
        return meterRegistry
                .get(RecommendationMetricNames.DISPATCH)
                .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .counter()
                .count();
    }

    private static RecommendationCommand command() {
        return RecommendationCommand.create("대전 실내 여행지", Instant.now(), WAIT_TIMEOUT);
    }
}
