/**
 * 이 파일은 Kafka 구현체의 <b>발행 지점</b>입니다 — 대기 등록과 백프레셔 거부가 여기서
 * 일어납니다. 자체 큐의 {@code InMemoryRecommendationDispatcher}와 <b>같은 자리</b>입니다.
 *
 * <p>상위(호출자): config/DispatchConfig가 조립 · recommendation.web의 Controller가 호출
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · KafkaTemplate · Jackson · Micrometer
 * <p>워크플로우 단계: 캐시 미스 -&gt; [대기 등록 · 토픽 발행 · 거부 판정] -&gt; 컨슈머 처리(#197) -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>등록이 발행보다 먼저입니다.</b> 뒤집으면 아주 빨리 처리된 결과가 도착했을 때
 * 받을 대기 객체가 없습니다 — 브로커를 한 번 지나므로 자체 큐보다 창이 넓지만 규칙은 같습니다
 * (contracts/queue.md 1절).
 *
 * <p>BUSINESS: <b>백프레셔가 걸리는 자리가 프로듀서 버퍼입니다.</b> Kafka는 로그가 디스크라
 * 자체 큐의 bounded queue({@code capacity})와 같은 자리에서 막히지 않습니다. 여기서 거부가
 * 나오는 경로는 {@code buffer.memory}가 찼고 {@code max.block.ms}가 만료된 때 하나뿐입니다
 * (contracts/queue.md 4·6절). <b>이 비대칭은 #38 리포트의 해석 조건입니다.</b>
 *
 * <p>BUSINESS: <b>거부를 예외 완료로 신호합니다.</b> 동기적으로 던지면 호출자가
 * {@code try-catch}와 future 콜백 두 경로를 유지해야 하고, 그러면 {@code DeferredResult} 변환
 * 지점이 둘로 갈립니다. 저하 표기는 {@code assembly}의 책임이라 여기서 만들지 않습니다.
 *
 * <p>BUSINESS: <b>거부할 때 대기 등록을 되돌립니다.</b> 남겨 두면 {@code recommendation.pending}이
 * 거부된 요청 수만큼 영구히 올라가 누수 지표가 못 쓰게 됩니다 (ARCHITECTURE.md 8절).
 *
 * <p>NOTE: 메시지는 {@code RecommendationCommand} <b>그 자체</b>이고 래퍼 타입을 두지 않습니다.
 * 두면 구현별로 메시지 크기가 달라져 그 차이가 {@code K-7}의 입력에 남습니다
 * (contracts/queue.md 2절).
 *
 * <p>NOTE: 직렬화는 <b>평범한 JSON</b>입니다. 자체 큐에는 없는 단계라 포맷이 메시지 크기로
 * {@code K-7}에 남으므로, 크기를 키우는 것을 얹지 않습니다 — spring-kafka의
 * {@code JsonSerializer}는 타입 정보를 {@code __TypeId__} 헤더로 같이 실어 보내고, Avro 계열은
 * 스키마 레지스트리라는 컨테이너를 하나 더 세워야 합니다(예산·{@code K-7} 입력 양쪽 문제). 앱이
 * 이미 쓰는 매퍼(Jackson 3)로 문자열 하나를 만드는 것이 <b>구현 간 차이를 가장 적게 만드는</b>
 * 선택입니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

public class KafkaRecommendationDispatcher implements RecommendationDispatcher {

    /** 메트릭 태그 {@code impl}의 값입니다. 설정값(contracts/queue.md 9절)과 같은 문자열입니다. */
    public static final String IMPL = "kafka";

    /**
     * correlation ID를 싣는 레코드 헤더 이름입니다. 본문에도 같은 값이 있지만, reply 경로(#197)가
     * <b>본문을 열지 않고</b> 짝을 찾을 수 있어야 합니다 (contracts/queue.md 2절).
     */
    public static final String HEADER_CORRELATION_ID = "correlationId";

    private static final String OUTCOME_ACCEPTED = "accepted";
    private static final String OUTCOME_REJECTED = "rejected";

    private final PendingRequestRegistry registry;
    private final KafkaTemplate<String, String> producer;
    private final ObjectMapper objectMapper;
    private final String topic;
    private final Counter accepted;
    private final Counter rejected;

    public KafkaRecommendationDispatcher(
            PendingRequestRegistry registry,
            KafkaTemplate<String, String> producer,
            ObjectMapper objectMapper,
            String topic,
            MeterRegistry meterRegistry) {
        this.registry = registry;
        this.producer = producer;
        this.objectMapper = objectMapper;
        this.topic = topic;
        this.accepted = dispatchCounter(meterRegistry, OUTCOME_ACCEPTED);
        this.rejected = dispatchCounter(meterRegistry, OUTCOME_REJECTED);
    }

    /**
     * 대기 객체를 등록한 뒤 작업을 토픽에 발행합니다. 요청 스레드는 여기서 붙잡히지 않습니다.
     *
     * @param command 발행할 작업. {@code null}이면 프로그래밍 오류라 즉시 던집니다
     * @return 결과가 채워질 대기 객체. 프로듀서 버퍼가 포화면 {@link QueueSaturatedException}으로
     *     <b>예외 완료된 채</b> 돌아옵니다 — 저하 표기는 받는 쪽(assembly)이 합니다
     */
    @Override
    public CompletableFuture<RecommendationResult> dispatch(RecommendationCommand command) {
        Objects.requireNonNull(command, "command");
        // 등록보다 먼저 직렬화한다. 뒤로 미루면 직렬화가 깨졌을 때 레지스트리에 아무도 완료시키지
        // 않을 항목이 남는다 — 그건 계약 위반이 아니라 프로그래밍 오류라 즉시 던지는 쪽이다.
        ProducerRecord<String, String> record = recordOf(command);

        CompletableFuture<RecommendationResult> waiter = registry.register(command.correlationId());
        CompletableFuture<?> sent;
        try {
            sent = producer.send(record);
        } catch (RuntimeException publishFailure) {
            // KafkaTemplate이 동기적으로 던지는 경로다. 우리 계약은 던지지 않는 것이라
            // (contracts/queue.md 4절) 여기서 받아 예외 완료로 바꾼다.
            failPublish(command, waiter, publishFailure);
            return waiter;
        }

        sent.whenComplete((ignored, failure) -> {
            if (failure != null) {
                failPublish(command, waiter, failure);
            }
        });
        // 버퍼 포화는 프로듀서가 호출 스레드에서 그 자리에 콜백을 부르므로, 이 줄에 닿는 시점에
        // 이미 거부가 반영돼 있다 — "거부는 즉시다"(계약 4절)가 성립하는 이유가 이것이다.
        if (!sent.isCompletedExceptionally()) {
            accepted.increment();
        }
        return waiter;
    }

    /**
     * 발행 실패를 대기 객체에 옮깁니다 — 등록을 되돌리는 것이 먼저입니다.
     *
     * <p><b>버퍼 포화만 {@link QueueSaturatedException}입니다.</b> 그 밖의 발행 실패(브로커 거절 ·
     * 직렬화 불가 등)를 같은 예외로 덮으면 계약이 정의하지 않은 실패가 {@code QUEUE_SATURATED}
     * 저하로 집계되고, 그러면 #37이 "큐가 막혔다"와 "발행 자체가 깨졌다"를 같은 줄에 세웁니다.
     * 덮지 않은 실패는 호출자에게 그대로 올라가 {@code 500}이 됩니다
     * (contracts/recommend-public-api.md 8절, {@code RecommendationDeferredResults}).
     */
    private void failPublish(
            RecommendationCommand command, CompletableFuture<RecommendationResult> waiter, Throwable failure) {
        registry.remove(command.correlationId());
        if (isBackpressure(failure)) {
            rejected.increment();
            waiter.completeExceptionally(
                    new QueueSaturatedException("프로듀서 버퍼가 가득 찼다 — correlationId=" + command.correlationId()));
            return;
        }
        waiter.completeExceptionally(failure);
    }

    /**
     * 백프레셔 거부인지 판정합니다.
     *
     * <p>{@code max.block.ms}가 만료되면 프로듀서가 Kafka의
     * {@link org.apache.kafka.common.errors.TimeoutException}을 냅니다 — <b>버퍼에 자리가 없어
     * 기다리다 만료된 경우와 토픽 메타데이터를 기다리다 만료된 경우가 같은 예외입니다.</b> 둘 다
     * "그 시간 안에 발행을 못 넘겼다"이고 같은 노브가 거는 상한이라 여기서 나누지 않습니다.
     */
    private static boolean isBackpressure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof org.apache.kafka.common.errors.TimeoutException) {
                return true;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return false;
    }

    private ProducerRecord<String, String> recordOf(RecommendationCommand command) {
        // 키를 correlationId로 둔다. 한 요청의 레코드가 한 파티션에 묶이고, 키가 UUID라
        // parallelism을 올렸을 때 파티션에 고르게 흩어진다 (contracts/queue.md 6절).
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, command.correlationId(), objectMapper.writeValueAsString(command));
        record.headers().add(HEADER_CORRELATION_ID, command.correlationId().getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private static Counter dispatchCounter(MeterRegistry meterRegistry, String outcome) {
        return Counter.builder(RecommendationMetricNames.DISPATCH)
                .tag(RecommendationMetricNames.TAG_IMPL, IMPL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .description("발행 시도 수. rejected 가 백프레셔가 걸린 횟수다")
                .register(meterRegistry);
    }
}
