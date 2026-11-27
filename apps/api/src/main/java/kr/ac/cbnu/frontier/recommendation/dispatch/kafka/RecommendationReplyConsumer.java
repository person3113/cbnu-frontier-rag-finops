/**
 * 이 파일은 Kafka 구현체의 <b>reply 수신 지점</b>입니다 — reply 토픽을 읽어 {@code correlationId}로
 * 대기 객체를 찾아 완료시킵니다. 자체 큐에는 <b>대응하는 파일이 없습니다</b>(같은 JVM이라 워커가
 * 레지스트리를 직접 부릅니다). 이 클래스가 곧 요청-응답을 닫는 자리입니다.
 *
 * <p>상위(호출자): config/DispatchConfig가 조립 · 기동 · 종료
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · Jackson · spring-kafka의
 *     ConcurrentMessageListenerContainer
 * <p>워크플로우 단계: 컨슈머 처리 -&gt; reply 발행 -&gt; [reply 수신 · 대기 객체 완료 · commit] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>완료 지점은 {@link PendingRequestRegistry} 하나입니다.</b> spring-kafka의
 * {@code ReplyingKafkaTemplate}을 쓰면 correlation 매칭과 완료가 템플릿 쪽에도 생겨 <b>완료
 * 지점이 둘</b>이 됩니다 — 그러면 계약 1절의 순서 규칙(등록이 발행보다 먼저)이 어느 쪽 기준인지
 * 흐려지고, 누수 지표({@code recommendation.pending})가 보는 맵도 둘로 갈립니다. 레지스트리는
 * 세 구현체가 <b>같은 것</b>을 쓰므로, 여기서 그 자리를 비켜 두면 {@code K-7}의 비교축이
 * "큐"가 아니라 "완료 경로"가 됩니다 (#194, contracts/queue.md 1·4절).
 *
 * <p>BUSINESS: <b>대기 객체가 없으면 결과를 폐기하고 캐시에 넣지 않습니다.</b> 대기 시간을 넘겨
 * 이미 저하 응답이 나간 요청이 여기로 옵니다. 폐기한 수는 {@code recommendation.result.orphaned}로
 * 세어지고(레지스트리가 센다), 조용히 버리면 그 양을 아무도 몰라 {@code Q-8} 초기값이 맞았는지의
 * 근거가 사라집니다 (contracts/queue.md 4·7절).
 *
 * <p>BUSINESS: <b>앱 인스턴스가 1대라는 전제 위에 서 있습니다.</b> 대기 레지스트리가 로컬 메모리라
 * <b>인스턴스를 늘리면 결과가 엉뚱한 인스턴스로 갑니다</b> — 각 인스턴스가 자기 응답만 받도록
 * reply 토픽 파티션을 인스턴스별로 배정해야 하고, 그 설계는 이 Issue의 범위 밖입니다.
 * ADR-010이 남긴 위험이고 {@code ARCHITECTURE.md} 4절이 "#29에서 주석으로 남긴다"고 적어 둔
 * 항목이 <b>이 문단</b>입니다. 지금 구조에서 인스턴스를 늘리면 증상은 "일부 요청만
 * {@code WAIT_TIMEOUT}으로 끝난다"입니다.
 *
 * <p>NOTE: <b>컨슈머 그룹이 요청 쪽과 다릅니다</b> — 설정값에 {@link #REPLY_GROUP_SUFFIX}를 붙인
 * 파생값입니다. 키를 하나 더 열지 않은 이유는 {@code K-7}의 입력을 늘리지 않으려는 것이고, 같은
 * 그룹을 쓰지 않는 이유는 한 그룹 안에서 리밸런스가 <b>구독 토픽과 무관하게 모든 멤버를 멈추기</b>
 * 때문입니다. 요청 컨슈머가 뜨고 지는 것이 reply 수신을 멈추면, 그 정지 구간이 대기 예산을 먹고
 * {@code WAIT_TIMEOUT}으로 나타납니다 (contracts/queue.md 6절).
 *
 * <p>NOTE: <b>본문을 열어 {@code correlationId}를 읽습니다.</b> 헤더에도 같은 값이 있지만
 * (계약 2절) 어차피 결과 본문 전체가 필요하므로, 헤더를 먼저 읽어 두 값이 갈릴 여지를 만들지
 * 않습니다. 헤더는 본문을 <b>열지 않아도</b> 짝을 찾을 수 있게 하려고 실어 둔 것이라 여기서는
 * 쓰이지 않고, 브로커 쪽 도구로 레코드를 들여다볼 때 쓰입니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import java.time.Duration;
import java.time.Instant;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.ObjectMapper;

public class RecommendationReplyConsumer implements AcknowledgingMessageListener<String, String>, AutoCloseable {

    /**
     * 요청 컨슈머 그룹에 붙여 reply 전용 그룹을 만드는 접미사입니다.
     *
     * <p>설정값(`consumer-group`)에서 파생시키는 이유는 위 클래스 주석에 있습니다 — 키를 하나 더
     * 열면 {@code K-7}의 입력이 늘고, 손으로 맞추는 값이 둘이 되면 회차 중에 갈립니다.
     */
    public static final String REPLY_GROUP_SUFFIX = "-reply";

    /** 회차 스냅샷에서 reply 스레드를 이름으로 골라내기 위한 접두사입니다. */
    public static final String THREAD_NAME_PREFIX = "recommendation-kafka-reply-";

    private static final Logger log = LoggerFactory.getLogger(RecommendationReplyConsumer.class);

    private final ConcurrentMessageListenerContainer<String, String> container;
    private final PendingRequestRegistry registry;
    private final ObjectMapper objectMapper;

    public RecommendationReplyConsumer(
            ConsumerFactory<String, String> consumerFactory,
            PendingRequestRegistry registry,
            ObjectMapper objectMapper,
            String replyTopic,
            String consumerGroup,
            int parallelism) {
        this.registry = registry;
        this.objectMapper = objectMapper;
        this.container = containerOf(consumerFactory, replyTopic, consumerGroup + REPLY_GROUP_SUFFIX, parallelism);
    }

    /** reply 컨슈머 스레드를 띄웁니다. 앱 조립 단계에서 한 번 호출합니다 (config/DispatchConfig). */
    public void start() {
        container.start();
        log.info(
                "Kafka reply 컨슈머 {}개를 띄웠다. topic={} group={}",
                container.getConcurrency(),
                container.getContainerProperties().getTopics()[0],
                container.getContainerProperties().getGroupId());
    }

    /**
     * reply 컨슈머를 정리합니다 — 요청 컨슈머({@link RecommendationKafkaConsumer#stop()})와 <b>같은
     * 규칙</b>입니다.
     *
     * <p>NOTE: 여기서 "처리 중"은 AI 호출이 아니라 대기 객체 하나를 완료시키는 일이라 유예가 실제로
     * 쓰일 일이 거의 없습니다. 그래도 같은 값을 쓰는 이유는 종료 절차가 두 컨슈머에서 갈리면
     * 회차 간 수치 차이의 원인을 되짚을 때 짚을 곳이 둘이 되기 때문입니다.
     */
    public void stop() {
        Instant startedAt = Instant.now();
        container.stop();
        Duration elapsed = Duration.between(startedAt, Instant.now());
        if (elapsed.compareTo(RecommendationKafkaConsumer.SHUTDOWN_GRACE) >= 0) {
            log.warn(
                    "종료: {}초 안에 끝나지 않은 reply 컨슈머를 끊었다 (소요 {})",
                    RecommendationKafkaConsumer.SHUTDOWN_GRACE.toSeconds(),
                    elapsed);
        }
    }

    @Override
    public void close() {
        stop();
    }

    /** 테스트가 동시성 · ack 모드 · 그룹을 설정과 대조하는 데 씁니다. */
    ConcurrentMessageListenerContainer<String, String> container() {
        return container;
    }

    /**
     * reply 레코드 하나를 처리합니다 — 대기 객체를 찾아 완료시키고 커밋합니다.
     *
     * <p>BUSINESS: <b>대기 객체가 없으면 폐기합니다.</b> 레지스트리가 세고, 여기서 다시 세지
     * 않습니다 — 두 곳에서 세면 같은 폐기가 두 번 집계됩니다 (contracts/queue.md 7절).
     *
     * @param record reply 토픽의 레코드. 본문은 {@code RecommendationResult} 그 자체입니다
     * @param ack offset commit 수단. 완료시킨 <b>뒤에</b> 부릅니다 — 순서를 뒤집으면 커밋만 되고
     *     결과는 전달되지 않은 창이 생기고, 그 요청은 {@code WAIT_TIMEOUT}으로 끝납니다
     */
    @Override
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            RecommendationResult result = objectMapper.readValue(record.value(), RecommendationResult.class);
            if (!registry.complete(result)) {
                // 대기 시간을 넘겨 이미 저하 응답이 나간 요청이다. 캐시에도 넣지 않는다.
                log.info("대기 객체가 없어 결과를 폐기한다. correlationId={}", result.correlationId());
            }
        } catch (RuntimeException malformed) {
            // 계약이 정한 모양이 아닌 결과다. 재처리해도 같은 자리에서 같은 이유로 실패하므로
            // 커밋하고 넘어간다 — 커밋하지 않으면 이 레코드 하나가 파티션을 영영 막는다
            // (요청 컨슈머의 같은 판단, contracts/queue.md 5절). 그 요청은 대기 초과로 끝난다.
            log.error("reply 메시지를 읽지 못했다 — 커밋하고 넘어간다. offset={}", record.offset(), malformed);
        } finally {
            ack.acknowledge();
        }
    }

    /**
     * reply 리스너 컨테이너를 만듭니다.
     *
     * <p>NOTE: 동시성이 요청 쪽과 같은 {@code parallelism}입니다. reply 토픽도 같은 수의 파티션으로
     * 만들어지고(infra/compose의 {@code kafka-init}), <b>수신이 한 스레드로 좁아지면</b> 그
     * 병목이 {@code K-7}의 파티션 곡선에 섞입니다 — 재려는 것은 큐의 병렬성이지 완료 스레드 수가
     * 아닙니다 (contracts/queue.md 6절).
     */
    private ConcurrentMessageListenerContainer<String, String> containerOf(
            ConsumerFactory<String, String> consumerFactory, String replyTopic, String group, int parallelism) {
        ContainerProperties properties = new ContainerProperties(replyTopic);
        properties.setMessageListener(this);
        properties.setGroupId(group);
        properties.setAckMode(ContainerProperties.AckMode.MANUAL);
        properties.setStopImmediate(true);
        properties.setShutdownTimeout(RecommendationKafkaConsumer.SHUTDOWN_GRACE.toMillis());
        properties.setListenerTaskExecutor(new SimpleAsyncTaskExecutor(THREAD_NAME_PREFIX));

        ConcurrentMessageListenerContainer<String, String> listeners =
                new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
        listeners.setConcurrency(parallelism);
        listeners.setAutoStartup(false);
        return listeners;
    }
}
