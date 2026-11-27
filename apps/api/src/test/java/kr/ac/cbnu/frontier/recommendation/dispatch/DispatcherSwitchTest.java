/**
 * 이 파일은 <b>"전환은 설정 한 줄"</b>이 문장이 아니라 사실인지 확인합니다 —
 * {@code recommendation.dispatch.impl} 값에 따라 구현체 <b>하나만</b> 빈으로 올라와야 합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): config/DispatchConfig · inmemory · blocking · kafka 구현체
 * <p>워크플로우 단계: [앱 조립 · 구현체 선택 검증] -&gt; 측정 회차 arm 전환(#35 A · B · C, #38 K-7)
 *
 * <p>BUSINESS: <b>이게 깨지면 12월에 arm을 못 바꿉니다.</b> 계획서 산출물인 "Thread Pool 최적화
 * 전후 비교"는 같은 코드로 {@code blocking}과 {@code inmemory}를 번갈아 돌려야 성립하는데,
 * 배선이 어긋나면 그 사실이 드러나는 시점이 측정 당일입니다 (contracts/queue.md 9절, ADR-011).
 *
 * <p>NOTE: 둘 이상이 <b>동시에</b> 올라오지 않는지도 봅니다. 여러 개가 올라오면 주입 지점에서
 * 기동이 막히는 게 정상이지만, 어느 쪽이든 조건이 겹쳤다는 사실 자체가 문제입니다.
 * Kafka arm은 dispatcher 말고 프로듀서까지 같이 빠지는지를 따로 봅니다 — 남아 있으면
 * {@code inmemory}로 돈 회차가 브로커 커넥션을 든 채로 측정됩니다 (#192).
 *
 * <p>NOTE: 전체 컨텍스트를 띄우지 않습니다. 여기서 보는 것은 <b>조건부 빈 등록</b> 하나라,
 * DB나 서블릿 컨테이너가 필요 없습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.Map;
import kr.ac.cbnu.frontier.config.DispatchConfig;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.blocking.BlockingRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.InMemoryRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.RecommendationWorkerPool;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.KafkaRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.RecommendationKafkaConsumer;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.RecommendationReplyConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class DispatcherSwitchTest {

    /** {@code application.yml}이 채우는 나머지 키들. 여기서 값의 의미를 다시 정하지 않습니다. */
    private static final String[] BUDGET = {
        "recommendation.dispatch.parallelism=2",
        "recommendation.dispatch.capacity=4",
        "recommendation.dispatch.wait-timeout=PT5S",
        "recommendation.dispatch.ai-request-timeout=PT4S",
        "recommendation.dispatch.retry=1",
        "recommendation.dispatch.dlq-capacity=100"
    };

    /**
     * Kafka 구현체에만 있는 키들입니다 (contracts/queue.md 6절). {@code impl=kafka}일 때만 바인딩
     * 대상이 되므로 나머지 두 케이스에는 주지 않습니다 — 안 줘도 떠야 하는 것이 조건입니다.
     */
    private static final String[] KAFKA = {
        "recommendation.dispatch.kafka.bootstrap-servers=localhost:29092",
        "recommendation.dispatch.kafka.command-topic=recommendation-command",
        "recommendation.dispatch.kafka.reply-topic=recommendation-result",
        "recommendation.dispatch.kafka.dlq-topic=recommendation-dlq",
        "recommendation.dispatch.kafka.consumer-group=recommendation-api",
        "recommendation.dispatch.kafka.buffer-memory=32MB",
        "recommendation.dispatch.kafka.max-block=500ms"
    };

    private final ApplicationContextRunner contexts = new ApplicationContextRunner()
            .withUserConfiguration(DispatchConfig.class)
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(PendingRequestRegistry.class)
            .withBean(AiRecommendationGateway.class, () -> mock(AiRecommendationGateway.class))
            // Kafka 발행 지점이 메시지를 만드는 데 쓴다. 앱에서는 Spring Boot가 올리는 매퍼다.
            .withBean(ObjectMapper.class, () -> JsonMapper.builder().build())
            .withPropertyValues(BUDGET);

    @Test
    void bringsUpOnlyTheInMemoryQueueWhenThatIsTheConfiguredImpl() {
        contexts.withPropertyValues("recommendation.dispatch.impl=inmemory").run(context -> {
            assertThat(context).hasSingleBean(InMemoryRecommendationDispatcher.class);
            assertThat(context).hasSingleBean(RecommendationWorkerPool.class);
            assertThat(context).doesNotHaveBean(BlockingRecommendationDispatcher.class);
            assertThat(context.getBeansOfType(RecommendationDispatcher.class))
                    .as("주입 지점이 고를 여지가 없어야 한다")
                    .hasSize(1);
        });
    }

    @Test
    void bringsUpOnlyTheBlockingBaselineWhenThatIsTheConfiguredImpl() {
        contexts.withPropertyValues("recommendation.dispatch.impl=blocking").run(context -> {
            assertThat(context).hasSingleBean(BlockingRecommendationDispatcher.class);
            assertThat(context).doesNotHaveBean(InMemoryRecommendationDispatcher.class);
            // 워커 스레드도 같이 빠진다 — arm A · B에서 큐 워커가 도는 일이 없어야 한다.
            assertThat(context).doesNotHaveBean(RecommendationWorkerPool.class);
            assertThat(context.getBeansOfType(RecommendationDispatcher.class)).hasSize(1);
        });
    }

    @Test
    void bringsUpOnlyTheKafkaPublisherWhenThatIsTheConfiguredImpl() {
        contexts.withPropertyValues(KAFKA)
                .withPropertyValues("recommendation.dispatch.impl=kafka")
                .run(context -> {
                    assertThat(context).hasSingleBean(KafkaRecommendationDispatcher.class);
                    // 소비 지점도 같이 올라온다 (#193). 발행만 있고 컨슈머가 없으면 그 회차는
                    // 요청 토픽에 쌓기만 하고 아무도 처리하지 않는다.
                    assertThat(context).hasSingleBean(RecommendationKafkaConsumer.class);
                    // reply 수신도 같이 올라온다 (#194). 빠지면 결과를 내기만 하고 아무도 받지
                    // 않아 모든 요청이 근거 항목이 비는 WAIT_TIMEOUT으로 끝난다.
                    assertThat(context).hasSingleBean(RecommendationReplyConsumer.class);
                    assertThat(context).doesNotHaveBean(InMemoryRecommendationDispatcher.class);
                    assertThat(context).doesNotHaveBean(BlockingRecommendationDispatcher.class);
                    assertThat(context).doesNotHaveBean(RecommendationWorkerPool.class);
                    assertThat(context.getBeansOfType(RecommendationDispatcher.class))
                            .hasSize(1);
                });
    }

    /**
     * 프로듀서는 Kafka arm에만 있어야 합니다. 남아 있으면 {@code impl=inmemory}로 돈 회차가
     * 브로커 커넥션을 든 채로 측정되고, 그 차이가 {@code K-7} 수치에만 나타납니다.
     */
    @Test
    void leavesNoKafkaProducerBehindOnTheOtherArms() {
        contexts.withPropertyValues(KAFKA)
                .withPropertyValues("recommendation.dispatch.impl=inmemory")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(KafkaRecommendationDispatcher.class);
                    assertThat(context).doesNotHaveBean(KafkaTemplate.class);
                    assertThat(context).doesNotHaveBean(ProducerFactory.class);
                    // 컨슈머가 남으면 더 나쁘다 — 그 회차가 요청 토픽을 계속 폴한다 (#193).
                    assertThat(context).doesNotHaveBean(RecommendationKafkaConsumer.class);
                    assertThat(context).doesNotHaveBean(RecommendationReplyConsumer.class);
                    assertThat(context).doesNotHaveBean(ConsumerFactory.class);
                });
    }

    /**
     * 폴 한 번에 받는 레코드를 <b>다 처리해도 이탈 판정에 닿지 않는지</b> 봅니다 (#196).
     *
     * <p>BUSINESS: 닿으면 <b>정상 처리 중에 리밸런스가 돕니다.</b> 쫓겨난 컨슈머가 커밋하지 못한
     * 배치는 다른 컨슈머에게 통째로 다시 가고, 그중 만료 전 작업은 유료 호출을 한 번 더 씁니다
     * ({@code K-5}). 증상이 부하 회차(#36)에서만 나타나므로 그때는 이미 그 회차를 못 씁니다 —
     * 미커밋 레코드가 실제로 재전달된다는 것은 {@code KafkaRebalanceProbeTest} ①-b가 브로커를
     * 띄워 확인했고, 여기서는 <b>그 상황이 정상 처리 중에 생기지 않는지</b>를 봅니다.
     *
     * <p>NOTE: 기본값이었을 때 이 단정은 통과하지 않습니다 — {@code max.poll.records} 500 ×
     * 레코드당 최악 8초 = 4,000초로 {@code max.poll.interval.ms} 300초를 한참 넘습니다.
     */
    @Test
    void pinsThePollBatchSoARebalanceCannotHappenMidProcessing() {
        contexts.withPropertyValues(KAFKA)
                .withPropertyValues("recommendation.dispatch.impl=kafka")
                .run(context -> {
                    Map<String, Object> consumerConfigs =
                            context.getBean(ConsumerFactory.class).getConfigurationProperties();
                    ConsumerConfig effective = new ConsumerConfig(consumerConfigs);

                    // 레코드 하나의 최악 처리 시간 — AI 호출 4초에 재시도 1회 (contracts/queue.md 5절).
                    long worstCasePerRecord =
                            Duration.ofSeconds(4).multipliedBy(2).toMillis();
                    long worstCaseBatch = worstCasePerRecord * effective.getInt(ConsumerConfig.MAX_POLL_RECORDS_CONFIG);

                    assertThat(worstCaseBatch)
                            .as("폴 배치를 다 처리하는 데 max.poll.interval.ms 를 넘기면 정상 처리 중에 " + "리밸런스가 돈다 (#196)")
                            .isLessThanOrEqualTo(effective.getInt(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG));

                    // 이탈 판정(45초)이 대기 예산(5초)보다 훨씬 길다는 사실이, 급사 뒤 재전달이
                    // 언제나 만료 후에 일어나는 이유다 — 만료 가드가 중복 지출을 막는 전제다.
                    assertThat(effective.getInt(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG))
                            .as("이탈 판정이 대기 예산(PT5S)보다 짧아지면 만료 전 재전달이 생겨 " + "유료 호출이 두 배가 된다 (K-5, #196)")
                            .isGreaterThan((int) Duration.ofSeconds(5).toMillis());
                });
    }
}
