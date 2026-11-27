/**
 * 이 파일은 큐 설정({@code recommendation.dispatch.*})을 바인딩 대상으로 올리는 설정입니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication)
 * <p>하위(협력 모듈): recommendation.dispatch의 DispatchProperties · 구현체 셋
 * <p>워크플로우 단계: [앱 조립 · 예산 검증 · 구현체 선택] -&gt; 큐 발행 -&gt; 결과 대기
 *
 * <p>BUSINESS: <b>구현체 셋 중 하나만 빈으로 올라갑니다.</b> "전환은 설정 한 줄"
 * ({@code recommendation.dispatch.impl})이라는 계약이 코드로 표현되는 자리가 여기이고, 그래야
 * #35의 arm A · B(blocking)와 arm C(inmemory)를 코드 변경 없이 번갈아 돌릴 수 있습니다
 * (contracts/queue.md 9절).
 *
 * <p>NOTE: 적용된 설정을 지표로 내는 빈(DispatchConfigMetrics)은 구현체 선택과 달리 조건 없이
 * 올라갑니다 — 회차 스냅샷은 어느 구현으로 돌았든 같은 자리에서 적용값을 읽습니다(#213).
 *
 * <p>NOTE: 두 구현체가 받는 AI 호출 진입점은 {@code AiRecommendationGateway} 하나입니다. 서킷을
 * 거는 자리는 config/AiConfig이고, 여기서 다시 감싸지 않습니다 — 감싸면 구현체마다 다른 서킷이
 * 생겨 {@code K-7} 비교의 입력이 갈립니다 (contracts/queue.md 11.5, #203).
 *
 * <p>NOTE: 셋이 다 있습니다 — {@code inmemory}(#131) · {@code blocking} · {@code kafka}(#192).
 * Kafka 쪽은 dispatcher 말고도 프로듀서 팩토리 · KafkaTemplate · 컨슈머 <b>둘</b>(요청 · reply)이
 * 같이 필요해서 중첩 설정 클래스로 묶었습니다. 조건을 빈마다 반복하면 하나를 빠뜨렸을 때
 * {@code impl=inmemory}로 뜬 회차에도 프로듀서나 컨슈머가 올라옵니다.
 *
 * <p>NOTE: 바인딩이 실패하거나 예산 관계가 어긋나면 <b>기동을 막습니다.</b> 잘못된 예산으로
 * 조용히 뜨면 그 사실이 드러나는 시점은 측정 회차의 수치를 해석할 때입니다.
 */
package kr.ac.cbnu.frontier.config;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchConfigMetrics;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.blocking.BlockingRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.InMemoryRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.RecommendationWorkerPool;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.KafkaDispatchProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.KafkaRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.RecommendationKafkaConsumer;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.RecommendationReplyConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import tools.jackson.databind.ObjectMapper;

@Configuration
@EnableConfigurationProperties(DispatchProperties.class)
public class DispatchConfig {

    /**
     * 기동에 적용된 큐 설정을 지표로 남깁니다 — 회차 스냅샷(#210)이 읽는 원본입니다.
     *
     * <p>조건 없이 올라갑니다. 무엇으로 떴는지는 <b>구현체와 무관하게</b> 남아야 하고,
     * {@code blocking}으로 돈 회차야말로 "그때 무슨 값이었나"를 나중에 묻는 쪽입니다
     * (contracts/queue.md 9절).
     */
    @Bean
    DispatchConfigMetrics dispatchConfigMetrics(DispatchProperties dispatch, MeterRegistry meterRegistry) {
        return new DispatchConfigMetrics(dispatch, meterRegistry);
    }

    /**
     * 자체 큐의 대기열과 워커를 올립니다 — {@code K-7} 1차 · #35 arm C의 실물입니다.
     *
     * <p>워커 스레드는 {@code start()}가 띄우고 {@code stop()}이 정리합니다. <b>정리 절차를
     * 컨테이너 종료에 걸어 두는 이유</b>는 온디맨드 재기동(ADR-003)마다 남은 작업의 운명이
     * 달라지지 않게 하기 위해서입니다 — 무엇을 버리고 무엇을 기다리는지는
     * {@link RecommendationWorkerPool#stop()}에 적혀 있습니다.
     */
    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnProperty(name = "recommendation.dispatch.impl", havingValue = "inmemory")
    RecommendationWorkerPool recommendationWorkerPool(
            DispatchProperties dispatch,
            PendingRequestRegistry registry,
            AiRecommendationGateway aiClient,
            MeterRegistry meterRegistry) {
        return new RecommendationWorkerPool(
                dispatch.capacity(),
                dispatch.parallelism(),
                dispatch.retry(),
                dispatch.dlqCapacity(),
                registry,
                aiClient,
                meterRegistry);
    }

    /** 자체 큐의 발행 지점입니다. 위 워커 풀과 같은 조건으로 올라갑니다. */
    @Bean
    @ConditionalOnProperty(name = "recommendation.dispatch.impl", havingValue = "inmemory")
    InMemoryRecommendationDispatcher inMemoryRecommendationDispatcher(
            PendingRequestRegistry registry, RecommendationWorkerPool workers, MeterRegistry meterRegistry) {
        return new InMemoryRecommendationDispatcher(registry, workers, meterRegistry);
    }

    /**
     * 동기 블로킹 기준선을 올립니다 — #35 arm A · B의 "Thread Pool 최적화 전"입니다.
     *
     * <p>조건이 {@code havingValue}뿐이라 <b>키가 없으면 올라오지 않습니다.</b> 기본값을
     * 여기가 아니라 {@code application.yml}에 두는 이유는, 무엇으로 돌았는지가 회차 스냅샷에
     * 남아야 하기 때문입니다 (contracts/queue.md 9절).
     */
    @Bean
    @ConditionalOnProperty(name = "recommendation.dispatch.impl", havingValue = "blocking")
    BlockingRecommendationDispatcher blockingRecommendationDispatcher(
            PendingRequestRegistry registry, AiRecommendationGateway aiClient, MeterRegistry meterRegistry) {
        return new BlockingRecommendationDispatcher(registry, aiClient, meterRegistry);
    }

    /**
     * Kafka 구현체의 빈들입니다 — {@code K-7} 2차의 실물입니다 (#192).
     *
     * <p><b>조건을 클래스에 한 번만 겁니다.</b> 프로듀서 팩토리 · KafkaTemplate · dispatcher ·
     * 컨슈머 팩토리 · 컨슈머가 같이 올라오거나 같이 빠져야 하는데, 빈마다 애노테이션을 반복하면
     * 하나를 빠뜨렸을 때 {@code impl=inmemory}로 뜬 회차에도 브로커에 붙은 빈이 남습니다
     * (contracts/queue.md 9절). <b>컨슈머 쪽이 특히 그렇습니다</b> — 남으면 그 회차가 요청 토픽을
     * 계속 폴합니다.
     *
     * <p>NOTE: 자동 설정(`spring-boot-starter-kafka`)을 쓰지 않아 프로듀서 구성이 여기 보입니다.
     * 무엇으로 떴는지가 회차 해석의 입력이라, 배선이 프레임워크 기본값 뒤에 있으면 곤란합니다.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(name = "recommendation.dispatch.impl", havingValue = "kafka")
    @EnableConfigurationProperties(KafkaDispatchProperties.class)
    static class KafkaDispatchConfig {

        /**
         * 발행용 프로듀서를 만듭니다. <b>여기 있는 두 값이 Kafka에서 백프레셔가 걸리는 자리입니다</b>
         * — 자체 큐의 {@code capacity}(bounded queue)와 같은 자리가 아닙니다
         * (contracts/queue.md 6절).
         *
         * @throws IllegalStateException {@code max-block}이 {@code wait-timeout}보다 짧지 않은 경우.
         *     길면 발행이 대기 예산을 먹고, 큐 포화가 <b>근거 항목이 비는</b> {@code WAIT_TIMEOUT}으로
         *     잡혀 계약 4절이 나눠 둔 두 사유가 섞입니다 — 그런 설정으로 조용히 뜨면 그 사실이
         *     드러나는 시점은 회차 수치를 해석할 때입니다
         */
        /**
         * 컨슈머가 "살아 있다"고 인정받는 폴 간격의 상한입니다 — 클라이언트 기본값과 같은 값을
         * 명시한 것이고, {@link #maxPollRecordsFor} 계산의 분자입니다 (#196).
         */
        private static final Duration MAX_POLL_INTERVAL = Duration.ofMinutes(5);

        @Bean
        ProducerFactory<String, String> recommendationProducerFactory(
                KafkaDispatchProperties kafka, DispatchProperties dispatch) {
            if (!kafka.maxBlock().minus(dispatch.waitTimeout()).isNegative()) {
                throw new IllegalStateException("recommendation.dispatch.kafka.max-block 은 wait-timeout 보다 짧아야 한다"
                        + " (현재 " + kafka.maxBlock() + " >= " + dispatch.waitTimeout() + ")");
            }
            Map<String, Object> configs = new HashMap<>();
            configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers());
            configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            configs.put(
                    ProducerConfig.BUFFER_MEMORY_CONFIG, kafka.bufferMemory().toBytes());
            configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, kafka.maxBlock().toMillis());
            return new DefaultKafkaProducerFactory<>(configs);
        }

        @Bean
        KafkaTemplate<String, String> recommendationKafkaTemplate(ProducerFactory<String, String> producerFactory) {
            return new KafkaTemplate<>(producerFactory);
        }

        /** Kafka의 발행 지점입니다. 위 둘과 같은 조건으로 올라옵니다. */
        @Bean
        KafkaRecommendationDispatcher kafkaRecommendationDispatcher(
                PendingRequestRegistry registry,
                KafkaTemplate<String, String> producer,
                ObjectMapper objectMapper,
                KafkaDispatchProperties kafka,
                MeterRegistry meterRegistry) {
            return new KafkaRecommendationDispatcher(
                    registry, producer, objectMapper, kafka.commandTopic(), meterRegistry);
        }

        /**
         * 소비용 컨슈머를 만듭니다 (#193).
         *
         * <p>BUSINESS: <b>{@code enable.auto.commit}을 끕니다.</b> 켜 두면 수신 즉시 커밋이라
         * 컨슈머가 죽었을 때 작업이 조용히 사라지고, 자체 큐의 "결과를 넘긴 뒤 슬롯 반납"과
         * 전달 보장이 어긋나 {@code K-7}이 큐가 아니라 전달 보장을 비교하게 됩니다
         * (contracts/queue.md 5절). 커밋 시점은 {@code AckMode.MANUAL}이 정합니다.
         *
         * <p>NOTE: {@code auto.offset.reset}이 {@code earliest}입니다. 회차가 빈 브로커에서
         * 시작하므로(ARCHITECTURE.md 9절) 실제로 갈리는 상황은 컨슈머만 재기동한 경우인데,
         * 그때 <b>커밋되지 않은 레코드를 다시 읽는 것</b>이 계약이 정한 종료 절차의 전제입니다
         * — 다시 읽되 만료 가드가 버립니다 (contracts/queue.md 5절).
         *
         * <p>NOTE: {@code fetch.*}를 건드리지 않습니다. 측정 회차에서 움직일 값이 아니고
         * (#193 범위 제외), 손대면 {@code K-7}의 입력이 하나 늘어납니다.
         */
        @Bean
        ConsumerFactory<String, String> recommendationConsumerFactory(
                KafkaDispatchProperties kafka, DispatchProperties dispatch) {
            Map<String, Object> configs = new HashMap<>();
            configs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.bootstrapServers());
            configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            configs.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) MAX_POLL_INTERVAL.toMillis());
            configs.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecordsFor(dispatch));
            return new DefaultKafkaConsumerFactory<>(configs);
        }

        /**
         * 폴 한 번에 받을 레코드 수를 <b>처리 시간에서 거꾸로 계산합니다</b> (#196).
         *
         * <p>BUSINESS: 기본값 500을 그대로 두면, 폴 한 번에 받은 레코드가 전부 만료 전일 때
         * 그 배치를 다 처리하는 데 <b>500 × 8초 = 4,000초</b>가 걸립니다 —
         * {@code max.poll.interval.ms}(기본 300초)를 한참 넘겨 <b>정상 처리 중에 컨슈머가 그룹에서
         * 쫓겨나고 리밸런스가 돕니다.</b> 그러면 그 배치가 통째로 다른 컨슈머에게 다시 가고,
         * 만료 전 작업은 유료 호출을 한 번 더 씁니다 ({@code K-5}). 증상이 부하 회차(#36)에서만
         * 나타나 그때는 이미 회차 수치를 못 씁니다.
         *
         * <p>BUSINESS: 값을 상수로 박지 않고 {@code ai-request-timeout}과 {@code retry}에서
         * 끌어옵니다. #212가 두 값을 그대로 확정했지만 튜닝(#39)에서 다시 움직일 수 있어, 박아
         * 두면 그때 <b>이 관계가 조용히 깨집니다.</b>
         *
         * <p>NOTE: {@code max.poll.interval.ms}는 클라이언트 기본값과 같은 300초를 <b>명시해서</b>
         * 씁니다. 위 계산이 그 값에 걸려 있어, 기본값에 기대면 클라이언트 버전이 올라가는 날
         * 관계가 조용히 바뀝니다. 늘리면 컨슈머가 죽었을 때 다른 컨슈머가 그 파티션을 넘겨받는 데
         * 그만큼 더 걸립니다 (contracts/queue.md 5절).
         */
        private static int maxPollRecordsFor(DispatchProperties dispatch) {
            // 레코드 하나의 최악 처리 시간 — AI 호출 타임아웃에 재시도 1회를 더한 값(계약 5절).
            long worstCasePerRecord = dispatch.aiRequestTimeout()
                    .multipliedBy(dispatch.retry() + 1)
                    .toMillis();
            // 배치를 다 처리해도 이탈 판정에 닿지 않아야 한다. 1보다 작아지면 그건 설정이
            // 뒤집힌 것이라 1로 둔다 — 그 경우는 레코드 하나조차 예산을 넘는다는 뜻이다.
            return (int) Math.max(1, MAX_POLL_INTERVAL.toMillis() / Math.max(1, worstCasePerRecord));
        }

        /**
         * Kafka의 소비 지점입니다 — 컨슈머 스레드는 {@code start()}가 띄우고 {@code stop()}이
         * 정리합니다.
         *
         * <p>정리 절차를 컨테이너 종료에 걸어 두는 이유는 자체 큐({@code RecommendationWorkerPool})와
         * 같습니다 — 온디맨드 재기동(ADR-003)마다 남은 작업의 운명이 달라지지 않게 하려는 것이고,
         * <b>무엇을 버리고 무엇을 기다리는지가 두 구현에서 같아야</b> {@code K-7}이 큐를 비교합니다
         * (contracts/queue.md 5절).
         */
        @Bean(initMethod = "start", destroyMethod = "stop")
        RecommendationKafkaConsumer recommendationKafkaConsumer(
                ConsumerFactory<String, String> consumerFactory,
                KafkaTemplate<String, String> producer,
                ObjectMapper objectMapper,
                AiRecommendationGateway aiClient,
                KafkaDispatchProperties kafka,
                DispatchProperties dispatch,
                MeterRegistry meterRegistry) {
            return new RecommendationKafkaConsumer(
                    consumerFactory,
                    producer,
                    objectMapper,
                    aiClient,
                    kafka.commandTopic(),
                    kafka.replyTopic(),
                    kafka.dlqTopic(),
                    kafka.consumerGroup(),
                    // 계약 6절 — 컨슈머 동시성은 파티션 수와 같은 값이고, 두 구현이 같은 키를 읽는다.
                    dispatch.parallelism(),
                    // 계약 6절 — 재시도 횟수도 공통 키다. 어긋나면 K-1·K-5가 갈린다.
                    dispatch.retry(),
                    // 계약 7절 — 자체 큐와 같은 이름으로 내고 impl 태그만 다르다 (#195).
                    meterRegistry);
        }

        /**
         * Kafka의 reply 수신 지점입니다 (#194) — 요청-응답을 닫는 자리입니다.
         *
         * <p><b>같은 조건으로 올라옵니다.</b> 빠지면 그 회차는 결과를 내기만 하고 아무도 받지 않아,
         * 모든 요청이 <b>근거 항목이 비는</b> {@code WAIT_TIMEOUT}으로 끝납니다 — 증상이 "느리다"로
         * 보여서 원인을 찾는 데 회차 하나를 씁니다 (contracts/queue.md 4절).
         *
         * <p>NOTE: 컨슈머 팩토리를 요청 쪽과 <b>공유합니다.</b> 그룹은 팩토리가 아니라 컨테이너가
         * 정하므로(각 컨슈머의 {@code ContainerProperties}) 팩토리를 나눌 이유가 없고, 나누면
         * {@code auto.offset.reset} 같은 값이 두 곳에서 갈릴 수 있습니다.
         */
        @Bean(initMethod = "start", destroyMethod = "stop")
        RecommendationReplyConsumer recommendationReplyConsumer(
                ConsumerFactory<String, String> consumerFactory,
                PendingRequestRegistry registry,
                ObjectMapper objectMapper,
                KafkaDispatchProperties kafka,
                DispatchProperties dispatch) {
            return new RecommendationReplyConsumer(
                    consumerFactory,
                    registry,
                    objectMapper,
                    kafka.replyTopic(),
                    kafka.consumerGroup(),
                    dispatch.parallelism());
        }
    }
}
