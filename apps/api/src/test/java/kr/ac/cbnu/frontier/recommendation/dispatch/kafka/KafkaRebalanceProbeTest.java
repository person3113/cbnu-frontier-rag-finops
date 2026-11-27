/**
 * 이 파일은 <b>실제 브로커에 붙어</b> 리밸런스 · 브로커 장애 때 무엇이 일어나는지 관찰합니다
 * (#196). 형제 파일 {@code RecommendationKafkaConsumerTest}가 리스너 <b>하나의 처리 순서</b>를
 * 브로커 없이 보는 자리라면, 여기는 <b>컨슈머가 둘이고 브로커가 죽을 때</b>를 보는 자리입니다.
 *
 * <p>상위(호출자): {@code ./gradlew kafkaTest} — {@code check}에는 걸리지 않습니다
 *     (build.gradle.kts의 {@code excludeTags("kafka")})
 * <p>하위(협력 모듈): 실제 Kafka 브로커(compose의 {@code kafka} 프로파일) ·
 *     RecommendationKafkaConsumer · KafkaRecommendationDispatcher · AdminClient
 * <p>워크플로우 단계: 토픽 발행 -&gt; [컨슈머 이탈 · 재전달 · 만료 가드 · 브로커 정지/복구 관찰] -&gt;
 *     결과를 {@code _docs/reports/raw/}에 기록 -&gt; 2차 측정 회차(#35 · #36)의 해석 조건
 *
 * <p>BUSINESS: <b>여기는 단정이 아니라 관찰이 산출물입니다.</b> Issue가 요구하는 것이 "처리 중이던
 * 작업이 어떻게 되는지(중복 처리 / 유실 / 그대로 완료) 실제로 재현해 기록한다"라, 예상한 답을
 * 단정으로 굳히면 <b>다른 답이 나왔을 때 그 사실이 실패로만 보이고 기록되지 않습니다.</b> 그래서
 * 관찰값을 표준출력으로 내고({@code kafkaTest}가 {@code showStandardStreams}를 켭니다), 단정은
 * 계약이 이미 정한 것에만 겁니다.
 *
 * <p>BUSINESS: <b>중복 처리가 일어나는지가 {@code K-5}의 전제입니다.</b> 수동 commit이라 커밋 전에
 * 컨슈머가 빠지면 같은 레코드가 다시 읽히고, 그때 만료 전이면 <b>유료 호출이 두 번</b> 나갑니다.
 * 자체 큐(단일 JVM)에는 없는 실패 모드라 {@code K-7} 비교의 비대칭이기도 합니다
 * (contracts/queue.md 5절, ADR-010 ②).
 *
 * <p>BUSINESS: <b>AI는 스텁입니다.</b> 중복 처리를 재현하는 확인이라 실호출이면 그 자체가 {@code K-5}
 * 지출입니다 (#196 예상 비용).
 *
 * <p>NOTE: <b>토픽은 회차마다 새로 만들고 끝나면 지웁니다.</b> 브로커가 토픽 자동 생성을 꺼 뒀고
 * (compose), 운영 이름({@code recommendation-command} 등)을 쓰면 이 확인이 남긴 오프셋과 격리
 * 레코드가 나중 회차의 입력으로 섞입니다.
 *
 * <p>NOTE: <b>브로커 정지·복구는 {@code docker}를 직접 부릅니다.</b> 계약 4절이 "복구 전에 들어온
 * 요청이 {@code QUEUE_SATURATED}인가 {@code WAIT_TIMEOUT}인가"를 #37이 의존하는 구분으로 정해
 * 뒀는데, 그 답은 브로커를 실제로 내려 봐야 나옵니다. 컨테이너 이름은 {@code KAFKA_CONTAINER}로
 * 바꿀 수 있습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

@Tag("kafka")
@EnabledIfEnvironmentVariable(
        named = "RUN_KAFKA",
        matches = "1",
        disabledReason = "실제 브로커가 필요하다. compose의 kafka 프로파일을 띄우고 RUN_KAFKA=1 로 돌린다 (#196)")
class KafkaRebalanceProbeTest {

    /** 운영 기본값과 같다 — 호스트에서 붙는 EXTERNAL 리스너다 (application.yml). */
    private static final String DEFAULT_BOOTSTRAP = "localhost:29092";

    /** compose의 기본 프로젝트 이름(`compose`)에서 나오는 컨테이너 이름이다. */
    private static final String DEFAULT_CONTAINER = "compose-kafka-1";

    /** `recommendation.dispatch.wait-timeout` — 계약 10절의 잠정치다 (확정은 #212). */
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    /** `recommendation.dispatch.kafka.max-block` — wait-timeout보다 짧아야 한다 (계약 4절). */
    private static final Duration MAX_BLOCK = Duration.ofMillis(500);

    /** `recommendation.dispatch.retry` — ADR-010이 "단순 형태만"으로 자른 값이라 1이다. */
    private static final int RETRY_LIMIT = 1;

    /** 브로커 정지 중 발행을 몇 번 볼 것인가 — 결과가 경쟁이라 한 표본으로는 분포가 안 나온다. */
    private static final int BROKER_DOWN_SAMPLES = 5;

    /** 종료 유예(`RecommendationKafkaConsumer.SHUTDOWN_GRACE`)보다 길어야 "처리 중 이탈"이 된다. */
    private static final Duration AI_CALL_HOLD = Duration.ofSeconds(8);

    private String bootstrap;
    private String runId;
    private String commandTopic;
    private String replyTopic;
    private String dlqTopic;
    private String group;
    private ObjectMapper objectMapper;
    private SimpleMeterRegistry meterRegistry;
    private Admin admin;
    private DefaultKafkaProducerFactory<String, String> producerFactory;
    private KafkaTemplate<String, String> template;

    @BeforeEach
    void setUp() throws Exception {
        bootstrap = System.getenv().getOrDefault("RECOMMENDATION_DISPATCH_KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP);
        runId = Long.toString(System.currentTimeMillis(), 36);
        commandTopic = "probe-command-" + runId;
        replyTopic = "probe-reply-" + runId;
        dlqTopic = "probe-dlq-" + runId;
        group = "probe-group-" + runId;
        objectMapper = JsonMapper.builder().build();
        meterRegistry = new SimpleMeterRegistry();

        producerFactory = new DefaultKafkaProducerFactory<>(producerConfigs());
        template = new KafkaTemplate<>(producerFactory);

        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        // 파티션 1개다. 리밸런스로 **파티션 하나가 통째로 옮겨 가는 것**이 이 확인이 보려는
        // 사건이고, 여럿이면 어느 컨슈머가 무엇을 쥐는지가 배정에 따라 회차마다 달라진다.
        admin.createTopics(List.of(
                        new NewTopic(commandTopic, 1, (short) 1),
                        new NewTopic(replyTopic, 1, (short) 1),
                        new NewTopic(dlqTopic, 1, (short) 1)))
                .all()
                .get(30, TimeUnit.SECONDS);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (producerFactory != null) {
            // 브로커를 오간 회차라 남은 프로듀서가 다음 확인의 메타데이터를 쥐고 있으면 안 된다.
            producerFactory.destroy();
        }
        if (admin != null) {
            admin.deleteTopics(List.of(commandTopic, replyTopic, dlqTopic))
                    .all()
                    .get(30, TimeUnit.SECONDS);
            admin.close();
        }
    }

    /**
     * ① <b>컨슈머 한 쪽이 처리 중에 빠지면 그 작업은 어떻게 되는가.</b>
     *
     * <p>만료가 한참 남은 작업을 A가 붙잡고 있는 동안 A를 내린다. B가 같은 레코드를 다시 읽으면
     * <b>중복 처리</b>이고, 그때 AI 호출이 두 번 나간다 — {@code K-5}가 재려는 숫자가 그것이다.
     */
    @Test
    void whatHappensToAnInFlightJobWhenOneConsumerLeaves() throws Exception {
        RecordingGateway gatewayA = RecordingGateway.holdingFor(AI_CALL_HOLD);
        RecordingGateway gatewayB = RecordingGateway.immediate();
        RecommendationKafkaConsumer consumerA = consumer(gatewayA);
        RecommendationKafkaConsumer consumerB = consumer(gatewayB);

        try {
            consumerA.start();
            awaitAssignment(consumerA);
            // B는 같은 그룹의 대기 컨슈머다. 파티션이 하나라 A가 빠질 때까지는 할 일이 없다.
            consumerB.start();

            RecommendationCommand command =
                    RecommendationCommand.create("리밸런스 확인 " + runId, Instant.now(), Duration.ofSeconds(120));
            publish(command);

            assertThat(gatewayA.awaitEntered(Duration.ofSeconds(30)))
                    .as("A가 AI 호출에 진입해야 '처리 중 이탈'이 성립한다")
                    .isTrue();

            Instant stopStartedAt = Instant.now();
            consumerA.stop();
            Duration stopElapsed = Duration.between(stopStartedAt, Instant.now());
            gatewayA.release();

            boolean redelivered = gatewayB.awaitEntered(Duration.ofSeconds(90));

            System.out.println("[#196 ①] A.stop() 소요 = " + stopElapsed.toMillis() + "ms");
            System.out.println("[#196 ①] A의 AI 호출 수 = " + gatewayA.calls());
            System.out.println("[#196 ①] B의 AI 호출 수 = " + gatewayB.calls());
            System.out.println("[#196 ①] B로 재전달됐나 = " + redelivered);
            System.out.println("[#196 ①] 판정 = " + (redelivered ? "중복 처리" : "그대로 완료(재전달 없음)"));
        } finally {
            gatewayA.release();
            consumerA.stop();
            consumerB.stop();
        }
    }

    /**
     * ①-b <b>커밋하지 않고 빠진 컨슈머의 레코드는 다시 읽히는가 — 그리고 AI를 두 번 부르는가.</b>
     *
     * <p>①이 보여 준 것은 <b>정상 종료</b>다. 거기서는 리스너가 끝나고 커밋이 먼저 들어가 재전달이
     * 없다. 프로세스가 죽는 경우는 단일 JVM 안에서 만들 수 없어(리스너가 끝나야 컨슈머가 닫힌다),
     * <b>레코드를 폴하고 커밋 없이 나가는 원시 컨슈머</b>로 그 상태를 만든다. 그 뒤 실제 컨슈머가
     * 같은 그룹으로 들어와 무엇을 하는지가 이 확인이 보려는 것이다.
     */
    @Test
    void whetherAnUncommittedRecordIsRedeliveredAndPaidForTwice() throws Exception {
        RecommendationCommand command =
                RecommendationCommand.create("미커밋 재전달 확인 " + runId, Instant.now(), Duration.ofSeconds(120));
        publish(command);

        int polledByTheDeadConsumer = pollWithoutCommitting();
        assertThat(polledByTheDeadConsumer)
                .as("죽은 컨슈머가 레코드를 실제로 읽어야 '커밋 전에 빠졌다'가 성립한다")
                .isEqualTo(1);

        RecordingGateway gateway = RecordingGateway.immediate();
        RecommendationKafkaConsumer survivor = consumer(gateway);
        boolean redelivered;
        try {
            survivor.start();
            redelivered = gateway.awaitEntered(Duration.ofSeconds(60));
        } finally {
            survivor.stop();
        }

        System.out.println("[#196 ①-b] 만료 전 레코드의 재전달 = " + redelivered);
        System.out.println("[#196 ①-b] 뒤이은 컨슈머의 AI 호출 수 = " + gateway.calls());
        System.out.println("[#196 ①-b] 판정 = " + (redelivered ? "중복 처리다 — 만료 전이면 유료 호출이 한 번 더 나간다 (K-5)" : "재전달되지 않는다"));
    }

    /**
     * ①-c <b>같은 상황에서 대기 예산이 이미 끝났으면 어떻게 되는가.</b>
     *
     * <p>①-b와 같은 미커밋 재전달이지만 만료된 작업이다. 여기서 AI가 불리지 않는다면, 중복
     * <b>처리</b>는 일어나도 중복 <b>지출</b>은 만료 가드가 막는다는 뜻이다 (contracts/queue.md 2절).
     */
    @Test
    void whetherTheExpiryGuardCoversTheUncommittedRedelivery() throws Exception {
        RecommendationCommand command = RecommendationCommand.create("미커밋 만료 확인 " + runId, Instant.now(), WAIT_TIMEOUT);
        publish(command);

        assertThat(pollWithoutCommitting()).isEqualTo(1);
        // 대기 예산이 끝나기를 기다린다 — 실제 급사에서는 이탈 판정(45초 이상)이 이 역할을 한다.
        Thread.sleep(WAIT_TIMEOUT.toMillis() + 1000);

        RecordingGateway gateway = RecordingGateway.immediate();
        RecommendationKafkaConsumer survivor = consumer(gateway);
        boolean calledAgain;
        try {
            survivor.start();
            calledAgain = gateway.awaitEntered(Duration.ofSeconds(60));
        } finally {
            survivor.stop();
        }

        System.out.println("[#196 ①-c] 만료 후 재전달에서 AI 호출 수 = " + gateway.calls());
        System.out.println("[#196 ①-c] 판정 = " + (calledAgain ? "가드가 막지 못했다" : "가드가 막았다 — 중복 지출 없음"));

        assertThat(calledAgain)
                .as("재전달된 만료 작업에 유료 호출을 쓰면 안 된다 (K-5, contracts/queue.md 2절)")
                .isFalse();
    }

    /**
     * ② <b>만료 가드는 중복 처리를 어디까지 막는가.</b>
     *
     * <p>①과 같은 이탈이지만 대기 예산이 이미 끝난 작업이다. 가드가 막으면 B는 AI를 부르지 않는다
     * — 막지 못하는 구간(만료 전)이 있다는 사실은 ①이 보여 준다 (contracts/queue.md 2절).
     */
    @Test
    void howFarTheExpiryGuardStopsTheDuplicateCall() throws Exception {
        RecordingGateway gatewayA = RecordingGateway.holdingFor(AI_CALL_HOLD);
        RecordingGateway gatewayB = RecordingGateway.immediate();
        RecommendationKafkaConsumer consumerA = consumer(gatewayA);
        RecommendationKafkaConsumer consumerB = consumer(gatewayB);

        try {
            consumerA.start();
            awaitAssignment(consumerA);
            consumerB.start();

            // 운영 값 그대로다. A가 붙잡고 있는 8초 동안 대기 예산 5초가 먼저 끝난다.
            RecommendationCommand command =
                    RecommendationCommand.create("만료 가드 확인 " + runId, Instant.now(), WAIT_TIMEOUT);
            publish(command);

            assertThat(gatewayA.awaitEntered(Duration.ofSeconds(30))).isTrue();
            consumerA.stop();
            gatewayA.release();

            boolean calledAgain = gatewayB.awaitEntered(Duration.ofSeconds(90));

            System.out.println("[#196 ②] expiresAt = " + command.expiresAt());
            System.out.println("[#196 ②] B의 AI 호출 수 = " + gatewayB.calls());
            System.out.println("[#196 ②] 판정 = " + (calledAgain ? "가드가 막지 못했다" : "가드가 막았다(유료 호출 0)"));

            // 여기만 단정이다. 계약 2절이 "만료된 작업에는 유료 호출을 쓰지 않는다"로 이미 정했다.
            assertThat(calledAgain)
                    .as("만료된 작업이 재전달돼도 AI를 부르면 안 된다 (K-5, contracts/queue.md 2절)")
                    .isFalse();
        } finally {
            gatewayA.release();
            consumerA.stop();
            consumerB.stop();
        }
    }

    /**
     * ③ <b>브로커가 죽어 있는 동안 들어온 요청은 무엇으로 끝나는가.</b>
     *
     * <p>계약 4절이 {@code QUEUE_SATURATED}와 {@code WAIT_TIMEOUT}을 다른 사유로 나눠 뒀고 #37이
     * 그 구분에 의존한다. 그런데 답이 <b>하나가 아니다</b> — 프로듀서가 그 토픽의 메타데이터를
     * 쥐고 있었는지에 따라 갈린다. 그래서 두 상태를 각각 본다.
     *
     * <ul>
     *   <li><b>캐시가 있는 프로듀서</b> — {@code send()}가 버퍼에 넣고 즉시 돌아온다. 거부가 없다
     *   <li><b>캐시가 없는 프로듀서</b> — 메타데이터를 기다리다 {@code max.block.ms}가 만료된다
     * </ul>
     */
    @Test
    void whatAPublishBecomesWhileTheBrokerIsDownAndAfterItComesBack() throws Exception {
        KafkaRecommendationDispatcher warmed = dispatcher();

        // 살아 있을 때 한 번 — 기준선이고, 동시에 이 프로듀서에 메타데이터를 채우는 발행이다.
        assertThat(publishOutcome(warmed)).isEqualTo("accepted");

        docker("stop", container());
        try {
            // 한 번만 보면 안 된다 — 프로듀서가 "브로커가 사라졌다"를 언제 알아차리느냐에 따라
            // 결과가 갈리는 경쟁이라, 한 표본은 그 회차의 운을 적는 것이 된다. 분포로 적는다.
            for (int attempt = 1; attempt <= BROKER_DOWN_SAMPLES; attempt++) {
                System.out.println("[#196 ③-a] 메타데이터를 쥔 프로듀서 " + attempt + "/" + BROKER_DOWN_SAMPLES + " = "
                        + observePublish(warmed));
            }
            Observation warm = observePublish(warmed);

            // 캐시가 없는 프로듀서다. 브로커가 죽은 뒤 뜬 인스턴스, 또는 metadata.max.age.ms
            // (기본 5분)가 지나 캐시가 만료된 프로듀서가 이 상태다.
            DefaultKafkaProducerFactory<String, String> coldFactory =
                    new DefaultKafkaProducerFactory<>(producerConfigs());
            try {
                Observation cold = observePublish(new KafkaRecommendationDispatcher(
                        new PendingRequestRegistry(new SimpleMeterRegistry()),
                        new KafkaTemplate<>(coldFactory),
                        objectMapper,
                        commandTopic,
                        new SimpleMeterRegistry()));
                System.out.println("[#196 ③-b] 메타데이터가 없는 프로듀서 = " + cold);
                System.out.println("[#196 ③] 판정 = "
                        + (warm.outcome().equals(cold.outcome())
                                ? "둘이 같다 — 사유가 하나로 정해진다"
                                : "둘이 갈린다 — 같은 장애가 프로듀서 상태에 따라 다른 사유로 끝난다"));
            } finally {
                coldFactory.destroy();
            }
        } finally {
            docker("start", container());
        }

        // 복구 확인. 메타데이터를 다시 받는 데 시간이 걸려 한 번에 되지 않을 수 있다.
        String recovered = null;
        Instant deadline = Instant.now().plusSeconds(90);
        int attempts = 0;
        while (Instant.now().isBefore(deadline)) {
            attempts++;
            recovered = publishOutcome(warmed);
            if ("accepted".equals(recovered)) {
                break;
            }
            Thread.sleep(1000);
        }
        System.out.println("[#196 ③] 재기동 후 발행 복구 = " + recovered + " (시도 " + attempts + "회)");
        assertThat(recovered)
                .as("브로커가 돌아오면 발행이 복구돼야 한다 — 안 되면 회차 중 재기동이 회차를 끝낸다")
                .isEqualTo("accepted");

        // 발행만 돌아오고 소비가 안 돌아오면 요청은 전부 근거 항목이 비는 WAIT_TIMEOUT으로 끝난다.
        // 그 상태는 "브로커가 살아 있다"로 보여 회차 중에는 알아차리기 어렵다.
        RecordingGateway gateway = RecordingGateway.immediate();
        RecommendationKafkaConsumer afterRestart = consumer(gateway);
        boolean consuming;
        try {
            afterRestart.start();
            awaitAssignment(afterRestart);
            publish(RecommendationCommand.create("재기동 후 소비 확인 " + runId, Instant.now(), Duration.ofSeconds(120)));
            consuming = gateway.awaitEntered(Duration.ofSeconds(60));
        } finally {
            afterRestart.stop();
        }
        System.out.println("[#196 ③] 재기동 후 소비 복구 = " + consuming);
        assertThat(consuming)
                .as("재기동 뒤 컨슈머가 다시 붙어야 한다 — 안 붙으면 모든 요청이 WAIT_TIMEOUT으로 끝난다")
                .isTrue();
    }

    /**
     * ④ <b>컨슈머 그룹의 이탈 판정 시간이 처리 시간보다 넉넉한가.</b>
     *
     * <p>이 항목만 브로커가 필요 없다 — 값끼리의 관계라서다. 그래서 여기가 아니라 기본 검증에
     * 있다: {@code DispatcherSwitchTest#pinsThePollBatchSoARebalanceCannotHappenMidProcessing}.
     * 여기 두면 운영 배선(config/DispatchConfig)이 아니라 <b>이 파일이 복사해 둔 설정</b>을 보게
     * 되고, 그러면 배선이 바뀌는 날 이 확인만 조용히 옛 값을 통과시킨다.
     *
     * <p>관찰된 값은 {@code _docs/reports/raw/}의 회차 기록에 있다.
     */
    // ---- 배선 ----

    private RecommendationKafkaConsumer consumer(AiRecommendationGateway gateway) {
        return new RecommendationKafkaConsumer(
                new DefaultKafkaConsumerFactory<>(consumerConfigs()),
                template,
                objectMapper,
                gateway,
                commandTopic,
                replyTopic,
                dlqTopic,
                group,
                1,
                RETRY_LIMIT,
                new SimpleMeterRegistry());
    }

    private KafkaRecommendationDispatcher dispatcher() {
        return new KafkaRecommendationDispatcher(
                new PendingRequestRegistry(new SimpleMeterRegistry()),
                template,
                objectMapper,
                commandTopic,
                meterRegistry);
    }

    /** 운영 배선(config/DispatchConfig)과 같은 키만 준다 — 기본값 의존이 확인 대상이라서다. */
    private Map<String, Object> consumerConfigs() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return configs;
    }

    private Map<String, Object> producerConfigs() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, MAX_BLOCK.toMillis());
        return configs;
    }

    private void publish(RecommendationCommand command) throws Exception {
        template.send(commandTopic, command.correlationId(), objectMapper.writeValueAsString(command))
                .get(30, TimeUnit.SECONDS);
    }

    /**
     * 발행 하나가 무엇으로 끝났는지 한 단어로 돌려줍니다 — 관찰 기록에 그대로 실리는 값입니다.
     *
     * @return {@code accepted} · {@code QUEUE_SATURATED} · 그 밖의 실패는 예외 클래스 이름
     */
    private String publishOutcome(KafkaRecommendationDispatcher dispatcher) {
        RecommendationCommand command = RecommendationCommand.create("브로커 장애 확인 " + runId, Instant.now(), WAIT_TIMEOUT);
        CompletableFuture<RecommendationResult> waiter = dispatcher.dispatch(command);
        try {
            // 결과가 오는지가 아니라 **발행이 거부됐는지**를 본다. 거부는 즉시다 (계약 4절).
            waiter.get(MAX_BLOCK.toMillis() + 2000, TimeUnit.MILLISECONDS);
            return "accepted";
        } catch (ExecutionException rejected) {
            Throwable cause = rejected.getCause();
            return cause instanceof QueueSaturatedException
                    ? "QUEUE_SATURATED"
                    : cause.getClass().getName();
        } catch (Exception stillWaiting) {
            // 예외 완료가 아니라 **아무 답도 없는 것**이다. 대기 예산이 먼저 끝나는 경우가 이쪽이다.
            return "accepted";
        }
    }

    /**
     * 레코드를 읽고 <b>커밋하지 않은 채</b> 그룹을 떠납니다 — "처리 중에 죽은 컨슈머"의 자리입니다.
     *
     * <p>실제 급사는 단일 JVM 안에서 만들 수 없습니다. spring-kafka는 리스너가 돌아온 뒤에야
     * 컨슈머를 닫으므로 {@code stop()} 경로로는 <b>항상</b> 커밋이 먼저 들어갑니다(①). 여기서
     * 만드는 것은 그 뒤에 남는 상태 — <b>읽혔지만 커밋되지 않은 오프셋</b> — 하나입니다.
     *
     * @return 읽은 레코드 수. {@code 1}이 아니면 뒤따르는 관찰의 전제가 깨진 것입니다
     */
    private int pollWithoutCommitting() {
        Map<String, Object> configs = consumerConfigs();
        configs.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        try (KafkaConsumer<String, String> doomed = new KafkaConsumer<>(configs)) {
            doomed.subscribe(List.of(commandTopic));
            Instant deadline = Instant.now().plusSeconds(60);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = doomed.poll(java.time.Duration.ofMillis(500));
                if (!records.isEmpty()) {
                    return records.count();
                }
            }
            return 0;
        }
    }

    /** 발행 하나의 관찰값입니다 — 무엇으로 끝났고 얼마나 걸렸는지. */
    private record Observation(String outcome, long elapsedMs) {
        @Override
        public String toString() {
            return outcome + " (" + elapsedMs + "ms)";
        }
    }

    private Observation observePublish(KafkaRecommendationDispatcher dispatcher) {
        Instant startedAt = Instant.now();
        String outcome = publishOutcome(dispatcher);
        return new Observation(
                outcome, Duration.between(startedAt, Instant.now()).toMillis());
    }

    private void awaitAssignment(RecommendationKafkaConsumer consumer) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(60);
        while (Instant.now().isBefore(deadline)) {
            if (!consumer.container().getAssignedPartitions().isEmpty()) {
                return;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("컨슈머가 60초 안에 파티션을 배정받지 못했다 — 브로커가 떠 있는지 본다");
    }

    private static String container() {
        return System.getenv().getOrDefault("KAFKA_CONTAINER", DEFAULT_CONTAINER);
    }

    private static void docker(String... args) throws Exception {
        String[] command = new String[args.length + 1];
        command[0] = "docker";
        System.arraycopy(args, 0, command, 1, args.length);
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
            process.destroyForcibly();
            throw new IllegalStateException("docker " + String.join(" ", args) + " 가 실패했다");
        }
    }

    /**
     * AI 서버 스텁입니다 — <b>호출 횟수와 진입 시각</b>만 셉니다.
     *
     * <p>실호출을 쓰지 않는 이유는 이 확인이 <b>중복 호출을 일부러 만드는</b> 것이기 때문입니다
     * ({@code K-5}, #196 예상 비용). 붙잡는 쪽({@link #holdingFor})은 컨슈머가 "처리 중"인 상태를
     * 만드는 수단이고, 붙잡는 시간은 종료 유예 5초보다 길어야 이탈이 처리 중에 일어납니다.
     */
    private static final class RecordingGateway implements AiRecommendationGateway {

        private final Duration hold;
        private final AtomicInteger calls = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final Map<String, Integer> perCorrelationId = new ConcurrentHashMap<>();

        private RecordingGateway(Duration hold) {
            this.hold = hold;
        }

        static RecordingGateway holdingFor(Duration hold) {
            return new RecordingGateway(hold);
        }

        static RecordingGateway immediate() {
            return new RecordingGateway(Duration.ZERO);
        }

        @Override
        public Optional<RecommendationResult> recommend(RecommendationCommand command) {
            calls.incrementAndGet();
            perCorrelationId.merge(command.correlationId(), 1, Integer::sum);
            entered.countDown();
            if (!hold.isZero()) {
                try {
                    // 유예를 넘겨 기다리면 컨슈머가 "처리 중"인 채로 이탈한다.
                    released.await(hold.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return Optional.of(new RecommendationResult(
                    command.correlationId(), RecommendationOutcome.ANSWERED, "스텁 답변", List.of(), null));
        }

        @Override
        public void recordFinalFailure(AiCallFailedException failure) {
            // 서킷의 실패 계수다. 이 확인은 서킷이 아니라 재전달을 보는 자리라 세지 않는다 (#33).
        }

        boolean awaitEntered(Duration timeout) throws InterruptedException {
            return entered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        void release() {
            released.countDown();
        }

        int calls() {
            return calls.get();
        }
    }
}
