/**
 * 이 파일은 측정 지점이 <b>실제로 값을 내고 있는지</b>를 확인하는 노출 검증입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): observability/PoolMetricNames · Actuator 노출 설정(application.yml) ·
 * Micrometer의 Tomcat · HikariCP 바인더
 * <p>워크플로우 단계: 컨텍스트 기동 -&gt; {@code /actuator/prometheus} 조회 -&gt; [이름별 존재 확인 ·
 * 닫아 둔 엔드포인트 확인] -&gt; 측정 회차 스냅샷(#119 · #35)
 *
 * <p>BUSINESS: <b>이 테스트가 없으면 지표가 비었다는 사실을 12월에 알게 된다.</b> Tomcat 지표는
 * 설정 하나({@code server.tomcat.mbeanregistry.enabled})가 꺼져 있으면 엔드포인트는 200을 주면서
 * 값만 통째로 사라진다 — 눈으로 보면 정상으로 읽히는 실패다. ARCHITECTURE.md 8절이 "각 계층을
 * 구현할 때 측정 지점을 같이 넣는다"고 못박은 이유가 이 종류의 빈칸이다.
 *
 * <p>NOTE: {@code WebEnvironment.MOCK} 으로는 검증되지 않습니다. Tomcat 지표는 서블릿 컨테이너가
 * 실제로 떠야 생기고, HikariCP 지표는 DataSource가 있어야 생깁니다 — 그래서 실제 포트와
 * Testcontainers PostgreSQL을 둘 다 씁니다.
 *
 * <p>NOTE: Prometheus 이름을 완전히 일치시켜 보지 않습니다. 레지스트리가 단위 접미사를 붙이므로
 * ({@code tomcat.threads.busy} -&gt; {@code tomcat_threads_busy_threads}) 접두만 확인하고, 이름의
 * 정본은 MeterRegistry 쪽에서 봅니다.
 */
package kr.ac.cbnu.frontier.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.cache.CacheConfigMetrics;
import kr.ac.cbnu.frontier.recommendation.cache.CacheProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchConfigMetrics;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.blocking.BlockingRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.InMemoryRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.KafkaRecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.kafka.RecommendationKafkaConsumer;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(PostgresTestContainer.class)
class MetricsExposureTest {

    /** 노출 범위 밖이라 열리면 안 되는 엔드포인트. 설정값과 빈 목록을 그대로 뱉는 쪽이다. */
    private static final String CLOSED_ENDPOINT = "/actuator/env";

    /**
     * 기본 구현체({@code inmemory}, #131 · #132)가 내는 큐 지표. 이름은 계약 7절이 정했다.
     *
     * <p>{@code retry} · {@code dlq}는 <b>장애가 나야 값이 붙는</b> 지표라 여기 없으면 이름이
     * 통째로 사라진 사실이 12월 장애 주입(#33 · #37)에서야 드러난다.
     */
    private static final List<String> QUEUE_METRICS = List.of(
            RecommendationMetricNames.QUEUE_DEPTH,
            RecommendationMetricNames.QUEUE_WAIT,
            RecommendationMetricNames.QUEUE_PROCESS,
            RecommendationMetricNames.RETRY,
            RecommendationMetricNames.DLQ);

    /**
     * AI 호출 서킷이 내는 지표 (#203). 이름은 계약 11.7이 정했다.
     *
     * <p><b>셋 다 장애가 나야 값이 붙는</b> 지표라, 기동 시점에 등록해 두지 않으면 이름이 통째로
     * 사라진 사실이 12월 장애 주입(#37)에서야 드러난다.
     */
    private static final List<String> CIRCUIT_METRICS = List.of(
            RecommendationMetricNames.AI_CIRCUIT_STATE,
            RecommendationMetricNames.AI_CIRCUIT_TRANSITION,
            RecommendationMetricNames.AI_CALL,
            RecommendationMetricNames.AI_CIRCUIT_CONFIG_INFO);

    /**
     * 구현과 무관하게 나오는 지표들. 대기 레지스트리 쪽이라 {@code impl}이 바뀌어도 <b>새로 만들
     * 것이 없고</b>, 그래서 {@code impl} 태그도 붙지 않습니다 (contracts/queue.md 7절).
     */
    private static final List<String> IMPLEMENTATION_AGNOSTIC_METRICS = List.of(
            RecommendationMetricNames.PENDING,
            RecommendationMetricNames.WAIT_TIMEOUT,
            RecommendationMetricNames.RESULT_ORPHANED);

    @Autowired
    private MeterRegistry registry;

    @Autowired
    private DispatchProperties dispatch;

    @Autowired
    private CacheProperties cache;

    @Value("${local.server.port}")
    private int port;

    @Value("${server.tomcat.threads.max}")
    private int configuredMaxThreads;

    @Test
    void registersEveryPoolMetricTheReportsNeed() {
        for (String name : PoolMetricNames.ALL) {
            assertThat(registry.find(name).meter())
                    .as("%s 가 없으면 회차 스냅샷에 그 줄이 통째로 빈다", name)
                    .isNotNull();
        }
    }

    @Test
    void registersEveryQueueMetricTheQueueComparisonNeeds() {
        // 트래픽이 없어도 이름이 있어야 한다. 없으면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가
        // 구분되지 않는다 (contracts/queue.md 7절).
        for (String name : QUEUE_METRICS) {
            assertThat(registry.find(name)
                            .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                            .meter())
                    .as("%s 가 impl=inmemory 태그로 나와야 K-7 비교표가 한 표에 들어간다", name)
                    .isNotNull();
        }
    }

    /**
     * 캐시 계층의 지표가 <b>요청 한 건 없이도</b> 나오는지 봅니다 (#142).
     *
     * <p>BUSINESS: 히트율은 트래픽이 있어야 값이 붙는 지표라, 기동 시점에 등록해 두지 않으면
     * 회차 스냅샷에서 "히트가 0이었다"와 "히트율을 재지 않았다"가 구분되지 않습니다. 그 둘은
     * FinOps 리포트에서 정반대의 결론으로 이어집니다 (ARCHITECTURE.md 8절).
     *
     * <p>NOTE: {@code l0-hit} · {@code l1-hit} · {@code miss}가 <b>세 줄로</b> 나오는지까지
     * 봅니다. 합치면 시맨틱 캐시의 기여분이 정확 일치 히트에 가려집니다 (ADR-013).
     */
    @Test
    void registersEveryCacheMetricTheFinOpsReportNeeds() {
        assertThat(registry.find(RecommendationMetricNames.CACHE_LOOKUP).timers())
                .as("l0-hit · l1-hit · miss 를 합치면 시맨틱 캐시의 기여분이 가려진다")
                .hasSize(3);
        assertThat(registry.find(RecommendationMetricNames.CACHE_FALLBACK).counters())
                .as("fail-open 사유가 없으면 히트율 하락이 질의 분포 탓인지 포화 탓인지 모른다")
                .isNotEmpty();
        assertThat(registry.find(RecommendationMetricNames.CACHE_QUEUE_SKIPPED).counter())
                .as("이 계층의 절감분이 큐 발행 수다 — 없으면 ADR-012의 논지에 원본이 없다")
                .isNotNull();
        assertThat(registry.find(RecommendationMetricNames.CACHE_PATH).timers())
                .as("히트와 미스의 응답시간이 나뉘어야 K-3의 근거가 된다")
                .hasSize(2);
    }

    /**
     * 캐시 on/off가 <b>측정 원본에서</b> 확인되는지 봅니다 (#321).
     *
     * <p>BUSINESS: {@code K-5}와 {@code K-3}이 "캐시 없는 회차"와 "있는 회차"의 대조라, 어느
     * 쪽이었는지가 스냅샷에 없으면 비교 자체가 성립하지 않습니다. {@code env} ·
     * {@code configprops}를 닫아 뒀으므로(#109) 되짚을 수단이 이 라벨뿐입니다
     * (contracts/cache-lookup.md 8절).
     */
    @Test
    void reportsTheCacheKnobsTheProcessActuallyStartedWith() {
        Meter configInfo =
                registry.find(RecommendationMetricNames.CACHE_CONFIG_INFO).meter();

        assertThat(configInfo).as("이 이름이 없으면 캐시 회차와 대조군을 원본에서 나눌 수 없다").isNotNull();
        assertThat(tagsOf(configInfo))
                .containsEntry(
                        RecommendationMetricNames.TAG_LOOKUP_ENABLED,
                        String.valueOf(cache.lookup().enabled()))
                .containsEntry(
                        RecommendationMetricNames.TAG_LOOKUP_TIMEOUT,
                        cache.lookup().timeout().toString())
                .containsEntry(
                        RecommendationMetricNames.TAG_LOOKUP_PARALLELISM,
                        String.valueOf(cache.lookup().parallelism()))
                .containsEntry(RecommendationMetricNames.TAG_TTL, cache.ttl().toString());
    }

    /**
     * 캐시를 끄고 뜬 회차도 <b>이름이 나오는지</b> 봅니다 — 대조군 회차가 원본에서 식별되는
     * 자리입니다 (#321).
     *
     * <p>NOTE: 전체 컨텍스트를 한 번 더 띄우지 않습니다. 여기서 보는 것은 라벨 하나라 DB도
     * 서블릿 컨테이너도 필요 없습니다 ({@code leavesTheQueueKnobsBlank...}와 같은 방식).
     */
    @Test
    void reportsTheCacheOffRoundInsteadOfDroppingTheName() {
        MeterRegistry disabled = new SimpleMeterRegistry();
        new CacheConfigMetrics(
                new CacheProperties(
                        Duration.ofHours(24), new CacheProperties.Lookup(false, Duration.ofMillis(300), 16)),
                disabled);

        Meter configInfo =
                disabled.find(RecommendationMetricNames.CACHE_CONFIG_INFO).meter();

        // BUSINESS: 꺼진 회차에서 이름이 사라지면 "캐시를 끄고 돌린 회차"와 "지표를 못 뜬 회차"가
        //           구분되지 않는다 — 서킷의 `enabled=false`와 같은 이유다.
        assertThat(configInfo).as("꺼 놓고 돈 사실 자체가 회차 해석의 입력이다").isNotNull();
        assertThat(tagsOf(configInfo)).containsEntry(RecommendationMetricNames.TAG_LOOKUP_ENABLED, "false");
    }

    @Test
    void registersEveryCircuitMetricTheFaultInjectionRoundNeeds() {
        // 트래픽이 없어도 이름이 나와야 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분된다
        // (contracts/queue.md 11.7). 판정과 전이 자체는 CircuitBreakingAiGatewayTest가 본다.
        for (String name : CIRCUIT_METRICS) {
            assertThat(registry.find(name).meter())
                    .as("%s 가 없으면 #37이 격리가 동작했는지를 원본에서 읽을 수 없다", name)
                    .isNotNull();
        }
    }

    /**
     * 계약 7절이 "두 구현이 같은 이름으로 낸다"로 못박은 자리를 <b>실제로</b> 확인합니다 —
     * {@code impl}만 다른 두 줄이 한 스크레이프에 나와야 ARCHITECTURE.md 8절의 "큐 대기 길이 ·
     * 처리 지연"이 한 표에 들어갑니다({@code K-7}).
     *
     * <p>NOTE: <b>브로커를 띄우지 않습니다.</b> 컨슈머를 만드는 것만으로 지표가 등록되고
     * (컨테이너는 {@code start()}가 띄웁니다), 여기서 보는 것은 브로커가 아니라 <b>이름과 태그</b>
     * 입니다. {@code impl=kafka}로 뜬 회차를 통째로 재현하는 것은 #38의 측정 회차입니다.
     */
    @Test
    void putsBothQueueImplementationsOnTheSameNamesInOneScrape() throws Exception {
        registerKafkaQueueMetrics();

        for (String name : QUEUE_METRICS) {
            assertThat(registry.find(name)
                            .tag(RecommendationMetricNames.TAG_IMPL, KafkaRecommendationDispatcher.IMPL)
                            .meter())
                    .as("%s 가 impl=kafka 태그로도 나와야 두 회차를 같은 표에 놓을 수 있다", name)
                    .isNotNull();
        }

        String scrape = get("/actuator/prometheus").body();

        // 이름은 하나이고 구분은 라벨 하나다. kafka.consumer.lag 같은 이름을 그대로 쓰면
        // 이 두 줄이 서로 다른 지표가 되고, 그러면 비교표가 만들어지지 않는다 (계약 7절).
        assertThat(scrape)
                .contains("recommendation_queue_depth")
                .contains(RecommendationMetricNames.TAG_IMPL + "=\"" + InMemoryRecommendationDispatcher.IMPL + "\"")
                .contains(RecommendationMetricNames.TAG_IMPL + "=\"" + KafkaRecommendationDispatcher.IMPL + "\"");
    }

    /**
     * 구현 무관 지표는 {@code impl}로 나뉘지 않습니다 — 레지스트리 쪽이라 Kafka 회차에서도
     * <b>같은 이름 그대로</b> 동작합니다. 여기서 확인하는 것은 그 셋이 {@code impl} 태그를
     * 달고 있지 않다는 사실입니다 (contracts/queue.md 7절의 "구현 무관" 열).
     */
    @Test
    void keepsTheImplementationAgnosticMetricsOutOfTheImplSplit() {
        for (String name : IMPLEMENTATION_AGNOSTIC_METRICS) {
            Meter meter = registry.find(name).meter();
            assertThat(meter).as("%s 는 구현과 무관하게 나와야 한다", name).isNotNull();
            assertThat(tagsOf(meter))
                    .as("%s 를 impl로 나누면 회차마다 이름이 갈린다", name)
                    .doesNotContainKey(RecommendationMetricNames.TAG_IMPL);
        }
    }

    @Test
    void reportsTheQueueKnobsTheProcessActuallyStartedWith() {
        Meter configInfo = registry.find(RecommendationMetricNames.DISPATCH_CONFIG_INFO)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .meter();

        // 설정 파일이 아니라 측정 원본에서 적용값을 확인하는 자리다 — env·configprops를 닫아 뒀으므로
        // (#109) 회차 스냅샷이 이 라벨 말고는 노브를 되짚을 방법이 없다 (contracts/load-test.md 7절).
        assertThat(configInfo).as("이 이름이 없으면 #210이 뜰 원본이 없다").isNotNull();
        assertThat(tagsOf(configInfo))
                .containsEntry(RecommendationMetricNames.TAG_PARALLELISM, String.valueOf(dispatch.parallelism()))
                .containsEntry(RecommendationMetricNames.TAG_CAPACITY, String.valueOf(dispatch.capacity()))
                .containsEntry(
                        RecommendationMetricNames.TAG_WAIT_TIMEOUT,
                        dispatch.waitTimeout().toString())
                .containsEntry(
                        RecommendationMetricNames.TAG_AI_REQUEST_TIMEOUT,
                        dispatch.aiRequestTimeout().toString())
                .containsEntry(RecommendationMetricNames.TAG_RETRY, String.valueOf(dispatch.retry()))
                .containsEntry(RecommendationMetricNames.TAG_DLQ_CAPACITY, String.valueOf(dispatch.dlqCapacity()));
    }

    @Test
    void leavesTheQueueKnobsBlankOnTheBaselineThatDoesNotReadThem() {
        // 전체 컨텍스트를 한 번 더 띄우지 않는다. 여기서 보는 것은 impl에 따라 달라지는 라벨 하나라
        // DB도 서블릿 컨테이너도 필요 없다 (DispatcherSwitchTest와 같은 방식).
        MeterRegistry baseline = new SimpleMeterRegistry();
        new DispatchConfigMetrics(blockingProperties(), baseline);

        Meter configInfo = baseline.find(RecommendationMetricNames.DISPATCH_CONFIG_INFO)
                .tag(RecommendationMetricNames.TAG_IMPL, BlockingRecommendationDispatcher.IMPL)
                .meter();

        assertThat(configInfo).as("arm A·B로 돈 회차도 적용값이 원본에 남아야 한다").isNotNull();
        // BUSINESS: 0으로 채우면 리포트에서 "용량 0인 큐"로 읽힌다. blocking에는 큐가 없어 이 네
        //           키를 읽는 코드가 아예 없다 (contracts/load-test.md 3절).
        assertThat(tagsOf(configInfo))
                .containsEntry(RecommendationMetricNames.TAG_PARALLELISM, "")
                .containsEntry(RecommendationMetricNames.TAG_CAPACITY, "")
                .containsEntry(RecommendationMetricNames.TAG_RETRY, "")
                .containsEntry(RecommendationMetricNames.TAG_DLQ_CAPACITY, "")
                // 대기 예산은 구현과 무관하게 읽으므로 여기서도 값이 있어야 한다.
                .containsEntry(RecommendationMetricNames.TAG_WAIT_TIMEOUT, "PT5S")
                .containsEntry(RecommendationMetricNames.TAG_AI_REQUEST_TIMEOUT, "PT4S");
    }

    @Test
    void reportsTheThreadLimitTheProcessActuallyStartedWith() {
        Double reported =
                registry.find(PoolMetricNames.TOMCAT_THREADS_CONFIG_MAX).gauge().value();

        // arm A·C가 같은 값으로 돌았는지를 설정 파일이 아니라 스냅샷에서 확인하려면,
        // 이 게이지가 실제 기동값을 따라와야 한다 (ADR-011).
        assertThat(reported).as("설정한 maxThreads와 런타임이 보고하는 값이 같아야 한다").isEqualTo((double) configuredMaxThreads);
    }

    @Test
    void servesTheSnapshotAsOnePrometheusScrape() throws Exception {
        HttpResponse<String> response = get("/actuator/prometheus");

        assertThat(response.statusCode()).as("회차 스냅샷은 이 경로 하나를 파일로 받는 것이다").isEqualTo(200);
        // 이름을 점에서 밑줄로 바꾼 형태로 나온다. 단위 접미사는 레지스트리가 붙이므로 접두만 본다.
        assertThat(response.body())
                .contains("tomcat_threads_busy")
                .contains("tomcat_threads_config_max")
                .contains("tomcat_connections_current")
                .contains("hikaricp_connections_active")
                .contains("hikaricp_connections_pending")
                // 점과 하이픈이 모두 밑줄로 바뀐 형태로 나온다. 라벨 이름까지 확인하는 이유는
                // #210이 파싱할 문자열이 계약의 `wait-timeout`이 아니라 이쪽이기 때문이다.
                .contains("recommendation_dispatch_config_info")
                .contains("wait_timeout=\"PT5S\"")
                .contains("ai_request_timeout=\"PT4S\"")
                // 서킷 지표도 같은 스크레이프 하나에 들어 있어야 한다 (#203).
                .contains("recommendation_ai_circuit_state")
                .contains("recommendation_ai_circuit_config_info")
                // 캐시 on/off도 같은 파일 하나에서 읽힌다 (#321). 라벨 이름까지 보는 이유는
                // #210이 파싱할 문자열이 계약의 `lookup-enabled`가 아니라 이쪽이기 때문이다.
                .contains("recommendation_cache_config_info")
                .contains("lookup_enabled=\"");
    }

    @Test
    void keepsEverythingElseClosed() throws Exception {
        // Actuator에는 인증 필터가 없다(ADR-008의 필터체인은 /api/auth/** 하나다). 그래서
        // "무엇을 열었나"가 곧 노출 범위이고, 여기서 열려 있으면 설정값이 그대로 나가게 된다.
        assertThat(get(CLOSED_ENDPOINT).statusCode())
                .as("노출 목록에 없는 엔드포인트는 404여야 한다")
                .isEqualTo(404);
        assertThat(get("/actuator/health").statusCode())
                .as("health는 compose 헬스체크가 쓰는 경로라 열려 있어야 한다")
                .isEqualTo(200);
        assertThat(get("/actuator/metrics").statusCode())
                .as("이름별 조회는 스냅샷을 뜨기 전에 값을 확인하는 경로다")
                .isEqualTo(200);
    }

    /**
     * Kafka 컨슈머를 <b>만들기만</b> 해서 큐 지표를 같은 레지스트리에 등록합니다 — 기동하지
     * 않으므로 브로커도 스레드도 필요 없습니다. 토픽·그룹 문자열은 여기서 쓰이지 않습니다.
     */
    @SuppressWarnings("unchecked")
    private void registerKafkaQueueMetrics() {
        new RecommendationKafkaConsumer(
                mock(ConsumerFactory.class),
                mock(KafkaTemplate.class),
                JsonMapper.builder().build(),
                mock(AiRecommendationGateway.class),
                "recommendation-command",
                "recommendation-result",
                "recommendation-dlq",
                "recommendation-api",
                dispatch.parallelism(),
                dispatch.retry(),
                registry);
    }

    /** blocking으로 뜬 프로세스의 설정. 값의 의미는 여기서 다시 정하지 않고 application.yml과 맞춘다. */
    private static DispatchProperties blockingProperties() {
        return new DispatchProperties(
                DispatchProperties.Impl.BLOCKING, 3, 10, Duration.ofSeconds(5), Duration.ofSeconds(4), 1, 100);
    }

    private static Map<String, String> tagsOf(Meter meter) {
        return meter.getId().getTags().stream().collect(Collectors.toMap(Tag::getKey, Tag::getValue));
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .GET()
                .build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }
}
