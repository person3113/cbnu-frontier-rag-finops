/**
 * 이 파일은 Redis 응답 본문 조회가 <b>계약대로 읽고, 실패해도 미스로 끝나는지</b>를 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): recommendation.cache의 ResponseBodyCache · Testcontainers Redis
 * <p>워크플로우 단계: [키를 직접 심고 조회] -&gt; 저장 경로 구현(#141) -&gt; 조회 클라이언트(#142)
 *
 * <p>BUSINESS: 저장 경로는 이 Issue(#139)의 범위 밖이라 <b>키를 직접 심어 확인합니다.</b>
 * 심는 JSON은 contracts/embedding.md 6절의 값 스키마 그대로이고, 실제로 쓰는 쪽은 AI
 * 워커(Python, #141)입니다 — 여기서 코드로 만든 값을 넣으면 <b>Java가 쓴 것을 Java가 읽는</b>
 * 테스트가 되어 두 언어 사이의 스키마 합치가 검증되지 않습니다.
 *
 * <p>BUSINESS: fail-open이 이 테스트의 절반입니다. 캐시는 비용 절감 수단이지 가용성 경로가
 * 아니라(ADR-012 5절), Redis가 없을 때 예외가 올라오면 캐시 장애가 그대로 서비스 장애가 됩니다.
 *
 * <p>BUSINESS: <b>노드 하나가 죽은 경우도 봅니다</b>(#143). 그 노드로 가는 키만 미스가 되고, 살아
 * 있는 노드의 키는 그대로 히트해야 합니다 — 죽은 노드를 피해 다른 노드로 돌리면 AI 서버와 링이
 * 갈립니다 (contracts/embedding.md 8절).
 *
 * <p>NOTE: 컨테이너를 정적 필드에서 직접 띄웁니다. {@code @Testcontainers} JUnit 확장을 쓰려면
 * 의존성이 하나 더 필요한데, 컨테이너 하나 때문에 늘리지 않습니다 (기동 테스트가
 * {@code TestRestTemplate} 대신 JDK 클라이언트를 쓴 것과 같은 이유).
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.ContentType;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@Import(PostgresTestContainer.class)
class ResponseBodyCacheTest {

    /** 이미지 태그는 {@code infra/compose/docker-compose.yml}과 같은 값이어야 합니다. */
    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:8-alpine").withExposedPorts(6379);

    static {
        REDIS.start();
    }

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("recommendation.cache.redis.nodes", ResponseBodyCacheTest::liveNode);
    }

    private static String liveNode() {
        return "redis-0=" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379);
    }

    @Autowired
    private ResponseBodyCache cache;

    @Autowired
    private RedisNodes nodes;

    @Autowired
    private MeterRegistry meterRegistry;

    @Test
    void readsTheAnswerAndItemsAsOneUnit() {
        seed("sc-hit", Instant.now().plus(Duration.ofHours(1)));

        Optional<CachedResponse> found = cache.find("sc-hit");

        assertThat(found).isPresent();
        CachedResponse body = found.orElseThrow();
        // BUSINESS: 답변과 근거가 한 단위로 들어 있어야 한다. 따로 들어오면 임계값 근처에서
        //           다른 질문의 답변과 이 질문의 근거가 조합된다 (ADR-006).
        assertThat(body.answer()).contains("국립중앙과학관");
        assertThat(body.items()).hasSize(1);
        assertThat(body.items().getFirst().contentType()).isEqualTo(ContentType.TOURIST_SPOT);
        assertThat(body.items().getFirst().description()).contains("1990년");
        assertThat(body.model()).isEqualTo("gemini-3.5-flash-lite");
        assertThat(body.promptVersion()).isEqualTo("p1");
        assertThat(body.cacheSchemaVersion()).isEqualTo("c1");
        assertThat(body.expiresAt()).isAfter(Instant.now());

        assertThat(count("hit")).isPositive();
    }

    @Test
    void treatsAMissingBodyAsAMiss() {
        Optional<CachedResponse> found = cache.find("sc-없는키");

        assertThat(found).isEmpty();
        // semantic_cache 엔트리와 본문의 TTL이 같은 시각에 끊기지 않아 실제로 일어나는 상태다.
        // 히트로 세면 히트율이 부풀고, 실패로 끝내면 TTL 경계에서 요청이 죽는다
        // (contracts/cache-lookup.md 5절).
        assertThat(count("missing")).isPositive();
    }

    @Test
    void treatsAnExpiredBodyAsAMiss() {
        seed("sc-만료", Instant.now().minus(Duration.ofMinutes(1)));

        assertThat(cache.find("sc-만료")).isEmpty();
        assertThat(count("stale")).isPositive();
    }

    @Test
    void absorbsAConnectionFailureAsAMiss() {
        // NOTE: 컨테이너를 멈추면 다른 테스트까지 끊기므로, 아무도 듣지 않는 포트를 보는
        //       클라이언트를 따로 만든다. 확인하려는 것은 "예외가 올라오지 않는다" 하나다.
        ResponseBodyCache deadCache = DeadRedis.cacheAgainstNothing(meterRegistry);

        assertThat(deadCache.find("sc-hit")).isEmpty();
    }

    @Test
    void aDeadNodeMissesOnlyItsOwnKeys() {
        // 링 위치는 이름으로 정해지므로, 같은 이름의 링으로 어느 키가 어느 노드인지 미리 안다.
        ConsistentHashRing ring = new ConsistentHashRing(List.of("redis-0", "redis-1"));
        List<String> keys = IntStream.range(0, 40).mapToObj(i -> "sc-노드" + i).toList();
        keys.forEach(key -> seed(key, Instant.now().plus(Duration.ofHours(1))));

        try (RedisNodes twoNodes =
                RedisNodes.connect(DeadRedis.properties(liveNode(), "redis-1=localhost:" + DeadRedis.closedPort()))) {
            ResponseBodyCache cache =
                    new ResponseBodyCache(twoNodes, JsonMapper.builder().build(), meterRegistry);

            for (String key : keys) {
                boolean onLiveNode = ring.nodeFor(key).equals("redis-0");
                assertThat(cache.find(key).isPresent()).as(key).isEqualTo(onLiveNode);
            }
            // 두 갈래가 모두 나와야 이 테스트가 뭔가를 확인한 것이다.
            assertThat(keys).anyMatch(key -> ring.nodeFor(key).equals("redis-0"));
            assertThat(keys).anyMatch(key -> ring.nodeFor(key).equals("redis-1"));
        }
        // 죽은 노드의 실패가 그 노드 이름으로 남는다 — 전체 히트율로는 "좀 낮다"로만 보인다.
        assertThat(meterRegistry
                        .get(RecommendationMetricNames.CACHE_RESPONSE)
                        .tag(RecommendationMetricNames.TAG_RESULT, "failed")
                        .tag(RecommendationMetricNames.TAG_NODE, "redis-1")
                        .timer()
                        .count())
                .isPositive();
    }

    /** 계약(contracts/embedding.md 6절)의 값 스키마를 <b>문자열 그대로</b> 심습니다. */
    private void seed(String responseKey, Instant expiresAt) {
        String json = """
                {
                  "answer": "대전 실내라면 국립중앙과학관이 무난합니다.",
                  "items": [
                    {
                      "contentId": "126508",
                      "contentType": "TOURIST_SPOT",
                      "title": "국립중앙과학관",
                      "description": "국립중앙과학관은 1990년 개관한 국내 최대 규모의 종합과학관이다.",
                      "address": "대전광역시 유성구 대덕대로 481",
                      "eventPeriod": null
                    }
                  ],
                  "model": "gemini-3.5-flash-lite",
                  "promptVersion": "p1",
                  "cacheSchemaVersion": "c1",
                  "createdAt": "%s",
                  "expiresAt": "%s"
                }
                """.formatted(Instant.now().minus(Duration.ofMinutes(5)), expiresAt);
        // 단일 노드 링이라 모든 키가 이 컨테이너로 간다.
        nodes.templateFor(responseKey).opsForValue().set(ResponseBodyCache.KEY_PREFIX + responseKey, json);
    }

    private double count(String result) {
        return meterRegistry
                .get(RecommendationMetricNames.CACHE_RESPONSE)
                .tag(RecommendationMetricNames.TAG_RESULT, result)
                .timer()
                .count();
    }
}
