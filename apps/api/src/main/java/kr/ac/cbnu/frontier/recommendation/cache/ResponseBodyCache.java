/**
 * 이 파일은 {@code responseKey}로 Redis에서 <b>응답 본문을 읽는</b> 캐시 클라이언트입니다.
 *
 * <p>상위(호출자): 캐시 조회 클라이언트(#142)의 비동기 경로 — 히트 판정을 받은 뒤 본문을 가져온다
 * <p>하위(협력 모듈): RedisNodes(일관된 해싱으로 노드 선택, #143) · Jackson · Micrometer
 * <p>워크플로우 단계: 요청 접수 -&gt; cache/lookup 판정 -&gt; [본문 조회] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>조회 실패는 예외가 아니라 미스입니다(fail-open).</b> 캐시는 비용 절감 수단이지
 * 가용성 경로가 아니라, Redis가 죽어도 요청은 큐로 흘러 답을 받아야 합니다 (ADR-012 5절).
 * 그래서 이 클래스는 어떤 실패에서도 {@link java.util.Optional#empty()}를 돌려주고, 대신 무슨
 * 일이 있었는지를 {@code result} 태그로 남깁니다 — 그 태그가 없으면 히트율 하락이 질의 분포
 * 탓인지 Redis 장애 탓인지 12월에 구분할 수 없습니다 (ARCHITECTURE.md 8절).
 *
 * <p>NOTE: <b>조회만 합니다.</b> 저장 주체는 miss 경로의 AI 워커(#141)입니다. 노드는
 * {@code responseKey}로 고르고(#143), 저장 쪽이 같은 알고리즘으로 같은 노드에 심었습니다
 * (contracts/embedding.md 8절). 지표에 {@code node} 태그를 싣는 이유는, 노드 하나만 죽은 상황이
 * 전체 히트율에서는 "좀 낮다"로만 보이기 때문입니다.
 *
 * <p>NOTE: 호출은 <b>동기</b>지만 호출 지점이 이미 서블릿 스레드를 반납한 뒤입니다(ADR-011).
 * 요청 스레드를 다시 잡지 않게 하는 책임은 호출자(#142)에 있고, 여기서 보태는 것은
 * {@code recommendation.cache.redis.timeout}의 짧은 상한입니다 — Lettuce 기본값 60초로는 fail-open이
 * 이름만 남습니다.
 *
 * <p>NOTE: Jackson 3({@code tools.jackson})입니다. Spring Boot 4가 자동 설정으로 올리는 것이
 * 그쪽이고, 클래스패스에 2.x가 같이 있어 <b>패키지를 잘못 잡으면 Boot가 설정한 매퍼가 아닌
 * 매퍼를 쓰게 됩니다.</b>
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Instant;
import java.util.Optional;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class ResponseBodyCache {

    /**
     * 계약이 고정한 키 접두사입니다 (contracts/embedding.md 6절). 설정으로 빼지 않는 이유는
     * 쓰는 쪽(Python, #141)과 읽는 쪽(여기)이 <b>같은 문자열</b>이어야 하고, 설정으로 두면 두
     * 서버가 서로 다른 값으로 뜰 수 있기 때문입니다.
     */
    static final String KEY_PREFIX = "semantic-cache:response:";

    private static final String RESULT_HIT = "hit";
    private static final String RESULT_MISSING = "missing";
    private static final String RESULT_STALE = "stale";
    private static final String RESULT_FAILED = "failed";

    private static final Logger log = LoggerFactory.getLogger(ResponseBodyCache.class);

    private final RedisNodes nodes;
    private final ObjectMapper objectMapper;
    private final MeterRegistry registry;

    public ResponseBodyCache(RedisNodes nodes, ObjectMapper objectMapper, MeterRegistry registry) {
        this.nodes = nodes;
        this.objectMapper = objectMapper;
        this.registry = registry;
    }

    /**
     * 히트 판정을 받은 {@code responseKey}의 응답 본문을 가져오는 단계입니다.
     *
     * @param responseKey cache/lookup이 돌려준 불투명 키 (contracts/cache-lookup.md 4절)
     * @return 본문. <b>없거나 · 만료됐거나 · 조회가 실패하면 비어 있고, 호출자는 그 셋을 모두
     *     미스로 처리해 큐로 보낸다</b> (contracts/cache-lookup.md 5절)
     */
    public Optional<CachedResponse> find(String responseKey) {
        Timer.Sample sample = Timer.start(registry);
        String result = RESULT_FAILED;
        try {
            String raw = nodes.templateFor(responseKey).opsForValue().get(KEY_PREFIX + responseKey);
            if (raw == null) {
                // BUSINESS: semantic_cache 엔트리와 응답 본문의 TTL이 정확히 같은 시각에 끊기지
                //           않으므로 실제로 일어난다. 미스로 재분류하는 것이 계약이다.
                result = RESULT_MISSING;
                return Optional.empty();
            }
            CachedResponse body = objectMapper.readValue(raw, CachedResponse.class);
            if (body.expiresAt() == null || !body.expiresAt().isAfter(Instant.now())) {
                // BUSINESS: Redis TTL과 값 안의 expiresAt은 서로 다른 시계가 건 만료다. 값 쪽이
                //           이미 지났으면 낡은 규칙으로 만든 답변이므로 내보내지 않는다
                //           (히트 조건의 `expiresAt > now`, contracts/embedding.md 4절).
                result = RESULT_STALE;
                return Optional.empty();
            }
            result = RESULT_HIT;
            return Optional.of(body);
        } catch (Exception e) {
            // NOTE: 원인을 남기고 미스로 흡수한다. 여기서 예외를 올리면 캐시 장애가 그대로
            //       서비스 장애가 되고, 그건 이 계층을 넣은 이유(K-5 절감)와 무관한 실패다.
            log.warn("응답 본문 조회 실패 — 미스로 흡수한다. node={} responseKey={}", nodes.nodeFor(responseKey), responseKey, e);
            return Optional.empty();
        } finally {
            sample.stop(Timer.builder(RecommendationMetricNames.CACHE_RESPONSE)
                    .tag(RecommendationMetricNames.TAG_RESULT, result)
                    .tag(RecommendationMetricNames.TAG_NODE, nodes.nodeFor(responseKey))
                    .register(registry));
        }
    }
}
