/**
 * 이 파일은 캐시 설정({@code recommendation.cache.*})을 바인딩하고 <b>큐 앞 조회 경로를</b>
 * 조립합니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication)
 * <p>하위(협력 모듈): recommendation.cache의 CacheProperties · CacheLookupClient ·
 * CacheFirstRecommendationGateway · CacheConfigMetrics
 * <p>워크플로우 단계: [앱 조립 · 예산 검증 · 조회 실행기 배선] -&gt; 캐시 조회 -&gt; (미스면) 큐 발행
 *
 * <p>BUSINESS: <b>조회 타임아웃이 {@code Q-8}의 하위 예산이라 기동 시 관계를 강제합니다.</b>
 * {@code lookup 타임아웃 < wait-timeout − ai-request-timeout}이 성립하지 않으면 미스 경로에서
 * {@code WAIT_TIMEOUT}(근거 항목이 비는 저하)이 {@code AI_PATH_FAILED}보다 먼저 발동합니다 —
 * {@code ai-request-timeout < wait-timeout}을 DispatchProperties가 막는 것과 <b>같은 종류의
 * 역전</b>이고, 잘못된 예산으로 조용히 뜨면 그 사실이 드러나는 시점은 회차 수치를 해석할
 * 때입니다 (contracts/cache-lookup.md 5절).
 *
 * <p>BUSINESS: <b>조회를 별도 실행기에서 돌립니다.</b> 서블릿 스레드는 이미 반납된 뒤이고
 * (ADR-011), 여기서 새로 잡는 스레드는 짧은 타임아웃 둘(조회 300ms · 본문 200ms)로 상한이
 * 걸려 있습니다. <b>실행기가 포화하면 조회를 건너뛰고 큐로 갑니다</b> — 대기시키면 백프레셔가
 * 스레드 점유로 되돌아옵니다.
 *
 * <p>NOTE: 조회용 {@code RestClient}를 AI 호출용과 <b>따로</b> 만듭니다. 주소는 같지만 타임아웃이
 * 다릅니다 — 하나로 쓰면 조회에 {@code ai-request-timeout}(4초)이 걸려, 미스 경로가 큐 발행
 * 앞에서 4초를 먼저 씁니다. {@code Q-8} 전체 예산이 5초라 그 순간 예산이 끝납니다.
 *
 * <p>NOTE: <b>Redis 연결은 여기서 노드마다 만듭니다</b>(#143, {@link RedisNodes}). Spring Boot의
 * Redis 자동 설정은 application.yml에서 뺐습니다 — 노드 하나짜리 연결이 컨텍스트에 남아 있으면
 * 누군가 그것을 주입받아 링을 건너뛰는 순간 키가 조용히 다른 노드로 갑니다.
 *
 * <p>NOTE: 연결은 지연 생성이라 Redis가 없어도 컨텍스트는 뜹니다. 그 성질에 기대는 것이
 * 의도입니다(fail-open, ADR-012 5절).
 */
package kr.ac.cbnu.frontier.config;

import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import kr.ac.cbnu.frontier.recommendation.ai.AiProperties;
import kr.ac.cbnu.frontier.recommendation.cache.CacheConfigMetrics;
import kr.ac.cbnu.frontier.recommendation.cache.CacheFirstRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.cache.CacheLookupClient;
import kr.ac.cbnu.frontier.recommendation.cache.CacheProperties;
import kr.ac.cbnu.frontier.recommendation.cache.CacheRedisProperties;
import kr.ac.cbnu.frontier.recommendation.cache.RedisNodes;
import kr.ac.cbnu.frontier.recommendation.cache.ResponseBodyCache;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
@EnableConfigurationProperties({CacheProperties.class, CacheRedisProperties.class})
public class CacheConfig {

    /**
     * 캐시 Redis 노드별 연결과 해시 링입니다 — 응답 본문 조회가 이것만 씁니다.
     *
     * <p>노드 목록은 AI 서버의 {@code CACHE_REDIS_NODES}와 같은 값이어야 합니다
     * (contracts/embedding.md 8절).
     */
    @Bean(destroyMethod = "close")
    RedisNodes cacheRedisNodes(CacheRedisProperties redis) {
        return RedisNodes.connect(redis);
    }

    /** 조회 스레드 이름의 접두사입니다. 회차 스냅샷에서 이름으로 골라낼 수 있어야 합니다. */
    private static final String LOOKUP_THREAD_PREFIX = "cache-lookup-";

    /**
     * 조회 전용 HTTP 클라이언트입니다 — <b>AI 호출용과 주소는 같고 타임아웃이 다릅니다.</b>
     *
     * @throws IllegalStateException 조회 타임아웃이 {@code wait-timeout − ai-request-timeout}
     *     이상인 경우. 미스 경로에서 그 시간이 큐 발행 앞에 그대로 더해지므로, 넘으면 대기
     *     예산이 조회에서 끝난다 (contracts/cache-lookup.md 5절)
     */
    @Bean
    RestClient cacheLookupRestClient(
            RestClient.Builder builder, AiProperties ai, CacheProperties cache, DispatchProperties dispatch) {
        Duration timeout = cache.lookup().timeout();
        Duration budget = dispatch.waitTimeout().minus(dispatch.aiRequestTimeout());
        if (!timeout.minus(budget).isNegative()) {
            throw new IllegalStateException("recommendation.cache.lookup.timeout 은 wait-timeout 에서"
                    + " ai-request-timeout 을 뺀 값보다 짧아야 한다 (현재 " + timeout + " >= " + budget + ")");
        }
        // NOTE: HTTP/1.1로 고정하는 이유는 config/AiConfig와 같다 — 평문 http:// 에서 JDK
        //       클라이언트가 h2c 업그레이드를 먼저 시도하고, uvicorn이 그 요청을 400으로 끊는다.
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(timeout)
                .build());
        requestFactory.setReadTimeout(timeout);
        return builder.baseUrl(ai.baseUrl()).requestFactory(requestFactory).build();
    }

    @Bean
    CacheLookupClient cacheLookupClient(RestClient cacheLookupRestClient, MeterRegistry meterRegistry) {
        return new CacheLookupClient(cacheLookupRestClient, meterRegistry);
    }

    /**
     * 기동에 적용된 캐시 설정을 지표로 남깁니다 — {@code lookup.enabled=false}로 돈 회차도 남습니다.
     *
     * <p>없으면 캐시 회차(#31)가 대조군 회차를 원본에서 식별할 방법이 없습니다
     * (contracts/cache-lookup.md 8절).
     */
    @Bean
    CacheConfigMetrics cacheConfigMetrics(CacheProperties cache, MeterRegistry meterRegistry) {
        return new CacheConfigMetrics(cache, meterRegistry);
    }

    /**
     * 조회가 도는 스레드입니다 — <b>서블릿 스레드가 아닙니다.</b>
     *
     * <p>BUSINESS: 큐를 {@code parallelism}만큼만 둡니다. 넘치면
     * {@link ThreadPoolExecutor.AbortPolicy}가 거부하고 호출자가 조회를 건너뜁니다 — 무한
     * 대기열로 두면 포화 구간에서 이미 만료된 요청까지 조회를 기다리고, 그때 조회는 아무도
     * 받지 않을 판정을 내느라 슬롯을 씁니다. <b>대기시키지 않고 건너뛰는 것이 fail-open입니다</b>
     * (contracts/cache-lookup.md 5절).
     */
    @Bean(destroyMethod = "shutdownNow")
    ExecutorService cacheLookupExecutor(CacheProperties cache) {
        int parallelism = cache.lookup().parallelism();
        AtomicInteger sequence = new AtomicInteger();
        return new ThreadPoolExecutor(
                parallelism,
                parallelism,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(parallelism),
                runnable -> new Thread(runnable, LOOKUP_THREAD_PREFIX + sequence.incrementAndGet()));
    }

    /**
     * Controller가 받는 <b>유일한</b> 진입점입니다 — 캐시를 켜고 끄는 자리가 여기 하나입니다.
     *
     * <p>NOTE: {@link RecommendationDispatcher}는 config/DispatchConfig가 고른 셋 중 하나가
     * 그대로 들어옵니다. 여기서 구현체를 다시 고르지 않는 이유는, 고르는 자리가 둘이 되면
     * {@code impl} 한 줄로 arm을 바꾼다는 조건이 깨지기 때문입니다 (contracts/queue.md 9절).
     */
    @Bean
    CacheFirstRecommendationGateway cacheFirstRecommendationGateway(
            CacheLookupClient cacheLookupClient,
            ResponseBodyCache responseBodyCache,
            RecommendationDispatcher dispatcher,
            ExecutorService cacheLookupExecutor,
            CacheProperties cache,
            MeterRegistry meterRegistry) {
        return new CacheFirstRecommendationGateway(
                cacheLookupClient,
                responseBodyCache,
                dispatcher,
                cacheLookupExecutor,
                cache.lookup().enabled(),
                meterRegistry);
    }
}
