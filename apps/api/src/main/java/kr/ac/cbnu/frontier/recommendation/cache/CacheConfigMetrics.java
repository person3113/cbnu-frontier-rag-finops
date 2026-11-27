/**
 * 이 파일은 기동에 적용된 <b>캐시 설정</b>을 측정 원본에 남기는 계측 지점입니다.
 *
 * <p>상위(호출자): config/CacheConfig(기동 시 1회 등록)
 * <p>하위(협력 모듈): CacheProperties(적용값) · Micrometer 레지스트리 ·
 * observability/RecommendationMetricNames(이름)
 * <p>워크플로우 단계: [앱 조립 · 적용 설정 계측] -&gt; {@code /actuator/prometheus} 노출 -&gt;
 * 회차 스냅샷(#210) -&gt; 부하 회차 리포트(#31 · #35)
 *
 * <p>BUSINESS: <b>{@code lookup.enabled=false}로 돈 회차가 캐시 회차의 대조군입니다.</b>
 * {@code K-5}(LLM 호출 절감)와 {@code K-3}(지연)이 "캐시 없는 회차"와 "있는 회차"의 대조라,
 * 어느 쪽이었는지가 산출물에 남지 않으면 두 회차를 비교할 근거가 없습니다
 * (contracts/load-test.md 2·7절). {@code env} · {@code configprops}를 닫아 뒀으므로(#109)
 * 적용값을 사후에 되짚을 수단이 이 지표뿐입니다.
 *
 * <p>BUSINESS: <b>{@code recommendation.cache.path}의 미스 카운트가 이 지표를 대신하지 않습니다.</b>
 * "미스가 0이면 꺼진 것"은 miss 경로 쓰기(#141)가 없어 전 요청이 미스인 지금만 성립하는
 * 정황이고, 그 Issue가 닫히면 "꺼 놓고 돈 회차"와 "켜 뒀는데 전부 미스였던 회차"가 원본에서
 * 구분되지 않습니다 (contracts/load-test.md 2절).
 *
 * <p>NOTE: {@code timeout} · {@code parallelism} · {@code ttl}은 <b>전부 잠정치</b>입니다
 * (contracts/cache-lookup.md 7절, #35 · #144). 회차 결과가 그 숫자의 함수인지를 나중에 따지려면
 * 회차마다 적용값이 같이 남아야 하므로 {@code enabled} 하나만 싣지 않습니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;

public final class CacheConfigMetrics {

    /**
     * 적용된 캐시 설정을 라벨로 싣는 Gauge를 등록합니다 — 기동 시 1회입니다.
     *
     * @param cache 기동에 적용된 {@code recommendation.cache.*}
     * @param meterRegistry 노출 레지스트리. Prometheus 쪽에서 이름이
     *     {@code recommendation_cache_config_info}로 나옵니다
     */
    public CacheConfigMetrics(CacheProperties cache, MeterRegistry meterRegistry) {
        Gauge.builder(RecommendationMetricNames.CACHE_CONFIG_INFO, () -> 1)
                .description("기동에 적용된 캐시 설정. 값은 항상 1이고 정보는 라벨에 있다")
                .tags(labelsOf(cache))
                .register(meterRegistry);
    }

    private static Tags labelsOf(CacheProperties cache) {
        CacheProperties.Lookup lookup = cache.lookup();
        return Tags.of(
                RecommendationMetricNames.TAG_LOOKUP_ENABLED,
                String.valueOf(lookup.enabled()),
                RecommendationMetricNames.TAG_LOOKUP_TIMEOUT,
                lookup.timeout().toString(),
                RecommendationMetricNames.TAG_LOOKUP_PARALLELISM,
                String.valueOf(lookup.parallelism()),
                RecommendationMetricNames.TAG_TTL,
                cache.ttl().toString());
    }
}
