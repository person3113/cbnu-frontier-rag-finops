/**
 * 이 파일은 캐시 계층의 노브를 바인딩하는 설정 프로퍼티입니다.
 *
 * <p>상위(호출자): config/CacheConfig({@code @EnableConfigurationProperties})
 * <p>하위(협력 모듈): ResponseBodyCache · CacheLookupClient(#142) · 저장 경로(#141) · 수명 정책(#144)
 * <p>워크플로우 단계: [앱 조립 · 수명 정책 고정] -&gt; 캐시 조회 -&gt; (미스면) 큐 발행
 *
 * <p>BUSINESS: <b>TTL은 응답 본문과 L0 엔트리가 같은 값을 쓴다</b>
 * (contracts/embedding.md 5·6절). 둘이 갈리면 한쪽만 먼저 끊겨,
 * "{@code responseKey}는 있는데 본문이 없다"가 정상 상태가 된다.
 * 그 경우가 미스로 흡수되므로 증상은 "히트율이 좀 낮다"로만 보인다
 * (contracts/cache-lookup.md 5절).
 *
 * <p>NOTE: 이 Issue(#139)는 <b>조회만</b> 합니다. TTL을 실제로 거는 주체는 miss 경로의 AI
 * 워커(#141)이고, 값은 #144가 24시간으로 확정했습니다. 그런데도 키를 여기 먼저 세우는 이유는
 * {@code recommendation.dispatch}와 같습니다 — 정책값이 두 곳에서 각자 생기면 나중에 맞추게
 * 되고, 그때는 이미 두 저장소의 수명이 갈려 있습니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "recommendation.cache")
public record CacheProperties(Duration ttl, Lookup lookup) {

    public CacheProperties {
        if (ttl == null || ttl.isNegative() || ttl.isZero()) {
            throw new IllegalStateException("recommendation.cache.ttl 은 0보다 큰 기간이어야 한다");
        }
        // BUSINESS: 기본값으로 채우지 않고 기동을 막는다. 조회 노브는 전부 잠정치라(#35)
        //           회차 해석의 입력인데, 키가 빠진 채 코드 기본값으로 조용히 뜨면 그 회차가
        //           무슨 값으로 돌았는지를 되짚을 수 없다 — AiProperties.Circuit과 같은 이유다.
        if (lookup == null) {
            throw new IllegalStateException("recommendation.cache.lookup 설정이 통째로 비어 있다");
        }
    }

    /**
     * 큐 앞 {@code cache/lookup} 호출의 노브입니다 (#142, contracts/cache-lookup.md 5절).
     *
     * <p>BUSINESS: <b>{@code timeout}은 {@code Q-8}의 하위 예산입니다.</b>
     * {@code lookup 타임아웃 < wait-timeout − ai-request-timeout}이 불변식이고, 어기면 미스
     * 경로에서 {@code WAIT_TIMEOUT}(근거 항목이 비는 저하)이 {@code AI_PATH_FAILED}보다 먼저
     * 발동합니다. 관계를 기동 시 강제하는 자리는 config/CacheConfig입니다.
     *
     * <p>BUSINESS: <b>{@code enabled=false}면 캐시 없는 경로가 됩니다.</b> 조회가 요청 100%가
     * 지나는 자리라(ARCHITECTURE.md 5절) "캐시가 있어서 빨라졌다"를 보이려면 없는 회차가 있어야
     * 하고, 그 전환이 설정 한 줄이어야 같은 코드로 비교됩니다 — AI 호출 서킷의 대조군과 같은
     * 구조입니다 (contracts/queue.md 11.6).
     *
     * @param enabled 끄면 조회를 건너뛰고 곧바로 큐로 간다
     * @param timeout 호출자 HTTP 타임아웃. <b>초기값 300ms는 잠정치이고 확정은 #35</b>다
     * @param parallelism 동시에 조회 중일 수 있는 요청 수. 넘치면 조회를 건너뛰고 큐로 간다
     */
    public record Lookup(boolean enabled, Duration timeout, int parallelism) {

        public Lookup {
            if (timeout == null || timeout.isNegative() || timeout.isZero()) {
                throw new IllegalStateException("recommendation.cache.lookup.timeout 은 0보다 큰 기간이어야 한다");
            }
            if (parallelism <= 0) {
                throw new IllegalStateException("recommendation.cache.lookup.parallelism 은 0보다 커야 한다");
            }
        }
    }
}
