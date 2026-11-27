/**
 * 이 파일은 캐시 수명 설정의 <b>키 이름과 하한</b>을 고정하는 프로퍼티 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): cache/CacheProperties · Spring Boot Binder
 * <p>워크플로우 단계: [키 이름 · 하한 검사] -&gt; 앱 기동 -&gt; 저장 경로(#141) · 수명 정책(#144)
 *
 * <p>BUSINESS: 키 이름을 테스트가 잡는 이유는 {@code DispatchPropertiesTest}와 같습니다. 응답
 * 본문과 L0 엔트리는 <b>같은 TTL 정책</b>을 써야 하는데(contracts/embedding.md 5·6절), 키가
 * 갈리면 기동은 정상이고 두 저장소의 수명만 조용히 달라집니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class CachePropertiesTest {

    private static final String PREFIX = "recommendation.cache";

    @Test
    void readsTheTtlBothCacheEntriesShare() {
        // 지금 application.yml에 들어 있는 값이다. #144가 확정했다(contracts/embedding.md 6절).
        assertThat(bind(Map.of()).ttl()).isEqualTo(Duration.ofHours(24));
    }

    @Test
    void refusesATtlThatExpiresImmediately() {
        // 0이면 저장하자마자 만료라 캐시가 있는데도 히트가 0이 된다 — K-5 절감이 통째로 사라지고
        // 증상은 "캐시가 잘 안 맞는다" 하나로만 보인다.
        assertThatThrownBy(() -> bind(Map.of(PREFIX + ".ttl", "PT0S")))
                .rootCause()
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void readsTheLookupKnobsTheQueueFrontUses() {
        CacheProperties.Lookup lookup = bind(Map.of()).lookup();

        // 지금 application.yml에 들어 있는 값이다. 셋 다 잠정치이고 확정은 #35다.
        assertThat(lookup.enabled()).isTrue();
        assertThat(lookup.timeout()).isEqualTo(Duration.ofMillis(300));
        assertThat(lookup.parallelism()).isEqualTo(16);
    }

    /**
     * 키가 통째로 빠지면 기동을 막습니다 — 조회 노브는 전부 잠정치라 회차 해석의 입력인데,
     * 코드 기본값으로 조용히 뜨면 그 회차가 무슨 값으로 돌았는지를 되짚을 수 없습니다.
     */
    @Test
    void refusesToStartWithoutTheLookupKnobs() {
        assertThatThrownBy(() -> new Binder(new MapConfigurationPropertySource(Map.of(PREFIX + ".ttl", "PT24H")))
                        .bind(PREFIX, CacheProperties.class)
                        .get())
                .rootCause()
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refusesALookupTimeoutThatCannotExpire() {
        // 0이면 조회가 늘 타임아웃이라 히트율이 구조적으로 0이 된다 — fail-open이 이름만 남는다.
        assertThatThrownBy(() -> bind(Map.of(PREFIX + ".lookup.timeout", "PT0S")))
                .rootCause()
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refusesALookupWithNoSlots() {
        // 0이면 모든 요청이 조회를 건너뛴다. 캐시가 꺼진 것과 같은데 설정은 켜져 있다고 말한다.
        assertThatThrownBy(() -> bind(Map.of(PREFIX + ".lookup.parallelism", "0")))
                .rootCause()
                .isInstanceOf(IllegalStateException.class);
    }

    /** application.yml의 값에서 시작해 필요한 것만 덮어씁니다 — 기본값을 테스트마다 다시 적지 않습니다. */
    private CacheProperties bind(Map<String, String> overrides) {
        Map<String, String> source = new HashMap<>(Map.of(
                PREFIX + ".ttl", "PT24H",
                PREFIX + ".lookup.enabled", "true",
                PREFIX + ".lookup.timeout", "300ms",
                PREFIX + ".lookup.parallelism", "16"));
        source.putAll(overrides);
        return new Binder(new MapConfigurationPropertySource(source))
                .bind(PREFIX, CacheProperties.class)
                .get();
    }
}
