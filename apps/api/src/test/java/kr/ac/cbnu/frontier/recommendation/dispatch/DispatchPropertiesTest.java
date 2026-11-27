/**
 * 이 파일은 <b>설정 키 이름과 대기 예산의 관계</b>를 고정하는 프로퍼티 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): dispatch/DispatchProperties · Spring Boot Binder
 * <p>워크플로우 단계: [키 이름 · 예산 관계 검사] -&gt; 앱 기동 -&gt; 측정 회차의 설정 스냅샷(#119 · #35)
 *
 * <p>BUSINESS: 키 이름을 테스트가 잡고 있는 이유는 {@code K-7}입니다. 두 구현(#27 · #29)이 같은
 * 키를 읽어야 측정 회차 스크립트가 하나로 유지되는데, 이름이 갈리면 <b>기동은 정상이고</b>
 * 회차마다 설정을 손으로 맞추게 됩니다 (contracts/queue.md 6절).
 *
 * <p>NOTE: 스프링 컨텍스트를 띄우지 않고 Binder만 씁니다. 실제 {@code application.yml} 값으로
 * 바인딩이 되는지는 컨텍스트를 띄우는 테스트들이 기동 단계에서 이미 확인합니다 — 예산 관계가
 * 어긋나면 앱이 뜨지 않기 때문입니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class DispatchPropertiesTest {

    private static final String PREFIX = "recommendation.dispatch";

    @Test
    void readsTheKeysBothQueueImplementationsShare() {
        DispatchProperties properties = bind(defaults());

        assertThat(properties.impl()).isEqualTo(DispatchProperties.Impl.INMEMORY);
        assertThat(properties.parallelism()).isEqualTo(3);
        assertThat(properties.capacity()).isEqualTo(10);
        assertThat(properties.waitTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(properties.aiRequestTimeout()).isEqualTo(Duration.ofSeconds(4));
        assertThat(properties.retry()).isEqualTo(1);
        assertThat(properties.dlqCapacity()).isEqualTo(100);
    }

    @Test
    void refusesADeadLetterQueueWithNoBound() {
        Map<String, String> unbounded = defaults();
        unbounded.put(PREFIX + ".dlq-capacity", "0");

        // 상한 없는 격리 목록은 인메모리에서 OOM의 다른 이름이고, #27이 재려는 큐의 한계가
        // 그런 종류의 실패로 가려진다 (#132).
        assertThatThrownBy(() -> bind(unbounded)).rootCause().isInstanceOf(IllegalStateException.class);
    }

    @Test
    void keepsTheAiCallInsideTheWaitBudget() {
        // BUSINESS: 하위 예산이 전체 예산보다 짧아야 AI 실패가 WAIT_TIMEOUT(근거가 비는 저하)보다
        //           먼저 AI_PATH_FAILED(근거를 내보내는 저하)로 잡힌다. 뒤집히면 S-04가 정한
        //           "답변만 포기하고 근거는 내보낸다"가 설정만으로 사라진다.
        Map<String, String> inverted = defaults();
        inverted.put(PREFIX + ".ai-request-timeout", "PT5S");

        assertThatThrownBy(() -> bind(inverted))
                .rootCause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("wait-timeout");
    }

    @Test
    void refusesAQueueWithNoSlots() {
        Map<String, String> noSlots = defaults();
        noSlots.put(PREFIX + ".parallelism", "0");

        // 0으로 뜨면 큐는 받아 놓고 아무도 처리하지 않아, 전부 대기 시간 초과로 끝난다.
        assertThatThrownBy(() -> bind(noSlots)).rootCause().isInstanceOf(IllegalStateException.class);
    }

    /** 지금 {@code application.yml}에 들어 있는 값이다. 전부 잠정치이고 확정은 #35다. */
    private Map<String, String> defaults() {
        Map<String, String> source = new HashMap<>();
        source.put(PREFIX + ".impl", "inmemory");
        source.put(PREFIX + ".parallelism", "3");
        source.put(PREFIX + ".capacity", "10");
        source.put(PREFIX + ".wait-timeout", "PT5S");
        source.put(PREFIX + ".ai-request-timeout", "PT4S");
        source.put(PREFIX + ".retry", "1");
        source.put(PREFIX + ".dlq-capacity", "100");
        return source;
    }

    private DispatchProperties bind(Map<String, String> source) {
        return new Binder(new MapConfigurationPropertySource(source))
                .bind(PREFIX, DispatchProperties.class)
                .get();
    }
}
