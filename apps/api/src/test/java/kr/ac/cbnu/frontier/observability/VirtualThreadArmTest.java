/**
 * 이 파일은 측정 <b>arm D</b>(동기 블로킹 + 가상 스레드)가 <b>설정만으로 켜지는지</b>를 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): application.yml의 {@code spring.threads.virtual.enabled} ·
 * {@code recommendation.dispatch.impl} · Tomcat 요청 실행기 · Micrometer Tomcat 바인더
 * <p>워크플로우 단계: arm D 설정으로 컨텍스트 기동 -&gt; [요청 실행기 확인 · Tomcat 지표 공백 확인]
 * -&gt; 측정 회차 스냅샷(#35)
 *
 * <p>BUSINESS: <b>ADR-031이 arm D를 "코드 변경 0"으로 정당화했고, 그 전제를 지키는 것이 이
 * 테스트입니다.</b> 전제가 깨지면 {@code D vs A}가 "런타임만 교체"가 아니게 되어 변수가 둘이
 * 됩니다. 설정 키 하나가 이름이 바뀌거나 자동 설정이 사라지는 종류의 실패는 회차 당일에야
 * 드러나고, 그때는 되돌릴 시간이 없습니다.
 *
 * <p>BUSINESS: <b>Tomcat 스레드 지표가 비는 것도 같이 고정합니다.</b> 회차 스냅샷의 arm D 열에
 * {@code 0}이 아니라 {@code "absent"}를 적기로 한 근거가 이것인데(ARCHITECTURE.md 8절),
 * "실제로 비더라"를 확인하지 않은 채 규칙만 문서에 적어 두면 리포트가 잘못된 전제 위에 섭니다.
 *
 * <p>NOTE: {@code WebEnvironment.MOCK} 으로는 검증되지 않습니다. 요청 실행기는 서블릿 컨테이너가
 * 실제로 떠야 생기고, 이 테스트가 보는 것이 바로 그 실행기입니다.
 *
 * <p>NOTE: 이 테스트만 컨텍스트를 따로 띄웁니다. {@code MetricsExposureTest}와 설정이 달라
 * (가상 스레드 · {@code impl=blocking}) 캐시를 공유할 수 없고, <b>공유하면 그쪽이 재려던 기본
 * 구성이 아니게 됩니다.</b>
 */
package kr.ac.cbnu.frontier.observability;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.concurrent.Executor;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.blocking.BlockingRecommendationDispatcher;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.annotation.Import;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            // arm D의 두 값이다. impl 은 arm A와 같은 blocking 이고 — arm C 위에 얹지 않는다 —
            // 바뀌는 것은 아래 한 줄뿐이다 (ADR-031).
            "recommendation.dispatch.impl=blocking",
            "spring.threads.virtual.enabled=true"
        })
@Import(PostgresTestContainer.class)
class VirtualThreadArmTest {

    @Autowired
    private MeterRegistry registry;

    @Autowired
    private RecommendationDispatcher dispatcher;

    @Autowired
    private WebServerApplicationContext webServerContext;

    /** arm D의 전제 — 설정 한 줄로 요청 실행기가 가상 스레드로 바뀐다. */
    @Test
    void switchesTomcatRequestExecutorToVirtualThreads() {
        Executor executor = requestExecutor();

        assertThat(executor)
                .as("spring.threads.virtual.enabled=true 인데 요청 실행기가 안 바뀌면 arm D가 arm A와 같은 것을 잰다")
                .isNotNull();
        assertThat(executor.getClass().getName())
                .as("실제 실행기: %s", executor.getClass().getName())
                .contains("VirtualThread");
    }

    /** arm D는 arm C가 아니라 <b>블로킹 경로</b> 위에 얹는다. 여기가 뒤집히면 변수가 둘이 된다. */
    @Test
    void keepsBlockingDispatcherSoOnlyTheRuntimeDiffersFromArmA() {
        assertThat(dispatcher).isInstanceOf(BlockingRecommendationDispatcher.class);
    }

    /**
     * 회차 스냅샷의 arm D 열에 {@code "absent"}를 적는 <b>근거</b>다 (ARCHITECTURE.md 8절).
     *
     * <p>BUSINESS: <b>지표는 사라지지 않는다. `-1`로 뜬다.</b> 바인더는 그대로 붙어 있고 Tomcat이
     * 셀 풀이 없다는 뜻으로 센티넬을 넣는다 — 그래서 회차 원본에 값을 그대로 옮기면 리포트의
     * 평균에 음수가 섞인다. {@code 0}으로 바꾸는 것도 안 된다("놀고 있었다"로 읽힌다). 원본에
     * 적을 값은 {@code "absent"}이고, 그 치환은 {@code scripts/measure/round_snapshot.py}의
     * {@code thread_gauge}가 한다.
     *
     * <p>NOTE: {@code tomcat.connections.current}는 여기 없습니다. 커넥션은 스레드 모델과
     * 무관하게 실제로 세어지므로 arm D에서도 그대로 씁니다.
     */
    @Test
    void reportsMinusOneForTomcatThreadMetricsUnderVirtualThreads() {
        for (String name : List.of(
                PoolMetricNames.TOMCAT_THREADS_BUSY,
                PoolMetricNames.TOMCAT_THREADS_CURRENT,
                PoolMetricNames.TOMCAT_THREADS_CONFIG_MAX)) {
            var gauge = registry.find(name).gauge();

            assertThat(gauge)
                    .as("%s 가 통째로 없어지면 회차 스크립트의 \"absent\" 치환이 겨냥할 자리가 없다", name)
                    .isNotNull();
            assertThat(gauge.value())
                    .as("%s 는 가상 스레드에서 '해당 없음' 센티넬 -1 로 뜬다 — 이 값이 바뀌면 원본 치환 규칙을 다시 본다", name)
                    .isEqualTo(-1.0);
        }
    }

    private Executor requestExecutor() {
        var webServer = webServerContext.getWebServer();
        if (webServer instanceof org.springframework.boot.tomcat.TomcatWebServer tomcat) {
            return tomcat.getTomcat().getConnector().getProtocolHandler().getExecutor();
        }
        throw new IllegalStateException("Tomcat 이 아니다: " + webServer.getClass() + " — "
                + TomcatServletWebServerFactory.class.getSimpleName() + " 가 안 쓰이면 이 테스트의 전제가 깨진다");
    }
}
