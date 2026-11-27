/**
 * 요청 스레드가 포화해도 독립 관리 포트에서 JVM 지표를 읽을 수 있는지 검증한다(#474).
 *
 * <p>상위: Gradle check. 하위: 실제 Tomcat 두 개, Actuator, 테스트용 PostgreSQL.
 * <p>단계: 요청 풀1개 점유 -&gt; 공유 포트 timeout 확인 -&gt; 관리 포트 지표 응답 확인.
 * 측정 중 사라졌던 CPU·힙 시계열의 회귀이며 실제 LLM이나 외부 API는 호출하지 않는다.
 */
package kr.ac.cbnu.frontier.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.management.JMException;
import javax.management.ObjectName;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerResponse;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "management.server.port=0",
            "server.tomcat.threads.max=1",
            "server.tomcat.threads.min-spare=1",
            "spring.threads.virtual.enabled=false"
        })
@Import({PostgresTestContainer.class, IsolatedManagementPortTest.HoldConfiguration.class})
// NOTE: @DirtiesContext 를 걸지 않는다. TomcatWebServer.stop()은 커넥터를 먼저 떼어낸 뒤
//       containerCounter만 내리므로, 컨텍스트를 닫으면 MBeanServer에 Tomcat-1 ThreadPool MBean이
//       남은 채 다음 테스트(VirtualThreadArmTest)가 같은 Tomcat-1 도메인을 재사용해 지표가 섞인다.
class IsolatedManagementPortTest {
    @Value("${local.server.port}")
    private int requestPort;

    @Value("${local.management.port}")
    private int managementPort;

    @Autowired
    private HoldState state;

    @Test
    void servesJvmMetricsWhileTheOnlyRequestThreadIsBlocked() throws Exception {
        assertThat(managementPort).isNotEqualTo(requestPort);
        try (var client =
                HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            var held = client.sendAsync(request(requestPort, "/test/hold", 8), HttpResponse.BodyHandlers.ofString());
            try {
                assertThat(state.entered.await(5, TimeUnit.SECONDS)).isTrue();
                var shared = HttpRequest.newBuilder(
                                URI.create("http://localhost:" + requestPort + "/actuator/prometheus"))
                        .timeout(Duration.ofMillis(300))
                        .build();
                assertThatExceptionOfType(HttpTimeoutException.class)
                        .isThrownBy(() -> client.send(shared, HttpResponse.BodyHandlers.ofString()));
                var observed = client.send(
                        request(managementPort, "/actuator/prometheus", 2), HttpResponse.BodyHandlers.ofString());
                assertThat(observed.statusCode()).isEqualTo(200);
                assertThat(observed.body())
                        .contains("process_cpu_usage", "jvm_memory_used_bytes", "tomcat_threads_busy_threads");
                assertThat(state.release.getCount()).isEqualTo(1);
            } finally {
                state.release.countDown();
            }
            assertThat(held.get(5, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
        }
    }

    private HttpRequest request(int port, String path, int timeoutSeconds) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(timeoutSeconds))
                .build();
    }

    static final class HoldState {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class HoldConfiguration {
        // NOTE: Spring Test 7의 DefaultContextCache가 다음 테스트로 넘어갈 때 onPause()를 호출하면
        //       ChildManagementContextInitializer(phase=MAX_VALUE-2047)가 관리용 자식 Tomcat만 stop()한다.
        //       TomcatWebServer.stop()은 커넥터를 정지(currentThreadCount=-2)시킨 채 MBean은 남겨 두고
        //       containerCounter만 내려, 다음 테스트(VirtualThreadArmTest)의 Tomcat-N 도메인과 겹친다.
        //       자식 컨텍스트 정지 직후(phase=MIN_VALUE)에 정지된 ThreadPool MBean(-2)을 치워 격리한다.
        @Bean
        SmartLifecycle unregisterStoppedManagementThreadPoolMBean() {
            return new SmartLifecycle() {
                private boolean running = false;

                @Override
                public void start() {
                    running = true;
                }

                @Override
                public void stop() {
                    running = false;
                    try {
                        var mbs = ManagementFactory.getPlatformMBeanServer();
                        for (var name : mbs.queryNames(new ObjectName("*:type=ThreadPool,*"), null)) {
                            if (Integer.valueOf(-2).equals(mbs.getAttribute(name, "currentThreadCount"))) {
                                mbs.unregisterMBean(name);
                            }
                        }
                    } catch (JMException ignored) {
                        // JMX 조회·해제 실패는 테스트 정리를 막지 않는다.
                    }
                }

                @Override
                public boolean isRunning() {
                    return running;
                }

                @Override
                public int getPhase() {
                    return Integer.MIN_VALUE;
                }
            };
        }

        @Bean
        HoldState holdState() {
            return new HoldState();
        }

        @Bean
        RouterFunction<ServerResponse> holdRoute(HoldState state) {
            return RouterFunctions.route()
                    .GET("/test/hold", request -> {
                        state.entered.countDown();
                        if (!state.release.await(10, TimeUnit.SECONDS)) {
                            return ServerResponse.status(504).build();
                        }
                        return ServerResponse.ok().body("released");
                    })
                    .build();
        }
    }
}
