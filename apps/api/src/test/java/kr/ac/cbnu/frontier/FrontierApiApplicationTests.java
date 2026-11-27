/**
 * 이 파일은 앱 조립이 실제로 성립하는지를 확인하는 기동 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 *
 * <p>하위(협력 모듈): FrontierApiApplication · Actuator health 엔드포인트
 *
 * <p>워크플로우 단계: [컨텍스트 기동 검증 · health 응답 검증] -> 이후 계층 구현(#105~#109)
 *
 * <p>NOTE: health를 MockMvc가 아니라 실제 포트로 확인합니다. 컨테이너 healthcheck가 보는
 * 것이 그 경로라, 서블릿 컨테이너 없이 통과하는 테스트는 "떴는지"를 확인해 주지 않습니다.
 *
 * <p>NOTE: HTTP 클라이언트로 JDK {@code HttpClient}를 씁니다. Spring Boot 4는
 * {@code TestRestTemplate}을 {@code spring-boot-starter-test}에서 뺐고, 대체재를 고르는
 * 판단은 실제 HTTP 클라이언트가 필요해지는 #105의 몫입니다. 기동 확인 하나 때문에
 * 테스트 의존성을 늘리지 않습니다.
 */
package kr.ac.cbnu.frontier;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(PostgresTestContainer.class)
class FrontierApiApplicationTests {

    @Value("${local.server.port}")
    private int port;

    @Test
    void healthEndpointReportsUp() throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/actuator/health"))
                .GET()
                .build();

        HttpResponse<String> response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"status\":\"UP\"");
    }
}
