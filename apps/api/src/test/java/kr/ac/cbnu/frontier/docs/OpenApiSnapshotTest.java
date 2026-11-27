/**
 * 이 파일은 대외 API 문서를 <b>검증하면서 동시에 저장소에 떨어뜨리는</b> 산출물 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): config/OpenApiConfig · springdoc 자동 설정 · 두 컨트롤러의 애노테이션
 * <p>워크플로우 단계: 컨텍스트 기동 -&gt; {@code /v3/api-docs} 조회 -&gt; [완료 조건 검증 ·
 * 스냅샷 파일 기록] -&gt; 제출·평가
 *
 * <p>BUSINESS: <b>스냅샷을 손으로 복사하지 않기 위해 갱신을 검증 명령에 붙였습니다</b>(#108).
 * 배포가 온디맨드라(ADR-003) 제출·평가 시점에 서버가 떠 있지 않을 수 있고, 그때 보여 줄 것이
 * 저장소에 있어야 합니다. 사람이 기억해서 뜨는 절차였다면 그 파일은 첫 주만 맞습니다. 이제
 * {@code ./gradlew check} 를 돌린 뒤 파일이 변했으면 그게 곧 "문서가 낡았다"는 신호입니다.
 *
 * <p>WARNING: 이 테스트는 <b>저장소 안의 파일을 씁니다.</b> 테스트가 부작용을 갖는 것은 예외적인
 * 선택이고, 그 대가로 문서가 코드와 갈라질 자리를 없앴습니다. 쓰는 위치는 아래 상수 한 곳입니다.
 *
 * <p>NOTE: 검증 항목이 Issue #108의 완료 조건 그대로입니다 — 두 API가 다 나오는가, 추천 API가
 * 인증을 요구하지 않는 것이 <b>문서만 보고</b> 드러나는가, 오류 코드 어휘가 계약과 같은가.
 * 스냅샷만 뜨고 내용을 안 보면, 비어 있는 문서도 통과합니다.
 */
package kr.ac.cbnu.frontier.docs;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import kr.ac.cbnu.frontier.config.OpenApiConfig;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(PostgresTestContainer.class)
class OpenApiSnapshotTest {

    /**
     * 스냅샷이 저장되는 자리. Gradle 테스트의 작업 디렉터리가 {@code apps/api} 라 저장소 루트가
     * {@code ../..} 다. 위치 근거는 {@code _docs/updatable/generated/README.md} 에 있다.
     */
    private static final Path SNAPSHOT = Path.of("..", "..", "_docs", "updatable", "generated", "openapi.json");

    private static final String RECOMMENDATION_PATH = "/api/v1/recommendations";
    private static final String ME_PATH = "/api/auth/me";

    private final ObjectMapper mapper = new ObjectMapper();

    @Value("${local.server.port}")
    private int port;

    @Value("${springdoc.api-docs.path}")
    private String apiDocsPath;

    @Value("${springdoc.swagger-ui.path}")
    private String swaggerUiPath;

    @Test
    void writesTheGeneratedSpecIntoTheRepository() throws Exception {
        JsonNode spec = mapper.readTree(get(apiDocsPath).body());

        Files.createDirectories(SNAPSHOT.getParent());
        Files.writeString(SNAPSHOT, render(spec), StandardCharsets.UTF_8);

        assertThat(SNAPSHOT).as("제출·평가 시점에 서버가 없어도 남아 있어야 하는 산출물이다").isNotEmptyFile();
    }

    @Test
    void documentsBothTheRecommendationAndTheAuthApi() throws Exception {
        JsonNode paths = specNode().get("paths");

        assertThat(paths.has(RECOMMENDATION_PATH)).as("추천 API가 문서에 있어야 한다").isTrue();
        assertThat(paths.has("/api/auth/signup")).as("가입 API가 문서에 있어야 한다").isTrue();
        assertThat(paths.has("/api/auth/login")).as("로그인 API가 문서에 있어야 한다").isTrue();
        assertThat(paths.has(ME_PATH)).as("토큰 확인 API가 문서에 있어야 한다").isTrue();
    }

    @Test
    void showsThatTheRecommendationApiNeedsNoAuthentication() throws Exception {
        JsonNode spec = specNode();
        // NOTE: JsonPointer 를 쓰지 않는다. 경로 키 자체가 슬래시를 품고 있어
        //       "/paths/api/v1/recommendations" 는 네 단계를 따로 내려가는 포인터로 읽힌다.
        JsonNode recommend = operation(spec, RECOMMENDATION_PATH, "post");
        JsonNode me = operation(spec, ME_PATH, "get");

        // 전역 보안 요구사항이 있으면 모든 엔드포인트에 자물쇠가 붙어 이 대비 자체가 사라진다.
        assertThat(spec.has("security"))
                .as("전역 보안 요구사항을 걸지 않는다 — 걸면 추천 API도 인증이 필요한 것처럼 읽힌다")
                .isFalse();
        assertThat(recommend.has("security"))
                .as("추천 API에는 보안 요구사항이 없어야 한다 (permitAll, ADR-008)")
                .isFalse();
        assertThat(me.at("/security/0").has(OpenApiConfig.BEARER_SCHEME_NAME))
                .as("자물쇠가 붙는 자리는 GET /api/auth/me 하나다")
                .isTrue();
        assertThat(recommend.path("tags").toString())
                .as("태그 이름이 목차에서 인증 불필요를 드러낸다")
                .contains(OpenApiConfig.TAG_RECOMMENDATION);
    }

    @Test
    void documentsTheErrorSchemaWithTheContractVocabulary() throws Exception {
        JsonNode spec = specNode();
        // 오류 코드는 별도 스키마로 떨어지지 않고 본문 스키마의 enum 으로 인라인된다.
        String errorCodes =
                spec.at("/components/schemas/ApiErrorBody/properties/code/enum").toString();
        JsonNode recommend = operation(spec, RECOMMENDATION_PATH, "post").path("responses");

        assertThat(errorCodes)
                .as("오류 코드 어휘는 contracts/recommend-public-api.md 와 같아야 한다")
                .contains("INVALID_REQUEST")
                .contains("QUERY_TOO_LONG")
                .contains("INTERNAL_ERROR");
        assertThat(recommend.at("/400/content/application~1json/schema/$ref").asText())
                .as("400 본문 스키마가 문서에 있어야 한다 — 오류 응답은 @RestControllerAdvice 가 만든다")
                .endsWith("ApiErrorResponse");
        assertThat(recommend.at("/500/content/application~1json/schema/$ref").asText())
                .as("500 본문 스키마도 같은 이유로 명시가 필요하다")
                .endsWith("ApiErrorResponse");
    }

    @Test
    void servesTheSwaggerUi() throws Exception {
        HttpResponse<String> response = get(swaggerUiPath);

        assertThat(response.statusCode()).as("이수계획서가 약속한 것은 파일이 아니라 화면이다").isEqualTo(200);
        assertThat(response.body()).containsIgnoringCase("swagger");
    }

    private static JsonNode operation(JsonNode spec, String path, String method) {
        return spec.path("paths").path(path).path(method);
    }

    private JsonNode specNode() throws Exception {
        return mapper.readTree(get(apiDocsPath).body());
    }

    /**
     * 스냅샷 파일에 쓸 문자열을 만듭니다.
     *
     * <p>들여쓰기와 줄바꿈을 직접 고정합니다. Jackson 기본 프린터는 OS 줄바꿈을 쓰기 때문에,
     * 그대로 두면 Windows에서 뜬 파일과 CI(#34)에서 뜬 파일이 내용이 같아도 전부 다른 줄로
     * 잡힙니다 — 스냅샷 diff가 "코드가 바뀌었나"를 못 알려 주게 됩니다.
     */
    private String render(JsonNode spec) throws Exception {
        DefaultPrettyPrinter printer = new DefaultPrettyPrinter();
        DefaultIndenter indenter = new DefaultIndenter("  ", "\n");
        printer.indentObjectsWith(indenter);
        printer.indentArraysWith(indenter);
        return mapper.writer(printer).writeValueAsString(spec) + "\n";
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .GET()
                .build();
        return HttpClient.newBuilder()
                // swagger-ui 경로는 실제 화면으로 리다이렉트한다. 따라가지 않으면 302만 보고
                // "떴다"고 말하게 된다.
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build()
                .send(request, HttpResponse.BodyHandlers.ofString());
    }
}
