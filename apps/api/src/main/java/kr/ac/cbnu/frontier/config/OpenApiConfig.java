/**
 * 이 파일은 코드에서 떨어지는 대외 API 문서(OpenAPI)의 최상단 메타데이터 설정입니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication) · springdoc 자동 설정
 * <p>하위(협력 모듈): recommendation.web · auth 의 컨트롤러 애노테이션
 * <p>워크플로우 단계: [앱 조립] -&gt; {@code /v3/api-docs} 조립 -&gt; {@code /swagger-ui} 렌더링
 * -&gt; 스냅샷 파일 저장(OpenApiSnapshotTest)
 *
 * <p>BUSINESS: 이수계획서 5~8주차가 약속한 산출물이 "Swagger(OpenAPI) 명세 자동 생성"입니다.
 * 사람이 쓰는 진실원은 {@code _docs/updatable/contracts/}이고, 여기서 나오는 문서는 <b>코드가
 * 실제로 무엇을 노출하는지</b>의 자동 기록입니다. 둘이 어긋나면 계약을 먼저 고치고 구현을
 * 맞춥니다.
 *
 * <p>NOTE: <b>전역 보안 요구사항을 걸지 않습니다.</b> 걸면 문서상 모든 엔드포인트에 자물쇠가
 * 붙어 추천 API가 인증을 요구하는 것처럼 읽힙니다. 실제 조건은 그 반대입니다 — 필터체인이
 * {@code /api/auth/**} 에만 걸려 있고 추천 경로는 체인 밖입니다(ADR-008, SecurityConfig).
 * 그래서 {@code bearerAuth}는 스킴으로만 등록해 두고, 요구하는 자리
 * ({@code GET /api/auth/me}) 하나에만 붙입니다. 문서에서 자물쇠가 딱 한 곳에만 보이는 것이
 * 그 경계의 표시입니다.
 *
 * <p>NOTE: 서버 목록({@code servers})을 상대 경로 하나로 덮어씁니다. 그냥 두면 springdoc이
 * 요청을 받은 실제 주소를 채워 넣는데, 배포가 온디맨드라(ADR-003) 그 주소가 회차마다 다르고
 * 스냅샷을 뜨는 테스트에서는 랜덤 포트가 그대로 파일에 박힙니다 — 코드가 그대로여도 매번
 * diff가 납니다.
 */
package kr.ac.cbnu.frontier.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;
import io.swagger.v3.oas.models.tags.Tag;
import java.util.List;
import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    /** 문서에서 JWT를 요구하는 자리가 참조하는 보안 스킴 이름. 컨트롤러 애노테이션과 같은 값이어야 한다. */
    public static final String BEARER_SCHEME_NAME = "bearerAuth";

    /** 추천 API 묶음. 태그 이름 자체가 "인증이 필요 없다"를 문서 목차에서 드러낸다. */
    public static final String TAG_RECOMMENDATION = "추천 (인증 불필요)";

    /** 인증 API 묶음. 필터체인이 걸리는 유일한 경로다. */
    public static final String TAG_AUTH = "인증";

    // NOTE: 문서 버전은 앱 버전(build.gradle.kts)과 따로 둔다. 자동 주입에 맡기면 빌드 번호가
    //       바뀔 때마다 스냅샷 파일이 코드 변경 없이 diff를 낸다.
    private static final String DOC_VERSION = "0.1.0";

    private static final String DESCRIPTION = """
            개신프론티어 RAG/FinOps 프로젝트의 메인 서버 API.

            **인증 경계** — 추천 API(`POST /api/v1/recommendations`)는 인증이 필요 없다(`permitAll`).
            토큰을 붙여도 읽지 않는다. 추천 응답이 질문만의 함수여야 시맨틱 캐시 키가 성립하기
            때문이고(ADR-008, `S-06`), Spring Security 필터체인은 `/api/auth/**` 에만 걸려 있다.
            그래서 이 문서에서 자물쇠가 붙은 엔드포인트는 `GET /api/auth/me` 하나뿐이다.

            **사람이 쓰는 계약은 따로 있다** — `_docs/updatable/contracts/recommend-public-api.md`,
            `_docs/updatable/contracts/auth-api.md`. 이 문서는 코드에서 자동으로 떨어지는
            산출물이고, 둘이 어긋나면 계약을 먼저 고친다.
            """;

    /**
     * 문서의 제목 · 설명 · 태그 · 보안 스킴을 한 곳에서 정합니다.
     *
     * @return springdoc이 컨트롤러 스캔 결과에 얹을 최상단 메타데이터
     */
    @Bean
    public OpenAPI frontierOpenApi() {
        return new OpenAPI()
                .info(new Info().title("개신프론티어 추천 API").version(DOC_VERSION).description(DESCRIPTION))
                .tags(List.of(
                        new Tag()
                                .name(TAG_RECOMMENDATION)
                                .description("측정 대상 경로(`K-1`~`K-3`·`K-7`). 인증 필터를 밟지 않는다 — ADR-008"),
                        new Tag().name(TAG_AUTH).description("측정 대상 경로 밖. SecurityFilterChain이 걸리는 유일한 경로")))
                .components(new Components()
                        .addSecuritySchemes(
                                BEARER_SCHEME_NAME,
                                new SecurityScheme()
                                        .type(SecurityScheme.Type.HTTP)
                                        .scheme("bearer")
                                        .bearerFormat("JWT")
                                        .description("`POST /api/auth/login` 이 돌려준 토큰. 인증 경로에서만 쓰인다")));
    }

    /**
     * 조립이 끝난 문서의 서버 목록을 상대 경로 하나로 덮어씁니다.
     *
     * <p>위 {@code OpenAPI} 빈에 적어 두는 것으로는 안 됩니다 — springdoc이 요청을 받은
     * 실제 주소를 나중에 다시 계산해 덮어쓰기 때문입니다. 이 커스터마이저가 그 뒤에 돕니다.
     *
     * @return 서버 목록만 손보는 후처리기
     */
    @Bean
    public OpenApiCustomizer relativeServerUrl() {
        return openApi -> openApi.setServers(List.of(new Server().url("/").description("문서를 서빙한 서버와 같은 곳")));
    }
}
