/**
 * 이 파일은 인증 API의 HTTP 경계(Controller)로, <b>측정 대상 경로 밖</b>의 입구입니다.
 *
 * <p>상위(호출자): Nginx (외부 HTTP) · #41 시연 화면
 * <p>하위(협력 모듈): AuthService · SecurityFilterChain(config)
 * <p>워크플로우 단계: [가입·로그인 요청 접수] -&gt; 자격 검증 -&gt; 토큰 발급 -&gt; 응답
 *
 * <p>NOTE: 이 경로들만 {@code SecurityFilterChain}이 걸려 있습니다({@code /api/auth/**}).
 * 추천 경로는 체인 밖이라 인증 필터를 밟지 않습니다 (ARCHITECTURE.md 1절, config/SecurityConfig).
 *
 * <p>NOTE: 경로에 {@code /v1}이 없습니다. 버전을 붙인 것은 외부 공개 계약인 추천 API 쪽이고
 * (contracts/recommend-public-api.md), 인증 경로는 ADR-008과 이 패키지 문서가 적어 둔
 * {@code /api/auth/**} 표기를 그대로 씁니다. 계약은 contracts/auth-api.md에 있습니다.
 *
 * <p>WARNING: <b>부하 시나리오는 이 컨트롤러를 호출하지 않습니다.</b> 로그인 단계를 넣으면
 * VUser 부하가 추천 경로와 인증 경로로 갈라져 {@code K-1}~{@code K-3}이 무엇을 잰 값인지
 * 설명할 수 없게 됩니다 (ADR-008).
 *
 * <p>NOTE: 대외 문서(#108)에서 자물쇠가 붙는 자리는 {@code GET /me} 하나입니다. 전역 보안
 * 요구사항을 걸지 않는 이유는 config/OpenApiConfig에 있습니다 — 걸면 추천 API까지 인증이
 * 필요한 것처럼 읽힙니다.
 */
package kr.ac.cbnu.frontier.auth;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import kr.ac.cbnu.frontier.config.OpenApiConfig;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/api/auth", produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = OpenApiConfig.TAG_AUTH)
public class AuthController {

    private final AuthService authService;
    private final JwtTokenService jwtTokenService;

    public AuthController(AuthService authService, JwtTokenService jwtTokenService) {
        this.authService = authService;
        this.jwtTokenService = jwtTokenService;
    }

    /**
     * 가입 흐름의 첫 단계로, 새 회원을 만듭니다.
     *
     * @param request 이메일과 평문 비밀번호. 비밀번호는 해시로만 저장됩니다
     * @return 만들어진 회원의 이메일. 토큰은 주지 않습니다 — 로그인은 별도 호출입니다
     */
    @Operation(summary = "회원을 만든다", description = "인증 없이 호출한다. 토큰은 주지 않는다 — 로그인은 별도 호출이다")
    @ApiResponses({
        @ApiResponse(responseCode = "201", description = "가입 완료. 본문은 만들어진 회원의 이메일뿐이다"),
        @ApiResponse(
                responseCode = "400",
                description = "`INVALID_REQUEST`",
                content =
                        @Content(
                                mediaType = MediaType.APPLICATION_JSON_VALUE,
                                schema = @Schema(implementation = AuthErrorResponse.class))),
        @ApiResponse(
                responseCode = "409",
                description = "`EMAIL_ALREADY_USED`",
                content =
                        @Content(
                                mediaType = MediaType.APPLICATION_JSON_VALUE,
                                schema = @Schema(implementation = AuthErrorResponse.class)))
    })
    @PostMapping(path = "/signup", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.CREATED)
    public UserResponse signUp(@Valid @RequestBody SignupRequest request) {
        return new UserResponse(authService.signUp(request.email(), request.password()));
    }

    /**
     * 로그인 흐름의 마지막 단계로, 자격을 대조하고 토큰을 돌려줍니다.
     *
     * @param request 이메일과 평문 비밀번호
     * @return 토큰과 만료까지 남은 초. 실패는 {@code 401}이고 원인을 구분하지 않습니다
     */
    @Operation(summary = "로그인하고 토큰을 받는다", description = "인증 없이 호출한다. 실패는 원인을 구분하지 않는다")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "토큰과 만료까지 남은 초"),
        @ApiResponse(
                responseCode = "400",
                description = "`INVALID_REQUEST`",
                content =
                        @Content(
                                mediaType = MediaType.APPLICATION_JSON_VALUE,
                                schema = @Schema(implementation = AuthErrorResponse.class))),
        @ApiResponse(
                responseCode = "401",
                description = "`INVALID_CREDENTIALS`. 어느 쪽이 틀렸는지 적지 않는다 — 적으면 가입 여부 조회 도구가 된다",
                content =
                        @Content(
                                mediaType = MediaType.APPLICATION_JSON_VALUE,
                                schema = @Schema(implementation = AuthErrorResponse.class)))
    })
    @PostMapping(path = "/login", consumes = MediaType.APPLICATION_JSON_VALUE)
    public TokenResponse logIn(@Valid @RequestBody LoginRequest request) {
        String token = authService.logIn(request.email(), request.password());
        return TokenResponse.bearer(token, jwtTokenService.expiry().toSeconds());
    }

    /**
     * 발급한 토큰이 실제로 검증되는지를 확인하는 단계입니다.
     *
     * <p>NOTE: <b>마이페이지가 아닙니다.</b> 프로필도 설정도 추천 이력도 싣지 않고 토큰이
     * 가리키는 이메일만 돌려줍니다. 이 엔드포인트가 있는 이유는 하나입니다 — 필터체인이
     * {@code /api/auth/**}에만 걸려 있다는 사실과 토큰 검증이 실제로 도는지를
     * <b>테스트가 HTTP로 확인할 대상</b>이 필요하기 때문입니다.
     *
     * @param authentication JwtAuthenticationFilter가 채운 인증 컨텍스트
     * @return 토큰이 가리키는 회원의 이메일
     */
    @Operation(
            summary = "토큰이 실제로 검증되는지 확인한다",
            description = "**이 문서에서 인증이 필요한 유일한 엔드포인트다.** 마이페이지가 아니라 " + "필터체인이 도는지를 확인할 대상이다",
            security = @SecurityRequirement(name = OpenApiConfig.BEARER_SCHEME_NAME))
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "토큰이 가리키는 회원의 이메일"),
        // NOTE: content 를 비워 두지 않고 명시한다. 비우면 springdoc이 메서드 반환 타입을
        //       본문 스키마로 채워, 본문이 없는 401이 문서에서는 UserResponse 를 돌려주는 것처럼 보인다.
        @ApiResponse(responseCode = "401", description = "토큰이 없거나 검증에 실패했다. 본문 없이 상태 코드만 나간다", content = @Content)
    })
    @GetMapping("/me")
    public UserResponse me(Authentication authentication) {
        return new UserResponse(authentication.getName());
    }
}
