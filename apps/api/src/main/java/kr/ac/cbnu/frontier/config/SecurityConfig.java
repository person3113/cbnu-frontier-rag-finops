/**
 * 이 파일은 Spring Security 필터체인을 <b>인증 경로에만</b> 거는 설정입니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication)
 * <p>하위(협력 모듈): auth의 JwtAuthenticationFilter · JwtTokenService
 * <p>워크플로우 단계: [앱 조립] -&gt; {@code /api/auth/**} 요청만 필터 통과 -&gt; 인가 판정
 *
 * <p>BUSINESS: <b>이 파일의 요점은 무엇을 지키느냐가 아니라 어디를 안 지나가느냐다.</b>
 * {@code permitAll}은 체인을 통과시키는 결정이지 건너뛰는 설정이 아니다. 기본 구성대로 두면
 * VUser 1,000명의 추천 요청이 전부 인증 필터·세션·CSRF 처리를 밟는다 — 측정 대상이 아닌
 * 코드가 측정 경로에 들어가 있는 상태다 (ARCHITECTURE.md 1절, ADR-008).
 *
 * <p>NOTE: 그래서 {@code securityMatcher}로 대상을 {@code /api/auth/**} 하나로 좁힌다.
 * 어느 체인에도 걸리지 않는 요청에 대해 {@code FilterChainProxy}는 보안 필터를 하나도
 * 실행하지 않고 그대로 다음 서블릿 필터로 넘긴다. 추천 경로가 그 상태인지는 설정을 읽어서가
 * 아니라 <b>테스트가 실제 필터 목록을 보고</b> 확인한다 (config/AuthBoundaryTest).
 *
 * <p>NOTE: 세션을 만들지 않고 CSRF도 끕니다. 토큰만으로 상태 없이 인증하므로 세션에 담을 것이
 * 없고, CSRF 토큰은 쿠키 세션을 전제로 하는 방어라 여기서는 걸 대상이 없습니다.
 */
package kr.ac.cbnu.frontier.config;

import kr.ac.cbnu.frontier.auth.JwtAuthenticationFilter;
import kr.ac.cbnu.frontier.auth.JwtProperties;
import kr.ac.cbnu.frontier.auth.JwtTokenService;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

@Configuration
@EnableConfigurationProperties(JwtProperties.class)
public class SecurityConfig {

    /** 필터체인이 걸리는 유일한 경로다. 이 값을 넓히면 측정 경로가 인증 필터를 밟기 시작한다. */
    public static final String AUTH_PATH_PATTERN = "/api/auth/**";

    private static final String SIGNUP_PATH = "/api/auth/signup";
    private static final String LOGIN_PATH = "/api/auth/login";

    /**
     * 앱 조립 단계에서 인증 경로 전용 필터체인 하나를 만듭니다.
     *
     * @param http Spring Boot가 준비한 빌더
     * @param jwtTokenService 토큰 검증 수단. 필터에 주입됩니다
     * @return {@code /api/auth/**} 에만 적용되는 체인. 그 밖의 경로에는 어떤 체인도 없습니다
     */
    @Bean
    public SecurityFilterChain authSecurityFilterChain(HttpSecurity http, JwtTokenService jwtTokenService)
            throws Exception {
        return http.securityMatcher(AUTH_PATH_PATTERN)
                .csrf(csrf -> csrf.disable())
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(requests -> requests.requestMatchers(HttpMethod.POST, SIGNUP_PATH, LOGIN_PATH)
                        .permitAll()
                        .anyRequest()
                        .authenticated())
                // 필터를 빈이 아니라 여기서 만든다 — 이유는 JwtAuthenticationFilter의 WARNING에 있다.
                .addFilterBefore(
                        new JwtAuthenticationFilter(jwtTokenService), UsernamePasswordAuthenticationFilter.class)
                // 기본 엔트리 포인트는 403을 낸다. 토큰이 없어서 막힌 것은 권한 부족이 아니라
                // 인증 없음이므로 401로 내보낸다.
                .exceptionHandling(handling ->
                        handling.authenticationEntryPoint(new HttpStatusEntryPoint(HttpStatus.UNAUTHORIZED)))
                .build();
    }
}
