/**
 * 이 파일은 인증 경로의 요청 앞에서 Bearer 토큰을 검증해 인증 컨텍스트를 채우는 필터입니다.
 *
 * <p>상위(호출자): config/SecurityConfig가 만든 SecurityFilterChain
 * <p>하위(협력 모듈): JwtTokenService
 * <p>워크플로우 단계: 요청 접수 -&gt; [토큰 검증 · 인증 컨텍스트 설정] -&gt; 컨트롤러 또는 401
 *
 * <p>WARNING: <b>이 클래스를 빈으로 등록하지 않습니다.</b> Spring Boot는 {@code Filter} 타입
 * 빈을 서블릿 컨테이너에 자동 등록하고, 그러면 이 필터가 {@code /api/auth/**}가 아니라
 * <b>모든 요청</b>에 걸립니다 — 측정 대상 경로에서 필터를 떼려고 {@code securityMatcher}로
 * 좁힌 것이 무의미해집니다 (ARCHITECTURE.md 1절). SecurityConfig가 {@code new}로 만들어
 * 체인에만 끼웁니다.
 *
 * <p>NOTE: 토큰이 없거나 깨졌으면 <b>여기서 401을 내지 않고</b> 익명 상태로 통과시킵니다.
 * 거부할지 말지는 경로별 인가 규칙이 정하고(가입·로그인은 토큰이 없는 게 정상입니다),
 * 401을 만드는 자리는 SecurityConfig의 엔트리 포인트 한 곳입니다.
 */
package kr.ac.cbnu.frontier.auth;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

public class JwtAuthenticationFilter extends OncePerRequestFilter {

    private static final String BEARER_PREFIX = TokenResponse.BEARER + " ";

    private final JwtTokenService jwtTokenService;

    public JwtAuthenticationFilter(JwtTokenService jwtTokenService) {
        this.jwtTokenService = jwtTokenService;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String header = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (header != null && header.startsWith(BEARER_PREFIX)) {
            try {
                String email = jwtTokenService.subjectOf(header.substring(BEARER_PREFIX.length()));
                // 권한 목록이 비어 있는 것이 의도다. 역할·권한(RBAC)은 만들지 않는다 (ADR-008).
                SecurityContextHolder.getContext()
                        .setAuthentication(new UsernamePasswordAuthenticationToken(email, null, List.of()));
            } catch (InvalidTokenException e) {
                SecurityContextHolder.clearContext();
            }
        }
        chain.doFilter(request, response);
    }
}
