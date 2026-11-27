/**
 * 이 파일은 비밀번호 해싱 수단을 빈 하나로 고정하는 설정입니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication)
 * <p>하위(협력 모듈): auth의 AuthService가 이 빈을 주입받는다
 * <p>워크플로우 단계: [앱 조립] -> 가입 시 해싱 -> 로그인 시 대조
 *
 * <p>BUSINESS: 저장 형식은 BCrypt 해시다. 평문·가역 암호화를 쓰지 않는다 (#106, ADR-018).
 * 해싱 수단을 빈 하나로 두는 이유는, 가입 쪽과 로그인 쪽이 각자 인코더를 만들면 한쪽만 바뀌어도
 * 기존 회원이 전부 로그인하지 못하게 되기 때문이다.
 *
 * <p>NOTE: #107이 {@code spring-boot-starter-security}로 올렸다. 스타터는 필터체인을 전 경로에
 * 걸 수 있으므로, {@code SecurityConfig}가 {@code securityMatcher}로 {@code /api/auth/**}에만
 * 건다 — ARCHITECTURE.md 1절이 못 박은 지점이다.
 */
package kr.ac.cbnu.frontier.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;

@Configuration
public class PasswordEncoderConfig {

    /**
     * 가입·로그인이 공유하는 비밀번호 인코더를 제공합니다.
     *
     * <p>비용(strength)은 Spring Security 기본값 10을 그대로 씁니다. 인증은 측정 대상이 아니라
     * (ADR-008) 이 값을 성능 근거로 조정할 자리가 이 프로젝트에 없습니다.
     */
    @Bean
    public PasswordEncoder passwordEncoder() {
        return new BCryptPasswordEncoder();
    }
}
