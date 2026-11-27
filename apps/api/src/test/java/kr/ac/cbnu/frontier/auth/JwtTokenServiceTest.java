/**
 * 이 파일은 JWT 발급·검증 규칙을 컨텍스트 없이 확인하는 단위 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): JwtTokenService · JwtProperties
 * <p>워크플로우 단계: [토큰 발급·검증 규칙 검증] -&gt; 필터 통합(AuthApiTest)
 *
 * <p>NOTE: 확인하는 것은 <b>거부해야 할 토큰을 거부하는가</b>입니다. 통과 경로만 보면
 * 검증을 통째로 지워도 테스트가 녹색으로 남습니다.
 */
package kr.ac.cbnu.frontier.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class JwtTokenServiceTest {

    private static final String SECRET = "frontier-unit-test-jwt-signing-key-0";
    private static final String OTHER_SECRET = "frontier-unit-test-jwt-signing-key-1";

    private final JwtTokenService tokens = new JwtTokenService(new JwtProperties(SECRET, Duration.ofHours(1)));

    @Test
    void issuesATokenThatCarriesTheMemberBack() {
        String token = tokens.issue("member@example.com");

        assertThat(tokens.subjectOf(token)).isEqualTo("member@example.com");
    }

    @Test
    void rejectsATokenSignedWithAnotherKey() {
        JwtTokenService attacker = new JwtTokenService(new JwtProperties(OTHER_SECRET, Duration.ofHours(1)));

        assertThatThrownBy(() -> tokens.subjectOf(attacker.issue("member@example.com")))
                .isInstanceOf(InvalidTokenException.class);
    }

    @Test
    void rejectsAnExpiredToken() {
        // 만료가 이미 지난 토큰을 만들려면 만료 기간을 음수로 줄 수 없어(설정이 막는다)
        // 아주 짧은 기간으로 발급한 뒤 그 시점을 지나 보낸다.
        JwtTokenService shortLived = new JwtTokenService(new JwtProperties(SECRET, Duration.ofMillis(1)));
        String token = shortLived.issue("member@example.com");

        assertThatThrownBy(() -> {
                    Thread.sleep(1100);
                    tokens.subjectOf(token);
                })
                .isInstanceOf(InvalidTokenException.class);
    }

    @Test
    void rejectsSomethingThatIsNotAToken() {
        assertThatThrownBy(() -> tokens.subjectOf("not-a-token")).isInstanceOf(InvalidTokenException.class);
    }

    @Test
    void refusesToStartWithATooShortSigningKey() {
        assertThatThrownBy(() -> new JwtProperties("short", Duration.ofHours(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("JWT_SECRET");
    }
}
