/**
 * 이 파일은 JWT 서명 키와 만료 시간을 바인딩하는 설정 프로퍼티입니다.
 *
 * <p>상위(호출자): SecurityConfig({@code @EnableConfigurationProperties})
 * <p>하위(협력 모듈): JwtTokenService
 * <p>워크플로우 단계: [앱 조립 · 키 검증] -&gt; 로그인 시 토큰 발급 -&gt; 요청마다 토큰 검증
 *
 * <p>BUSINESS: 서명 키는 코드에 두지 않습니다. {@code JWT_SECRET} 환경변수로만 들어오고
 * {@code .env.example}에는 이름만 있습니다. 키가 저장소에 들어가면 되돌릴 수 없는 종류의 사고입니다.
 *
 * <p>NOTE: 키가 없거나 짧으면 <b>기동을 막습니다.</b> 짧은 키로 조용히 뜨면 서명이 사실상
 * 무의미해지고, 그 사실이 드러나는 시점은 토큰이 위조된 뒤입니다.
 */
package kr.ac.cbnu.frontier.auth;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.auth.jwt")
public record JwtProperties(String secret, Duration expiry) {

    /** HS256이 요구하는 키 길이(바이트). Nimbus의 MACSigner도 이보다 짧으면 거부한다. */
    public static final int MINIMUM_SECRET_BYTES = 32;

    public JwtProperties {
        if (secret == null || secret.getBytes(StandardCharsets.UTF_8).length < MINIMUM_SECRET_BYTES) {
            throw new IllegalStateException(
                    "JWT_SECRET 이 없거나 " + MINIMUM_SECRET_BYTES + "바이트보다 짧다. .env에 채운 뒤 다시 띄운다 (.env.example 참고)");
        }
        if (expiry == null || expiry.isNegative() || expiry.isZero()) {
            throw new IllegalStateException("app.auth.jwt.expiry 는 0보다 큰 기간이어야 한다");
        }
    }
}
