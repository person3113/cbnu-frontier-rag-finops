/**
 * 이 파일은 Service 레이어에서 JWT를 발급하고 검증하는 역할을 담당합니다.
 *
 * <p>상위(호출자): AuthService(발급) · JwtAuthenticationFilter(검증)
 * <p>하위(협력 모듈): JwtProperties · Nimbus JOSE+JWT
 * <p>워크플로우 단계: 자격 검증 -&gt; [토큰 발급] -&gt; 응답 / 요청 헤더 -&gt; [토큰 검증] -&gt; 인증 컨텍스트
 *
 * <p>NOTE: 대칭키 HS256입니다. 비대칭(RS256)은 <b>검증자와 발급자가 다른 서비스일 때</b>
 * 의미가 있는데, 이 시스템에서 토큰을 발급하고 검증하는 것은 같은 프로세스 하나뿐입니다.
 *
 * <p>NOTE: 서버가 들고 있는 상태가 없습니다. 리프레시 토큰 회전 · 블랙리스트 · 세션 저장소는
 * 만들지 않습니다 (ADR-008). 인증은 측정 대상이 아니라 여기에 저장소를 붙일 이유가 없습니다.
 */
package kr.ac.cbnu.frontier.auth;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jose.crypto.MACVerifier;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import org.springframework.stereotype.Service;

@Service
public class JwtTokenService {

    private static final JWSAlgorithm ALGORITHM = JWSAlgorithm.HS256;

    // MACSigner · MACVerifier는 스레드 안전이라 요청마다 새로 만들지 않는다.
    private final MACSigner signer;
    private final MACVerifier verifier;
    private final Duration expiry;

    public JwtTokenService(JwtProperties properties) {
        byte[] secret = properties.secret().getBytes(StandardCharsets.UTF_8);
        try {
            this.signer = new MACSigner(secret);
            this.verifier = new MACVerifier(secret);
        } catch (JOSEException e) {
            // JwtProperties가 길이를 먼저 막으므로 여기 도달하면 설정이 아니라 코드 문제다.
            throw new IllegalStateException("JWT 서명 키가 HS256 요구 조건을 만족하지 않는다", e);
        }
        this.expiry = properties.expiry();
    }

    /**
     * 로그인의 마지막 단계로, 회원 식별자를 담은 서명된 토큰을 만듭니다.
     *
     * @param email 인증된 회원의 이메일. 토큰의 {@code sub} 클레임이 됩니다
     * @return 직렬화된 JWT 문자열
     */
    public String issue(String email) {
        Instant now = Instant.now();
        JWTClaimsSet claims = new JWTClaimsSet.Builder()
                .subject(email)
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plus(expiry)))
                .build();
        SignedJWT jwt = new SignedJWT(new JWSHeader(ALGORITHM), claims);
        try {
            jwt.sign(signer);
        } catch (JOSEException e) {
            throw new IllegalStateException("JWT 서명에 실패했다", e);
        }
        return jwt.serialize();
    }

    /**
     * 인증 필터의 첫 단계로, 토큰의 서명과 만료를 확인하고 회원 식별자를 꺼냅니다.
     *
     * @param token {@code Authorization: Bearer} 헤더에서 뽑은 토큰 문자열
     * @return 토큰이 가리키는 회원의 이메일
     * @throws InvalidTokenException 형식이 깨졌거나 서명이 맞지 않거나 만료됐을 때
     */
    public String subjectOf(String token) {
        try {
            SignedJWT jwt = SignedJWT.parse(token);
            if (!jwt.verify(verifier)) {
                throw new InvalidTokenException("서명이 일치하지 않는 토큰이다");
            }
            JWTClaimsSet claims = jwt.getJWTClaimsSet();
            Date expiresAt = claims.getExpirationTime();
            // 만료 클레임이 없는 토큰은 만료되지 않는 토큰이므로 거부한다.
            if (expiresAt == null || expiresAt.toInstant().isBefore(Instant.now())) {
                throw new InvalidTokenException("만료됐거나 만료 시각이 없는 토큰이다");
            }
            String subject = claims.getSubject();
            if (subject == null || subject.isBlank()) {
                throw new InvalidTokenException("식별자가 없는 토큰이다");
            }
            return subject;
        } catch (ParseException | JOSEException e) {
            throw new InvalidTokenException("토큰을 해석할 수 없다", e);
        }
    }

    /** 발급한 토큰이 얼마나 살아 있는지를 응답에 실을 수 있게 돌려줍니다. */
    public Duration expiry() {
        return expiry;
    }
}
