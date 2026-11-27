/**
 * 이 파일은 로그인 성공 응답 DTO입니다.
 *
 * <p>상위(호출자): AuthController
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 자격 검증 -&gt; 토큰 발급 -&gt; [응답 변환] -&gt; 클라이언트
 *
 * <p>NOTE: 리프레시 토큰을 같이 주지 않습니다. 회전·폐기 저장소가 딸려 오는데, 인증은
 * 측정 대상이 아니라 그 복잡도를 감당할 이유가 없습니다 (ADR-008).
 */
package kr.ac.cbnu.frontier.auth;

public record TokenResponse(String accessToken, String tokenType, long expiresInSeconds) {

    /** RFC 6750이 정한 Bearer 스킴이다. 클라이언트가 헤더를 조립할 때 쓴다. */
    public static final String BEARER = "Bearer";

    public static TokenResponse bearer(String accessToken, long expiresInSeconds) {
        return new TokenResponse(accessToken, BEARER, expiresInSeconds);
    }
}
