/**
 * 이 파일은 JWT 검증 실패를 나타내는 예외입니다.
 *
 * <p>상위(호출자): JwtAuthenticationFilter
 * <p>하위(협력 모듈): JwtTokenService가 던진다
 * <p>워크플로우 단계: 토큰 검증 -&gt; [실패 표현] -&gt; 익명 상태로 진행 -&gt; 401
 *
 * <p>NOTE: 서명 위조 · 만료 · 형식 오류를 한 타입으로 묶습니다. 호출자가 셋을 구분해서
 * 다르게 응답하면 <b>공격자에게 어느 단계에서 걸렸는지를 알려주는</b> 셈이 됩니다.
 */
package kr.ac.cbnu.frontier.auth;

public class InvalidTokenException extends RuntimeException {

    public InvalidTokenException(String message, Throwable cause) {
        super(message, cause);
    }

    public InvalidTokenException(String message) {
        super(message);
    }
}
