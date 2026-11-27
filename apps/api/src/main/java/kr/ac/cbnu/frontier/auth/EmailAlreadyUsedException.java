/**
 * 이 파일은 이미 가입된 이메일로 다시 가입을 시도했을 때의 예외입니다.
 *
 * <p>상위(호출자): AuthExceptionHandler가 409로 바꾼다
 * <p>하위(협력 모듈): AuthService가 던진다
 * <p>워크플로우 단계: 가입 요청 -&gt; [중복 판정] -&gt; 409 응답
 */
package kr.ac.cbnu.frontier.auth;

public class EmailAlreadyUsedException extends RuntimeException {

    public EmailAlreadyUsedException(String message) {
        super(message);
    }
}
