/**
 * 이 파일은 로그인 자격 대조가 실패했을 때의 예외입니다.
 *
 * <p>상위(호출자): AuthExceptionHandler가 401로 바꾼다
 * <p>하위(협력 모듈): AuthService가 던진다
 * <p>워크플로우 단계: 로그인 요청 -&gt; [자격 대조 실패] -&gt; 401 응답
 *
 * <p>NOTE: 없는 이메일과 틀린 비밀번호를 <b>구분하지 않습니다.</b> 구분해서 응답하면
 * 이 API가 "이 이메일이 가입돼 있는지" 확인해 주는 도구가 됩니다.
 */
package kr.ac.cbnu.frontier.auth;

public class InvalidCredentialsException extends RuntimeException {

    public InvalidCredentialsException(String message) {
        super(message);
    }
}
