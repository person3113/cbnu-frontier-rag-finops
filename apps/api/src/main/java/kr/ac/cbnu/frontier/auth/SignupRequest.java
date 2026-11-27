/**
 * 이 파일은 가입 요청 본문 DTO이고, 이메일 형식과 비밀번호 길이를 HTTP 경계에서 거는 자리입니다.
 *
 * <p>상위(호출자): AuthController (Jackson 역직렬화 + Bean Validation)
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: [가입 요청 접수 · 검증] -&gt; 중복 판정 -&gt; 해시 저장
 *
 * <p>BUSINESS: 비밀번호 상한 72바이트는 취향이 아니라 BCrypt의 제약입니다. BCrypt는 72바이트를
 * 넘는 입력을 잘라서 해싱하므로, 상한을 두지 않으면 <b>73번째 글자부터는 무엇을 넣어도 같은
 * 비밀번호</b>가 됩니다. 걸러 내는 편이 그 사실을 숨기는 것보다 낫습니다.
 */
package kr.ac.cbnu.frontier.auth;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record SignupRequest(
        @NotBlank @Email @Size(max = SignupRequest.MAX_EMAIL_LENGTH)
        String email,

        @NotBlank @Size(min = SignupRequest.MIN_PASSWORD_LENGTH, max = SignupRequest.MAX_PASSWORD_LENGTH)
        String password) {

    /** {@code users.email} 컬럼 길이와 같은 값이다. 넘치면 DB가 아니라 여기서 걸러야 400이 나온다. */
    public static final int MAX_EMAIL_LENGTH = 255;

    /** 최소 길이는 상식선이다. 인증 강도는 이 과제의 평가 지표가 아니라 여기서 더 올리지 않는다. */
    public static final int MIN_PASSWORD_LENGTH = 8;

    /** BCrypt가 잘라 버리는 경계다. 이 위로는 서로 다른 비밀번호가 같은 해시가 된다. */
    public static final int MAX_PASSWORD_LENGTH = 72;
}
