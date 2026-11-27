/**
 * 이 파일은 인증 API의 예외 처리기로, 실패를 계약이 정한 오류 본문 하나로 통일합니다.
 *
 * <p>상위(호출자): Spring MVC 예외 처리 (@RestControllerAdvice)
 * <p>하위(협력 모듈): AuthErrorResponse
 * <p>워크플로우 단계: 가입·로그인 요청 -&gt; 검증 실패 또는 자격 불일치 -&gt; [오류 응답 변환] -&gt; HTTP 응답
 *
 * <p>NOTE: {@code assignableTypes}로 AuthController에만 겁니다. 범위를 안 좁히면 이 처리기가
 * 추천 경로의 예외까지 잡아 <b>추천 API의 오류 본문이 두 곳에서 정해집니다</b>
 * (contracts/recommend-public-api.md 9절).
 *
 * <p>NOTE: 우선순위를 최상위로 둔 이유는 recommendation의 전역 처리기가 {@code Exception}
 * 하나를 잡고 있어서입니다. 순서를 명시하지 않으면 인증 실패가 그쪽의 {@code 500}으로 나갈 수
 * 있고, 그러면 클라이언트의 잘못된 비밀번호가 서버 실패로 집계됩니다.
 *
 * <p>NOTE: 추천 쪽 {@code ApiErrorResponse}를 재사용하지 않습니다. {@code auth}가
 * {@code recommendation}을 참조하면 ADR-008이 그은 경계가 코드에서 깨집니다 —
 * 본문 모양이 닮은 것은 우연이고, 두 계약은 따로 바뀝니다.
 */
package kr.ac.cbnu.frontier.auth;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@Order(Ordered.HIGHEST_PRECEDENCE)
@RestControllerAdvice(assignableTypes = AuthController.class)
public class AuthExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<AuthErrorResponse> handleInvalidRequest(MethodArgumentNotValidException ex) {
        return respond(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "request body is not valid");
    }

    @ExceptionHandler(EmailAlreadyUsedException.class)
    public ResponseEntity<AuthErrorResponse> handleDuplicateEmail(EmailAlreadyUsedException ex) {
        return respond(HttpStatus.CONFLICT, "EMAIL_ALREADY_USED", "email is already registered");
    }

    @ExceptionHandler(InvalidCredentialsException.class)
    public ResponseEntity<AuthErrorResponse> handleInvalidCredentials(InvalidCredentialsException ex) {
        // 어느 쪽이 틀렸는지 적지 않는다. 적으면 이 응답이 가입 여부 조회 도구가 된다.
        return respond(HttpStatus.UNAUTHORIZED, "INVALID_CREDENTIALS", "email or password is not correct");
    }

    private ResponseEntity<AuthErrorResponse> respond(HttpStatus status, String code, String message) {
        return ResponseEntity.status(status).body(new AuthErrorResponse(new AuthErrorResponse.Error(code, message)));
    }
}
