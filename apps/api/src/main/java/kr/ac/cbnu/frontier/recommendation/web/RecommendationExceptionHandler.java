/**
 * 이 파일은 전역 예외 처리기로, 실패를 계약이 정한 오류 본문 하나로 통일합니다.
 *
 * <p>상위(호출자): Spring MVC 예외 처리 (@RestControllerAdvice)
 * <p>하위(협력 모듈): ApiErrorResponse · ApiErrorCode
 * <p>워크플로우 단계: 요청 접수 -> 검증 실패 또는 예외 -> [오류 응답 변환] -> HTTP 응답
 *
 * <p>NOTE: 계약 위반을 한 곳에서 변환하는 이유는, 같은 위반이 두 코드로 나뉘면 리포트의
 * "계약 위반 수"가 한 줄로 나오지 않기 때문입니다 (contracts/recommend-public-api.md 9절).
 *
 * <p>NOTE: {@code ResponseEntityExceptionHandler}를 상속합니다. {@code Exception} 하나만
 * 잡으면 존재하지 않는 경로({@code 404})나 잘못된 메서드({@code 405})까지 {@code 500}이 되어,
 * <b>클라이언트 실수가 서버 실패로 집계</b>됩니다. 계약이 정한 세 상태({@code 200} ·
 * {@code 400} · {@code 500})만 여기서 만들고 나머지는 Spring 기본 처리에 맡깁니다.
 *
 * <p>NOTE: 저하 응답은 여기를 지나가지 않습니다. 저하는 예외가 아니라 {@code 200}이고
 * {@code assembly}가 만듭니다 (ADR-007).
 */
package kr.ac.cbnu.frontier.recommendation.web;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

@RestControllerAdvice
public class RecommendationExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(RecommendationExceptionHandler.class);

    private static final String DEFAULT_INVALID_MESSAGE = "request body is not valid";
    private static final String MALFORMED_BODY_MESSAGE = "request body is not readable json";
    private static final String INTERNAL_MESSAGE = "internal error";

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(
            MethodArgumentNotValidException ex, HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        FieldError first = ex.getBindingResult().getFieldError();
        String message = first != null && first.getDefaultMessage() != null
                ? first.getDefaultMessage()
                : DEFAULT_INVALID_MESSAGE;
        return respond(HttpStatus.BAD_REQUEST, errorCodeOf(ex), message);
    }

    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(
            HttpMessageNotReadableException ex, HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        return respond(HttpStatus.BAD_REQUEST, ApiErrorCode.INVALID_REQUEST, MALFORMED_BODY_MESSAGE);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Object> handleUnexpected(Exception ex) {
        log.error("unhandled exception on recommendation path", ex);
        return respond(HttpStatus.INTERNAL_SERVER_ERROR, ApiErrorCode.INTERNAL_ERROR, INTERNAL_MESSAGE);
    }

    /**
     * 검증 실패를 계약의 오류 코드로 나눕니다.
     *
     * <p>거부된 값의 길이로 판정합니다. 제약 애노테이션 이름이나 메시지 문자열로 나누면
     * 검증 문구를 바꾸는 것만으로 오류 코드가 조용히 바뀝니다.
     */
    private ApiErrorCode errorCodeOf(MethodArgumentNotValidException ex) {
        boolean tooLong = ex.getBindingResult().getFieldErrors().stream()
                .anyMatch(error -> error.getRejectedValue() instanceof String value
                        && value.length() > RecommendationRequest.MAX_QUERY_LENGTH);
        return tooLong ? ApiErrorCode.QUERY_TOO_LONG : ApiErrorCode.INVALID_REQUEST;
    }

    /**
     * 오류 본문을 만들고 상관 ID를 로그에 남깁니다.
     *
     * <p>상관 ID를 서버가 만드는 이유는 클라이언트가 준 값을 신뢰할 수 없어서이고
     * (contracts/recommend-public-api.md 3절), 로그에 같이 남기지 않으면 사용자가 신고한
     * 실패를 서버 로그에서 찾을 수 없습니다.
     */
    private ResponseEntity<Object> respond(HttpStatus status, ApiErrorCode code, String message) {
        String correlationId = UUID.randomUUID().toString();
        log.warn(
                "recommendation request failed: status={} code={} correlationId={}",
                status.value(),
                code,
                correlationId);
        return ResponseEntity.status(status).body(ApiErrorResponse.of(code, message, correlationId));
    }
}
