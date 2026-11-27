/**
 * 이 파일은 {@code 4xx} · {@code 5xx} 오류 응답 본문 DTO입니다.
 *
 * <p>상위(호출자): RecommendationExceptionHandler
 * <p>하위(협력 모듈): ApiErrorCode
 * <p>워크플로우 단계: 예외 발생 -> [오류 본문 조립] -> HTTP 오류 응답
 *
 * <p>NOTE: {@code correlationId}는 <b>오류 본문에만</b> 있습니다. 정상 응답에 넣으면 같은
 * 질문이 매번 다른 본문을 내게 되어 {@code S-06}과 캐시 저장 단위가 어긋납니다. 반대로
 * 오류는 캐시를 지나가지 않고, 이 값이 없으면 실패한 요청만 로그 상관에서 빠집니다
 * (contracts/recommend-public-api.md 9절).
 *
 * <p>NOTE: 저하 응답은 이 타입을 쓰지 않습니다. 저하는 {@code error}를 갖지 않는
 * {@code 200}입니다 (ADR-007).
 */
package kr.ac.cbnu.frontier.recommendation.web;

import io.swagger.v3.oas.annotations.media.Schema;

public record ApiErrorResponse(Body error) {

    // NOTE: 대외 문서(#108)에서 이 중첩 레코드의 스키마 이름이 그냥 `Body`가 된다. 문서 하나에
    //       인증 쪽 오류 본문과 나란히 놓이므로 어느 쪽 것인지 이름만 보고 알 수 없다.
    @Schema(name = "ApiErrorBody")
    public record Body(ApiErrorCode code, String message, String correlationId) {}

    public static ApiErrorResponse of(ApiErrorCode code, String message, String correlationId) {
        return new ApiErrorResponse(new Body(code, message, correlationId));
    }
}
