/**
 * 이 파일은 인증 API의 오류 응답 DTO입니다.
 *
 * <p>상위(호출자): AuthExceptionHandler
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 검증 실패 또는 자격 불일치 -&gt; [오류 본문 조립] -&gt; HTTP 응답
 *
 * <p>NOTE: 상관 ID를 싣지 않습니다. 추천 경로는 사용자가 신고한 실패를 서버 로그에서 찾아야
 * 하지만, 인증 실패는 원인이 요청 자체에 있고 측정·리포트 대상도 아닙니다.
 */
package kr.ac.cbnu.frontier.auth;

import io.swagger.v3.oas.annotations.media.Schema;

public record AuthErrorResponse(Error error) {

    // NOTE: 대외 문서(#108)에서 이 중첩 레코드의 스키마 이름이 그냥 `Error`가 된다. 이유는
    //       recommendation의 ApiErrorResponse.Body와 같다.
    @Schema(name = "AuthErrorBody")
    public record Error(String code, String message) {}
}
