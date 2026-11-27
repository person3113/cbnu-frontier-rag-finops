/**
 * 이 파일은 오류 응답 본문의 {@code code} 어휘입니다.
 *
 * <p>상위(호출자): RecommendationExceptionHandler
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 예외 발생 -> [오류 코드 결정] -> HTTP 오류 응답
 *
 * <p>NOTE: 어휘를 내부 계약(contracts/recommend-api.md 10절)과 같게 둡니다. 같은 사건(길이
 * 초과)이 두 경계에서 다른 이름을 가지면 리포트의 "계약 위반 수"가 한 줄로 나오지 않습니다.
 * 다만 목록은 여기가 더 좁습니다 — {@code correlationId} · {@code expiresAt} 관련 위반은
 * Spring이 그 값을 만들므로 외부에 존재할 수 없습니다.
 */
package kr.ac.cbnu.frontier.recommendation.web;

public enum ApiErrorCode {
    /** {@code 400} — 필수 필드 누락 · 타입 오류 · 앞뒤 공백 제거 후 빈 문자열 · JSON 파싱 실패. */
    INVALID_REQUEST,
    /** {@code 400} — 질문이 150자를 넘었습니다 (contracts/recommend-public-api.md 4절). */
    QUERY_TOO_LONG,
    /** {@code 500} — 위 어디에도 없는 실패. */
    INTERNAL_ERROR
}
