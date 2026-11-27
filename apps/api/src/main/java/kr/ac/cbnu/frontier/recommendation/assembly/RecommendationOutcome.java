/**
 * 이 파일은 추천 결과의 종류를 나타내는 외부 응답 enum입니다.
 *
 * <p>상위(호출자): recommendation.assembly · recommendation.web
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 결과 수신 -> [결과 종류 표기] -> HTTP 응답
 *
 * <p>NOTE: 이 어휘는 메트릭 태그 · 내부 HTTP 응답 · 외부 HTTP 응답 · #37 리포트 표가
 * 공유합니다. 한 곳이라도 다른 문자열을 쓰면 ARCHITECTURE.md 8절의 "사유별 저하 응답 수"가
 * 한 표에 들어가지 않습니다 (contracts/recommend-public-api.md 7절).
 *
 * <p>NOTE: {@code NO_EVIDENCE}는 저하가 아닙니다. 검색은 했는데 근거가 없었던 경우라
 * {@code degradedReason}이 없고 LLM 호출도 없었습니다 (SPEC.md {@code S-03}).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

public enum RecommendationOutcome {
    ANSWERED,
    NO_EVIDENCE,
    DEGRADED
}
