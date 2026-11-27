/**
 * 이 파일은 근거 항목의 원본 소스 구분을 나타내는 외부 응답 enum입니다.
 *
 * <p>상위(호출자): recommendation.assembly의 RecommendationItem
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 결과 수신 -> [항목 소스 구분] -> HTTP 응답
 *
 * <p>NOTE: 두 소스를 하나로 합치지 않는 이유는 ADR-005 · ADR-017에 있습니다. 관광지는
 * 누적 수집이고 문화행사는 시점 스냅샷이라, 같은 타입으로 묶으면 갱신 주기가 섞입니다.
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

public enum ContentType {
    TOURIST_SPOT,
    CULTURAL_EVENT
}
