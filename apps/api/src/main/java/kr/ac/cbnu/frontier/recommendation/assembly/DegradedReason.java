/**
 * 이 파일은 저하 응답의 사유를 나타내는 외부 응답 enum입니다.
 *
 * <p>상위(호출자): recommendation.assembly
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 결과 수신 -> [저하 사유 표기] -> HTTP 응답
 *
 * <p>NOTE: 세 값이 한 타입인 이유는 사용자에게 보이는 본문이 셋 다 같기 때문입니다 —
 * 구분은 이 값 하나가 합니다 (contracts/recommend-public-api.md 7절).
 *
 * <p>NOTE: 저하는 {@code 200}으로 나갑니다. {@code 5xx}로 내보내면 장애 격리가 동작한
 * 요청이 K-1(에러율 &lt;1%)에 섞여 지표상 실패로 집계됩니다 (ADR-007).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

public enum DegradedReason {
    /** 백프레셔로 큐 발행이 거부됐습니다. Spring이 만듭니다 (#27). */
    QUEUE_SATURATED,
    /** {@code Q-8} 안에 결과가 오지 않았습니다. Spring이 만듭니다 (#27). */
    WAIT_TIMEOUT,
    /** 답변 생성이 실패했습니다. AI 서버 또는 Spring이 만듭니다. */
    AI_PATH_FAILED
}
