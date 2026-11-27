/**
 * 이 파일은 추천 API가 사용자에게 내보내는 최종 응답 본문 DTO입니다.
 *
 * <p>상위(호출자): recommendation.assembly의 RecommendationResponseAssembler
 * <p>하위(협력 모듈): RecommendationOutcome · DegradedReason · RecommendationItem
 * <p>워크플로우 단계: 결과 수신 -> [응답 조립] -> HTTP 응답
 *
 * <p>NOTE: 필드는 이 넷뿐입니다. 내부 계약(contracts/recommend-api.md 5절)의 {@code meta}와
 * {@code correlationId}는 여기 없습니다 — 응답에 실으면 같은 질문의 캐시 히트와 미스가 다른
 * 본문을 내게 되어 {@code S-06}이 깨집니다 (contracts/recommend-public-api.md 8절).
 *
 * <p>NOTE: 없는 값은 필드를 빼지 않고 {@code null}을 싣습니다. 존재 여부로 분기하면 Java와
 * Python의 역직렬화 기본값이 갈려 같은 응답이 두 언어에서 다르게 읽힙니다.
 * 직렬화에서 {@code null}을 생략하는 설정을 이 타입에 걸지 않습니다.
 *
 * <p>NOTE: {@code answer}와 {@code items}는 한 단위로 나갑니다. 나눠 보내면 임계값 근처에서
 * 다른 질문의 답변과 이 질문의 근거가 조합됩니다 (ADR-006).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;

import java.util.List;

public record RecommendationResponse(
        RecommendationOutcome outcome, String answer, List<RecommendationItem> items, DegradedReason degradedReason) {}
