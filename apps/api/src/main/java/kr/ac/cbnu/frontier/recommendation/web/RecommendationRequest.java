/**
 * 이 파일은 추천 요청 본문 DTO이고, 질문 길이 상한을 Spring 경계에서 거는 자리입니다.
 *
 * <p>상위(호출자): RecommendationController (Jackson 역직렬화 + Bean Validation)
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: [요청 접수 · 검증] -> 캐시 조회 -> 큐 발행 -> 응답 조립
 *
 * <p>NOTE: 필드가 하나뿐인 것이 이 계약의 본체입니다. 사용자 식별자 · 필터 · {@code topK} ·
 * {@code correlationId}는 "아직 안 만든 것"이 아니라 <b>받지 않기로 정한 것</b>입니다 —
 * 하나라도 들어오면 캐시 키가 갈라져 K-5와 K-7이 같이 깨집니다
 * (contracts/recommend-public-api.md 3절, SPEC.md {@code S-06}).
 *
 * <p>NOTE: 모르는 필드는 무시하고 거부하지 않습니다. 여기서 {@code 400}을 내면 클라이언트가
 * 필드 하나를 잘못 붙였을 때 그 요청이 K-1(에러율 &lt;1%)에 섞입니다. Spring Boot의 Jackson
 * 기본값이 그대로 이 동작이라 별도 설정을 두지 않습니다.
 *
 * <p>BUSINESS: 상한 150자는 문자 수로 잽니다. 토큰으로 재려면 HTTP 경계에 프로바이더의
 * 토크나이저가 붙어야 하고, 그러면 폴백으로 넘어갈 때 같은 질문이 통과했다 막혔다 합니다.
 * 값의 유도는 contracts/recommend-api.md 4절이 소유하며 여기서 다시 계산하지 않습니다.
 */
package kr.ac.cbnu.frontier.recommendation.web;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record RecommendationRequest(
        @NotBlank(message = RecommendationRequest.LENGTH_MESSAGE)
        @Size(max = RecommendationRequest.MAX_QUERY_LENGTH, message = RecommendationRequest.LENGTH_MESSAGE)
        String query) {

    /** 질문 길이 상한. 이 값의 유도는 contracts/recommend-api.md 4절이 소유합니다. */
    public static final int MAX_QUERY_LENGTH = 150;

    static final String LENGTH_MESSAGE = "query must be 1..150 characters";
}
