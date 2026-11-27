/**
 * 이 파일은 {@code POST /internal/cache/lookup}의 <b>요청 본문</b>입니다
 * (contracts/cache-lookup.md 3절).
 *
 * <p>상위(호출자): CacheLookupClient
 * <p>하위(협력 모듈): dispatch의 RecommendationCommand (값의 출처)
 * <p>워크플로우 단계: 요청 접수 -&gt; [조회 본문 구성] -&gt; cache/lookup 호출 -&gt; 히트면 본문 조회
 *
 * <p>BUSINESS: <b>필드는 둘뿐입니다.</b> 사용자 식별자 · 인증 토큰 · 대화 이력 · {@code topK} ·
 * 임계값 {@code T} · {@code promptVersion}을 싣지 않습니다. 앞의 셋은 {@code S-06}(추천 응답은
 * 질문만의 함수다)을 깨뜨려 캐시 키를 갈라놓고, 뒤의 셋은 <b>같은 질문의 히트 여부를 호출자
 * 설정의 함수</b>로 만들어 히트율을 회차 간에 비교할 수 없게 합니다 (ADR-008, 계약 3절).
 *
 * <p>BUSINESS: <b>{@code correlationId}는 큐와 같은 값입니다.</b> 미스로 떨어져 큐로 갈 때
 * 그대로 쓰므로, 여기서 새로 만들면 같은 요청의 조회 로그와 큐 로그가 상관되지 않습니다
 * (contracts/queue.md 2절).
 *
 * <p>NOTE: {@code query}는 <b>정규화 이전의 원문</b>입니다. 정규화는 AI 서버 책임이라
 * (contracts/embedding.md 3절) 여기서 다듬으면 캐시 키를 만드는 쪽과 문자열이 갈립니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;

public record CacheLookupRequest(String correlationId, String query) {

    /** 큐에 실릴 작업 하나를 계약 3절의 조회 본문으로 옮기는 단계입니다. */
    public static CacheLookupRequest of(RecommendationCommand command) {
        return new CacheLookupRequest(command.correlationId(), command.query());
    }
}
