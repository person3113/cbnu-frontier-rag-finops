/**
 * 이 파일은 {@code POST /internal/recommend}의 <b>요청 본문</b>입니다 (contracts/recommend-api.md 3절).
 *
 * <p>상위(호출자): AiRecommendationClient
 * <p>하위(협력 모듈): dispatch의 RecommendationCommand (값의 출처)
 * <p>워크플로우 단계: 큐 수신 -&gt; [요청 본문 구성] -&gt; AI 호출 -&gt; 결과 매핑
 *
 * <p>BUSINESS: <b>필드는 셋뿐입니다.</b> 사용자 식별자 · 대화 이력 · {@code topK} 같은 검색 노브 ·
 * {@code promptVersion}을 싣지 않습니다. {@code S-06}(추천 응답은 질문만의 함수다)이 캐시의 성립
 * 조건이고, 하나라도 실으면 캐시 키가 갈라져 {@code K-5}와 {@code K-7}이 같이 깨집니다
 * (contracts/recommend-api.md 3절, ADR-008).
 *
 * <p>BUSINESS: <b>{@code expiresAt}을 HTTP 요청에도 싣는 것이 만료 가드입니다.</b> 워커가 발행
 * 직전에 검사해도 HTTP 홉과 AI 서버 안의 대기가 그 뒤에 있어, 검사 시점과 LLM 호출 시점이 같지
 * 않습니다. 아무도 받지 않을 응답에 유료 호출을 쓰지 않는 조항({@code S-04} · {@code K-5})이
 * 실제로 집행되는 자리가 AI 서버의 수신 시점이고, 그 판정의 입력이 이 필드입니다.
 *
 * <p>NOTE: {@code expiresAt}이 {@code Instant}가 아니라 문자열인 이유는 계약이 표기 형식
 * (RFC 3339 · UTC)까지 고정하기 때문입니다 — 타입으로 두면 Jackson 설정 한 줄이 계약을 바꿉니다
 * (assembly의 EventPeriod가 날짜를 문자열로 둔 것과 같은 이유).
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import java.time.format.DateTimeFormatter;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;

public record AiRecommendationRequest(String correlationId, String query, String expiresAt) {

    /**
     * 큐에서 받은 작업 하나를 계약 3절의 요청 본문으로 옮기는 단계입니다.
     *
     * @param command 큐 메시지. {@code correlationId}와 {@code expiresAt}을 <b>그대로</b> 싣는다 —
     *     AI 서버가 새로 만들거나 다시 계산하지 않는다 (contracts/queue.md 2절)
     */
    public static AiRecommendationRequest of(RecommendationCommand command) {
        return new AiRecommendationRequest(
                command.correlationId(), command.query(), DateTimeFormatter.ISO_INSTANT.format(command.expiresAt()));
    }
}
