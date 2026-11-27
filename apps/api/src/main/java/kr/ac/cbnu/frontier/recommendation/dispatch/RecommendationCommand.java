/**
 * 이 파일은 큐에 실리는 <b>요청 메시지</b>입니다. 두 구현체(#27 · #29)가 같은 필드를 싣습니다.
 *
 * <p>상위(호출자): recommendation.web의 Controller (다음 Issue에서 연결)
 * <p>하위(협력 모듈): RecommendationDispatcher · 각 구현체의 컨슈머(워커)
 * <p>워크플로우 단계: 캐시 미스 -&gt; [작업 메시지 생성] -&gt; 큐 발행 -&gt; 워커 수신
 *
 * <p>BUSINESS: <b>사용자 식별자 · 대화 이력 · 프로필을 넣지 않습니다.</b> {@code S-06}(추천 응답은
 * 질문만의 함수다)이 캐시의 성립 조건이고, 넣는 순간 캐시 키가 사용자별로 갈라져
 * {@code K-5}(비용 절감)와 {@code K-7}(큐 비교)이 같이 깨집니다 (contracts/queue.md 2절, ADR-008).
 *
 * <p>NOTE: {@code query}는 <b>정규화 이전의 원문</b>입니다. 정규화는 AI 서버 책임이라
 * (contracts/embedding.md 3절) 여기서 다듬으면 캐시 키를 만드는 쪽과 문자열이 갈립니다.
 * 길이 상한(150자)은 이 타입이 아니라 HTTP 경계가 겁니다
 * (contracts/recommend-public-api.md 4절, #85).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record RecommendationCommand(String correlationId, String query, Instant enqueuedAt, Instant expiresAt) {

    public RecommendationCommand {
        // 여기서 던지는 것은 계약 위반이 아니라 프로그래밍 오류다. 예외 완료로 신호하는 대상은
        // 큐 포화 하나뿐이다 (contracts/queue.md 4절).
        Objects.requireNonNull(correlationId, "correlationId");
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(enqueuedAt, "enqueuedAt");
        Objects.requireNonNull(expiresAt, "expiresAt");
    }

    /**
     * 발행 직전 단계에서 작업 메시지 하나를 만듭니다.
     *
     * <p><b>만료 시각을 발행자가 계산해 메시지에 싣습니다.</b> 컨슈머가
     * {@code enqueuedAt + 제한 시간}을 스스로 계산하게 두면 설정이 어긋났을 때 두 구현의 만료
     * 판정이 갈립니다 — 값 하나를 메시지에 담아 두면 그 여지가 없습니다 (contracts/queue.md 2절).
     *
     * @param query 검증을 통과한 사용자 질문 원문
     * @param enqueuedAt 발행 시각. {@code recommendation.queue.wait}의 기준점입니다
     * @param waitTimeout 응답 대기 제한 시간({@code Q-8}). {@link DispatchProperties#waitTimeout()}
     * @return {@code correlationId}가 새로 부여된 작업. 재시도는 이 값을 바꾸지 않습니다
     */
    public static RecommendationCommand create(String query, Instant enqueuedAt, Duration waitTimeout) {
        return new RecommendationCommand(UUID.randomUUID().toString(), query, enqueuedAt, enqueuedAt.plus(waitTimeout));
    }

    /**
     * 수신 시점에 이미 만료됐는지 판정합니다. 컨슈머는 만료된 작업의 LLM을 호출하지 않습니다.
     *
     * <p>이 판정이 {@code S-04}와 {@code K-5}가 같은 방향을 가리키는 지점입니다 — 대기 시간을
     * 넘긴 요청은 이미 저하 응답이 나갔으므로, <b>아무도 받지 않을 응답에 유료 호출을 쓰지
     * 않습니다.</b>
     */
    public boolean hasExpired(Instant now) {
        return !now.isBefore(expiresAt);
    }
}
