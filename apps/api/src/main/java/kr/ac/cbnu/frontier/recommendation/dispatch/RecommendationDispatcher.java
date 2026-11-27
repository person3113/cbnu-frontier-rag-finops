/**
 * 이 파일은 추천 작업을 큐로 넘기는 <b>단 하나의 경계</b>입니다. 구현은 셋이고
 * (#27 자체 큐 · #29 Kafka · #35 동기 블로킹 기준선) 셋 다 이 인터페이스만 구현합니다.
 *
 * <p>상위(호출자): recommendation.web의 Controller (다음 Issue에서 연결)
 * <p>하위(협력 모듈): PendingRequestRegistry · 각 구현체의 큐 · AI 워커
 * <p>워크플로우 단계: 캐시 미스 -&gt; [대기 등록 · 큐 발행] -&gt; 결과 수신 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>이 타입이 구현체보다 먼저 있는 이유가 {@code K-7}이다.</b> 두 구현이 같은
 * 인터페이스·같은 설정 키·같은 메트릭 이름을 써야 비교가 공정한데, 첫 구현체가 먼저 나가면
 * 나머지가 그 코드에 맞춰지고 그 시점엔 이미 기울어 있다 (contracts/queue.md 머리말).
 *
 * <p>NOTE: 서블릿 타입을 모릅니다. {@code DeferredResult}로의 변환은 Controller 한 곳에서만
 * 합니다 — 이 조건은 리뷰 기준이 아니라 테스트입니다({@code ArchitectureBoundaryTest}의
 * {@code dispatchDoesNotKnowTheServlet}, contracts/queue.md 8절, ADR-011).
 *
 * <p>NOTE: 캐시 히트는 여기를 지나가지 않습니다. 시맨틱 캐시 조회가 큐 앞이라 히트한 요청은
 * 큐를 통과하지 않습니다 (ARCHITECTURE.md 5절, ADR-012, #31).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import java.util.concurrent.CompletableFuture;

public interface RecommendationDispatcher {

    /**
     * 추천 작업을 큐에 발행하고, 결과가 채워질 대기 객체를 돌려줍니다.
     *
     * <p><b>구현체는 발행보다 먼저 {@link PendingRequestRegistry}에 등록하고 그 대기 객체를
     * 돌려준다.</b> 발행이 먼저면 아주 빨리 처리된 결과가 도착했을 때 받을 대기 객체가 없어
     * 결과를 잃는다 — 자체 큐는 같은 JVM이라 이 창이 특히 좁다 (contracts/queue.md 1절).
     *
     * <p><b>큐 포화는 던지지 않고 예외 완료로 신호한다.</b> 동기적으로 던지면 호출자가
     * {@code try-catch}와 future 콜백 <b>두 경로</b>를 유지해야 하고, 그러면
     * {@code DeferredResult} 변환 지점이 둘로 갈린다. 예외 완료로 돌려주면 성공 · 거부 · 실패가
     * 전부 한 경로다 (contracts/queue.md 4절).
     *
     * <p>거부는 즉시다. 큐에 자리가 날 때까지 호출자를 붙잡지 않는다 — 붙잡으면 백프레셔가
     * 스레드 점유로 되돌아와 ADR-011이 푼 상한이 다시 걸린다.
     *
     * @param command 발행할 작업. {@code null}이면 프로그래밍 오류라 즉시 던진다
     * @return 결과가 채워질 대기 객체. 큐가 포화면 {@link QueueSaturatedException}으로 <b>예외
     *     완료된 채</b> 돌아온다. 저하 응답 조립은 이 예외를 받은 쪽(assembly)의 책임이다
     */
    CompletableFuture<RecommendationResult> dispatch(RecommendationCommand command);
}
