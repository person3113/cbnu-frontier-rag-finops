/**
 * 이 패키지는 <b>1차 자체 큐</b> 구현체입니다 — 애플리케이션 레벨에서 직접 만든 작업 큐이고,
 * {@code K-7}(자체 큐 vs Kafka)의 1차이자 #35 arm C가 이 경로로 돕니다.
 *
 * <p>상위(호출자): config/DispatchConfig({@code recommendation.dispatch.impl=inmemory})
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · recommendation.ai의 AiRecommendationGateway
 * <p>워크플로우 단계: 요청 접수 -&gt; [대기 등록 · 큐 발행 · 워커 수신 · AI 호출 · 결과 완료] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>"최소한으로 동작하는 큐"가 아니라 Kafka와 대응되는 공정한 기준선입니다.</b>
 * 자체 큐에 없는 기능을 Kafka가 가지면 2차가 좋아 보이는 이유가 파티션이 아닐 수 있습니다.
 * 그래서 RabbitMQ 작업 큐에서 <b>bounded queue + 백프레셔 · prefetch · ack</b> 셋을 차용했습니다 —
 * <b>차용한 것은 메커니즘이지 코드가 아니라</b> 의존성에 RabbitMQ가 없습니다
 * (ARCHITECTURE.md "1차 자체 큐", ADR-010).
 *
 * <p>BUSINESS: 세 메커니즘이 코드에서 각각 어디인지 —
 * <ul>
 *   <li><b>bounded queue + 백프레셔</b>: {@code capacity}인 {@code ArrayBlockingQueue}와, 넘치면
 *       즉시 예외 완료하는 {@link
 *       kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.InMemoryRecommendationDispatcher}
 *   <li><b>prefetch</b>: {@code parallelism}개의 워커 스레드. Kafka 파티션 수에 대응하는
 *       병렬성 노브이고 {@code K-7}의 대응축입니다
 *   <li><b>ack</b>: 결과를 레지스트리에 넘긴 <b>뒤</b> 슬롯을 반납하는
 *       {@link kr.ac.cbnu.frontier.recommendation.dispatch.inmemory.RecommendationWorkerPool}의
 *       처리 루프
 * </ul>
 *
 * <p>NOTE: nack · 재시도 · DLQ는 여기 없습니다(다음 Issue). 지금 있는 것은 성공 경로와
 * 백프레셔 · 만료 폐기까지입니다 (contracts/queue.md 5절).
 *
 * <p>NOTE: 형제 구현체(blocking · kafka)를 참조하지 않습니다. 하나가 다른 하나를 참조하는
 * 순간 {@code K-7} 비교가 기울어 있습니다 (contracts/queue.md 8절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.inmemory;
