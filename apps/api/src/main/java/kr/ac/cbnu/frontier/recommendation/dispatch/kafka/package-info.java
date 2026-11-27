/**
 * 이 패키지는 <b>2차 Kafka</b> 구현체입니다 — {@code K-7}(자체 큐 vs Kafka)의 2차이고,
 * 자체 큐(#131)와 <b>같은 인터페이스 · 같은 설정 키 · 같은 메트릭 이름</b>을 씁니다.
 *
 * <p>상위(호출자): config/DispatchConfig({@code recommendation.dispatch.impl=kafka})
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · Spring for Apache Kafka의 KafkaTemplate ·
 *     ConcurrentMessageListenerContainer
 * <p>워크플로우 단계: 요청 접수 -&gt; [대기 등록 · 토픽 발행 · 거부 판정 · 컨슈머 처리 · 재시도/DLQ ·
 *     reply 수신] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>이 Issue(#192)의 산출물은 발행 지점이 아니라 "설정 한 줄로 바뀐다"는 사실
 * 자체입니다.</b> 12월에 비교 실험을 회차마다 반복해야 하는데, 코드를 고쳐야 arm이 바뀌는
 * 구조면 그 시점에 측정을 못 합니다 (contracts/queue.md 9절, {@code DispatcherSwitchTest}).
 *
 * <p>BUSINESS: <b>백프레셔가 걸리는 자리가 자체 큐와 다릅니다.</b> 자체 큐는 bounded queue이고
 * 여기는 <b>프로듀서 버퍼</b>({@code buffer.memory} · {@code max.block.ms})입니다 — Kafka는 로그가
 * 디스크라 {@code capacity}에 대응하는 자리에서 막히지 않습니다. 이 비대칭은 숨기지 않고 #38
 * 리포트의 해석 조건으로 적습니다 (contracts/queue.md 6절, {@code ARCHITECTURE.md} 7절의 네트워크
 * 홉 비대칭과 같은 성격입니다).
 *
 * <p>NOTE: <b>파일 넷이 요청-응답 한 바퀴를 나눠 갖습니다</b> — {@code KafkaRecommendationDispatcher}
 * (발행 · 거부, #192) · {@code RecommendationKafkaConsumer}(소비 · AI 호출 · 재시도 · DLQ, #193 ·
 * #194) · {@code RecommendationReplyConsumer}(reply 수신 · 대기 객체 완료, #194) ·
 * {@code KafkaDispatchProperties}(이 구현에만 있는 설정). 자체 큐가 두 파일(발행 · 워커 풀)인 것과
 * 달리 넷인 이유는 <b>브로커를 한 번 지나기 때문</b>이고, 그 차이 자체가 {@code K-7}이 재는 것입니다.
 *
 * <p>NOTE: <b>메트릭({@code recommendation.queue.*} · {@code retry} · {@code dlq})은 아직
 * 자체 큐 쪽에만 있습니다</b> — Kafka 쪽 재노출은 별도 Issue입니다. 이름은 이미 고정돼 있습니다
 * (observability/RecommendationMetricNames, contracts/queue.md 7절).
 *
 * <p>NOTE: 형제 구현체(inmemory · blocking)를 참조하지 않습니다. 하나가 다른 하나를 참조하는
 * 순간 {@code K-7} 비교가 기울어 있습니다 (contracts/queue.md 8절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;
