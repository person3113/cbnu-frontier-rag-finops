/**
 * 이 패키지는 큐 추상화({@code RecommendationDispatcher})와 대기 레지스트리를 담당합니다.
 * 구현은 #27(자체 큐) · #29(Kafka) · #35(동기 블로킹 기준선)입니다.
 *
 * <p>상위(호출자): recommendation.web
 * <p>하위(협력 모듈): inmemory · kafka · blocking (형제 구현체) · AI 워커
 * <p>워크플로우 단계: 요청 접수 -> [대기 등록 · 큐 발행 · 결과 수신] -> 응답 조립
 *
 * <p>NOTE: 세 구현체는 형제이고 서로를 참조하지 않습니다. "전환은 설정 한 줄"
 * ({@code recommendation.dispatch.impl})이라는 말은 구조상 셋 중 어느 것을 빈으로
 * 올리느냐는 뜻입니다 (contracts/queue.md 9절).
 *
 * <p>NOTE: 대기 레지스트리가 여기 있는 이유는 등록이 발행보다 먼저여야 하고,
 * 완료·타임아웃·이탈 정리를 한 곳에서 봐야 누수를 찾을 수 있기 때문입니다
 * (ARCHITECTURE.md 8절의 {@code recommendation.pending}).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;
