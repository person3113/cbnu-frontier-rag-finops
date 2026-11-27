/**
 * 이 패키지는 <b>동기 블로킹 기준선</b> 구현체입니다. 계획서 산출물인 "Thread Pool 최적화 전후
 * 비교"의 <b>"전"</b>이 여기이고, #35의 arm A · B가 이 경로로 돕니다.
 *
 * <p>상위(호출자): config/DispatchConfig({@code recommendation.dispatch.impl=blocking})
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · recommendation.ai의 AiRecommendationGateway
 * <p>워크플로우 단계: 요청 접수 -&gt; [대기 등록 · AI 동기 호출 · 결과 완료] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>임시 구현이 아니라 측정 대상입니다.</b> 비동기로 갈아엎고 나면 비교할 "전"이
 * 사라지므로, 설정 한 줄로 켤 수 있게 남깁니다 (ADR-011 결정 ③, contracts/queue.md 9절).
 *
 * <p>NOTE: 형제 구현체(inmemory · kafka)를 참조하지 않습니다. 하나가 다른 하나를 참조하는
 * 순간 {@code K-7} 비교가 기울어 있습니다 (contracts/queue.md 8절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.blocking;
