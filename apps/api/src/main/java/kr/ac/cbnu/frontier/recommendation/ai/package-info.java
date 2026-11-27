/**
 * 이 패키지는 워커가 AI 서버를 호출하는 자리({@code POST /internal/recommend})를 담당합니다.
 * 계약은 contracts/recommend-api.md이고, 흐름상 ARCHITECTURE.md 3.2절의 ⑦입니다.
 *
 * <p>상위(호출자): 각 구현체의 워커 — inmemory(#27) · kafka(#29) · blocking(#35)
 * <p>하위(협력 모듈): FastAPI {@code /internal/recommend} · dispatch의 Command · Result
 * <p>워크플로우 단계: 큐 수신 -> [AI 호출 · 결과 매핑] -> 대기 객체 완료 -> 응답 조립
 *
 * <p>BUSINESS: <b>{@code dispatch} 하위가 아니라 형제입니다.</b> 호출자가 세 구현체 전부라,
 * 셋 중 하나에 두면 나머지가 그것을 참조하게 되고 그 순간 "형제는 서로를 참조하지 않는다"
 * (contracts/queue.md 8절)가 깨져 {@code K-7} 비교가 기웁니다.
 *
 * <p>BUSINESS: <b>서킷 브레이커가 여기 있습니다</b>(#203, contracts/queue.md 11.5). 자리가
 * 구현체 쪽이 아니라 이 패키지인 이유는 위와 같습니다 — 세 구현체가 <b>같은 서킷</b>을 지나가야
 * {@code K-7} 비교와 #35 arm A·B·C의 입력이 큐 구현 하나만 다른 상태로 유지됩니다. 감싸는 것은
 * {@code CircuitBreakingAiGateway}이고, 호출자가 보는 타입은 {@code AiRecommendationGateway}입니다.
 *
 * <p>NOTE: <b>재시도는 여전히 여기 없습니다.</b> 재시도 판정은 ack/nack이 있는 큐의 몫이고
 * (contracts/queue.md 5절), 서킷이 열렸을 때는 재시도 자체를 하지 않습니다(11.2). 프로바이더
 * 폴백과 <b>AI 서버 안쪽 서킷</b>(#87)은 이 계층이 아니라 AI 서버입니다 — 두 서킷이 한 요청
 * 경로 위에 직렬로 있다는 사실은 contracts/queue.md 11.8에 적혀 있습니다 (ADR-004).
 */
package kr.ac.cbnu.frontier.recommendation.ai;
