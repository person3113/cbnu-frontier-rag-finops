/**
 * 이 패키지는 최종 응답 조립과 저하 사유 표기를 담당합니다. #105가 조립 자리와 외부 응답
 * DTO를 만들었고, 저하를 실제로 만들어 넣는 것은 #27입니다.
 *
 * <p>상위(호출자): recommendation.web
 * <p>하위(협력 모듈): recommendation.dispatch의 결과 · 예외
 * <p>워크플로우 단계: 결과 수신 -> [응답 조립 · 저하 표기] -> HTTP 응답
 *
 * <p>NOTE: 저하 표기가 여기 한 곳인 이유는, 큐 구현체가 각자 사용자 응답을 만들기
 * 시작하면 두 구현의 응답이 갈려 K-7 비교가 기울기 때문입니다 (contracts/queue.md 4절).
 * 사유 값({@code QUEUE_SATURATED} · {@code WAIT_TIMEOUT} · {@code AI_PATH_FAILED})은
 * 메트릭 태그·HTTP 응답·리포트가 공유하는 어휘입니다 (ADR-007).
 */
package kr.ac.cbnu.frontier.recommendation.assembly;
