/**
 * 이 패키지는 추천 HTTP 경계(Controller)를 담당합니다.
 *
 * <p>상위(호출자): Nginx (외부 HTTP)
 * <p>하위(협력 모듈): recommendation.dispatch · recommendation.assembly
 * <p>워크플로우 단계: [요청 접수 · DeferredResult 반환] -> 캐시 조회 -> 큐 발행 -> 응답 조립
 *
 * <p>NOTE: {@code DeferredResult}로의 변환은 이 패키지 밖으로 나가지 않습니다.
 * {@code dispatch}가 서블릿 타입을 알면 큐 구현체가 웹 프레임워크에 묶여
 * "큐만 갈아 끼우는" K-7 비교가 성립하지 않습니다 (ADR-011, contracts/queue.md 8절).
 *
 * <p>NOTE: 캐시 조회는 아직 이 경로에 없습니다(#31 · #71). 지금 이 패키지가 하는 일은
 * 요청 접수 · 검증 · 큐 발행 · 대기 · 저하 매핑까지입니다.
 */
package kr.ac.cbnu.frontier.recommendation.web;
