/**
 * 이 패키지는 메트릭 이름 상수를 담당합니다. 이름은 두 갈래입니다 — 런타임이 주는 것
 * (PoolMetricNames: Tomcat · HikariCP)과 추천 경로가 스스로 내는 것
 * (RecommendationMetricNames: 저하 응답 · 큐 · 대기 레지스트리)입니다.
 *
 * <p>상위(호출자): recommendation의 각 계층(계측) · Actuator 엔드포인트(노출) ·
 * 측정 회차의 수집 절차(#119 · #35)
 * <p>하위(협력 모듈): Micrometer 레지스트리
 * <p>워크플로우 단계: 각 계층이 계측 -> [이름 고정] -> Actuator 노출 -> 측정 회차 스냅샷
 *
 * <p>NOTE: 메트릭 이름 문자열을 이 패키지 한 곳에 두는 이유는, 큐 구현체가 각자 다른
 * 이름으로 지표를 내면 ARCHITECTURE.md 8절의 비교표가 만들어지지 않기 때문입니다.
 * 큐 이름은 contracts/queue.md 7절이 이미 고정해 뒀습니다.
 *
 * <p>NOTE: 노출 설정 자체는 코드가 아니라 application.yml의 {@code management.endpoints} 에
 * 있습니다(#109). 무엇을 열고 무엇을 닫았는지의 근거는 그 자리의 주석과
 * ARCHITECTURE.md 8절에 적혀 있습니다.
 */
package kr.ac.cbnu.frontier.observability;
