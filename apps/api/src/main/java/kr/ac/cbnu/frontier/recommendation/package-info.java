/**
 * 이 패키지는 추천 요청이 지나가는 <b>측정 대상 경로</b> 전체를 담습니다.
 *
 * <p>상위(호출자): Nginx -> web
 * <p>하위(협력 모듈): web · dispatch · cache · assembly (같은 층의 하위 패키지)
 * <p>워크플로우 단계: 요청 접수 -> 캐시 조회 -> 큐 발행 -> 결과 대기 -> 응답 조립
 *
 * <p>NOTE: {@code auth}를 참조하지 않습니다. 추천 응답이 질문만의 함수여야
 * (SPEC.md {@code S-06}) 캐시 키가 성립하고, 그래야 K-5·K-7이 같은 입력으로 비교됩니다
 * (ADR-008).
 *
 * <p>NOTE: 지금 채워진 것은 {@code web}과 {@code assembly}뿐이고, 그마저 본문은 고정
 * 스텁입니다(#105). {@code dispatch}와 {@code cache}는 아직 비어 있습니다 — 경계를 먼저
 * 만들어 두는 이유는, 코드가 들어온 뒤에 경계를 그으면 이미 넘어간 참조를 되돌리는
 * 작업이 되기 때문입니다 (ARCHITECTURE.md 2절).
 */
package kr.ac.cbnu.frontier.recommendation;
