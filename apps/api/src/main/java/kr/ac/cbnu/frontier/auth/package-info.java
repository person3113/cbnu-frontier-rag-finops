/**
 * 이 패키지는 회원 도메인과 인증(가입 · 로그인 · JWT)을 담당합니다.
 * 영속화는 #106, 가입·로그인·JWT 발급·검증은 #107에서 만들었습니다.
 *
 * <p>상위(호출자): 인증 전용 HTTP 경로 ({@code /api/auth/**})
 * <p>하위(협력 모듈): PostgreSQL · config의 SecurityFilterChain
 * <p>워크플로우 단계: 가입·로그인 요청 -> [자격 검증 · 토큰 발급] -> 응답
 *
 * <p>NOTE: 계약은 {@code _docs/updatable/contracts/auth-api.md}에 있습니다.
 *
 * <p>NOTE: {@code recommendation}을 참조하지 않고, 참조당하지도 않습니다.
 * 추천 API는 {@code permitAll}이고 토큰이 있어도 추천 입력으로 쓰지 않습니다
 * (SPEC.md {@code S-06}, ADR-008). <b>인증 성능은 K-1~K-3·K-7 어디에도 넣지 않습니다.</b>
 */
package kr.ac.cbnu.frontier.auth;
