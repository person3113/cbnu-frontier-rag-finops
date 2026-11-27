/**
 * 이 패키지는 SecurityFilterChain과 프로퍼티 바인딩 등 앱 조립 설정을 담당합니다.
 * 비밀번호 인코더는 #106, SecurityFilterChain은 #107에서 만들었습니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication)
 * <p>하위(협력 모듈): auth · recommendation의 설정 대상 빈
 * <p>워크플로우 단계: [앱 조립] -> 요청 처리
 *
 * <p>NOTE: {@code SecurityFilterChain}은 {@code securityMatcher}로 인증 경로에만 겁니다
 * ({@code SecurityConfig}).
 * {@code permitAll}은 체인을 <b>통과시키는</b> 결정이지 건너뛰는 설정이 아니라,
 * 그대로 두면 VUser 1,000명의 추천 요청이 전부 인증 필터를 밟습니다 —
 * 측정 대상이 아닌 코드가 측정 경로에 들어간 상태입니다 (ARCHITECTURE.md 1절).
 */
package kr.ac.cbnu.frontier.config;
