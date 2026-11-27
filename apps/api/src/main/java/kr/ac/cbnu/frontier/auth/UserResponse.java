/**
 * 이 파일은 회원 식별 정보만 담은 응답 DTO입니다.
 *
 * <p>상위(호출자): AuthController (가입 응답 · 토큰 검증 확인 응답)
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 가입·토큰 검증 -&gt; [응답 변환] -&gt; 클라이언트
 *
 * <p>NOTE: 필드가 이메일 하나뿐인 것이 의도입니다. 프로필·설정·추천 이력을 여기 붙이는 순간
 * 이 응답이 마이페이지가 되고, 그건 만들지 않기로 한 것입니다 (ADR-008).
 * 특히 <b>사용자별 추천 이력은 여기 실리지 않습니다</b> — 실리면 {@code S-06}이 깨집니다.
 */
package kr.ac.cbnu.frontier.auth;

public record UserResponse(String email) {}
