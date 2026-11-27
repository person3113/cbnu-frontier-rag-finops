/**
 * 이 파일은 로그인 요청 본문 DTO입니다.
 *
 * <p>상위(호출자): AuthController (Jackson 역직렬화 + Bean Validation)
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: [로그인 요청 접수 · 검증] -&gt; 자격 대조 -&gt; 토큰 발급
 *
 * <p>NOTE: 가입과 달리 형식·길이 제약을 걸지 않습니다. 여기서 형식으로 400을 내면
 * <b>"이 형식은 가입될 수 없다"</b>는 정보가 로그인 응답으로 새어 나갑니다. 값이 비었는지만 봅니다.
 */
package kr.ac.cbnu.frontier.auth;

import jakarta.validation.constraints.NotBlank;

public record LoginRequest(@NotBlank String email, @NotBlank String password) {}
