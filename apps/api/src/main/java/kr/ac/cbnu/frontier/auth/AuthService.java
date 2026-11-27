/**
 * 이 파일은 Service 레이어에서 가입·로그인 요청을 검증하고 토큰 발급으로 넘기는 역할을 담당합니다.
 *
 * <p>상위(호출자): AuthController
 * <p>하위(협력 모듈): UserRepository · PasswordEncoder · JwtTokenService
 * <p>워크플로우 단계: 가입·로그인 요청 -&gt; [자격 검증] -&gt; 토큰 발급 -&gt; 응답 반환
 *
 * <p>NOTE: 이 서비스는 {@code recommendation}을 모릅니다. 회원은 인증만 하고 추천에는
 * 관여하지 않습니다 — 사용자 식별자가 추천 입력이 되면 시맨틱 캐시 키가 사용자별로 갈라져
 * {@code K-5} 절감의 1계층이 무력해집니다 (ADR-008, {@code S-06}).
 *
 * <p>WARNING: <b>이 경로의 성능은 측정 대상이 아닙니다.</b> BCrypt는 의도적으로 느리고
 * DB를 지나갑니다. {@code K-1}~{@code K-3}·{@code K-7} 어디에도 이 경로의 수치를 넣지 않습니다.
 */
package kr.ac.cbnu.frontier.auth;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class AuthService {

    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtTokenService jwtTokenService;

    public AuthService(
            UserRepository userRepository, PasswordEncoder passwordEncoder, JwtTokenService jwtTokenService) {
        this.userRepository = userRepository;
        this.passwordEncoder = passwordEncoder;
        this.jwtTokenService = jwtTokenService;
    }

    /**
     * 가입 흐름의 첫 단계로, 이메일 중복을 거른 뒤 해시만 저장합니다.
     *
     * @param email 로그인 식별자
     * @param rawPassword 평문 비밀번호. 저장되지 않고 해시로만 남습니다
     * @return 저장된 회원의 이메일
     * @throws EmailAlreadyUsedException 같은 이메일이 이미 가입돼 있을 때
     */
    @Transactional
    public String signUp(String email, String rawPassword) {
        if (userRepository.existsByEmail(email)) {
            throw new EmailAlreadyUsedException("이미 가입된 이메일이다");
        }
        try {
            User saved = userRepository.saveAndFlush(User.of(email, passwordEncoder.encode(rawPassword)));
            return saved.getEmail();
        } catch (DataIntegrityViolationException e) {
            // 위의 중복 검사를 두 요청이 동시에 통과할 수 있다. 최종 방어선은 DB의 유일 인덱스이고,
            // 그때의 실패는 500이 아니라 가입 중복이다.
            throw new EmailAlreadyUsedException("이미 가입된 이메일이다");
        }
    }

    /**
     * 로그인 흐름의 마지막 단계로, 자격을 대조하고 토큰을 발급합니다.
     *
     * @param email 로그인 식별자
     * @param rawPassword 평문 비밀번호. 저장된 해시와 대조만 합니다
     * @return 발급된 JWT 문자열
     * @throws InvalidCredentialsException 이메일이 없거나 비밀번호가 맞지 않을 때
     */
    @Transactional(readOnly = true)
    public String logIn(String email, String rawPassword) {
        User user = userRepository.findByEmail(email).orElseThrow(() -> new InvalidCredentialsException("자격이 맞지 않는다"));
        if (!passwordEncoder.matches(rawPassword, user.getPasswordHash())) {
            throw new InvalidCredentialsException("자격이 맞지 않는다");
        }
        return jwtTokenService.issue(user.getEmail());
    }
}
