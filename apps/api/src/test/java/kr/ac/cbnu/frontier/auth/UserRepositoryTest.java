/**
 * 이 파일은 회원 영속화가 실제 PostgreSQL 위에서 성립하는지 확인하는 리포지토리 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): UserRepository · Flyway 마이그레이션 · PostgresTestContainer
 * <p>워크플로우 단계: [스키마 · 저장 · 조회 · 유일성 검증] -&gt; 가입·로그인 API(#107)
 *
 * <p>NOTE: 확인하는 것은 <b>엔티티와 마이그레이션이 같은 스키마를 말하는가</b>입니다.
 * 컨텍스트가 뜬다는 사실 자체가 {@code ddl-auto=validate}를 통과했다는 뜻이라, 엔티티에
 * 컬럼을 추가하고 V2를 빠뜨리면 여기서 먼저 깨집니다.
 *
 * <p>NOTE: 비밀번호는 해시 상태로만 다룹니다. 평문이 저장되지 않는다는 조건을 테스트에서도
 * 지켜, "테스트에서는 편하게 평문으로"가 코드로 새어 들어오지 않게 합니다.
 */
package kr.ac.cbnu.frontier.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.security.crypto.password.PasswordEncoder;

@SpringBootTest
@Import(PostgresTestContainer.class)
class UserRepositoryTest {

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private PasswordEncoder passwordEncoder;

    @Test
    void savesAMemberAndFindsItBackByEmail() {
        User saved = userRepository.save(User.of("saved@example.com", passwordEncoder.encode("password-1234")));

        assertThat(saved.getId()).isNotNull();
        assertThat(saved.getCreatedAt()).isNotNull();
        assertThat(userRepository.findByEmail("saved@example.com")).isPresent();
        assertThat(userRepository.existsByEmail("absent@example.com")).isFalse();
    }

    @Test
    void storesOnlyTheBcryptHashSoThePlaintextIsNotRecoverable() {
        String plaintext = "password-1234";

        User saved = userRepository.save(User.of("hashed@example.com", passwordEncoder.encode(plaintext)));

        assertThat(saved.getPasswordHash()).isNotEqualTo(plaintext);
        // BCrypt 해시는 알고리즘 식별자로 시작하고 길이가 60자로 고정된다.
        assertThat(saved.getPasswordHash()).startsWith("$2").hasSize(60);
        assertThat(passwordEncoder.matches(plaintext, saved.getPasswordHash())).isTrue();
    }

    @Test
    void rejectsADuplicateEmailAtTheDatabase() {
        userRepository.saveAndFlush(User.of("dup@example.com", passwordEncoder.encode("password-1234")));

        // 애플리케이션의 중복 검사가 아니라 DB의 유일 인덱스가 막는지를 본다.
        assertThatThrownBy(() -> userRepository.saveAndFlush(
                        User.of("dup@example.com", passwordEncoder.encode("password-5678"))))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
