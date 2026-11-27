/**
 * 이 파일은 회원 도메인의 엔티티로, {@code users} 표 한 행을 매핑합니다.
 *
 * <p>상위(호출자): UserRepository · AuthService
 * <p>하위(협력 모듈): PostgreSQL {@code users} 표 (db/migration/V1__create_users_table.sql)
 * <p>워크플로우 단계: 가입 요청 -> [회원 표현·저장] -> 로그인 시 자격 대조 -> 토큰 발급
 *
 * <p>NOTE: 추천 도메인은 이 타입을 참조하지 않습니다. 추천 응답은 질문만의 함수이고
 * (SPEC.md {@code S-06}), 사용자 식별자가 추천 입력에 들어가면 시맨틱 캐시 키가
 * 사용자별로 갈라져 {@code K-5} 절감의 1계층이 무력해집니다 (ADR-008).
 *
 * <p>NOTE: 담는 것은 <b>해시뿐</b>입니다. 평문 비밀번호를 필드로 들고 있지 않아서, 로그를
 * 잘못 찍어도 평문이 새어 나갈 자리가 없습니다. 해싱은 {@code PasswordEncoder}가 하고
 * 이 클래스는 그 결과만 받습니다 (ADR-018).
 */
package kr.ac.cbnu.frontier.auth;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "users")
public class User {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String email;

    @Column(name = "password_hash", nullable = false, length = 60)
    private String passwordHash;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    /** JPA가 요구하는 기본 생성자입니다. 애플리케이션 코드는 {@link #of(String, String)}를 씁니다. */
    protected User() {}

    private User(String email, String passwordHash) {
        this.email = email;
        this.passwordHash = passwordHash;
        this.createdAt = Instant.now();
    }

    /**
     * 가입 단계에서 새 회원을 만듭니다.
     *
     * @param email 로그인 식별자. 저장소에서 유일해야 합니다
     * @param passwordHash <b>이미 해싱된</b> 비밀번호. 평문을 넘기면 평문이 그대로 저장됩니다
     */
    public static User of(String email, String passwordHash) {
        return new User(email, passwordHash);
    }

    public Long getId() {
        return id;
    }

    public String getEmail() {
        return email;
    }

    public String getPasswordHash() {
        return passwordHash;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
