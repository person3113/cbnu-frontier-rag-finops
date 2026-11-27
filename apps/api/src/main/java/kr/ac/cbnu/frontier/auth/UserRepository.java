/**
 * 이 파일은 회원 엔티티의 영속화 경계(Repository)입니다.
 *
 * <p>상위(호출자): AuthService
 * <p>하위(협력 모듈): Spring Data JPA · HikariCP · PostgreSQL
 * <p>워크플로우 단계: 가입·로그인 요청 -> [회원 조회·저장] -> 자격 검증 -> 토큰 발급
 *
 * <p>NOTE: 이 경로는 <b>측정 대상이 아닙니다.</b> 추천 요청은 DB를 지나가지 않으므로
 * (ADR-008 · ADR-018) 여기의 커넥션 풀은 부하 테스트 중 사실상 놉니다. {@code K-1}~{@code K-3}·
 * {@code K-7} 어디에도 이 경로의 수치를 넣지 않습니다.
 */
package kr.ac.cbnu.frontier.auth;

import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface UserRepository extends JpaRepository<User, Long> {

    /** 로그인 단계에서 이메일로 회원을 찾습니다. 없으면 비어 있는 값을 돌려줍니다. */
    Optional<User> findByEmail(String email);

    /** 가입 단계에서 이메일 중복을 미리 거릅니다. 최종 방어선은 DB의 유일 인덱스입니다. */
    boolean existsByEmail(String email);
}
