/**
 * 이 파일은 테스트가 붙을 PostgreSQL 컨테이너를 띄우는 테스트 전용 설정입니다.
 *
 * <p>상위(호출자): 컨텍스트를 띄우는 모든 테스트가 {@code @Import} 로 가져간다
 * <p>하위(협력 모듈): Testcontainers · Flyway · Spring Boot의 ServiceConnection 자동 설정
 * <p>워크플로우 단계: [테스트용 DB 기동 · 접속정보 주입] -&gt; Flyway 마이그레이션 -&gt; 테스트 실행
 *
 * <p>NOTE: H2로 대체하지 않습니다. 대체하면 Flyway 마이그레이션이 검증 경로에서 빠져,
 * "온디맨드 재기동마다 같은 스키마가 나온다"(ADR-018)를 아무도 확인하지 않게 됩니다.
 *
 * <p>NOTE: 이미지 태그는 {@code infra/compose/docker-compose.yml}과 같은 값이어야 합니다.
 * 다르면 테스트가 통과한 스키마와 실제로 뜨는 DB가 다른 버전이 됩니다.
 *
 * <p>WARNING: 이 설정 때문에 <b>{@code ./gradlew check} 에 Docker가 필요합니다</b>
 * (CONVENTIONS.md 6절).
 */
package kr.ac.cbnu.frontier.support;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.PostgreSQLContainer;

@TestConfiguration(proxyBeanMethods = false)
public class PostgresTestContainer {

    @Bean
    @ServiceConnection
    PostgreSQLContainer<?> postgresContainer() {
        return new PostgreSQLContainer<>("postgres:18-alpine");
    }
}
