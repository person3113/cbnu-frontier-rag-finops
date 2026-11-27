// 메인 서버(Spring Boot)의 빌드 정의. `./gradlew check build`가 CONVENTIONS.md 6절의
// 백엔드 검증 명령이고, 그 명령이 실제로 도는 상태를 만드는 것이 이 파일의 책임이다.
//
// 상위(호출자): scripts/verify/ · CI(#34) · 사람이 치는 `./gradlew check build`
// 하위(협력 모듈): Spring Boot BOM(의존성 버전), Spotless(포맷 검사)
// 워크플로우 단계: [의존성·툴체인 고정] -> 컴파일 -> spotlessCheck · test -> bootJar

import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    java
    // 최신 안정판이다 (2026-09-07 Maven Central 확인. 4.2.0-M1은 마일스톤이라 제외).
    id("org.springframework.boot") version "4.1.1"
    // 포맷·정적 분석 한 축. `spotlessCheck`가 `check`에 자동으로 걸린다.
    id("com.diffplug.spotless") version "8.10.2"
}

group = "kr.ac.cbnu"
version = "0.1.0"

java {
    toolchain {
        // BUSINESS: Java 25 LTS에 고정한다(#315). 원래 21이었고 근거는 "측정 회차가 회차 간
        //           런타임 동일성을 전제로 한다"였는데, 확인해 보니 **지킬 회차가 아직 없었다**
        //           — #119 · #35 · #38 전부 OPEN이고 _docs/reports/raw/에 부하 측정 결과가
        //           없다. 런타임 동일성 제약은 첫 회차가 도는 순간부터 구속력이 생기므로,
        //           그 전에 올리는 것이 가장 싸다(ADR-031 "런타임 판단").
        //
        //           25여야 하는 이유는 JEP 491(JDK 24)이다. 그 이전 런타임에서는
        //           `synchronized` 블로킹 시 가상 스레드가 캐리어에 핀닝되므로, 측정 arm D가
        //           2026년 업계가 실제로 쓰는 가상 스레드와 다른 것을 재게 된다(ADR-030).
        //
        //           **이제부터는 고정 근거가 진짜로 생긴다.** 첫 부하 회차가 돈 뒤에는 이
        //           숫자를 바꾸지 않는다 — 바꾸면 앞뒤 수치를 같은 표에 못 놓는다.
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    // NOTE: io.spring.dependency-management 플러그인을 쓰지 않는다. Gradle이 BOM을 직접
    //       platform으로 읽을 수 있고, 그 편이 버전 출처가 한 줄로 보인다.
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))

    implementation("org.springframework.boot:spring-boot-starter-web")
    // 질문 길이 상한(150자)을 HTTP 경계에서 거는 데 필요하다. starter-web에 Bean Validation
    // 구현체가 들어 있지 않아, 이게 없으면 @Valid가 조용히 아무 일도 하지 않는다
    // (contracts/recommend-public-api.md 4절).
    implementation("org.springframework.boot:spring-boot-starter-validation")
    // 워커가 AI 서버를 때리는 수단이다(#129, contracts/recommend-api.md). Spring Boot 4는 클라이언트
    // 자동 설정을 모듈로 쪼갰고, starter-web에는 `RestClient.Builder` 빈이 딸려 오지 않는다 —
    // 이게 없으면 프레임워크가 설정한 메시지 컨버터를 못 받고 컨텍스트가 기동 단계에서 멈춘다.
    implementation("org.springframework.boot:spring-boot-restclient")
    // 측정 지점 노출 경로다(ARCHITECTURE.md 8절). Tomcat · HikariCP 지표를 만들어 주는
    // Micrometer 바인더가 여기 딸려 온다 — 이름은 observability/PoolMetricNames에 고정했다.
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // 측정 회차의 스냅샷을 한 번의 curl로 뜨기 위한 출력 형식이다(#109). AI 서버가 이미
    // /internal/metrics를 Prometheus 텍스트로 내보내고 있어(#88), 두 서버의 원본이 같은
    // 형식이면 회차마다 파일을 같은 방식으로 읽을 수 있다.
    //
    // NOTE: runtimeOnly다. 코드에서 이 레지스트리를 import하는 자리가 없고, 클래스패스에
    //       있기만 하면 자동 설정이 /actuator/prometheus를 만든다.
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    // 회원 도메인의 영속화 경로다(#106, ADR-008). HikariCP가 여기 딸려 온다 —
    // 풀 크기 튜닝과 전후 비교는 #39이고, 여기서는 기본값을 그대로 둔다.
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    // 스키마는 마이그레이션이 만든다. 온디맨드 배포(ADR-003)에서 인스턴스는 매번 새로 뜨므로,
    // `ddl-auto`가 스키마를 만드는 구성이면 "무엇으로 떴는지"가 재기동마다 달라진다.
    //
    // NOTE: `org.flywaydb:flyway-core`가 아니라 이쪽이다. Spring Boot 4는 자동 설정을
    //       기능별 모듈로 쪼갰고, flyway-core만 넣으면 라이브러리는 클래스패스에 있는데
    //       기동 시 아무도 마이그레이션을 돌리지 않는다 — 조용히 빈 스키마로 뜬다.
    implementation("org.springframework.boot:spring-boot-flyway")
    // Flyway 10부터 DB별 지원이 모듈로 분리됐다. 이게 없으면 PostgreSQL URL에서
    // "Unsupported Database"로 기동이 멈춘다.
    implementation("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")
    // BUSINESS: 비밀번호는 BCrypt 해시로만 저장한다(#106). #107이 crypto 모듈에서 스타터로
    //           올렸다 — SecurityFilterChain을 직접 정의하려면 spring-security-config·web이
    //           필요하기 때문이다. 스타터가 전 경로에 필터체인을 거는 문제는 config/SecurityConfig가
    //           securityMatcher로 /api/auth/** 에만 걸어 막고, 그 사실은 AuthBoundaryTest가
    //           실제 필터 목록을 보고 확인한다 (ARCHITECTURE.md 1절, ADR-008).
    implementation("org.springframework.boot:spring-boot-starter-security")
    // JWT 발급·검증 수단이다(#107). oauth2-jose 대신 이걸 직접 쓰는 이유는 이 시스템에
    // 인가 서버가 없어 OAuth2 기계장치가 통째로 쓰이지 않기 때문이다.
    //
    // NOTE: Spring Boot BOM이 이 좌표의 버전을 관리하지 않아 여기서 고정한다.
    //       10.9.1은 2026-09-07 Maven Central 최신 안정판이다.
    implementation("com.nimbusds:nimbus-jose-jwt:10.9.1")
    // 시맨틱 캐시의 응답 본문 저장소다(#139, ADR-012 결정 2번). Redis 자체는 벡터 유사도를
    // 판정하지 않는다 — 판정은 Chroma가 하고 여기 붙는 건 `responseKey -> 응답 본문` 하나다.
    //
    // NOTE: Lettuce가 이 스타터에 딸려 온다. 커넥션이 지연 생성이라 Redis가 없어도 앱은 뜨고,
    //       그게 fail-open의 전제다 — 대신 명령 타임아웃을 application.yml에서 짧게 건다.
    implementation("org.springframework.boot:spring-boot-starter-data-redis")
    // 이수계획서 5~8주차가 약속한 산출물("Swagger 명세 자동 생성")의 생성기다(#108). 계약 문서
    // (contracts/)가 사람이 쓰는 진실원이고, 이 의존성이 코드에서 대외 문서를 떨어뜨린다.
    //
    // NOTE: 3.x가 Spring Boot 4 계열이다. 2.x는 Boot 3용이라 이 프로젝트에서는 자동 설정이
    //       올라오지 않는다. 3.1.1은 2026-09-07 Maven Central 최신 안정판이고
    //       spring-boot-starter-parent 4.1.0에 맞춰 빌드돼 있다.
    implementation("org.springdoc:springdoc-openapi-starter-webmvc-ui:3.1.1")

    // 이수계획서 9~12주차의 "서킷 브레이커 패턴 적용"이다(#203, contracts/queue.md 11절). 워커가
    // AI 서버를 때리는 자리에 격리 경계를 걸어, AI 지연이 워커 슬롯과 대기 레지스트리를 붙잡고
    // 있지 않게 한다.
    //
    // NOTE: `resilience4j-spring-boot3`(자동 설정 스타터)가 아니라 **코어 모듈**이다. 그쪽은
    //       Boot 3 계열이라 Boot 4에서 자동 설정이 올라온다는 보장이 없고, 애노테이션
    //       (@CircuitBreaker)이 조용히 아무 일도 하지 않으면 증상이 "장애 때 서킷이 안 열린다"로
    //       측정 당일에야 나온다. 배선을 config/AiConfig에서 눈에 보이게 한다.
    //       2.4.0은 2026-09-12 Maven Central 최신 안정판이다.
    implementation("io.github.resilience4j:resilience4j-circuitbreaker:2.4.0")
    // 라이브러리가 내는 `resilience4j.circuitbreaker.*` 지표를 Micrometer에 붙인다. 계약이 고정한
    // 이름(`recommendation.ai.circuit.*`)은 그것을 **지우지 않고 더한 것**이라, 둘 다 나와야
    // 라이브러리를 갈아 끼워도 리포트가 참조할 이름이 남는다 (contracts/queue.md 11.7).
    implementation("io.github.resilience4j:resilience4j-micrometer:2.4.0")

    // `K-7`의 2차 큐 구현이다(#192, contracts/queue.md 9절). 발행 지점만 여기서 쓰고,
    // 컨슈머·reply 경로는 다음 Issue다.
    //
    // NOTE: `spring-boot-starter-kafka`(자동 설정)가 아니라 **spring-kafka 자체**다.
    //       자동 설정을 넣으면 `impl=inmemory`로 뜬 회차에도 프로듀서 팩토리와 KafkaTemplate이
    //       같이 올라와, "셋 중 하나만 올라온다"(계약 9절)가 dispatcher에만 해당하는 말이 된다.
    //       배선은 config/DispatchConfig에서 눈에 보이게 한다 — 위 resilience4j와 같은 이유다.
    //       버전은 Spring Boot BOM(4.1.1)이 관리한다.
    implementation("org.springframework.kafka:spring-kafka")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    // MockMvc는 Spring Boot 4에서 starter-test 밖으로 나갔다. 추천 API의 계약 테스트가
    // 서블릿 컨테이너 없이 HTTP 경계를 재현해야 해서 이 스타터가 필요하다.
    testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    // 리포지토리 테스트는 실제 PostgreSQL에 건다. H2로 대체하면 Flyway 마이그레이션이
    // 검증 경로에서 빠지고, "재기동마다 같은 스키마가 나온다"를 아무도 확인하지 않게 된다.
    testImplementation("org.springframework.boot:spring-boot-testcontainers")
    // NOTE: Testcontainers 2.x에서 모듈 좌표가 `testcontainers-<모듈>`로 바뀌었다.
    //       1.x 문서에 나오는 `org.testcontainers:postgresql`은 이 버전에 없다.
    testImplementation("org.testcontainers:testcontainers-postgresql")
    // 패키지 경계를 컴파일된 바이트코드에서 검사한다(#110). 이 규칙들이 깨지는 위반은 컴파일도
    // 되고 테스트도 통과해서 리뷰로는 안 잡히고, K-7 비교나 캐시 키가 갈리는 날에야 드러난다
    // (ARCHITECTURE.md 2절, contracts/queue.md 8절).
    //
    // NOTE: 1.5.0은 2026-09-08 Maven Central 최신 안정판이다.
    testImplementation("com.tngtech.archunit:archunit-junit5:1.5.0")
    // Gradle 9는 JUnit Platform 런처를 테스트 런타임에서 명시적으로 요구한다.
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

spotless {
    java {
        palantirJavaFormat()
        removeUnusedImports()
        // 파일 상단 컨텍스트 주석(_docs/COMMENT_GUIDELINE.md 3.5절)이 지워지지 않도록
        // 라이선스 헤더 규칙은 두지 않는다.
        endWithNewline()
        trimTrailingWhitespace()
    }
    kotlinGradle {
        target("*.gradle.kts")
        endWithNewline()
        trimTrailingWhitespace()
    }
}

tasks.withType<JavaCompile> {
    // 소스에 한국어 주석·문자열이 들어 있다. javac 기본값은 플랫폼 인코딩이라(Windows: MS949)
    // 이걸 두지 않으면 문자열 리터럴이 컴파일 시점에 깨지고, 그 깨진 값이 그대로
    // OpenAPI 스냅샷(_docs/updatable/generated/openapi.json)에 실려 나간다 — #108에서 발견했다.
    options.encoding = "UTF-8"
}

tasks.withType<Test> {
    useJUnitPlatform()
    // 실패 메시지와 로그가 한국어라, 이걸 두지 않으면 Windows 기본 인코딩으로 기록돼
    // 테스트 리포트에서 단정 설명이 깨진 글자로 나온다 — 원인을 보려고 남긴 문장이 못 읽힌다.
    defaultCharacterEncoding = "UTF-8"
    // NOTE: 비밀값이 아니라 테스트 고정값이다. 운영 키는 .env의 JWT_SECRET으로만 들어오고
    //       application.yml에 기본값이 없어, 이 값을 주지 않으면 컨텍스트가 뜨는 테스트가
    //       전부 기동 단계에서 멈춘다. 테스트 파일마다 프로퍼티를 심는 대신 여기 한 곳에 둔다.
    environment("JWT_SECRET", "frontier-local-test-only-jwt-signing-key")
}

// BUSINESS: **`kafka` 태그는 기본 검증에서 뺀다.** 그 태그가 붙은 것은 실제 브로커를 띄워야 도는
//           확인(#196)이고, `check`에 넣으면 CONVENTIONS.md 6절의 백엔드 검증과 CI(#181)가 매번
//           브로커를 요구하게 된다. apps/ai의 `chroma` 마커와 같은 구조다 — 마커와 환경변수 둘 다
//           있어야 돈다.
//
// NOTE: 이 제외를 `tasks.withType<Test>`에 두지 않는다. 거기 두면 아래 kafkaTest에도 같이 걸려
//       포함과 제외가 겹치고, 그때 JUnit은 **제외를 택한다** — 태스크가 조용히 0건을 돌린다.
tasks.test {
    useJUnitPlatform { excludeTags("kafka") }
}

/**
 * 실제 브로커가 있어야 도는 확인을 돌립니다 (#196) — `check`에는 걸리지 않습니다.
 *
 * 브로커를 먼저 띄운다:
 *   docker compose --env-file ../../.env --profile kafka -f docker-compose.yml -f docker-compose.local.yml up -d kafka
 * 그 다음:
 *   RUN_KAFKA=1 ./gradlew kafkaTest
 */
tasks.register<Test>("kafkaTest") {
    group = "verification"
    description = "실제 Kafka 브로커에 붙는 확인 (#196). RUN_KAFKA=1 이 있어야 실제로 돈다"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("kafka") }
    // 브로커를 오가는 확인이라 결과를 눈으로 읽어야 한다. 조용히 돌면 무엇을 관찰했는지가
    // 남지 않고, 이 확인의 산출물은 단정이 아니라 **관찰 기록**이다 (_docs/reports/raw/).
    testLogging {
        showStandardStreams = true
        events("passed", "failed", "skipped")
    }
    // 같은 이유로 캐시하지 않는다. 브로커 상태가 입력이라 "변경 없음"이 성립하지 않는다.
    outputs.upToDateWhen { false }
}
