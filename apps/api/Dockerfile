# 메인 서버(Spring Boot) 이미지. compose는 build context로 이 파일을 참조만 한다
# (ARCHITECTURE.md 2절 — Dockerfile은 앱과 함께 바뀌므로 앱 옆에 둔다).
#
# 빌드를 이미지 안에서 하는 이유는, 로컬에 JDK가 없어도 `docker compose up --build` 한 줄로
# 스택이 뜨게 하기 위해서다. 온디맨드 배포(ADR-003)에서 인스턴스는 매번 새로 뜨므로
# "호스트에 먼저 무엇을 설치해 두고"에 기대는 절차는 그대로 기동 실패 원인이 된다.

# ---- 빌드 스테이지 ----
FROM eclipse-temurin:25-jdk AS builder

WORKDIR /build

# PERF: 빌드 정의를 먼저 복사해 의존성 해석을 별도 레이어로 굳힌다. 소스만 고쳤을 때
#       Gradle 배포판과 의존성을 다시 받지 않는다.
COPY gradlew ./
COPY gradle ./gradle
COPY settings.gradle.kts build.gradle.kts ./
RUN ./gradlew --no-daemon dependencies --configuration runtimeClasspath > /dev/null

COPY src ./src
# NOTE: 여기서는 `check`를 돌리지 않는다. 검증은 PR 전 `./gradlew check build`가 하고
#       (CONVENTIONS.md 6절), 이미지 빌드가 테스트까지 다시 돌면 기동 시간만 늘어난다.
RUN ./gradlew --no-daemon bootJar

# ---- 런타임 스테이지 ----
FROM eclipse-temurin:25-jre

# NOTE: JRE 이미지에 HTTP 클라이언트가 없다. healthcheck가 호스트 도구에 기대면
#       컨테이너가 스스로 "떴다"고 말할 수 없으므로 curl 하나만 넣는다.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /build/build/libs/*.jar app.jar

# BUSINESS: ARCHITECTURE.md 7절이 Spring 몫으로 잡은 예산은 컨테이너 2.0 GiB · heap 1.5 GiB다.
#           heap을 절대값이 아니라 비율로 거는 이유는 compose의 mem_limit이 예산의 단일 출처여야
#           하기 때문이다 — 두 곳에 숫자를 적으면 한쪽만 바뀐다.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75.0"

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --retries=5 --start-period=40s \
    CMD curl -fsS http://localhost:8080/actuator/health || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
