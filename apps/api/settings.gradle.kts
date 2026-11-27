// Gradle 루트의 이름과 구성. `cd apps/api`가 이 파일이 있는 자리다
// (ARCHITECTURE.md 2절 — apps/api가 Gradle 루트, apps/ai가 Python 루트).
//
// NOTE: 멀티 모듈로 쪼개지 않는다. 큐 구현체 교체는 모듈 경계가 아니라 패키지 경계와
//       `@ConditionalOnProperty`로 한다(contracts/queue.md 9절). 모듈로 나누면
//       "설정 한 줄로 전환"이 빌드 구성 변경이 된다.

plugins {
    // NOTE: 툴체인 자동 프로비저닝. Java 25 LTS로 올리면서(#315) 넣었다 — 로컬에 JDK 25가
    //       없으면 Gradle이 `No matching toolchains found`로 멈추는데, 사람이 JDK를 먼저
    //       설치해 두어야 빌드가 되는 저장소는 Dockerfile 상단 주석이 피하려던 그 상태다.
    //       이 리졸버가 있으면 `./gradlew check` 한 줄이 JDK까지 받아서 돈다.
    //
    // WARNING: `plugins`는 settings 스크립트에서 다른 구문보다 먼저 와야 한다.
    //          rootProject.name 아래로 내리면 스크립트 컴파일 단계에서 실패한다.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "frontier-api"
