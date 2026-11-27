/**
 * 이 파일은 메인 서버(Spring Boot)의 진입점으로, 컴포넌트 스캔의 기준 패키지를 고정합니다.
 *
 * <p>상위(호출자): java -jar (Dockerfile ENTRYPOINT) · ./gradlew bootRun
 * <p>하위(협력 모듈): recommendation(추천 경로) · auth(인증 경로) · config · observability
 * <p>워크플로우 단계: [앱 조립·기동] -> 추천 요청 접수 -> 큐 발행 -> 응답 조립
 *
 * <p>NOTE: 기준 패키지가 {@code kr.ac.cbnu.frontier}인 것이 ARCHITECTURE.md 2절이 정한
 * 경계의 뿌리입니다. 스캔 범위를 넓히거나 좁히면 auth와 recommendation이 서로를 보지
 * 않는다는 조건(ADR-008)을 패키지 구조로 확인할 수 없게 됩니다.
 */
package kr.ac.cbnu.frontier;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class FrontierApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(FrontierApiApplication.class, args);
    }
}
