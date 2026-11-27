/**
 * 이 파일은 작업 메시지의 <b>만료 시각 계산</b>을 고정하는 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): dispatch/RecommendationCommand · DispatchProperties의 wait-timeout
 * <p>워크플로우 단계: [만료 계산 검사] -&gt; 큐 발행 -&gt; 워커의 만료 판정(#27 · #29 · #88)
 *
 * <p>BUSINESS: 만료 시각을 <b>발행자가 계산해 메시지에 싣습니다.</b> 컨슈머가 스스로 계산하게
 * 두면 설정이 어긋났을 때 두 구현의 만료 판정이 갈립니다 (contracts/queue.md 2절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class RecommendationCommandTest {

    private static final Instant ENQUEUED_AT = Instant.parse("2026-11-01T12:00:00Z");
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    @Test
    void putsTheDeadlineInTheMessageItself() {
        RecommendationCommand command = RecommendationCommand.create("대전 실내 여행지", ENQUEUED_AT, WAIT_TIMEOUT);

        assertThat(command.expiresAt()).isEqualTo(ENQUEUED_AT.plus(WAIT_TIMEOUT));
        assertThat(command.correlationId()).isNotBlank();
    }

    @Test
    void tellsTheConsumerToDropAnExpiredJob() {
        RecommendationCommand command = RecommendationCommand.create("대전 실내 여행지", ENQUEUED_AT, WAIT_TIMEOUT);

        // 아무도 받지 않을 응답에 유료 호출을 쓰지 않는다 (S-04 · K-5).
        assertThat(command.hasExpired(ENQUEUED_AT.plusSeconds(4))).isFalse();
        assertThat(command.hasExpired(ENQUEUED_AT.plus(WAIT_TIMEOUT))).isTrue();
    }
}
