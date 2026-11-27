/**
 * 이 파일은 큐 노브와 대기 예산을 바인딩하는 설정 프로퍼티입니다.
 *
 * <p>상위(호출자): config/DispatchConfig({@code @EnableConfigurationProperties})
 * <p>하위(협력 모듈): RecommendationDispatcher의 각 구현체 · RecommendationCommand의 만료 계산
 * <p>워크플로우 단계: [앱 조립 · 예산 검증] -&gt; 큐 발행 -&gt; 워커의 AI 호출 -&gt; 대기 만료 판정
 *
 * <p>BUSINESS: <b>두 구현이 같은 키를 읽어야 측정 회차 스크립트가 하나로 유지됩니다.</b> 키가
 * 갈리면 회차마다 다른 설정을 손으로 맞추게 되고, 그때 {@code K-7}의 입력 동일성이 조용히
 * 깨집니다 (contracts/queue.md 6절).
 *
 * <p>NOTE: {@code waitTimeout} · {@code aiRequestTimeout}은 #212가 1차 본 측정으로 5초 · 4초를
 * 확정했습니다. {@code parallelism} · {@code capacity}는 실측 근거가 생겼지만 {@code K-7} 1차
 * 기준선의 조건이라 <b>잠정치로 남아 있고</b> 튜닝은 #39입니다. 근거는 {@code application.yml}의
 * 각 값 옆에 적혀 있습니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "recommendation.dispatch")
public record DispatchProperties(
        Impl impl,
        int parallelism,
        int capacity,
        Duration waitTimeout,
        Duration aiRequestTimeout,
        int retry,
        int dlqCapacity) {

    /** 큐 구현체 셋. 전환은 설정 한 줄이고, 셋 중 하나만 빈으로 올라갑니다 (contracts/queue.md 9절). */
    public enum Impl {
        /** 1차 자체 큐 (#27). 기본값이고 {@code K-7}의 1차 · #35 arm C입니다. */
        INMEMORY,
        /** 2차 Kafka (#29). {@code K-7}의 2차입니다. */
        KAFKA,
        /** 동기 블로킹 기준선. "Thread Pool 최적화 전"이 이것입니다 (#35 arm A · B). */
        BLOCKING
    }

    public DispatchProperties {
        requirePositive(parallelism, "recommendation.dispatch.parallelism");
        requirePositive(capacity, "recommendation.dispatch.capacity");
        requireDuration(waitTimeout, "recommendation.dispatch.wait-timeout");
        requireDuration(aiRequestTimeout, "recommendation.dispatch.ai-request-timeout");
        if (retry < 0) {
            throw new IllegalStateException("recommendation.dispatch.retry 는 0 이상이어야 한다");
        }
        // BUSINESS: 상한 없는 격리 목록은 인메모리에서 OOM의 다른 이름이다. #27이 재려는
        //           "자체 구현 큐의 한계"가 그런 종류의 실패로 가려지면 안 된다 (#132).
        requirePositive(dlqCapacity, "recommendation.dispatch.dlq-capacity");
        // BUSINESS: 하위 예산이 전체 대기 예산보다 짧아야 한다. 같거나 길면 AI 호출이 실패해도
        //           WAIT_TIMEOUT(근거 항목이 비는 저하)이 먼저 발동해, 손에 있던 근거 항목을
        //           내보내는 AI_PATH_FAILED 경로가 사실상 죽는다 — S-04가 "답변만 포기하고
        //           근거는 내보낸다"고 정한 동작이 설정만으로 사라진다
        //           (contracts/recommend-api.md 11절, contracts/queue.md 4절).
        if (!aiRequestTimeout.minus(waitTimeout).isNegative()) {
            throw new IllegalStateException("recommendation.dispatch.ai-request-timeout 은 wait-timeout 보다 짧아야 한다"
                    + " (현재 " + aiRequestTimeout + " >= " + waitTimeout + ")");
        }
    }

    private static void requirePositive(int value, String key) {
        if (value <= 0) {
            throw new IllegalStateException(key + " 는 0보다 커야 한다");
        }
    }

    private static void requireDuration(Duration value, String key) {
        if (value == null || value.isNegative() || value.isZero()) {
            throw new IllegalStateException(key + " 는 0보다 큰 기간이어야 한다");
        }
    }
}
