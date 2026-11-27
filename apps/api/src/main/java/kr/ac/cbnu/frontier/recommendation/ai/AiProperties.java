/**
 * 이 파일은 AI 서버의 주소와 <b>AI 호출 서킷 브레이커 노브</b>를 바인딩하는 설정 프로퍼티입니다.
 *
 * <p>상위(호출자): config/AiConfig({@code @EnableConfigurationProperties})
 * <p>하위(협력 모듈): AiRecommendationClient가 쓰는 RestClient의 base URL · CircuitBreakingAiGateway
 * <p>워크플로우 단계: [앱 조립] -&gt; 큐 수신 -&gt; 서킷 판정 -&gt; AI 호출 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>서킷 키가 {@code recommendation.dispatch.*}가 아니라 여기 있습니다.</b> 서킷이
 * 사는 계층이 {@code recommendation/ai}이고 메트릭 이름도 {@code recommendation.ai.circuit.*}이라,
 * 설정만 {@code dispatch} 밑에 두면 접두사가 갈립니다. 더 중요한 이유는
 * {@code recommendation.dispatch.config.info}의 라벨이 <b>큐 노브 7개로 고정</b>돼 있다는 것입니다 —
 * 서킷 키를 그 밑에 넣으면 "이것도 라벨에 들어가나"를 매 회차 다시 논의하게 됩니다
 * (contracts/queue.md 11.6).
 *
 * <p>NOTE: <b>타임아웃은 여기 없습니다.</b> AI 호출에 거는 상한은 {@code Q-8}의 하위 예산이라
 * {@code recommendation.dispatch.ai-request-timeout}이 이미 소유하고 있고(#128,
 * contracts/recommend-api.md 11절), 같은 값을 두 곳에 두면 어느 쪽이 실제로 걸렸는지를
 * 측정 회차마다 다시 확인해야 합니다.
 *
 * <p>NOTE: 값은 compose가 주입합니다. 기본값(localhost)은 호스트 실행용이고, 컨테이너
 * 안에서는 서비스 이름으로 붙습니다 — Redis · PostgreSQL과 같은 방식입니다.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "recommendation.ai")
public record AiProperties(String baseUrl, Circuit circuit) {

    public AiProperties {
        if (baseUrl == null || baseUrl.isBlank()) {
            throw new IllegalStateException("recommendation.ai.base-url 는 비어 있을 수 없다");
        }
        // BUSINESS: 기본값으로 채우지 않고 기동을 막는다. 서킷 노브는 전부 잠정치라
        //           (contracts/queue.md 10절) 회차 해석의 입력인데, 키가 빠진 채 라이브러리
        //           기본값으로 조용히 뜨면 그 회차가 무슨 값으로 돌았는지를 되짚을 수 없다.
        if (circuit == null) {
            throw new IllegalStateException("recommendation.ai.circuit 설정이 통째로 비어 있다");
        }
    }

    /**
     * AI 호출 서킷의 임계값과 복구 조건입니다 — 키 이름과 의미는 contracts/queue.md 11.6이
     * 고정했고, <b>초기값은 전부 잠정치</b>라 근거가 {@code application.yml}의 각 값 옆에 있습니다.
     *
     * @param enabled 끄면 서킷 없이 곧바로 호출한다. <b>#37의 대조군이 이 한 줄이다</b>
     * @param failureRateThreshold 윈도 안 실패율(%)이 이 값을 넘으면 연다
     * @param minimumNumberOfCalls 이 횟수를 채우기 전에는 실패율을 판정하지 않는다
     * @param slidingWindowSize 실패율을 재는 최근 호출 수 (횟수 기준 윈도)
     * @param waitDurationInOpenState 오픈 유지 시간. 지나면 half-open으로 간다
     * @param permittedCallsInHalfOpen half-open에서 허용할 프로브 수
     */
    public record Circuit(
            boolean enabled,
            int failureRateThreshold,
            int minimumNumberOfCalls,
            int slidingWindowSize,
            Duration waitDurationInOpenState,
            int permittedCallsInHalfOpen) {

        public Circuit {
            requireRate(failureRateThreshold);
            requirePositive(minimumNumberOfCalls, "recommendation.ai.circuit.minimum-number-of-calls");
            requirePositive(slidingWindowSize, "recommendation.ai.circuit.sliding-window-size");
            requirePositive(permittedCallsInHalfOpen, "recommendation.ai.circuit.permitted-calls-in-half-open");
            if (waitDurationInOpenState == null
                    || waitDurationInOpenState.isNegative()
                    || waitDurationInOpenState.isZero()) {
                throw new IllegalStateException(
                        "recommendation.ai.circuit.wait-duration-in-open-state 는 0보다 큰 기간이어야 한다");
            }
            // BUSINESS: 판정 최소 호출 수가 윈도보다 크면 **서킷이 영원히 안 열린다.** 윈도가
            //           그 수를 담지 못하므로 실패율 판정 자체가 시작되지 않고, 증상은 예외가
            //           아니라 "장애를 주입했는데 서킷이 그대로 닫혀 있다"로 12월에 나온다.
            if (minimumNumberOfCalls > slidingWindowSize) {
                throw new IllegalStateException(
                        "recommendation.ai.circuit.minimum-number-of-calls 는 sliding-window-size" + " 보다 클 수 없다 (현재 "
                                + minimumNumberOfCalls + " > " + slidingWindowSize + ")");
            }
        }

        private static void requireRate(int value) {
            if (value <= 0 || value > 100) {
                throw new IllegalStateException("recommendation.ai.circuit.failure-rate-threshold 는 1..100 이어야 한다");
            }
        }

        private static void requirePositive(int value, String key) {
            if (value <= 0) {
                throw new IllegalStateException(key + " 는 0보다 커야 한다");
            }
        }
    }
}
