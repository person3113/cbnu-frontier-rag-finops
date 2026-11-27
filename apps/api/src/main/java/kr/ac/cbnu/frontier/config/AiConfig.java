/**
 * 이 파일은 AI 호출 설정({@code recommendation.ai.*})을 바인딩하고 <b>클라이언트와 서킷을</b>
 * 조립합니다.
 *
 * <p>상위(호출자): Spring 컨텍스트 기동 (FrontierApiApplication)
 * <p>하위(협력 모듈): recommendation.ai의 AiProperties · AiRecommendationClient ·
 * CircuitBreakingAiGateway · AiCircuitConfigMetrics
 * <p>워크플로우 단계: [앱 조립 · 타임아웃 배선 · 서킷 배선] -&gt; 큐 수신 -&gt; AI 호출 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>서킷을 여기 한 곳에서만 겁니다.</b> 워커가 받는 타입이
 * {@link kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway} 하나이고 그 빈을 만드는
 * 자리가 여기뿐이라, {@code inmemory} · {@code kafka} · {@code blocking} 세 구현체가 자동으로
 * 같은 서킷을 지나갑니다 — 구현체마다 다른 서킷이 생기면 {@code K-7} 비교와 #35 arm A·B·C가
 * 큐 구현이 아니라 서킷 설정을 비교한 값이 됩니다 (contracts/queue.md 11.5).
 *
 * <p>BUSINESS: <b>{@code enabled=false}면 클라이언트를 그대로 돌려줍니다.</b> 서킷 없는 경로가
 * #37의 대조군이고, 그 전환이 설정 한 줄이어야 "서킷이 있어서 살아남았다"를 같은 코드로 비교할
 * 수 있습니다 (contracts/queue.md 11.6).
 *
 * <p>BUSINESS: <b>타임아웃을 여기서 새로 정하지 않습니다.</b> 값은 {@code Q-8}의 하위 예산인
 * {@code recommendation.dispatch.ai-request-timeout}(#128)이고, 이 클래스는 그것을 HTTP 클라이언트에
 * 옮겨 걸기만 합니다. 두 곳에서 값이 생기면 회차마다 어느 쪽이 걸렸는지를 다시 확인해야 합니다
 * (contracts/recommend-api.md 11절).
 *
 * <p>NOTE: 연결 타임아웃에도 <b>같은 값</b>을 씁니다. JDK 클라이언트의 요청 타임아웃이 연결
 * 수립까지 포함해 재므로 전체 상한은 그대로 하나이고, 굳이 두 번째 숫자를 만들면 그 값의 근거를
 * 아무도 대지 못합니다.
 *
 * <p>NOTE: 조립을 클라이언트 생성자가 아니라 여기서 하는 이유는 {@code RestClient.Builder}가
 * 프레임워크가 설정한 메시지 컨버터를 들고 오기 때문입니다 — 클라이언트 안에서 직접 만들면
 * Jackson 설정이 Boot가 정한 것과 갈립니다.
 */
package kr.ac.cbnu.frontier.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.http.HttpClient;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiCircuitConfigMetrics;
import kr.ac.cbnu.frontier.recommendation.ai.AiProperties;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationClient;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.ai.CircuitBreakingAiGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
@EnableConfigurationProperties(AiProperties.class)
public class AiConfig {

    /** Resilience4j 레지스트리 안에서 이 서킷을 부르는 이름입니다. 라이브러리 지표의 태그로도 나갑니다. */
    private static final String CIRCUIT_NAME = "ai-recommendation";

    @Bean
    RestClient aiRestClient(RestClient.Builder builder, AiProperties ai, DispatchProperties dispatch) {
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                // NOTE: HTTP/1.1로 고정한다. JDK 클라이언트의 기본값은 HTTP/2이고, 평문 `http://`
                //       에서는 h2c 업그레이드를 먼저 시도한다 — AI 서버의 uvicorn은 업그레이드를
                //       지원하지 않아 그 요청을 400("Invalid HTTP request received.")으로 끊는다.
                //       증상은 모든 AI 호출이 AI_PATH_FAILED 저하로 접히는 것이라, 요청은
                //       200으로 나가고 추천만 통째로 사라진다 (#131 종단 확인에서 발견).
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(dispatch.aiRequestTimeout())
                .build());
        requestFactory.setReadTimeout(dispatch.aiRequestTimeout());
        return builder.baseUrl(ai.baseUrl()).requestFactory(requestFactory).build();
    }

    /**
     * 기동에 적용된 서킷 설정을 지표로 남깁니다 — {@code enabled=false}로 돈 회차도 남습니다.
     *
     * <p>없으면 #37이 대조군 회차를 원본에서 식별할 방법이 없습니다 (contracts/queue.md 11.6).
     */
    @Bean
    AiCircuitConfigMetrics aiCircuitConfigMetrics(AiProperties ai, MeterRegistry meterRegistry) {
        return new AiCircuitConfigMetrics(ai.circuit(), meterRegistry);
    }

    /**
     * 워커가 받는 <b>유일한</b> AI 호출 진입점입니다 — 서킷을 켜고 끄는 자리가 여기 하나입니다.
     *
     * <p>BUSINESS: 실패로 세는 예외를 {@link AiCallFailedException} 하나로 못박습니다. 넓게 잡으면
     * {@code 200} + {@code DEGRADED}(벤더 전면 장애의 <b>정상</b> 경로)까지 실패로 들어와 서킷이
     * 열리고, 그 순간 근거가 채워진 저하가 근거가 빈 저하로 바뀝니다 (contracts/queue.md 11.1).
     * 실제로는 게이트웨이가 그 예외만 서킷에 넘기지만, 설정에도 같이 적어 둡니다.
     *
     * <p>NOTE: {@code automaticTransitionFromOpenToHalfOpen}을 켜지 않습니다. 켜면 전이를 돌리는
     * 스레드가 하나 더 생기고, #35가 재려는 스레드 점유 스냅샷에 우리가 만들지 않은 스레드가
     * 섞입니다. 대신 오픈 유지 시간이 지난 뒤 <b>첫 호출이</b> half-open으로 넘깁니다.
     */
    @Bean
    AiRecommendationGateway aiRecommendationGateway(
            RestClient aiRestClient, AiProperties ai, MeterRegistry meterRegistry) {
        // NOTE: HTTP 클라이언트를 별도 빈으로 올리지 않는다. 올리면 그것도
        //       AiRecommendationGateway 타입이라 주입 지점에서 후보가 둘이 되고, 그때 어느 쪽이
        //       꽂히는지가 빈 이름에 달린다 — 서킷을 우회한 배선이 조용히 생길 수 있다(11.5).
        AiRecommendationClient client = new AiRecommendationClient(aiRestClient);
        AiProperties.Circuit circuit = ai.circuit();
        if (!circuit.enabled()) {
            return client;
        }

        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(circuit.failureRateThreshold())
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(circuit.slidingWindowSize())
                .minimumNumberOfCalls(circuit.minimumNumberOfCalls())
                .waitDurationInOpenState(circuit.waitDurationInOpenState())
                .permittedNumberOfCallsInHalfOpenState(circuit.permittedCallsInHalfOpen())
                .automaticTransitionFromOpenToHalfOpenEnabled(false)
                .recordExceptions(AiCallFailedException.class)
                .build();

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(config);
        // 라이브러리 자체 이름(resilience4j.circuitbreaker.*)도 같이 내보낸다. 계약 이름은
        // 그것을 지운 것이 아니라 더한 것이다 (contracts/queue.md 11.7).
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry);

        CircuitBreaker breaker = registry.circuitBreaker(CIRCUIT_NAME);
        return new CircuitBreakingAiGateway(client, breaker, meterRegistry);
    }
}
