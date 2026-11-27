/**
 * 이 파일은 AI 호출 앞에 놓인 <b>격리 경계</b>입니다 — 이수계획서 9~12주차의 "서킷 브레이커
 * 패턴 적용"이고, 계약은 contracts/queue.md 11절입니다 (#203).
 *
 * <p>상위(호출자): 각 구현체의 워커 — inmemory(#27) · kafka(#29) · blocking(#35)
 * <p>하위(협력 모듈): AiRecommendationClient(감싸는 대상) · Resilience4j CircuitBreaker ·
 * observability/RecommendationMetricNames
 * <p>워크플로우 단계: 큐 수신 -&gt; [서킷 판정 · AI 호출 · 결과 계측] -&gt; 대기 객체 완료 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>서킷이 없으면 장애 구간에서 모든 요청이 4초를 전부 씁니다.</b>
 * ({@code recommendation.dispatch.ai-request-timeout}). 그러면 {@code K-3}(평균 2초)이 장애
 * 구간에서 산술적으로 불가능해지고, {@code parallelism} 슬롯과 대기 레지스트리가 그동안 계속
 * 묶입니다 — "AI 지연이 메인 서버로 전파되지 않는다"({@code S-04})가 이 클래스의 몫입니다.
 *
 * <p>BUSINESS: <b>클라이언트 <i>안</i>이 아니라 호출자와 클라이언트 <i>사이</i>입니다.</b>
 * 안에 넣으면 "재시도할지 말지는 호출자의 판정"이라는 기존 경계(contracts/queue.md 5절)가
 * 클라이언트 쪽으로 넘어옵니다. 여기서 바꾸는 것은 <b>열려 있을 때 호출을 아예 걸지 않는다</b>
 * 하나입니다.
 *
 * <p>BUSINESS: <b>{@code 200} + {@code DEGRADED}는 성공입니다.</b> LLM 벤더가 전부 죽은 상황은
 * AI 서버가 {@code 200} + 근거 항목으로 내보내는 <b>정상 경로</b>이고(#87, ADR-004), 이걸 실패로
 * 세면 여기 서킷이 열려 <b>근거가 채워진 저하가 근거가 빈 저하로 바뀝니다</b> — {@code S-04}가
 * 정한 "답변만 포기하고 근거는 내보낸다"가 설정 없이 사라집니다 (contracts/queue.md 11.1).
 * 실패로 세는 것은 {@link AiCallFailedException} 하나뿐이라, 이 클래스는 그 예외만 봅니다.
 *
 * <p>BUSINESS: <b>오픈이면 재시도하지 않습니다.</b> 예외가 아니라 저하 <i>결과</i>를 돌려주므로
 * 호출자의 nack 경로 자체가 타지 않습니다. 열린 서킷에 재시도를 걸면 그건 서킷이 아닙니다
 * (contracts/queue.md 11.2).
 *
 * <p>NOTE: <b>서킷 오픈이 큐 발행을 막지 않습니다.</b> 이 클래스는 워커 쪽에만 있고 발행 경로에는
 * 없습니다 — 발행에서 막으면 저하 사유가 {@code QUEUE_SATURATED}로 바뀌어 #37이 격리 원인을
 * 잘못 읽습니다 (contracts/queue.md 11.3).
 *
 * <p>NOTE: 애노테이션({@code @CircuitBreaker})이 아니라 명시적 데코레이션입니다. Spring Boot 4에서
 * Resilience4j 자동 설정 스타터가 올라온다는 보장이 없고, 올라오지 않으면 애노테이션이 조용히
 * 아무 일도 하지 않습니다 — 증상은 "장애 때 서킷이 안 열린다"로 측정 당일에야 나옵니다.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CircuitBreakingAiGateway implements AiRecommendationGateway {

    private static final String OUTCOME_SUCCESS = "success";
    private static final String OUTCOME_FAILURE = "failure";
    private static final String OUTCOME_SHORT_CIRCUITED = "short_circuited";

    private static final Logger log = LoggerFactory.getLogger(CircuitBreakingAiGateway.class);

    private final AiRecommendationGateway delegate;
    private final CircuitBreaker breaker;
    private final Counter successes;
    private final Counter failures;
    private final Counter shortCircuits;

    /**
     * 서킷을 클라이언트 앞에 겁니다. 배선은 config/AiConfig <b>한 곳</b>이고, 그 자리가
     * "세 구현체가 같은 서킷을 지나간다"(contracts/queue.md 11.5)의 보장 수단입니다.
     *
     * @param delegate 감쌀 대상. 실제로는 {@link AiRecommendationClient}(HTTP)입니다
     * @param breaker 임계값과 복구 조건을 들고 있는 서킷. 설정은 {@code recommendation.ai.circuit.*}
     * @param meterRegistry 계약이 고정한 이름으로 재노출할 레지스트리 (contracts/queue.md 11.7)
     */
    public CircuitBreakingAiGateway(
            AiRecommendationGateway delegate, CircuitBreaker breaker, MeterRegistry meterRegistry) {
        this.delegate = delegate;
        this.breaker = breaker;
        this.successes = callCounter(meterRegistry, OUTCOME_SUCCESS);
        this.failures = callCounter(meterRegistry, OUTCOME_FAILURE);
        this.shortCircuits = callCounter(meterRegistry, OUTCOME_SHORT_CIRCUITED);

        // BUSINESS: 게이지와 카운터를 둘 다 둔다. 게이지만 두면 스크레이프 간격 사이에 열렸다
        //           닫힌 구간이 통째로 사라지고, 카운터만 두면 스냅샷을 뜬 그 순간 열려 있었는지를
        //           모른다 — #37은 둘 다 본다 (contracts/queue.md 11.7).
        Gauge.builder(RecommendationMetricNames.AI_CIRCUIT_STATE, breaker, b -> stateValueOf(b.getState()))
                .description("AI 호출 서킷의 현재 상태. 0 closed · 1 half-open · 2 open")
                .register(meterRegistry);
        registerTransitionCounters(meterRegistry);
    }

    /**
     * 서킷을 지나 AI 서버를 호출합니다 — <b>열려 있으면 HTTP를 때리지 않습니다.</b>
     *
     * <p>접은 결과의 근거 항목은 <b>빕니다.</b> 벡터 검색이 AI 서버 안쪽이라 호출을 걸지 않으면
     * 손에 항목이 없습니다 — 같은 {@code AI_PATH_FAILED}라도 {@code 200}으로 온 저하는 근거가
     * 채워져 있고 이쪽은 비어 있습니다 (contracts/queue.md 11.2).
     */
    @Override
    public Optional<RecommendationResult> recommend(RecommendationCommand command) {
        if (!breaker.tryAcquirePermission()) {
            shortCircuits.increment();
            log.warn(
                    "서킷이 열려 있어 AI를 호출하지 않고 접는다 — 재시도하지 않는다. correlationId={} state={}",
                    command.correlationId(),
                    breaker.getState());
            return Optional.of(RecommendationResult.aiPathFailed(command.correlationId()));
        }

        long startedAt = breaker.getCurrentTimestamp();
        try {
            Optional<RecommendationResult> result = delegate.recommend(command);
            // 204(만료 폐기)도 여기로 온다. 받을 대기 객체가 없었을 뿐 호출은 성립했으므로
            // 성공이다 (contracts/queue.md 11.1).
            breaker.onSuccess(breaker.getCurrentTimestamp() - startedAt, breaker.getTimestampUnit());
            successes.increment();
            return result;
        } catch (RuntimeException e) {
            // BUSINESS: 실패를 여기서 세지 않는다. 자체 큐는 같은 correlationId로 1회 재시도하므로
            //           시도 시점에 세면 실패한 요청 하나가 서킷에 둘로 잡히고, 그러면 실패율이
            //           실제의 두 배가 돼 failure-rate-threshold가 설정값과 다른 뜻이 된다.
            //           세는 자리는 호출자가 포기한 뒤의 recordFinalFailure다 (11.1).
            //
            // NOTE: half-open에서 소비한 프로브 자리를 돌려준다. 돌려주지 않으면 재시도가
            //       프로브를 한 번 더 쓰게 돼 permitted-calls-in-half-open이 설정값보다 빨리
            //       소진된다. closed에서는 아무 일도 하지 않는다.
            breaker.releasePermission();
            throw e;
        }
    }

    /** {@inheritDoc} */
    @Override
    public void recordFinalFailure(AiCallFailedException cause) {
        // NOTE: 호출 소요 시간을 싣지 않는다(0). 느린 호출 비율(slow call rate)을 켜지 않았고,
        //       켜는 순간 ai-request-timeout(4초)과 임계가 둘이 되므로 여기서 만들지 않는다.
        breaker.onError(0, TimeUnit.NANOSECONDS, cause);
        failures.increment();
    }

    /** 테스트와 진단이 지금 상태를 묻는 자리입니다. 판정 자체는 이 클래스 밖으로 나가지 않습니다. */
    public CircuitBreaker.State state() {
        return breaker.getState();
    }

    /**
     * 상태 전이 카운터를 기동 시점에 미리 등록하고, 전이 이벤트에 연결합니다.
     *
     * <p>NOTE: 셋을 <b>미리</b> 등록하는 이유는 트래픽이 없어도 이름이 나와야 하기 때문입니다.
     * 등록해 두지 않으면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분되지 않습니다
     * (contracts/queue.md 11.7).
     */
    private void registerTransitionCounters(MeterRegistry meterRegistry) {
        Counter toOpen = transitionCounter(meterRegistry, CircuitBreaker.State.OPEN);
        Counter toHalfOpen = transitionCounter(meterRegistry, CircuitBreaker.State.HALF_OPEN);
        Counter toClosed = transitionCounter(meterRegistry, CircuitBreaker.State.CLOSED);

        breaker.getEventPublisher().onStateTransition(event -> {
            CircuitBreaker.State to = event.getStateTransition().getToState();
            log.warn("AI 호출 서킷 상태가 바뀌었다: {} -> {}", event.getStateTransition().getFromState(), to);
            switch (to) {
                case OPEN -> toOpen.increment();
                case HALF_OPEN -> toHalfOpen.increment();
                case CLOSED -> toClosed.increment();
                // 우리가 쓰지 않는 상태다(강제 개방 · 계측 전용 · 비활성). 끄는 수단은
                // recommendation.ai.circuit.enabled 한 줄이라 이 경로로 들어올 일이 없다.
                default -> log.warn("쓰지 않는 서킷 상태로 전이했다: {}", to);
            }
        });
    }

    private static Counter transitionCounter(MeterRegistry meterRegistry, CircuitBreaker.State state) {
        return Counter.builder(RecommendationMetricNames.AI_CIRCUIT_TRANSITION)
                .tag(RecommendationMetricNames.TAG_TO, state.name().toLowerCase(Locale.ROOT))
                .description("AI 호출 서킷의 상태 전이 수. 측정 구간에 몇 번 열렸나를 이 값으로 센다")
                .register(meterRegistry);
    }

    private static Counter callCounter(MeterRegistry meterRegistry, String outcome) {
        return Counter.builder(RecommendationMetricNames.AI_CALL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .description("서킷이 본 AI 호출 수. recommendation.degraded 를 대신하지 않는다")
                .register(meterRegistry);
    }

    /** 계약이 정한 숫자 대응입니다 — {@code 0} closed · {@code 1} half-open · {@code 2} open. */
    private static int stateValueOf(CircuitBreaker.State state) {
        return switch (state) {
            case CLOSED, DISABLED -> 0;
            case HALF_OPEN -> 1;
            case OPEN, FORCED_OPEN -> 2;
            // 계측 전용 상태는 호출을 막지 않으므로 닫힌 것과 같게 읽는다.
            default -> 0;
        };
    }
}
