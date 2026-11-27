/**
 * 이 파일은 자체 큐의 <b>발행 지점</b>입니다 — 대기 등록과 백프레셔 거부가 여기서 일어납니다.
 *
 * <p>상위(호출자): config/DispatchConfig가 조립 · recommendation.web의 Controller가 호출
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · 같은 패키지의 RecommendationWorkerPool
 * <p>워크플로우 단계: 캐시 미스 -&gt; [대기 등록 · 큐 발행 · 거부 판정] -&gt; 워커 처리 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>큐가 가득 차면 즉시 거부합니다.</b> 자리가 날 때까지 호출자를 붙잡으면
 * 백프레셔가 스레드 점유로 되돌아와 ADR-011이 푼 상한이 다시 걸립니다 — 큐를 넣은 목적 자체가
 * 사라집니다 (contracts/queue.md 4절).
 *
 * <p>BUSINESS: <b>거부를 예외 완료로 신호합니다.</b> 동기적으로 던지면 호출자가
 * {@code try-catch}와 future 콜백 두 경로를 유지해야 하고, 그러면 {@code DeferredResult} 변환
 * 지점이 둘로 갈립니다. 저하 응답 조립은 {@code assembly}의 책임이라 여기서 만들지 않습니다.
 *
 * <p>NOTE: 등록이 발행보다 먼저입니다. 자체 큐는 같은 JVM이라 발행 직후 워커가 결과를 들고
 * 돌아오는 창이 특히 좁습니다 — 순서가 뒤집히면 결과를 받을 대기 객체가 없습니다
 * (contracts/queue.md 1절).
 *
 * <p>NOTE: 거부할 때 <b>대기 등록을 되돌립니다.</b> 남겨 두면 {@code recommendation.pending}이
 * 거부된 요청 수만큼 영구히 올라가 누수 지표가 못 쓰게 됩니다 (ARCHITECTURE.md 8절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.inmemory;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;

public class InMemoryRecommendationDispatcher implements RecommendationDispatcher {

    /** 메트릭 태그 {@code impl}의 값입니다. 설정값(contracts/queue.md 9절)과 같은 문자열입니다. */
    public static final String IMPL = "inmemory";

    private static final String OUTCOME_ACCEPTED = "accepted";
    private static final String OUTCOME_REJECTED = "rejected";

    private final PendingRequestRegistry registry;
    private final RecommendationWorkerPool workers;
    private final Counter accepted;
    private final Counter rejected;

    public InMemoryRecommendationDispatcher(
            PendingRequestRegistry registry, RecommendationWorkerPool workers, MeterRegistry meterRegistry) {
        this.registry = registry;
        this.workers = workers;
        this.accepted = dispatchCounter(meterRegistry, OUTCOME_ACCEPTED);
        this.rejected = dispatchCounter(meterRegistry, OUTCOME_REJECTED);
    }

    /**
     * 대기 객체를 등록한 뒤 작업을 큐에 넣습니다. 요청 스레드는 여기서 붙잡히지 않습니다.
     *
     * @param command 발행할 작업. {@code null}이면 프로그래밍 오류라 즉시 던집니다
     * @return 결과가 채워질 대기 객체. 큐가 가득 찼으면 {@link QueueSaturatedException}으로
     *     <b>예외 완료된 채</b> 돌아옵니다 — 저하 표기는 받는 쪽(assembly)이 합니다
     */
    @Override
    public CompletableFuture<RecommendationResult> dispatch(RecommendationCommand command) {
        Objects.requireNonNull(command, "command");
        CompletableFuture<RecommendationResult> waiter = registry.register(command.correlationId());

        if (!workers.offer(command)) {
            registry.remove(command.correlationId());
            rejected.increment();
            waiter.completeExceptionally(
                    new QueueSaturatedException("자체 큐가 가득 찼다 — correlationId=" + command.correlationId()));
            return waiter;
        }

        accepted.increment();
        return waiter;
    }

    private static Counter dispatchCounter(MeterRegistry meterRegistry, String outcome) {
        return Counter.builder(RecommendationMetricNames.DISPATCH)
                .tag(RecommendationMetricNames.TAG_IMPL, IMPL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .description("발행 시도 수. rejected 가 백프레셔가 걸린 횟수다")
                .register(meterRegistry);
    }
}
