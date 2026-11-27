/**
 * 이 파일은 <b>correlation ID로 요청과 결과를 짝짓는</b> 대기 레지스트리입니다. 구현체 셋이
 * 공유하고, 큐를 무엇으로 바꾸든 이 자리는 그대로입니다.
 *
 * <p>상위(호출자): RecommendationDispatcher의 각 구현체(등록 · 제거) · 결과 수신 지점(완료)
 * <p>하위(협력 모듈): Micrometer MeterRegistry · observability의 RecommendationMetricNames
 * <p>워크플로우 단계: 캐시 미스 -&gt; [대기 등록] -&gt; 큐 발행 -&gt; 결과 수신 -&gt; [완료 · 제거] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>등록이 발행보다 먼저다.</b> 발행이 먼저면 아주 빨리 처리된 결과가 도착했을 때
 * 받을 대기 객체가 없어 결과를 잃습니다 — 자체 큐는 같은 JVM이라 이 창이 특히 좁습니다
 * (contracts/queue.md 1절). 그래서 {@link #register(String)}이 대기 객체를 <b>만들어 돌려주고</b>,
 * 발행하는 쪽은 그 객체를 손에 넣어야만 결과를 기다릴 수 있습니다.
 *
 * <p>BUSINESS: <b>완료 · 타임아웃 · 클라이언트 이탈 중 무엇이 먼저 오든 제거합니다.</b> 늦게
 * 도착한 결과는 폐기하고 캐시에도 넣지 않습니다 — 이미 응답이 나간 요청이기 때문입니다
 * (contracts/queue.md 4절).
 *
 * <p>NOTE: {@code recommendation.pending} 게이지가 이 맵의 크기입니다. <b>누수 지표라 부하가
 * 끝나면 0으로 돌아와야 합니다</b> — ADR-011이 남긴 위험이 여기서 드러납니다
 * (ARCHITECTURE.md 8절).
 *
 * <p>NOTE: 이 레지스트리가 로컬 메모리라 <b>앱 인스턴스가 1대</b>라는 전제가 붙습니다.
 * 다중화하면 결과가 다른 인스턴스로 갑니다 (SPEC.md "응답 대기 방식", 응답 라우팅은 {@code P2}).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import org.springframework.stereotype.Component;

@Component
public class PendingRequestRegistry {

    private final Map<String, CompletableFuture<RecommendationResult>> waiting = new ConcurrentHashMap<>();

    private final Counter orphanedResults;

    public PendingRequestRegistry(MeterRegistry meterRegistry) {
        Gauge.builder(RecommendationMetricNames.PENDING, waiting, Map::size)
                .description("결과를 기다리는 요청 수. 부하가 끝나면 0으로 돌아와야 한다")
                .register(meterRegistry);
        this.orphanedResults = meterRegistry.counter(RecommendationMetricNames.RESULT_ORPHANED);
    }

    /**
     * 큐에 발행하기 <b>전에</b> 대기 객체를 만들어 등록합니다.
     *
     * @param correlationId 작업의 짝짓기 키. 재시도해도 바뀌지 않습니다 (contracts/queue.md 5절)
     * @return 결과가 채워질 대기 객체. 이 객체를 돌려받은 쪽이 발행을 수행합니다
     * @throws IllegalStateException 같은 키가 이미 등록돼 있는 경우. 계약 위반이 아니라
     *     correlation ID 생성이 깨졌다는 뜻이라 예외 완료가 아니라 즉시 던집니다
     */
    public CompletableFuture<RecommendationResult> register(String correlationId) {
        CompletableFuture<RecommendationResult> waiter = new CompletableFuture<>();
        if (waiting.putIfAbsent(correlationId, waiter) != null) {
            throw new IllegalStateException("이미 등록된 correlationId 다: " + correlationId);
        }
        return waiter;
    }

    /**
     * 도착한 결과로 대기 객체를 완료시키고 레지스트리에서 제거합니다.
     *
     * <p><b>대기 객체가 없으면 결과를 폐기하고 셉니다.</b> 대기 시간을 넘겨 이미 저하 응답이
     * 나간 요청이 여기로 옵니다 — 조용히 버리면 "늦게 오는 결과가 얼마나 되는가"를 아무도
     * 모르고, 그 값이 {@code Q-8} 초기값이 맞았는지의 근거입니다 (contracts/queue.md 4절).
     *
     * @return 대기 중이던 요청에 결과를 전달했으면 {@code true}, 폐기했으면 {@code false}
     */
    public boolean complete(RecommendationResult result) {
        CompletableFuture<RecommendationResult> waiter = waiting.remove(result.correlationId());
        if (waiter == null) {
            orphanedResults.increment();
            return false;
        }
        return waiter.complete(result);
    }

    /**
     * 결과를 기다리지 않기로 하고 대기 객체를 걷어냅니다. 타임아웃 · 클라이언트 이탈 · 발행
     * 거부가 이 경로입니다.
     *
     * @return 실제로 제거했으면 {@code true}. 이미 완료돼 없었으면 {@code false}
     */
    public boolean remove(String correlationId) {
        return waiting.remove(correlationId) != null;
    }

    /** 게이지가 보는 것과 같은 값입니다. 누수 확인용으로 테스트가 읽습니다. */
    public int size() {
        return waiting.size();
    }
}
