/**
 * 이 파일은 큐 없이 <b>요청 스레드에서 AI 서버를 그대로 기다리는</b> 기준선 구현체입니다.
 *
 * <p>상위(호출자): config/DispatchConfig가 조립 · recommendation.web의 Controller가 호출
 * <p>하위(협력 모듈): PendingRequestRegistry · recommendation.ai의 AiRecommendationGateway
 * <p>워크플로우 단계: 요청 접수 -&gt; [대기 등록 · AI 동기 호출 · 결과 완료] -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>여기가 계약 8절이 허용한 유일한 블로킹 지점입니다.</b> 다른 구현체에 같은
 * 코드가 들어가면 겉모양만 비동기이고 점유는 그대로인데, 이 클래스는 그 점유 자체가 측정
 * 대상입니다 — #35 arm A(기본 {@code maxThreads}) · arm B(증설)가 재려는 것이 그것입니다
 * (contracts/queue.md 8절, ADR-011 결정 ③).
 *
 * <p>BUSINESS: <b>큐가 없으므로 백프레셔도 없습니다.</b> {@code QueueSaturatedException}으로
 * 예외 완료되는 경우가 이 구현체에는 존재하지 않고, 그래서 Thread Pool이 먼저 고갈됩니다 —
 * "큐를 넣기 전에는 무엇이 먼저 무너지는가"가 arm A의 결과입니다.
 *
 * <p>NOTE: 발행이라 부를 것이 없어도 <b>등록이 먼저</b>라는 순서는 지킵니다. 셋이 같은 순서로
 * 돌아야 레지스트리 누수 지표({@code recommendation.pending})를 세 arm에서 같은 의미로 읽을 수
 * 있습니다 (contracts/queue.md 1절).
 *
 * <p>NOTE: <b>서킷은 여기 있지 않고 AI 클라이언트 계층에 있습니다</b>(#203). 세 구현체가 같은
 * 서킷을 지나가야 arm A·B·C가 큐 구현 하나만 다른 상태로 비교됩니다 (contracts/queue.md 11.5).
 * 서킷이 열려 있으면 {@code recommend}가 예외가 아니라 저하 <b>결과</b>를 돌려주므로, 아래
 * {@code catch}를 타지 않고 그대로 완료됩니다.
 *
 * <p>NOTE: <b>여기엔 재시도가 없습니다.</b> 재시도는 ack/nack이 있는 큐의 기능이고(계약 5절)
 * 이 구현체에는 큐가 없습니다. 기준선에 재시도를 넣으면 arm A·B와 arm C의 유료 호출 수가
 * 달라져 {@code K-5}가 큐 구현이 아니라 재시도 정책을 비교하게 됩니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.blocking;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.ai.AiCallFailedException;
import kr.ac.cbnu.frontier.recommendation.ai.AiRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;

public class BlockingRecommendationDispatcher implements RecommendationDispatcher {

    /** 메트릭 태그 {@code impl}의 값입니다. 설정값(contracts/queue.md 9절)과 같은 문자열입니다. */
    public static final String IMPL = "blocking";

    private static final String OUTCOME_ACCEPTED = "accepted";
    private static final String OUTCOME_REJECTED = "rejected";

    private final PendingRequestRegistry registry;
    private final AiRecommendationGateway aiClient;
    private final Counter accepted;
    private final Counter rejected;

    public BlockingRecommendationDispatcher(
            PendingRequestRegistry registry, AiRecommendationGateway aiClient, MeterRegistry meterRegistry) {
        this.registry = registry;
        this.aiClient = aiClient;
        this.accepted = dispatchCounter(meterRegistry, OUTCOME_ACCEPTED);
        // NOTE: 이 구현체는 거부하지 않으므로 값이 늘 0이다. 그래도 등록해 두는 이유는 세 arm의
        //       비교표에서 이 행이 통째로 비면 "거부가 0이었다"와 "재지 않았다"가 구분되지
        //       않기 때문이다 (contracts/queue.md 7절).
        this.rejected = dispatchCounter(meterRegistry, OUTCOME_REJECTED);
        this.rejected.increment(0);
    }

    /**
     * 대기 객체를 등록한 뒤 <b>같은 스레드에서</b> AI 서버 호출이 끝나기를 기다립니다.
     *
     * @param command 발행할 작업. {@code null}이면 프로그래밍 오류라 즉시 던집니다
     * @return 호출이 끝난 시점에 <b>이미 완료돼 있는</b> 대기 객체. AI 서버가 만료로 작업을
     *     버렸으면({@code 204}) 완료되지 않은 채 돌아가고, 그 요청은 호출자 쪽 대기 초과로
     *     끝납니다 (contracts/recommend-api.md 3절)
     */
    @Override
    public CompletableFuture<RecommendationResult> dispatch(RecommendationCommand command) {
        Objects.requireNonNull(command, "command");
        CompletableFuture<RecommendationResult> waiter = registry.register(command.correlationId());
        accepted.increment();
        try {
            // BUSINESS: 요청 스레드를 여기서 붙잡는다. get()·join()이 아니라 클라이언트 호출
            //           자체가 블로킹이지만 결과는 같다 — Tomcat 스레드가 AI 지연만큼 반납되지
            //           않는다. 이것이 ADR-011이 말한 상한 `maxThreads / d`의 실물이다.
            aiClient.recommend(command).ifPresent(registry::complete);
        } catch (AiCallFailedException e) {
            // 재시도가 없는 기준선이라 여기가 곧 "포기한 시점"이다. 서킷의 실패율은 이 한 번으로
            // 올라간다 (contracts/queue.md 11.1).
            aiClient.recordFinalFailure(e);
            // BUSINESS: 예외를 여기서 삼킨다. 위로 올리면 그 요청이 K-1(에러율 <1%)에 실패로
            //           섞여 장애 격리가 동작한 것이 지표상 실패로 집계된다 (ADR-007, S-04).
            registry.complete(RecommendationResult.aiPathFailed(command.correlationId()));
        }
        return waiter;
    }

    private static Counter dispatchCounter(MeterRegistry meterRegistry, String outcome) {
        return Counter.builder(RecommendationMetricNames.DISPATCH)
                .tag(RecommendationMetricNames.TAG_IMPL, IMPL)
                .tag(RecommendationMetricNames.TAG_OUTCOME, outcome)
                .description("발행 시도 수. blocking 은 큐가 없어 rejected 가 늘 0이다")
                .register(meterRegistry);
    }
}
