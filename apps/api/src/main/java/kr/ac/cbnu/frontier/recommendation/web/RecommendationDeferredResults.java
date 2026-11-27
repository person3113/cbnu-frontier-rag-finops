/**
 * 이 파일은 큐의 대기 객체를 <b>서블릿 비동기 응답으로 바꾸는 유일한 변환 지점</b>입니다.
 *
 * <p>상위(호출자): RecommendationController
 * <p>하위(협력 모듈): dispatch의 PendingRequestRegistry · assembly의 RecommendationResponseAssembler
 * <p>워크플로우 단계: 큐 발행 -&gt; [대기 · 저하 매핑 · 레지스트리 정리] -&gt; HTTP 응답
 *
 * <p>BUSINESS: <b>변환이 이 한 곳인 이유가 {@code K-7}입니다.</b> {@code dispatch/}가 서블릿
 * 타입을 알면 큐 구현체가 웹 프레임워크에 묶여 큐만 갈아 끼우는 비교가 성립하지 않습니다.
 * 이 조건은 리뷰 기준이 아니라 테스트입니다 — {@code ArchitectureBoundaryTest}의
 * {@code dispatchDoesNotKnowTheServlet} (contracts/queue.md 8절, ADR-011).
 *
 * <p>BUSINESS: <b>저하 셋이 전부 {@code 200}입니다.</b> {@code 5xx}로 내보내면 장애 격리가
 * 동작한 요청이 {@code K-1}(에러율 &lt;1%)에 섞여 지표상 실패로 집계됩니다 (ADR-007).
 * 대기 초과를 {@code AsyncRequestTimeoutException}이 새게 두면 정확히 그 일이 벌어집니다.
 *
 * <p>NOTE: 완료 · 타임아웃 · 클라이언트 이탈 중 <b>무엇이 먼저 오든</b>
 * {@code onCompletion}에서 레지스트리를 정리합니다. 남기면 {@code recommendation.pending}이
 * 부하가 끝나도 0으로 돌아오지 않습니다 (contracts/queue.md 4절, ARCHITECTURE.md 8절).
 *
 * <p>NOTE: 늦게 도착한 결과는 {@code setResult}가 {@code false}를 돌려주며 폐기됩니다. 이미
 * 저하 응답이 나간 요청이라 받을 곳이 없고, 캐시에도 넣지 않습니다.
 */
package kr.ac.cbnu.frontier.recommendation.web;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationResponse;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationResponseAssembler;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.PendingRequestRegistry;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.async.DeferredResult;

@Component
public class RecommendationDeferredResults {

    private final RecommendationResponseAssembler assembler;
    private final PendingRequestRegistry registry;
    private final long waitTimeoutMillis;
    private final Counter waitTimeouts;

    public RecommendationDeferredResults(
            RecommendationResponseAssembler assembler,
            PendingRequestRegistry registry,
            DispatchProperties dispatch,
            MeterRegistry meterRegistry) {
        this.assembler = assembler;
        this.registry = registry;
        // NOTE: 여기서 새 숫자를 만들지 않는다. Command의 expiresAt과 같은 값(Q-8)을 읽어야
        //       "만료됐는데 아직 기다리고 있다"거나 그 반대인 창이 생기지 않는다
        //       (contracts/queue.md 6절).
        this.waitTimeoutMillis = dispatch.waitTimeout().toMillis();
        this.waitTimeouts = meterRegistry.counter(RecommendationMetricNames.WAIT_TIMEOUT);
    }

    /**
     * 대기 객체 하나를 서블릿 비동기 응답으로 감싸는 단계입니다. 여기서 요청 스레드가 반납됩니다.
     *
     * @param correlationId 대기 레지스트리의 정리 키. Command에 실린 값과 같아야 합니다
     * @param waiter 큐가 돌려준 대기 객체. 큐 포화면 {@code QueueSaturatedException}으로 예외
     *     완료된 채 들어옵니다
     * @return 정상 · 근거 없음 · 저하가 모두 {@code 200}인 응답. 계약이 정의하지 않은 실패만
     *     오류 결과로 넘겨 {@code 500}이 됩니다
     */
    public DeferredResult<RecommendationResponse> from(
            String correlationId, CompletableFuture<RecommendationResult> waiter) {
        DeferredResult<RecommendationResponse> deferred = new DeferredResult<>(waitTimeoutMillis);

        // BUSINESS: 저하 응답을 **타임아웃이 실제로 났을 때** 만든다. 미리 만들어
        //           setTimeoutResult에 넣어 두면 assembler가 매 요청마다 호출돼
        //           recommendation.degraded 카운터가 전체 요청 수가 된다 (ADR-007).
        deferred.onTimeout(() -> {
            waitTimeouts.increment();
            deferred.setResult(assembler.degraded(DegradedReason.WAIT_TIMEOUT, List.of()));
        });
        // 완료 · 타임아웃 · 클라이언트 이탈 중 무엇이 먼저 오든 여기를 지나간다.
        deferred.onCompletion(() -> registry.remove(correlationId));

        waiter.whenComplete((result, error) -> {
            if (error != null) {
                completeExceptionally(deferred, error);
            } else {
                deferred.setResult(toResponse(result));
            }
        });
        return deferred;
    }

    /**
     * 예외 완료된 대기 객체를 응답으로 옮깁니다.
     *
     * <p><b>백프레셔 거부만 저하입니다.</b> 그 밖의 예외는 계약이 정의하지 않은 실패라 저하로
     * 덮지 않고 {@code 500}으로 냅니다 — 덮으면 계약 불일치가 정상 동작으로 집계됩니다
     * (contracts/recommend-public-api.md 8절).
     */
    private void completeExceptionally(DeferredResult<RecommendationResponse> deferred, Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof QueueSaturatedException) {
            deferred.setResult(assembler.degraded(DegradedReason.QUEUE_SATURATED, List.of()));
            return;
        }
        // 오류 결과로 넘기면 RecommendationExceptionHandler가 500 · INTERNAL_ERROR로 만든다.
        deferred.setErrorResult(cause);
    }

    private RecommendationResponse toResponse(RecommendationResult result) {
        return switch (result.outcome()) {
            case ANSWERED -> assembler.answered(result.answer(), result.items());
            // 저하가 아니다. 검색은 했는데 근거가 없었던 것이라 degradedReason이 없다 (S-03).
            case NO_EVIDENCE -> assembler.noEvidence();
            case DEGRADED -> assembler.degraded(result.degradedReason(), result.items());
        };
    }
}
