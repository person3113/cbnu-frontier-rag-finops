/**
 * 이 파일은 <b>히트가 큐를 타지 않는다</b>와 <b>어느 갈래로 새도 큐로 간다</b>를 고정합니다
 * (ADR-012, contracts/cache-lookup.md 5절).
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): cache/CacheFirstRecommendationGateway · Mockito · SimpleMeterRegistry
 * <p>워크플로우 단계: [조회 · 본문 조회 · 큐 발행 갈래 확인] -&gt; 서블릿 배선(Controller) -&gt; 부하 측정(#35)
 *
 * <p>BUSINESS: <b>발행 0회를 단정하는 것이 이 파일의 핵심입니다.</b> 조회가 큐 뒤에 있으면
 * 히트해도 큐 발행 · 브로커 저장 · 컨슈머 폴 · 워커 슬롯이 그대로 소모되는데, 그 차이는
 * 응답 본문에 전혀 드러나지 않습니다 — 절감분이 사라진 사실을 12월 FinOps 리포트에서 알게 됩니다.
 *
 * <p>NOTE: 조회 실행기를 테스트가 넘깁니다. 대부분의 갈래는 <b>같은 스레드에서</b> 돌려 결과를
 * 결정적으로 보고, "호출자 스레드를 붙잡지 않는다"는 별도로 <b>아무것도 실행하지 않는 실행기</b>로
 * 봅니다 — 스레드 경합에 기대면 이 단정이 간헐적으로만 참이 됩니다. 금지 자체는
 * {@code ArchitectureBoundaryTest}의 {@code cacheLookupDoesNotBlockOnTheResult}가 봅니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.ContentType;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CacheFirstRecommendationGatewayTest {

    private static final String CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31";
    private static final String RESPONSE_KEY = "sc-9f3c1a2e6b404f2e9d552c1f0b7a8e31";

    /** 조회를 호출자 스레드에서 곧바로 돌립니다 — 갈래를 결정적으로 보기 위한 테스트 전용입니다. */
    private static final Executor RIGHT_HERE = Runnable::run;

    private CacheLookupClient lookup;
    private ResponseBodyCache responses;
    private RecommendationDispatcher dispatcher;
    private MeterRegistry registry;

    @BeforeEach
    void setUp() {
        lookup = mock(CacheLookupClient.class);
        responses = mock(ResponseBodyCache.class);
        dispatcher = mock(RecommendationDispatcher.class);
        registry = new SimpleMeterRegistry();
    }

    @Test
    void servesAHitWithoutEverPublishingToTheQueue() {
        lookupReturns(hit(CacheLookupResponse.L1_HIT));
        when(responses.find(RESPONSE_KEY)).thenReturn(Optional.of(cachedBody()));

        RecommendationResult result =
                gateway(RIGHT_HERE, true).submit(command()).join();

        assertThat(result.outcome()).isEqualTo(RecommendationOutcome.ANSWERED);
        assertThat(result.answer()).contains("국립중앙과학관");
        assertThat(result.items()).hasSize(1);
        // 이 한 줄이 이 계층의 존재 이유다 — 히트가 큐 앞에서 끊긴다 (ADR-012).
        verify(dispatcher, never()).dispatch(any());
        assertThat(queueSkipped()).isEqualTo(1);
    }

    @Test
    void publishesToTheQueueOnAMiss() {
        lookupReturns(CacheLookupResponse.absorbedAsMiss(CORRELATION_ID, false));
        dispatcherAnswers();

        gateway(RIGHT_HERE, true).submit(command()).join();

        verify(dispatcher).dispatch(any());
        assertThat(queueSkipped()).isZero();
    }

    /**
     * 판정은 히트인데 응답 본문이 없는 경우입니다. {@code semantic_cache} 엔트리와 본문의 TTL이
     * 정확히 같은 시각에 끊기지 않아 <b>실제로 일어납니다</b> — 히트로 세면 히트율이 부풀고,
     * 실패로 끝내면 TTL 경계에서 요청이 죽습니다 (계약 5절).
     */
    @Test
    void reclassifiesAHitWithoutABodyAsAMiss() {
        lookupReturns(hit(CacheLookupResponse.L0_HIT));
        when(responses.find(RESPONSE_KEY)).thenReturn(Optional.empty());
        dispatcherAnswers();

        gateway(RIGHT_HERE, true).submit(command()).join();

        verify(dispatcher).dispatch(any());
        verify(lookup).recordHitWithoutBody(CORRELATION_ID);
        assertThat(queueSkipped()).isZero();
    }

    /**
     * 조회 슬롯이 포화하면 조회를 <b>건너뛰고</b> 큐로 갑니다. 대기시키면 백프레셔가 스레드
     * 점유로 되돌아와 ADR-011이 푼 상한이 다시 걸립니다.
     */
    @Test
    void skipsTheLookupWhenEverySlotIsBusy() {
        Executor saturated = runnable -> {
            throw new RejectedExecutionException("가득 찼다");
        };
        dispatcherAnswers();

        gateway(saturated, true).submit(command()).join();

        verify(dispatcher).dispatch(any());
        verify(lookup).recordSkippedBySaturation(argThat(sent -> CORRELATION_ID.equals(sent.correlationId())));
    }

    /** {@code enabled=false}가 #35의 대조군입니다 — 조회를 아예 지나가지 않습니다. */
    @Test
    void bypassesTheCacheEntirelyWhenItIsTurnedOff() {
        dispatcherAnswers();

        gateway(RIGHT_HERE, false).submit(command()).join();

        verify(dispatcher).dispatch(any());
        verifyNoInteractions(lookup, responses);
    }

    /**
     * 호출자 스레드에서 조회가 돌지 않는지 봅니다 — <b>아무것도 실행하지 않는 실행기</b>를 주면
     * 조회도 발행도 일어나지 않아야 합니다. 캐시를 넣느라 방금 반납한 스레드를 다시 잡으면
     * 아무것도 얻지 못합니다 (ADR-011).
     */
    @Test
    void handsTheLookupToTheExecutorInsteadOfRunningItHere() {
        Executor neverRuns = runnable -> {};

        CompletableFuture<RecommendationResult> answer =
                gateway(neverRuns, true).submit(command());

        assertThat(answer).isNotDone();
        verifyNoInteractions(lookup, responses, dispatcher);
    }

    /**
     * 큐 포화는 <b>모양을 바꾸지 않고</b> 그대로 넘깁니다. 저하로 접는 것은
     * {@code web/RecommendationDeferredResults}의 책임이라, 여기서 접으면 저하 조립 지점이
     * 둘로 갈립니다 (contracts/queue.md 4절).
     */
    @Test
    void carriesTheQueueRejectionThroughUnchanged() {
        lookupReturns(CacheLookupResponse.absorbedAsMiss(CORRELATION_ID, false));
        when(dispatcher.dispatch(any()))
                .thenReturn(CompletableFuture.failedFuture(new QueueSaturatedException("큐가 가득 찼다")));

        CompletableFuture<RecommendationResult> answer =
                gateway(RIGHT_HERE, true).submit(command());

        assertThat(answer).isCompletedExceptionally();
        assertThat(answer.handle((result, error) -> error).join())
                .isInstanceOfAny(QueueSaturatedException.class, CompletionException.class);
    }

    /** 히트와 미스의 응답시간을 나눠 남기는지 봅니다 — {@code K-3}의 근거입니다. */
    @Test
    void splitsTheResponseTimeByHitAndMiss() {
        CacheFirstRecommendationGateway gateway = gateway(RIGHT_HERE, true);

        lookupReturns(hit(CacheLookupResponse.L1_HIT));
        when(responses.find(RESPONSE_KEY)).thenReturn(Optional.of(cachedBody()));
        gateway.submit(command()).join();

        lookupReturns(CacheLookupResponse.absorbedAsMiss(CORRELATION_ID, false));
        dispatcherAnswers();
        gateway.submit(command()).join();

        assertThat(path(CacheFirstRecommendationGateway.PATH_HIT)).isEqualTo(1);
        assertThat(path(CacheFirstRecommendationGateway.PATH_MISS)).isEqualTo(1);
    }

    private CacheFirstRecommendationGateway gateway(Executor lookups, boolean enabled) {
        return new CacheFirstRecommendationGateway(lookup, responses, dispatcher, lookups, enabled, registry);
    }

    private void lookupReturns(CacheLookupResponse decision) {
        when(lookup.lookup(any())).thenReturn(decision);
    }

    private void dispatcherAnswers() {
        when(dispatcher.dispatch(any()))
                .thenReturn(CompletableFuture.completedFuture(new RecommendationResult(
                        CORRELATION_ID, RecommendationOutcome.NO_EVIDENCE, null, List.of(), null)));
    }

    private static CacheLookupResponse hit(String verdict) {
        return new CacheLookupResponse(CORRELATION_ID, verdict, RESPONSE_KEY, 38, 44, 0.072, false);
    }

    private static CachedResponse cachedBody() {
        return new CachedResponse(
                "국립중앙과학관이 무난합니다.",
                List.of(new RecommendationItem(
                        "126508", ContentType.TOURIST_SPOT, "국립중앙과학관", "1990년 개관한 과학관이다.", "대전 유성구", null)),
                "stub-model",
                "v1",
                "v1",
                Instant.now(),
                Instant.now().plus(Duration.ofHours(1)));
    }

    private static RecommendationCommand command() {
        return new RecommendationCommand(
                CORRELATION_ID,
                "가족이랑 주말에 갈 만한 대전 실내 여행지",
                Instant.now(),
                Instant.now().plus(Duration.ofSeconds(5)));
    }

    private double queueSkipped() {
        return registry.counter(RecommendationMetricNames.CACHE_QUEUE_SKIPPED).count();
    }

    private double path(String result) {
        return registry.find(RecommendationMetricNames.CACHE_PATH)
                .tag(RecommendationMetricNames.TAG_RESULT, result)
                .timer()
                .count();
    }
}
