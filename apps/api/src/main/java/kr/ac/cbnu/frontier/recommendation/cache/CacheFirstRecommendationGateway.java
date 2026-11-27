/**
 * 이 파일은 <b>큐 발행 앞에 캐시 조회를 세우는</b> 진입점입니다. Controller가 큐가 아니라 여기를
 * 부르고, 히트한 요청은 큐를 아예 타지 않습니다 (ARCHITECTURE.md 5절, ADR-012).
 *
 * <p>상위(호출자): recommendation.web의 RecommendationController
 * <p>하위(협력 모듈): CacheLookupClient · ResponseBodyCache · dispatch의 RecommendationDispatcher
 * <p>워크플로우 단계: 요청 접수 -&gt; [조회 · 본문 조회 · (미스면) 큐 발행] -&gt; 결과 대기 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>순서가 이 클래스의 전부입니다.</b> 조회가 큐 뒤에 있으면 히트해도 큐 발행 ·
 * 브로커 저장 · 컨슈머 폴 · 워커 슬롯이 그대로 소모돼, LLM 비용({@code K-5})만 아끼고 대기와
 * 지연({@code K-3})은 못 아낍니다. 이 계층의 절감분이 {@code recommendation.cache.queue.skipped}
 * 입니다 (ADR-012, ARCHITECTURE.md 8절).
 *
 * <p>BUSINESS: <b>호출자 스레드를 붙잡지 않습니다.</b> 서블릿 스레드는 {@link #submit}이 돌려준
 * 대기 객체로 곧바로 반납되고, 조회는 별도 실행기에서 돕니다. {@code get()} · {@code join()} ·
 * {@code await()}를 쓰지 않는다는 조건은 리뷰 관행이 아니라 테스트입니다 —
 * {@code ArchitectureBoundaryTest}의 {@code cacheLookupDoesNotBlockOnTheResult}
 * (ADR-011, contracts/queue.md 8절). <b>캐시를 넣느라 방금 반납한 스레드를 다시 잡으면 아무것도
 * 얻지 못합니다.</b>
 *
 * <p>BUSINESS: <b>어느 갈래로 새도 큐로 갑니다.</b> 조회 실패 · 타임아웃 · {@code 5xx} ·
 * {@code 400} · 조회 슬롯 포화 · "히트인데 본문이 없음"이 전부 미스입니다(fail-open).
 * 캐시가 죽어도 서비스는 살아야 합니다 (ADR-012 결정 5번, contracts/cache-lookup.md 5절).
 *
 * <p>NOTE: <b>대기 레지스트리를 여기서 건드리지 않습니다.</b> 등록은 여전히 구현체가 발행
 * 직전에 하고(contracts/queue.md 1절), 히트한 요청은 큐를 타지 않으므로 등록할 것이 없습니다.
 * 그래서 {@code recommendation.pending}은 <b>큐를 기다리는 요청만</b> 셉니다 — 조회 중인 요청이
 * 섞이면 누수 지표로서의 의미가 흐려집니다.
 *
 * <p>NOTE: 서블릿 타입을 모릅니다. {@code DeferredResult}로의 변환은 여전히
 * {@code web/RecommendationDeferredResults} 한 곳입니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CacheFirstRecommendationGateway {

    /** {@link RecommendationMetricNames#CACHE_PATH}의 태그 값입니다. 나누는 축은 "큐를 탔는가"입니다. */
    static final String PATH_HIT = "hit";

    static final String PATH_MISS = "miss";

    private static final Logger log = LoggerFactory.getLogger(CacheFirstRecommendationGateway.class);

    private final CacheLookupClient lookup;
    private final ResponseBodyCache responses;
    private final RecommendationDispatcher dispatcher;
    private final Executor lookups;
    private final boolean enabled;
    private final MeterRegistry registry;
    private final Counter queueSkipped;

    public CacheFirstRecommendationGateway(
            CacheLookupClient lookup,
            ResponseBodyCache responses,
            RecommendationDispatcher dispatcher,
            Executor lookups,
            boolean enabled,
            MeterRegistry registry) {
        this.lookup = lookup;
        this.responses = responses;
        this.dispatcher = dispatcher;
        this.lookups = lookups;
        this.enabled = enabled;
        this.registry = registry;
        this.queueSkipped = Counter.builder(RecommendationMetricNames.CACHE_QUEUE_SKIPPED)
                .description("히트로 큐 발행이 일어나지 않은 수. 이 계층의 절감분이다")
                .register(registry);
        // 트래픽이 없어도 이름이 나와야 한다 — "0이었다"와 "재지 않았다"를 구분하는 조건이다.
        this.queueSkipped.increment(0);
        pathTimer(PATH_HIT);
        pathTimer(PATH_MISS);
    }

    /**
     * 요청 하나를 받아 <b>캐시 먼저, 없으면 큐</b>로 보내는 단계입니다. 여기서 돌아가는 즉시
     * 호출자는 스레드를 반납합니다.
     *
     * @param command 발행 후보. 조회에는 {@code correlationId}와 {@code query}만 나간다
     * @return 결과가 채워질 대기 객체. 히트면 큐를 타지 않고 완료되고, 그 밖에는 큐가 돌려준
     *     대기 객체의 결과가 그대로 옮겨진다 — 큐 포화의 예외 완료도 포함이다
     */
    public CompletableFuture<RecommendationResult> submit(RecommendationCommand command) {
        Objects.requireNonNull(command, "command");
        if (!enabled) {
            // NOTE: 캐시 없는 회차다. 여기서 계측까지 건너뛰는 이유는, 꺼진 회차의 큐 왕복이
            //       `miss` 응답시간으로 집계되면 "캐시가 있어서 빨라졌다"의 대조군이 오염되기
            //       때문이다. 무슨 값으로 돌았는지는 설정이 말한다.
            return dispatcher.dispatch(command);
        }

        Timer.Sample sample = Timer.start(registry);
        CompletableFuture<RecommendationResult> answer = new CompletableFuture<>();
        try {
            lookups.execute(() -> resolve(command, answer, sample));
        } catch (RejectedExecutionException e) {
            // BUSINESS: 조회 슬롯이 포화하면 캐시를 건너뛴다. 여기서 호출자를 붙잡으면
            //           백프레셔가 스레드 점유로 되돌아와 ADR-011이 푼 상한이 다시 걸린다.
            lookup.recordSkippedBySaturation(command);
            publish(command, answer, sample);
        }
        return answer;
    }

    /** 조회 스레드에서 도는 본체입니다. <b>어느 갈래로 새도 큐로 갑니다.</b> */
    private void resolve(
            RecommendationCommand command, CompletableFuture<RecommendationResult> answer, Timer.Sample sample) {
        try {
            if (servedFromCache(command, answer, sample)) {
                return;
            }
        } catch (Exception e) {
            // NOTE: 여기서 예외를 올리면 대기 객체가 영원히 미완료로 남아 그 요청이 대기 초과로
            //       끝난다 — 캐시 때문에 저하가 나는 구성이라 fail-open이 이름만 남는다.
            log.warn("캐시 경로가 예상 못 한 예외로 끊겼다 — 미스로 흡수한다. correlationId={}", command.correlationId(), e);
        }
        publish(command, answer, sample);
    }

    /**
     * 히트면 응답 본문까지 확보해 대기 객체를 완료시킵니다.
     *
     * @return 캐시에서 응답을 내보냈으면 {@code true}. <b>{@code false}면 큐로 간다</b> — 미스
     *     판정이거나, 히트인데 본문이 없거나 만료된 경우다 (contracts/cache-lookup.md 5절)
     */
    private boolean servedFromCache(
            RecommendationCommand command, CompletableFuture<RecommendationResult> answer, Timer.Sample sample) {
        String responseKey = lookup.lookup(command).hitKey();
        if (responseKey == null) {
            return false;
        }
        Optional<CachedResponse> body = responses.find(responseKey);
        if (body.isEmpty() || body.get().answer() == null) {
            // BUSINESS: 히트로 세면 히트율이 부풀고, 실패로 끝내면 TTL 경계에서 요청이 죽는다.
            //           미스로 재분류해 큐로 보내고 별도 카운터를 올린다 (계약 5절).
            lookup.recordHitWithoutBody(command.correlationId());
            return false;
        }
        CachedResponse cached = body.get();
        queueSkipped.increment();
        sample.stop(pathTimer(PATH_HIT));
        answer.complete(new RecommendationResult(
                command.correlationId(),
                RecommendationOutcome.ANSWERED,
                cached.answer(),
                cached.items() == null ? List.of() : cached.items(),
                null));
        return true;
    }

    /** 미스 경로입니다. 큐가 돌려준 대기 객체의 결과를 <b>예외 완료까지 그대로</b> 옮깁니다. */
    private void publish(
            RecommendationCommand command, CompletableFuture<RecommendationResult> answer, Timer.Sample sample) {
        try {
            dispatcher.dispatch(command).whenComplete((result, error) -> {
                sample.stop(pathTimer(PATH_MISS));
                if (error != null) {
                    // 큐 포화(QueueSaturatedException)가 여기로 온다. 저하로 접는 것은
                    // web/RecommendationDeferredResults의 책임이라 모양을 바꾸지 않는다.
                    answer.completeExceptionally(error);
                } else {
                    answer.complete(result);
                }
            });
        } catch (RuntimeException e) {
            sample.stop(pathTimer(PATH_MISS));
            answer.completeExceptionally(e);
        }
    }

    private Timer pathTimer(String result) {
        return Timer.builder(RecommendationMetricNames.CACHE_PATH)
                .tag(RecommendationMetricNames.TAG_RESULT, result)
                .description("캐시 계층이 본 요청 전체 소요. 히트와 미스를 합치지 않는다 (K-3)")
                .register(registry);
    }
}
