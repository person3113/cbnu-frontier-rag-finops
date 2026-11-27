/**
 * 이 파일은 큐 <b>앞에서</b> AI 서버에 히트 여부를 묻는 클라이언트입니다 —
 * {@code POST /internal/cache/lookup}. 계약은 contracts/cache-lookup.md 전체입니다.
 *
 * <p>상위(호출자): CacheFirstRecommendationGateway (이미 서블릿 스레드를 반납한 뒤의 경로)
 * <p>하위(협력 모듈): FastAPI {@code /internal/cache/lookup}(#71) · Micrometer
 * <p>워크플로우 단계: 요청 접수 -&gt; [조회 · 판정] -&gt; 히트면 본문 조회 · 미스면 큐 발행
 *
 * <p>BUSINESS: <b>이 클래스는 예외를 올리지 않습니다.</b> 타임아웃 · 연결 실패 · {@code 4xx} ·
 * {@code 5xx}를 전부 미스로 흡수하고 큐로 보냅니다(fail-open). 캐시는 비용 절감 수단이지
 * 가용성 경로가 아니라, 캐시가 죽어도 요청은 답을 받아야 합니다 (ADR-012 결정 5번, 계약 5절).
 * {@code recommendation/ai}의 AiRecommendationClient가 <b>예외를 올리는 것과 반대</b>인데,
 * 그쪽은 실패가 곧 답변 없음이고 여기는 실패가 "모르겠다"이기 때문입니다.
 *
 * <p>BUSINESS: <b>{@code 400}을 조용히 삼키지 않습니다.</b> 길이 상한을 Spring 경계와 AI 서버
 * 두 곳에서 거는 구조라(계약 3절), 여기서 {@code 400}이 나온다는 것은 두 경계의 값이 갈렸다는
 * 신고입니다. 미스로만 흡수하면 증상이 "히트율이 좀 낮다"로만 보이고 그 사이 모든 요청이 큐와
 * LLM을 탑니다 — 절감이 아니라 손실입니다. 그래서 사유를 태그로 나눠 셉니다.
 *
 * <p>BUSINESS: <b>{@code l0-hit}과 {@code l1-hit}을 합치지 않습니다.</b> 합치면 시맨틱 캐시의
 * 기여분이 정확 일치 히트에 가려지고, 그 기여분이 {@code K-5} 논지입니다 (ADR-013).
 *
 * <p>NOTE: 호출은 <b>동기</b>지만 호출 지점이 이미 서블릿 스레드를 반납한 뒤입니다(ADR-011).
 * 요청 스레드를 다시 잡지 않게 하는 책임은 호출자에 있고, 여기서 보태는 것은 짧은 HTTP
 * 타임아웃입니다 — 값은 {@code recommendation.cache.lookup.timeout}이고 배선은 config/CacheConfig
 * 입니다. <b>초기값 300ms에는 실측 근거가 없고 확정은 #35</b>입니다 (계약 5절).
 *
 * <p>NOTE: 임베딩 모델도 Chroma 클라이언트도 여기 없습니다. 정규화 · 임베딩 · top-1 판정은
 * 전부 AI 서버 책임입니다 — 읽기까지 Java가 하면 같은 컬렉션의 벡터를 두 언어가 만들게 됩니다
 * (ADR-012 결정 4번).
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeoutException;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

public class CacheLookupClient {

    /** 계약이 고정한 경로입니다 (contracts/cache-lookup.md 2절). 설정으로 빼지 않습니다. */
    static final String PATH = "/internal/cache/lookup";

    /** 계약 위반({@code 4xx}). 두 경계의 길이 상한이 갈렸다는 신고입니다 (계약 3·5절). */
    static final String REASON_CONTRACT = "contract";

    static final String REASON_SERVER_ERROR = "server-error";
    static final String REASON_TIMEOUT = "timeout";
    static final String REASON_TRANSPORT = "transport";

    /** 조회 슬롯이 포화해 조회 자체를 건너뛴 경우입니다 — 포화하면 캐시가 조용히 꺼집니다. */
    static final String REASON_REJECTED = "rejected";

    /** 히트인데 Redis 본문이 없거나 만료됐습니다. TTL 경계에서 실제로 일어납니다 (계약 5절). */
    static final String REASON_BODY_MISSING = "body-missing";

    private static final List<String> FALLBACK_REASONS = List.of(
            REASON_CONTRACT,
            REASON_SERVER_ERROR,
            REASON_TIMEOUT,
            REASON_TRANSPORT,
            REASON_REJECTED,
            REASON_BODY_MISSING);

    /** {@link #queryDigest}가 싣는 바이트 수. 6바이트(hex 12자)면 회차 질의 1만여 개에서 충돌이 사실상 없다. */
    private static final int QUERY_DIGEST_BYTES = 6;

    private static final Logger log = LoggerFactory.getLogger(CacheLookupClient.class);

    private final RestClient restClient;
    private final MeterRegistry registry;

    public CacheLookupClient(RestClient cacheLookupRestClient, MeterRegistry registry) {
        this.restClient = cacheLookupRestClient;
        this.registry = registry;
        // NOTE: 트래픽이 없어도 이름이 나와야 한다. 장애가 나야 값이 붙는 지표라, 기동 시점에
        //       등록해 두지 않으면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분되지 않는다
        //       (contracts/queue.md 7절이 retry·dlq에 건 것과 같은 조건).
        for (String result :
                List.of(CacheLookupResponse.L0_HIT, CacheLookupResponse.L1_HIT, CacheLookupResponse.MISS)) {
            lookupTimer(result);
        }
        for (String reason : FALLBACK_REASONS) {
            fallbacks(reason).increment(0);
        }
    }

    /**
     * 질문 하나의 히트 여부를 묻는 단계입니다. <b>큐 발행보다 먼저</b> 지나갑니다.
     *
     * @param command 큐에 실릴 작업. 나가는 것은 {@code correlationId}와 {@code query} 둘뿐이다
     * @return 판정. <b>비어 있는 경우가 없다</b> — 실패 · 타임아웃 · {@code 4xx} · {@code 5xx}는
     *     전부 {@code miss}로 흡수되고, 호출자는 그 미스를 큐로 보낸다 (계약 5절)
     */
    public CacheLookupResponse lookup(RecommendationCommand command) {
        Timer.Sample sample = Timer.start(registry);
        CacheLookupResponse decision;
        try {
            CacheLookupResponse body = restClient
                    .post()
                    .uri(PATH)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(CacheLookupRequest.of(command))
                    .retrieve()
                    .body(CacheLookupResponse.class);
            // 200인데 본문이 없으면 판정이 없는 것이다. 204를 쓰지 않는다는 계약 6절의 반대편이라,
            // 여기서도 "내용 없음"을 히트로도 미스 판정으로도 읽지 않고 흡수한다.
            decision = body == null ? absorb(command, REASON_TRANSPORT, null) : body;
        } catch (RestClientResponseException e) {
            String reason = e.getStatusCode().is5xxServerError() ? REASON_SERVER_ERROR : REASON_CONTRACT;
            decision = absorb(command, reason, e);
        } catch (Exception e) {
            decision = absorb(command, isTimeout(e) ? REASON_TIMEOUT : REASON_TRANSPORT, e);
        }
        sample.stop(lookupTimer(decision.resultTag()));
        logMeasurements(command, decision);
        return decision;
    }

    /**
     * 판정은 받았지만 <b>응답 본문이 없어 미스로 재분류한</b> 경우를 셉니다 (계약 5절).
     *
     * <p>BUSINESS: 히트로 세면 히트율이 부풀고, 실패로 끝내면 TTL 경계에서 요청이 죽습니다.
     * {@code semantic_cache} 엔트리와 응답 본문의 TTL이 정확히 같은 시각에 끊기지 않으므로
     * 실제로 일어나는 상태입니다.
     */
    public void recordHitWithoutBody(String correlationId) {
        fallbacks(REASON_BODY_MISSING).increment();
        log.info("히트인데 응답 본문이 없다 — 미스로 재분류해 큐로 보낸다. correlationId={}", correlationId);
    }

    /** 조회 슬롯 포화로 조회를 건너뛴 경우를 셉니다. 포화하면 캐시가 조용히 꺼집니다 (계약 5절). */
    public void recordSkippedBySaturation(RecommendationCommand command) {
        fallbacks(REASON_REJECTED).increment();
        log.warn(
                "조회 슬롯이 포화해 캐시를 건너뛴다 — 미스로 흡수하고 큐로 보낸다. correlationId={} queryDigest={}",
                command.correlationId(),
                queryDigest(command.query()));
    }

    private CacheLookupResponse absorb(RecommendationCommand command, String reason, Exception cause) {
        fallbacks(reason).increment();
        log.warn(
                "캐시 조회가 판정을 내지 못했다 — 미스로 흡수하고 큐로 보낸다. reason={} correlationId={}",
                reason,
                command.correlationId(),
                cause);
        return CacheLookupResponse.absorbedAsMiss(command.correlationId(), REASON_TIMEOUT.equals(reason));
    }

    /**
     * 측정 필드를 <b>로그로만</b> 흘립니다 — 지표로 올리는 것은 판정과 소요 시간뿐입니다.
     *
     * <p>{@code cosineDistance}는 미스여도 실려 오고 임계값 {@code 0.15}를 확정한 근거이지만,
     * 값마다 태그가 되면 카디널리티가 열립니다. 분포는 #32가 로그에서 떴습니다 (계약 4절).
     *
     * <p>NOTE: {@code queryDigest}는 <b>같은 질의의 조회를 시간순으로 잇는 열쇠</b>입니다(#357).
     * 지표는 회차 합계뿐이라 "유사 질의가 몇 번째 요청에서 처음 미스가 됐나"를 못 냅니다.
     * 원문을 싣지 않는 이유는 로그에 사용자 문장이 그대로 쌓이지 않게 하려는 것이고, 측정 쪽은
     * 보낸 질의 세트를 같은 식으로 해시해 맞춰 봅니다.
     */
    private void logMeasurements(RecommendationCommand command, CacheLookupResponse decision) {
        log.info(
                "캐시 조회 완료. correlationId={} cacheResult={} embeddingLatencyMs={}"
                        + " lookupLatencyMs={} cosineDistance={} lookupTimedOut={} queryDigest={}",
                command.correlationId(),
                decision.cacheResult(),
                decision.embeddingLatencyMs(),
                decision.lookupLatencyMs(),
                decision.cosineDistance(),
                decision.lookupTimedOut(),
                queryDigest(command.query()));
    }

    /**
     * 질의 원문 UTF-8 바이트의 SHA-256 앞 12자(hex)입니다 — 로그 상관용이지 캐시 키가 아닙니다.
     *
     * <p>NOTE: <b>정규화하지 않습니다.</b> 캐시 키의 정규화는 AI 서버 책임이고(ADR-012 결정 4번),
     * 여기서 흉내 내면 두 언어의 규칙이 갈리는 날 조용히 다른 값이 됩니다. 보낸 문자열 그대로면
     * 측정 쪽이 질의 세트 파일만으로 같은 값을 낼 수 있습니다.
     */
    static String queryDigest(String query) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(query.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, QUERY_DIGEST_BYTES);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256은 모든 JDK가 갖춰야 하는 알고리즘이다(MessageDigest 명세). 여기 오면 런타임이 깨진 것이다.
            throw new IllegalStateException("SHA-256을 쓸 수 없다", e);
        }
    }

    private Timer lookupTimer(String result) {
        return Timer.builder(RecommendationMetricNames.CACHE_LOOKUP)
                .tag(RecommendationMetricNames.TAG_RESULT, result)
                .description("큐 앞 cache/lookup 조회. l0-hit · l1-hit · miss 를 합치지 않는다")
                .register(registry);
    }

    private Counter fallbacks(String reason) {
        return Counter.builder(RecommendationMetricNames.CACHE_FALLBACK)
                .tag(RecommendationMetricNames.TAG_REASON, reason)
                .description("판정을 못 받아 미스로 흡수하고 큐로 보낸 수. K-1 에러율이 아니다")
                .register(registry);
    }

    /**
     * 끊긴 것이 타임아웃인지 봅니다 — {@code lookupTimedOut}을 호출자가 직접 기록하는 조건입니다.
     *
     * <p>NOTE: 예외 이름이 셋인 이유는 요청 팩터리마다 다른 타입을 올리기 때문입니다. JDK
     * 클라이언트는 {@link HttpTimeoutException}, 기존 요청 팩터리는 {@link SocketTimeoutException}
     * 입니다. 하나만 보면 요청 팩터리를 바꾸는 날 <b>타임아웃이 조용히 {@code transport}로
     * 집계되고</b>, 그러면 히트율 하락이 포화 탓인지 아닌지를 구분할 수 없습니다 (계약 5절).
     */
    private static boolean isTimeout(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof HttpTimeoutException
                    || cause instanceof SocketTimeoutException
                    || cause instanceof TimeoutException) {
                return true;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return false;
    }
}
