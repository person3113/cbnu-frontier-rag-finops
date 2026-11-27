/**
 * 이 파일은 큐 앞 조회 클라이언트가 <b>계약대로 보내고, 실패를 전부 미스로 흡수하는지</b>
 * 확인합니다 (contracts/cache-lookup.md 3·4·5절).
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): cache/CacheLookupClient · MockRestServiceServer · SimpleMeterRegistry
 * <p>워크플로우 단계: [조회 본문 · 판정 갈래 · fail-open 확인] -&gt; 큐 앞 배치(#142) -&gt; L0·L1(#71)
 *
 * <p>BUSINESS: 여기 심는 JSON은 계약 4절의 예시를 <b>그대로 옮긴 문자열</b>입니다. 코드로 만든
 * 값을 넣으면 <b>Java가 쓴 것을 Java가 읽는</b> 테스트가 되어 Python(#71)과의 스키마 합치가
 * 검증되지 않습니다 — AiRecommendationClientTest와 같은 이유입니다.
 *
 * <p>BUSINESS: 요청 본문을 <b>엄격 비교</b>합니다. 필드가 하나라도 늘면 같은 질문의 히트 여부가
 * 호출자 설정의 함수가 되어 히트율을 회차 간에 비교할 수 없는데, 그 사실은 AI 서버가 늘어난
 * 필드를 무시하는 동안 아무 증상도 내지 않습니다 (계약 3절).
 *
 * <p>NOTE: {@code l0-hit}과 {@code l1-hit}이 <b>따로 세어지는지</b>까지 봅니다. 합치면 시맨틱
 * 캐시의 기여분이 정확 일치 히트에 가려집니다 (ADR-013).
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withException;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withServerError;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.test.web.client.ResponseActions;
import org.springframework.web.client.RestClient;

class CacheLookupClientTest {

    private static final String BASE_URL = "http://ai:8000";
    private static final String CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31";
    private static final String RESPONSE_KEY = "sc-9f3c1a2e6b404f2e9d552c1f0b7a8e31";
    private static final String QUERY = "가족이랑 주말에 갈 만한 대전 실내 여행지";

    private MockRestServiceServer server;
    private MeterRegistry registry;
    private CacheLookupClient client;

    @BeforeEach
    void setUp() {
        // NOTE: bindTo(...)가 빌더에 목 요청 팩터리를 꽂으므로 순서가 중요하다 — 먼저 묶고
        //       그 다음에 build()해야 클라이언트가 목을 통해 나간다.
        RestClient.Builder builder = RestClient.builder().baseUrl(BASE_URL);
        server = MockRestServiceServer.bindTo(builder).build();
        registry = new SimpleMeterRegistry();
        client = new CacheLookupClient(builder.build(), registry);
    }

    @Test
    void sendsOnlyTheTwoContractFields() {
        expectRequest().andRespond(withSuccess(missBody(), MediaType.APPLICATION_JSON));

        client.lookup(command());

        server.verify();
    }

    @Test
    void readsAnL1HitAndItsResponseKey() {
        expectRequest().andRespond(withSuccess(l1HitBody(), MediaType.APPLICATION_JSON));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isEqualTo(RESPONSE_KEY);
        assertThat(decision.cosineDistance()).isEqualTo(0.072);
        assertThat(lookups(CacheLookupResponse.L1_HIT)).isEqualTo(1);
    }

    /**
     * {@code l0-hit}이 {@code l1-hit}과 <b>다른 줄로</b> 세어지는지 봅니다. 합치면 시맨틱 캐시가
     * 기여한 몫이 정확 일치 히트에 가려져 {@code K-5} 논지를 수치로 못 보입니다 (ADR-013).
     */
    @Test
    void keepsTheExactMatchHitApartFromTheSemanticOne() {
        expectRequest().andRespond(withSuccess(l0HitBody(), MediaType.APPLICATION_JSON));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isEqualTo(RESPONSE_KEY);
        // 임베딩을 만들지 않았으므로 null이다 (계약 4절의 값 조합 표).
        assertThat(decision.embeddingLatencyMs()).isNull();
        assertThat(lookups(CacheLookupResponse.L0_HIT)).isEqualTo(1);
        assertThat(lookups(CacheLookupResponse.L1_HIT)).isZero();
    }

    @Test
    void readsAMissAsAMiss() {
        expectRequest().andRespond(withSuccess(missBody(), MediaType.APPLICATION_JSON));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isNull();
        assertThat(lookups(CacheLookupResponse.MISS)).isEqualTo(1);
        // 판정은 받았다. fail-open 카운터는 "판정을 못 받은" 경우만 센다.
        assertThat(fallbacks(CacheLookupClient.REASON_TRANSPORT)).isZero();
    }

    /**
     * {@code 400}을 미스로 흡수하되 <b>따로 셉니다.</b> 길이 상한을 Spring 경계와 AI 서버 두
     * 곳에서 거는 구조라, 여기서 {@code 400}이 나온다는 것은 두 경계의 값이 갈렸다는 신고입니다.
     * 조용히 삼키면 증상이 "히트율이 좀 낮다"로만 보이고 그 사이 모든 요청이 큐와 LLM을 탑니다.
     */
    @Test
    void absorbsAContractViolationAsAMissButCountsItSeparately() {
        expectRequest()
                .andRespond(
                        withStatus(HttpStatus.BAD_REQUEST).body(errorBody()).contentType(MediaType.APPLICATION_JSON));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isNull();
        assertThat(decision.cacheResult()).isEqualTo(CacheLookupResponse.MISS);
        assertThat(fallbacks(CacheLookupClient.REASON_CONTRACT)).isEqualTo(1);
    }

    @Test
    void absorbsAServerErrorAsAMiss() {
        expectRequest().andRespond(withServerError());

        assertThat(client.lookup(command()).hitKey()).isNull();
        assertThat(fallbacks(CacheLookupClient.REASON_SERVER_ERROR)).isEqualTo(1);
    }

    /**
     * 호출자 타임아웃이 먼저 끊기면 응답 본문이 없어, {@code lookupTimedOut}을 <b>호출자가 직접
     * 기록합니다</b> (계약 5절). 이 값이 없으면 히트율 하락이 질의 분포 탓인지 포화 탓인지
     * 구분할 수 없습니다.
     */
    @Test
    void absorbsATimeoutAsAMissAndMarksItAsOne() {
        expectRequest().andRespond(withException(new SocketTimeoutException("read timed out")));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isNull();
        assertThat(decision.lookupTimedOut()).isTrue();
        assertThat(fallbacks(CacheLookupClient.REASON_TIMEOUT)).isEqualTo(1);
    }

    /** 연결 자체가 안 되는 경우입니다. AI 서버가 아직 없는 구간(#71 이전)이 여기로 옵니다. */
    @Test
    void absorbsATransportFailureAsAMiss() {
        expectRequest().andRespond(withException(new java.net.ConnectException("connection refused")));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isNull();
        // 타임아웃이 아니다 — 둘을 섞으면 포화 판정의 근거가 흐려진다.
        assertThat(decision.lookupTimedOut()).isFalse();
        assertThat(fallbacks(CacheLookupClient.REASON_TRANSPORT)).isEqualTo(1);
    }

    /**
     * 계약에 없는 판정 값이 오면 미스로 접습니다. 접지 않으면 AI 서버가 오타 하나를 낸 날
     * 태그 카디널리티가 열리고, enum으로 뒀다면 그 요청이 예외 경로로 갑니다.
     */
    @Test
    void foldsAnUnknownVerdictIntoAMiss() {
        expectRequest()
                .andRespond(withSuccess("""
                        {"correlationId": "%s", "cacheResult": "l2-hit", "responseKey": "%s",
                         "embeddingLatencyMs": 38, "lookupLatencyMs": 44, "cosineDistance": 0.072,
                         "lookupTimedOut": false}
                        """.formatted(CORRELATION_ID, RESPONSE_KEY), MediaType.APPLICATION_JSON));

        CacheLookupResponse decision = client.lookup(command());

        assertThat(decision.hitKey()).isNull();
        assertThat(decision.resultTag()).isEqualTo(CacheLookupResponse.MISS);
    }

    /**
     * 판정은 히트인데 키가 없는 응답입니다. 계약상 나오지 않아야 하지만, 나왔을 때 큐로 보내는
     * 편이 {@code NullPointerException}으로 요청을 죽이는 것보다 낫습니다 (ADR-012 결정 5번).
     */
    @Test
    void treatsAHitWithoutAKeyAsAMiss() {
        expectRequest().andRespond(withSuccess("""
                        {"correlationId": "%s", "cacheResult": "l1-hit", "responseKey": null,
                         "embeddingLatencyMs": 38, "lookupLatencyMs": 44, "cosineDistance": 0.072,
                         "lookupTimedOut": false}
                        """.formatted(CORRELATION_ID), MediaType.APPLICATION_JSON));

        assertThat(client.lookup(command()).hitKey()).isNull();
    }

    /**
     * 트래픽이 없어도 이름이 나와야 합니다. 장애가 나야 값이 붙는 지표라, 기동 시점에 등록해
     * 두지 않으면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분되지 않습니다.
     */
    @Test
    void registersEveryNameBeforeAnyTrafficArrives() {
        MeterRegistry fresh = new SimpleMeterRegistry();
        new CacheLookupClient(RestClient.builder().baseUrl(BASE_URL).build(), fresh);

        assertThat(fresh.find(RecommendationMetricNames.CACHE_LOOKUP).timers()).hasSize(3);
        assertThat(fresh.find(RecommendationMetricNames.CACHE_FALLBACK).counters())
                .hasSize(6);
    }

    /**
     * 로그의 {@code queryDigest}는 측정 쪽({@code scripts/measure/cache_timeline.py})이 질의 세트를
     * 같은 식으로 해시해 맞춰 봅니다(#357). 기대값은 Python {@code hashlib.sha256}으로 낸 값이라,
     * 한쪽 식이 바뀌면 여기서 먼저 깨집니다.
     */
    @Test
    void digestsTheRawQueryTheSameWayTheMeasurementSideDoes() {
        assertThat(CacheLookupClient.queryDigest("청주 관광지 추천")).isEqualTo("045fa29c5c06");
    }

    private ResponseActions expectRequest() {
        return server.expect(requestTo(BASE_URL + CacheLookupClient.PATH))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().json("""
                                {"correlationId": "%s", "query": "%s"}
                                """.formatted(CORRELATION_ID, QUERY), JsonCompareMode.STRICT));
    }

    private RecommendationCommand command() {
        return new RecommendationCommand(
                CORRELATION_ID, QUERY, Instant.now(), Instant.now().plus(Duration.ofSeconds(5)));
    }

    private double lookups(String result) {
        return registry.find(RecommendationMetricNames.CACHE_LOOKUP)
                .tag(RecommendationMetricNames.TAG_RESULT, result)
                .timer()
                .count();
    }

    private double fallbacks(String reason) {
        return registry.find(RecommendationMetricNames.CACHE_FALLBACK)
                .tag(RecommendationMetricNames.TAG_REASON, reason)
                .counter()
                .count();
    }

    /** 계약 4절의 예시 그대로입니다. */
    private static String l1HitBody() {
        return """
                {
                  "correlationId": "%s",
                  "cacheResult": "l1-hit",
                  "responseKey": "%s",
                  "embeddingLatencyMs": 38,
                  "lookupLatencyMs": 44,
                  "cosineDistance": 0.072,
                  "lookupTimedOut": false
                }
                """.formatted(CORRELATION_ID, RESPONSE_KEY);
    }

    /** 계약 4절 값 조합 표의 {@code l0-hit} 행 — 임베딩도 거리도 {@code null}입니다. */
    private static String l0HitBody() {
        return """
                {
                  "correlationId": "%s",
                  "cacheResult": "l0-hit",
                  "responseKey": "%s",
                  "embeddingLatencyMs": null,
                  "lookupLatencyMs": 3,
                  "cosineDistance": null,
                  "lookupTimedOut": false
                }
                """.formatted(CORRELATION_ID, RESPONSE_KEY);
    }

    private static String missBody() {
        return """
                {
                  "correlationId": "%s",
                  "cacheResult": "miss",
                  "responseKey": null,
                  "embeddingLatencyMs": 41,
                  "lookupLatencyMs": 52,
                  "cosineDistance": 0.318,
                  "lookupTimedOut": false
                }
                """.formatted(CORRELATION_ID);
    }

    /** 계약 6절의 오류 본문입니다. */
    private static String errorBody() {
        return """
                {
                  "error": {
                    "code": "QUERY_TOO_LONG",
                    "message": "query must be 1..150 characters",
                    "correlationId": "%s"
                  }
                }
                """.formatted(CORRELATION_ID);
    }
}
