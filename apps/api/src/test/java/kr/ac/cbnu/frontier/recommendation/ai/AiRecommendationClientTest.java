/**
 * 이 파일은 AI 호출 클라이언트가 <b>계약대로 보내고, 여섯 갈래를 계약대로 접는지</b> 확인합니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): recommendation.ai의 AiRecommendationClient · MockRestServiceServer
 * <p>워크플로우 단계: [요청 본문 · 여섯 응답 갈래 확인] -&gt; 워커 구현(#27 · #29)
 *
 * <p>BUSINESS: 내부 DTO를 계약 스키마에 <b>손으로</b> 맞춘 코드라, 어긋나면 컴파일이 아니라
 * 런타임에 드러납니다. 그래서 여기 심는 JSON은 contracts/recommend-api.md 5절의 예시를 그대로
 * 옮긴 문자열입니다 — 코드로 만든 값을 넣으면 <b>Java가 쓴 것을 Java가 읽는</b> 테스트가 되어
 * Python(#88)과의 스키마 합치가 검증되지 않습니다.
 *
 * <p>BUSINESS: 요청 본문을 <b>엄격 비교</b>합니다. 필드가 하나라도 늘면 캐시 키가 갈라져
 * {@code S-06}이 깨지는데, 그 사실은 늘어난 필드를 AI 서버가 무시하는 동안 아무 증상도 내지
 * 않습니다 (contracts/recommend-api.md 3절).
 *
 * <p>NOTE: 실제 LLM을 때리지 않습니다. 종단 확인은 AI 서버의 스텁 프로바이더(#86)로 돕니다.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withException;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withServerError;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import kr.ac.cbnu.frontier.recommendation.assembly.ContentType;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.test.web.client.ResponseActions;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

class AiRecommendationClientTest {

    private static final String BASE_URL = "http://ai:8000";
    private static final String CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31";
    private static final Instant EXPIRES_AT = Instant.parse("2026-11-01T12:00:03.500Z");

    private MockRestServiceServer server;
    private AiRecommendationClient client;

    @BeforeEach
    void setUp() {
        // NOTE: bindTo(...)가 빌더에 목 요청 팩터리를 꽂으므로 순서가 중요하다 — 먼저 묶고
        //       그 다음에 build()해야 클라이언트가 목을 통해 나간다.
        RestClient.Builder builder = RestClient.builder().baseUrl(BASE_URL);
        server = MockRestServiceServer.bindTo(builder).build();
        client = new AiRecommendationClient(builder.build());
    }

    @Test
    void sendsOnlyTheThreeContractFields() {
        expectRequest().andRespond(withSuccess(answeredBody(), MediaType.APPLICATION_JSON));

        client.recommend(command());

        server.verify();
    }

    @Test
    void mapsAnsweredWithItsEvidence() {
        expectRequest().andRespond(withSuccess(answeredBody(), MediaType.APPLICATION_JSON));

        RecommendationResult result = recommended();

        assertThat(result.correlationId()).isEqualTo(CORRELATION_ID);
        assertThat(result.outcome()).isEqualTo(RecommendationOutcome.ANSWERED);
        assertThat(result.answer()).contains("국립중앙과학관");
        assertThat(result.items()).hasSize(1);
        assertThat(result.items().getFirst().contentType()).isEqualTo(ContentType.TOURIST_SPOT);
        // 청크 원문 그대로여야 S-02의 검증("답변에 나온 이름이 items에 있는가")에 대조할 원본이 남는다.
        assertThat(result.items().getFirst().description()).contains("1990년");
        assertThat(result.degradedReason()).isNull();
    }

    @Test
    void doesNotTreatNoEvidenceAsDegraded() {
        expectRequest().andRespond(withSuccess(noEvidenceBody(), MediaType.APPLICATION_JSON));

        RecommendationResult result = recommended();

        assertThat(result.outcome()).isEqualTo(RecommendationOutcome.NO_EVIDENCE);
        // BUSINESS: 검색은 했는데 근거가 없었던 것이라 저하가 아니다 (S-03). 이 단언이 깨지면
        //           #37이 "큐에서 막힌 것"과 "추천할 데이터가 없는 것"을 같은 줄에 세운다.
        assertThat(result.degradedReason()).isNull();
        assertThat(result.answer()).isNull();
        assertThat(result.items()).isEmpty();
    }

    @Test
    void keepsTheEvidenceOfADegradedTwoHundred() {
        expectRequest().andRespond(withSuccess(degradedBody(), MediaType.APPLICATION_JSON));

        RecommendationResult result = recommended();

        assertThat(result.outcome()).isEqualTo(RecommendationOutcome.DEGRADED);
        assertThat(result.degradedReason()).isEqualTo(DegradedReason.AI_PATH_FAILED);
        // 200으로 온 저하는 검색이 끝난 뒤 생성만 실패한 것이라 근거가 손에 있다 (계약 10절).
        assertThat(result.items()).hasSize(1);
        assertThat(result.answer()).isNull();
    }

    @Test
    void makesNoResultWhenTheRequestWasDiscarded() {
        expectRequest().andRespond(withStatus(HttpStatus.NO_CONTENT));

        // BUSINESS: 만료로 버려진 요청이다. 이미 응답이 나가고 레지스트리에서 제거됐으므로
        //           결과를 만들면 넣을 곳이 없다 (contracts/queue.md 4절).
        assertThat(client.recommend(command())).isEmpty();
    }

    @Test
    void raisesAServerErrorSoThatTheCallerCanDecideWhetherToRetry() {
        expectRequest().andRespond(withServerError());

        // BUSINESS: 여기서 저하로 접으면 워커가 "실패했다"는 사실 자체를 볼 수 없어 재시도
        //           판정이 불가능하다. 접는 자리는 호출자다 (#132, contracts/queue.md 5절).
        assertThatThrownBy(() -> client.recommend(command()))
                .isInstanceOfSatisfying(AiCallFailedException.class, e -> assertThat(e.timedOut())
                        .isFalse());
    }

    @Test
    void raisesATimeoutTheSameWayBecauseTheCallDidNotHappen() {
        expectRequest().andRespond(withException(new SocketTimeoutException("read timed out")));

        // BUSINESS: 타임아웃이라는 사실이 RestClient의 감싸기를 지나 살아남아야 한다. 잃으면 워커가
        //           4초를 다 쓴 호출을 남은 1초에 다시 걸어 사유가 WAIT_TIMEOUT으로 뒤집힌다 (#241).
        assertThatThrownBy(() -> client.recommend(command()))
                .isInstanceOfSatisfying(AiCallFailedException.class, e -> assertThat(e.timedOut())
                        .isTrue());
    }

    @Test
    void recognisesTheTimeoutTypeTheProductionHttpClientRaises() {
        // 운영 경로(JdkClientHttpRequestFactory)는 목 서버와 다른 타입을 낸다. 연결 타임아웃은
        // 이 타입의 하위 타입이라 같이 잡힌다.
        AiCallFailedException failed = new AiCallFailedException(
                "AI 호출 실패", new ResourceAccessException("I/O error", new HttpTimeoutException("request timed out")));

        assertThat(failed.timedOut()).isTrue();
    }

    private ResponseActions expectRequest() {
        return server.expect(requestTo(BASE_URL + AiRecommendationClient.PATH))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().json(expectedRequestBody(), JsonCompareMode.STRICT));
    }

    private RecommendationResult recommended() {
        Optional<RecommendationResult> result = client.recommend(command());
        assertThat(result).isPresent();
        return result.orElseThrow();
    }

    private RecommendationCommand command() {
        return new RecommendationCommand(
                CORRELATION_ID, "가족이랑 주말에 갈 만한 대전 실내 여행지", EXPIRES_AT.minus(Duration.ofSeconds(5)), EXPIRES_AT);
    }

    /** contracts/recommend-api.md 3절의 요청 예시 그대로입니다. 필드가 늘면 이 비교가 깨집니다. */
    private String expectedRequestBody() {
        return """
                {
                  "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
                  "query": "가족이랑 주말에 갈 만한 대전 실내 여행지",
                  "expiresAt": "2026-11-01T12:00:03.500Z"
                }
                """;
    }

    /** contracts/recommend-api.md 5절의 응답 예시 그대로입니다. */
    private String answeredBody() {
        return """
                {
                  "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
                  "outcome": "ANSWERED",
                  "answer": "대전 실내라면 국립중앙과학관이 무난합니다. ...",
                  "items": [
                    {
                      "contentId": "126508",
                      "contentType": "TOURIST_SPOT",
                      "title": "국립중앙과학관",
                      "description": "국립중앙과학관은 1990년 개관한 국내 최대 규모의 종합과학관이다.",
                      "address": "대전광역시 유성구 대덕대로 481",
                      "eventPeriod": null
                    }
                  ],
                  "degradedReason": null,
                  "meta": {
                    "provider": "gemini",
                    "model": "gemini-3.5-flash-lite",
                    "inputTokens": 2431,
                    "outputTokens": 218,
                    "promptVersion": "p1",
                    "fallbackUsed": false,
                    "retrievedCount": 5,
                    "searchLatencyMs": 41,
                    "llmLatencyMs": 1180
                  }
                }
                """;
    }

    /** 계약 7절의 {@code NO_EVIDENCE} 행입니다 — LLM 호출이 없어 {@code meta}가 비어 있습니다. */
    private String noEvidenceBody() {
        return """
                {
                  "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
                  "outcome": "NO_EVIDENCE",
                  "answer": null,
                  "items": [],
                  "degradedReason": null,
                  "meta": {
                    "provider": null,
                    "model": null,
                    "inputTokens": null,
                    "outputTokens": null,
                    "promptVersion": "p1",
                    "fallbackUsed": false,
                    "retrievedCount": 0,
                    "searchLatencyMs": 38,
                    "llmLatencyMs": null
                  }
                }
                """;
    }

    /** 계약 7절의 {@code DEGRADED} 행입니다 — 검색은 됐고 생성만 실패했습니다. */
    private String degradedBody() {
        return """
                {
                  "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
                  "outcome": "DEGRADED",
                  "answer": null,
                  "items": [
                    {
                      "contentId": "126508",
                      "contentType": "TOURIST_SPOT",
                      "title": "국립중앙과학관",
                      "description": "국립중앙과학관은 1990년 개관한 국내 최대 규모의 종합과학관이다.",
                      "address": "대전광역시 유성구 대덕대로 481",
                      "eventPeriod": null
                    }
                  ],
                  "degradedReason": "AI_PATH_FAILED",
                  "meta": {
                    "provider": null,
                    "model": null,
                    "inputTokens": null,
                    "outputTokens": null,
                    "promptVersion": "p1",
                    "fallbackUsed": true,
                    "retrievedCount": 5,
                    "searchLatencyMs": 44,
                    "llmLatencyMs": null
                  }
                }
                """;
    }
}
