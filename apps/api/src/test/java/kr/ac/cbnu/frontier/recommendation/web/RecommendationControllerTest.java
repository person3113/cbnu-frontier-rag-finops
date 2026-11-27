/**
 * 이 파일은 추천 엔드포인트의 HTTP 계약과 <b>서블릿 비동기 다섯 갈래</b>를 고정하는 테스트입니다.
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): RecommendationController · RecommendationDeferredResults ·
 *     RecommendationExceptionHandler · assembly
 * <p>워크플로우 단계: [요청 접수 · 검증 · 대기 · 저하 매핑 확인] -&gt; 자체 큐 연결(#27)
 *
 * <p>BUSINESS: <b>저하 셋이 {@code 200}인지를 봅니다.</b> 하나라도 {@code 5xx}로 새면 장애
 * 격리가 동작한 요청이 {@code K-1}(에러율 &lt;1%)에 섞이는데, 그 사실은 부하 측정 결과를
 * 해석할 때까지 아무 증상도 내지 않습니다 (ADR-007, contracts/recommend-public-api.md 7절).
 *
 * <p>NOTE: {@code degradedReason}이 {@code null}로 <b>존재하는지</b>까지 봅니다. 필드를
 * 생략하면 Java와 Python의 역직렬화 기본값이 갈려 같은 응답이 두 언어에서 다르게 읽힙니다
 * (contracts/recommend-public-api.md 5절).
 *
 * <p>NOTE: 큐를 목으로 세웁니다. 여기서 보는 것은 <b>대기와 반납과 저하 표기의 배선</b>이지
 * 큐 구현이 아닙니다 — 구현체별 동작은 각 구현체 테스트가 봅니다.
 *
 * <p>NOTE: <b>캐시 조회를 끄고 돕니다</b>({@code recommendation.cache.lookup.enabled=false}).
 * 켜 두면 매 요청이 뜨지 않은 AI 서버를 한 번 때린 뒤 fail-open으로 큐에 가고, 그러면 이
 * 파일의 단정이 <b>연결 실패 시간에 얹힌 채</b> 돕니다 — 캐시 갈래는
 * {@code cache/CacheFirstRecommendationGatewayTest}가 봅니다 (#142).
 */
package kr.ac.cbnu.frontier.recommendation.web;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import kr.ac.cbnu.frontier.recommendation.assembly.ContentType;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.QueueSaturatedException;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationDispatcher;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import kr.ac.cbnu.frontier.support.PostgresTestContainer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockAsyncContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest(properties = "recommendation.cache.lookup.enabled=false")
@AutoConfigureMockMvc
@Import(PostgresTestContainer.class)
class RecommendationControllerTest {

    private static final String PATH = "/api/v1/recommendations";
    private static final String QUERY = "{\"query\": \"가족이랑 주말에 갈 만한 대전 실내 여행지\"}";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private RecommendationDispatcher dispatcher;

    @Test
    void answersWithTheContractShape() throws Exception {
        completesWith(command -> new RecommendationResult(
                command.correlationId(), RecommendationOutcome.ANSWERED, "국립중앙과학관이 무난합니다.", List.of(item()), null));

        dispatched(QUERY)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("ANSWERED"))
                .andExpect(jsonPath("$.answer").isNotEmpty())
                .andExpect(jsonPath("$.items[0].contentType").value("TOURIST_SPOT"))
                // 경로는 있고 값만 null인 상태를 본다. 필드가 생략되면 hasJsonPath가 깨진다.
                .andExpect(jsonPath("$.degradedReason").hasJsonPath())
                .andExpect(jsonPath("$.degradedReason").doesNotExist())
                // meta와 correlationId는 정상 응답에 실리지 않는다 (같은 질문의 캐시 히트와
                // 미스가 다른 본문을 내면 S-06이 깨진다).
                .andExpect(jsonPath("$.meta").doesNotHaveJsonPath())
                .andExpect(jsonPath("$.correlationId").doesNotHaveJsonPath());
    }

    @Test
    void marksNoEvidenceAsSomethingOtherThanDegraded() throws Exception {
        completesWith(command -> new RecommendationResult(
                command.correlationId(), RecommendationOutcome.NO_EVIDENCE, null, List.of(), null));

        // S-03이다. 검색은 했는데 근거가 없었던 것이라 저하가 아니고 degradedReason이 없다 —
        // 이 구분이 없으면 #37이 "큐에서 막힌 것"과 "추천할 데이터가 없는 것"을 같은 줄에 세운다.
        dispatched(QUERY)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("NO_EVIDENCE"))
                .andExpect(jsonPath("$.answer").doesNotExist())
                .andExpect(jsonPath("$.items").isEmpty())
                .andExpect(jsonPath("$.degradedReason").doesNotExist());
    }

    @Test
    void keepsTheEvidenceWhenOnlyTheAnswerFailed() throws Exception {
        completesWith(command -> new RecommendationResult(
                command.correlationId(),
                RecommendationOutcome.DEGRADED,
                null,
                List.of(item()),
                DegradedReason.AI_PATH_FAILED));

        // S-04가 정한 "답변만 포기하고 근거는 내보낸다"가 여기다.
        dispatched(QUERY)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("DEGRADED"))
                .andExpect(jsonPath("$.degradedReason").value("AI_PATH_FAILED"))
                .andExpect(jsonPath("$.items").isNotEmpty());
    }

    @Test
    void degradesWithoutEvidenceWhenBackpressureRejectedTheJob() throws Exception {
        when(dispatcher.dispatch(any()))
                .thenReturn(CompletableFuture.failedFuture(new QueueSaturatedException("큐가 가득 찼다")));

        // 큐를 못 지나간 요청이라 Spring 손에 근거 항목이 없다 (ADR-011).
        dispatched(QUERY)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("DEGRADED"))
                .andExpect(jsonPath("$.degradedReason").value("QUEUE_SATURATED"))
                .andExpect(jsonPath("$.items").isEmpty());
    }

    @Test
    void degradesInsteadOfLettingTheAsyncTimeoutEscapeAsAnError() throws Exception {
        // 결과가 끝내 오지 않는 요청이다. 대기 객체를 완료시키지 않고 타임아웃만 발동시킨다.
        when(dispatcher.dispatch(any())).thenReturn(new CompletableFuture<>());

        MvcResult started = mockMvc.perform(jsonRequest(QUERY))
                .andExpect(request().asyncStarted())
                .andReturn();
        fireAsyncTimeout(started);

        // AsyncRequestTimeoutException이 새면 격리가 동작한 요청이 K-1에 섞인다 (ADR-007).
        mockMvc.perform(asyncDispatch(started))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("DEGRADED"))
                .andExpect(jsonPath("$.degradedReason").value("WAIT_TIMEOUT"))
                .andExpect(jsonPath("$.items").isEmpty());
    }

    @Test
    void rejectsQueryLongerThanTheContractLimit() throws Exception {
        String tooLong = "가".repeat(RecommendationRequest.MAX_QUERY_LENGTH + 1);

        mockMvc.perform(jsonRequest("{\"query\": \"" + tooLong + "\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("QUERY_TOO_LONG"))
                .andExpect(jsonPath("$.error.correlationId").isNotEmpty());
    }

    @Test
    void acceptsQueryExactlyAtTheContractLimit() throws Exception {
        answersAnything();
        String atLimit = "가".repeat(RecommendationRequest.MAX_QUERY_LENGTH);

        dispatched("{\"query\": \"" + atLimit + "\"}").andExpect(status().isOk());
    }

    @Test
    void rejectsBlankQuery() throws Exception {
        mockMvc.perform(jsonRequest("{\"query\": \"   \"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }

    @Test
    void rejectsMissingQuery() throws Exception {
        mockMvc.perform(jsonRequest("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }

    @Test
    void rejectsMalformedJson() throws Exception {
        mockMvc.perform(jsonRequest("{\"query\":"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error.code").value("INVALID_REQUEST"));
    }

    @Test
    void ignoresUnknownFieldsInsteadOfRejecting() throws Exception {
        answersAnything();

        // 여기서 400을 내면 클라이언트가 필드 하나를 잘못 붙였을 때 그 요청이 K-1에 섞인다
        // (contracts/recommend-public-api.md 3절).
        dispatched("{\"query\": \"대전 실내 여행지\", \"topK\": 10, \"userId\": \"u-1\"}")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("ANSWERED"));
    }

    /** 요청을 보내고 비동기 결과가 기록될 때까지 두 번의 디스패치를 이어 붙입니다. */
    private ResultActions dispatched(String body) throws Exception {
        MvcResult started = mockMvc.perform(jsonRequest(body))
                .andExpect(request().asyncStarted())
                .andReturn();
        return mockMvc.perform(asyncDispatch(started));
    }

    /**
     * 서블릿 컨테이너 대신 대기 타임아웃을 발동시킵니다.
     *
     * <p>MockMvc에는 비동기 타임아웃을 재는 타이머가 없어 {@code DeferredResult}의 제한 시간이
     * 저절로 터지지 않습니다. 컨테이너가 부르는 것과 <b>같은 콜백</b>을 직접 불러, 5초를
     * 기다리는 대신 그 경로만 재현합니다.
     */
    private static void fireAsyncTimeout(MvcResult started) throws Exception {
        MockAsyncContext context = (MockAsyncContext) started.getRequest().getAsyncContext();
        for (AsyncListener listener : List.copyOf(context.getListeners())) {
            listener.onTimeout(new AsyncEvent(context, context.getRequest(), context.getResponse()));
        }
    }

    private void completesWith(Function<RecommendationCommand, RecommendationResult> mapper) {
        when(dispatcher.dispatch(any()))
                .thenAnswer(invocation -> CompletableFuture.completedFuture(mapper.apply(invocation.getArgument(0))));
    }

    private void answersAnything() {
        completesWith(command -> new RecommendationResult(
                command.correlationId(), RecommendationOutcome.ANSWERED, "답변", List.of(item()), null));
    }

    private static RecommendationItem item() {
        return new RecommendationItem(
                "126508", ContentType.TOURIST_SPOT, "국립중앙과학관", "국내 최대 규모의 종합 과학관이다.", "대전광역시 유성구 대덕대로 481", null);
    }

    private static MockHttpServletRequestBuilder jsonRequest(String body) {
        return post(PATH).contentType(MediaType.APPLICATION_JSON).content(body.getBytes(StandardCharsets.UTF_8));
    }
}
