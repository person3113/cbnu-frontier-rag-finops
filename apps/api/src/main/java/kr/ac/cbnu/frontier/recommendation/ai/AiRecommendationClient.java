/**
 * 이 파일은 워커가 AI 서버를 호출하는 클라이언트입니다 — {@code POST /internal/recommend}.
 * ARCHITECTURE.md 3.2절 흐름의 ⑦이고, 계약은 contracts/recommend-api.md 전체입니다.
 *
 * <p>상위(호출자): 각 구현체의 워커 — inmemory(#27) · kafka(#29) · blocking(#35)
 * <p>하위(협력 모듈): FastAPI {@code /internal/recommend}(#88) · dispatch의 Command · Result
 * <p>워크플로우 단계: 큐 수신 -&gt; [AI 호출 · 결과 매핑] -&gt; 대기 객체 완료 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>호출이 성립하지 않으면 {@link AiCallFailedException}으로 올립니다</b>(#132).
 * 여기서 곧바로 저하로 접지 않는 이유는 <b>재시도할지 말지가 호출자의 판정</b>이기 때문입니다 —
 * 자체 큐 워커는 1회 재시도한 뒤 접고(contracts/queue.md 5절), 큐가 없는 blocking 기준선은
 * 그 자리에서 접습니다. 이 클래스가 접어 버리면 워커는 "실패했다"는 사실 자체를 볼 수 없습니다.
 *
 * <p>BUSINESS: <b>그래도 요청은 실패로 끝나지 않습니다.</b> 호출자 둘이 예외를 잡아
 * {@code DEGRADED} · {@code AI_PATH_FAILED}로 접습니다. 예외가 요청 경로 밖으로 새면 그 요청이
 * {@code K-1}(에러율 &lt;1%)에 섞여 <b>장애 격리가 동작한 것이 지표상 실패로 집계됩니다</b>
 * ({@code S-04}, ADR-007, contracts/recommend-api.md 10절).
 *
 * <p>BUSINESS: <b>그 저하의 근거 항목은 빕니다.</b> 검색 결과가 AI 서버 안에 있었으므로 워커
 * 손에는 아무것도 없습니다 — 같은 {@code AI_PATH_FAILED}라도 200으로 온 저하는 근거가 채워져
 * 있고 실패 뒤의 저하는 비어 있습니다 (contracts/recommend-api.md 10절).
 *
 * <p>NOTE: <b>서킷 브레이커는 이 클래스 안이 아니라 앞에 있습니다</b>(#203) —
 * {@link CircuitBreakingAiGateway}가 {@link AiRecommendationGateway}로 이 클래스를 감쌉니다.
 * 안에 넣지 않은 이유는 위의 "재시도할지 말지가 호출자의 판정"이라는 경계를 그대로 두기
 * 위해서입니다. 서킷을 끄면({@code recommendation.ai.circuit.enabled=false}) 호출자가 이 클래스를
 * 곧바로 받고, 그 구성이 #37의 대조군입니다 (contracts/queue.md 11.5).
 *
 * <p>NOTE: 호출에 거는 상한은 {@code recommendation.dispatch.ai-request-timeout}입니다. 이 클래스가
 * 새 숫자를 만들지 않고 {@code Q-8}의 하위 예산을 읽기만 하는 이유는, 값이 두 곳에서 생기면
 * 어느 쪽이 실제로 걸렸는지를 측정 회차마다 다시 확인해야 하기 때문입니다. 배선은 config/AiConfig.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import java.util.List;
import java.util.Optional;
import kr.ac.cbnu.frontier.recommendation.assembly.DegradedReason;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationItem;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationOutcome;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;

public class AiRecommendationClient implements AiRecommendationGateway {

    /** 계약이 고정한 경로입니다 (contracts/recommend-api.md 2절). 설정으로 빼지 않습니다. */
    static final String PATH = "/internal/recommend";

    private static final Logger log = LoggerFactory.getLogger(AiRecommendationClient.class);

    private final RestClient restClient;

    public AiRecommendationClient(RestClient aiRestClient) {
        this.restClient = aiRestClient;
    }

    /**
     * 큐에서 받은 작업 하나로 AI 서버를 호출하고 결과 메시지를 만드는 단계입니다.
     *
     * @param command 큐 메시지. {@code correlationId} · {@code query} · {@code expiresAt}만 나간다
     * @return 대기 레지스트리에 넣을 결과. <b>비어 있으면 만료로 버려진 요청이다</b> — 그 요청은
     *     이미 저하 응답이 나가고 레지스트리에서 제거된 상태라, 호출자는 <b>아무것도 넣지 않는다</b>
     *     (contracts/recommend-api.md 3·10절, contracts/queue.md 4절)
     * @throws AiCallFailedException 호출 자체가 성립하지 않은 경우 — 5xx · 타임아웃 · 연결 실패 ·
     *     역직렬화 실패. <b>호출자가 반드시 잡아 저하로 접는다</b>: 자체 큐 워커는 1회 재시도한
     *     뒤에, blocking 기준선은 그 자리에서 (contracts/queue.md 5절)
     */
    @Override
    public Optional<RecommendationResult> recommend(RecommendationCommand command) {
        try {
            ResponseEntity<AiRecommendationResponse> response = restClient
                    .post()
                    .uri(PATH)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(AiRecommendationRequest.of(command))
                    .retrieve()
                    .toEntity(AiRecommendationResponse.class);

            if (response.getStatusCode() == HttpStatus.NO_CONTENT) {
                // BUSINESS: 만료 가드가 발동한 것이다. 계약 위반(4xx)도 저하(200)도 아니라
                //           결과를 만들지 않는다 — 만들어 봤자 받을 대기 객체가 없다.
                log.info("만료로 버려진 요청이다 — 결과를 만들지 않는다. correlationId={}", command.correlationId());
                return Optional.empty();
            }
            AiRecommendationResponse body = response.getBody();
            if (body == null) {
                throw new IllegalStateException("200 응답에 본문이 없다 — 계약 5절 위반");
            }
            logMeasurements(command, body);
            return Optional.of(toResult(command, body));
        } catch (Exception e) {
            // NOTE: 잡는 범위가 넓은 이유는 계약이 나누는 축이 "왜 실패했나"가 아니라 "결과를
            //       만들 수 있나"이기 때문이다 — 응답 스키마가 어긋나 역직렬화가 깨진 경우도
            //       워커 손에 근거가 없다는 점에서 500과 같다. 접는 것은 호출자다.
            log.warn("AI 호출이 성립하지 않았다 — 호출자가 재시도할지 판정한다. correlationId={}", command.correlationId(), e);
            throw new AiCallFailedException("AI 호출 실패 — correlationId=" + command.correlationId(), e);
        }
    }

    /**
     * <b>아무 일도 하지 않습니다.</b> 서킷이 없는 구성에서는 실패율을 셀 대상이 없습니다.
     *
     * <p>BUSINESS: 이 자리가 비어 있는 것이 곧 "서킷 없는 경로"입니다 — #37의 대조군은 설정
     * 한 줄({@code recommendation.ai.circuit.enabled=false})로 이 클래스를 호출자에게 그대로
     * 주는 구성이고, 그때 호출자의 코드는 하나도 바뀌지 않습니다 (contracts/queue.md 11.6).
     */
    @Override
    public void recordFinalFailure(AiCallFailedException cause) {
        // 의도적으로 비어 있다. 위 주석 참고.
    }

    private RecommendationResult toResult(RecommendationCommand command, AiRecommendationResponse body) {
        // BUSINESS: 응답이 실어 온 값이 아니라 **요청의 correlationId**를 쓴다. 레지스트리 조회
        //           키라, 두 값이 갈리면 완료시킬 대기 객체를 못 찾아 요청이 대기 초과로 끝난다.
        String correlationId = command.correlationId();
        List<RecommendationItem> items = body.items() == null ? List.of() : body.items();
        return switch (body.outcome()) {
            case ANSWERED ->
                new RecommendationResult(correlationId, RecommendationOutcome.ANSWERED, body.answer(), items, null);
            // BUSINESS: 저하가 아니다. 검색은 했는데 근거가 없었던 것이라 degradedReason이
            //           없고 LLM 호출도 없었다 (S-03). 저하로 세면 #37이 "큐에서 막힌 것"과
            //           "추천할 데이터가 없는 것"을 같은 줄에 세운다.
            case NO_EVIDENCE ->
                new RecommendationResult(correlationId, RecommendationOutcome.NO_EVIDENCE, null, List.of(), null);
            // 200으로 온 저하다. 검색은 됐으므로 근거 항목이 채워져 있다.
            case DEGRADED ->
                new RecommendationResult(
                        correlationId,
                        RecommendationOutcome.DEGRADED,
                        null,
                        items,
                        body.degradedReason() == null ? DegradedReason.AI_PATH_FAILED : body.degradedReason());
        };
    }

    /**
     * 측정 필드를 <b>로그로만</b> 흘립니다 (contracts/queue.md 3절).
     *
     * <p>결과 객체에 실으면 큐 메시지가 측정값을 나르게 되고, 그 순간 두 구현체(#27 · #29)의
     * 메시지 크기가 프로바이더 응답에 따라 달라져 {@code K-7} 비교의 입력이 흔들립니다.
     */
    private void logMeasurements(RecommendationCommand command, AiRecommendationResponse body) {
        AiRecommendationResponse.Meta meta = body.meta();
        if (meta == null) {
            return;
        }
        log.info(
                "AI 호출 완료. correlationId={} outcome={} provider={} model={} inputTokens={}"
                        + " outputTokens={} promptVersion={} fallbackUsed={} retrievedCount={}"
                        + " searchLatencyMs={} llmLatencyMs={}",
                command.correlationId(),
                body.outcome(),
                meta.provider(),
                meta.model(),
                meta.inputTokens(),
                meta.outputTokens(),
                meta.promptVersion(),
                meta.fallbackUsed(),
                meta.retrievedCount(),
                meta.searchLatencyMs(),
                meta.llmLatencyMs());
    }
}
