/**
 * 이 파일은 추천 API의 HTTP 경계(Controller)로, 측정 대상 경로의 입구입니다.
 *
 * <p>상위(호출자): Nginx (외부 HTTP) · nGrinder 부하 시나리오
 * <p>하위(협력 모듈): recommendation.cache의 CacheFirstRecommendationGateway ·
 * RecommendationDeferredResults
 * <p>워크플로우 단계: [요청 접수 · 검증 · 캐시 조회 위임 · 스레드 반납] -> 결과 대기 -> 응답 조립
 *
 * <p>NOTE: 인증이 필요 없습니다({@code permitAll}). {@code Authorization} 헤더가 와도 읽지
 * 않습니다 — 추천 응답이 질문만의 함수여야 캐시 키가 성립합니다 (ADR-008, {@code S-06}).
 * 필터체인은 이 경로에 걸려 있지 않습니다 — {@code config.SecurityConfig}가
 * {@code securityMatcher}로 인증 경로만 대상으로 좁혔고, 그 사실은
 * {@code config.AuthBoundaryTest}가 실제 필터 목록으로 확인합니다 (#107).
 *
 * <p>NOTE: 비동기 접수 API가 아닙니다. {@code 202} + 폴링으로 나누면 K-1~K-3이 잴 대상이
 * 사라집니다. 큐는 이 응답 안쪽에 있고 밖으로 드러나지 않습니다
 * (contracts/recommend-public-api.md 1절).
 *
 * <p>BUSINESS: <b>호출 순서가 결정 사항입니다</b> — ① {@code correlationId} 생성
 * ② 대기 레지스트리 등록 ③ 큐 발행 ④ {@code DeferredResult} 반환. 등록이 발행보다 먼저여야
 * 아주 빨리 처리된 결과가 도착했을 때 받을 대기 객체가 있습니다. ①은
 * {@code RecommendationCommand.create(...)}가, ②③은 구현체가 발행 직전에 합니다
 * (contracts/queue.md 1절, ADR-011).
 *
 * <p>BUSINESS: <b>큐가 아니라 캐시 계층을 부릅니다.</b> 조회가 큐 <b>앞</b>이라 히트한 요청은
 * ②③을 아예 지나가지 않습니다 — 큐 뒤에 두면 LLM 비용({@code K-5})만 아끼고 대기와 지연
 * ({@code K-3})은 못 아낍니다 (ADR-012, ARCHITECTURE.md 5절). 조회는 이 메서드가 돌아간 뒤
 * 별도 스레드에서 돌고, 실패·타임아웃은 미스로 흡수돼 큐로 갑니다(fail-open).
 *
 * <p>NOTE: {@code DeferredResult}로의 변환은 이 경로에서 {@code RecommendationDeferredResults}
 * 한 곳입니다. {@code dispatch}가 서블릿 타입을 알면 큐 구현체가 웹 프레임워크에 묶여 K-7
 * 비교가 성립하지 않습니다 — 검사는 {@code ArchitectureBoundaryTest}가 합니다 (ADR-011).
 *
 * <p>NOTE: OpenAPI 애노테이션이 붙어 있는 이유는 오류 응답이 {@code @RestControllerAdvice}에서
 * 만들어지기 때문입니다(#108). springdoc은 반환 타입만 보므로, 여기 적지 않으면 계약이 정한
 * {@code 400}·{@code 500} 본문과 오류 코드 어휘가 대외 문서에서 통째로 빠집니다.
 */
package kr.ac.cbnu.frontier.recommendation.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.time.Instant;
import kr.ac.cbnu.frontier.config.OpenApiConfig;
import kr.ac.cbnu.frontier.recommendation.assembly.RecommendationResponse;
import kr.ac.cbnu.frontier.recommendation.cache.CacheFirstRecommendationGateway;
import kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.async.DeferredResult;

@RestController
@RequestMapping(path = "/api/v1/recommendations", produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = OpenApiConfig.TAG_RECOMMENDATION)
public class RecommendationController {

    private final CacheFirstRecommendationGateway recommendations;
    private final RecommendationDeferredResults deferredResults;
    private final DispatchProperties dispatch;

    public RecommendationController(
            CacheFirstRecommendationGateway recommendations,
            RecommendationDeferredResults deferredResults,
            DispatchProperties dispatch) {
        this.recommendations = recommendations;
        this.deferredResults = deferredResults;
        this.dispatch = dispatch;
    }

    /**
     * 사용자 질문 하나를 받아 추천 응답을 돌려줍니다. 전체 흐름의 첫 단계입니다.
     *
     * <p>정상 · 근거 없음 · 저하가 모두 {@code 200}입니다. 저하를 {@code 5xx}로 내보내면
     * 장애 격리가 동작한 요청이 K-1(에러율 &lt;1%)에 섞입니다 (ADR-007).
     *
     * <p>결과를 기다리는 동안 Tomcat 요청 스레드는 풀로 돌아갑니다. 연결만 열려 있고, 응답은
     * 결과가 도착한 스레드가 서블릿 재디스패치로 기록합니다 (ADR-011).
     *
     * @param request 질문 한 문장. 1~150자를 벗어나면 {@code 400}입니다
     * @return 결과가 채워질 비동기 응답. 본문 네 필드는 {@code outcome} · {@code answer} ·
     *     {@code items} · {@code degradedReason}이고, 없는 값은 {@code null}로 실립니다
     */
    @Operation(summary = "질문 하나로 추천을 받는다", description = """
                    **인증이 필요 없다** — 이 엔드포인트는 `permitAll`이고, Spring Security 필터체인 자체가
                    걸려 있지 않다. `Authorization` 헤더를 붙여도 읽지 않으며, 붙였을 때와 안 붙였을 때의
                    응답이 같다 (ADR-008, `S-06`).

                    정상 · 근거 없음 · 저하가 모두 `200`이다. 저하를 `5xx`로 내보내면 장애 격리가 동작한
                    요청이 K-1(에러율 <1%)에 섞인다 (ADR-007).
                    """)
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "정상 · 근거 없음 · 저하. 셋 다 같은 본문 모양이다"),
        @ApiResponse(
                responseCode = "400",
                description = "`INVALID_REQUEST` (필수 필드 누락 · JSON 파싱 실패 · 공백) 또는 " + "`QUERY_TOO_LONG` (150자 초과)",
                content =
                        @Content(
                                mediaType = MediaType.APPLICATION_JSON_VALUE,
                                schema = @Schema(implementation = ApiErrorResponse.class))),
        @ApiResponse(
                responseCode = "500",
                description = "`INTERNAL_ERROR`. 저하 응답은 여기가 아니라 `200`이다",
                content =
                        @Content(
                                mediaType = MediaType.APPLICATION_JSON_VALUE,
                                schema = @Schema(implementation = ApiErrorResponse.class)))
    })
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    public DeferredResult<RecommendationResponse> recommend(@Valid @RequestBody RecommendationRequest request) {
        // ① correlationId 생성 · 만료 시각 계산 — 컨슈머가 스스로 계산하게 두지 않는다
        //    (contracts/queue.md 2절). ②(레지스트리 등록)는 구현체가 발행 직전에 한다.
        //    만료 시각을 캐시 조회 앞에서 계산하는 이유는, 미스로 떨어져 큐로 갈 때 조회에 쓴
        //    시간이 예산 안에 들어 있어야 하기 때문이다 (contracts/cache-lookup.md 5절).
        RecommendationCommand command =
                RecommendationCommand.create(request.query(), Instant.now(), dispatch.waitTimeout());
        return deferredResults.from(command.correlationId(), recommendations.submit(command));
    }
}
