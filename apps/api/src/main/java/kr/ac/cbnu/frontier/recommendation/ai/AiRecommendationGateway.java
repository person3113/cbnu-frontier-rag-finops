/**
 * 이 파일은 워커가 AI 서버를 부르는 <b>유일한 진입점</b>입니다 — 구현체 셋이 이 타입 하나를
 * 주입받고, 서킷 브레이커는 이 타입의 구현으로 끼워집니다 (contracts/queue.md 11.5).
 *
 * <p>상위(호출자): 각 구현체의 워커 — inmemory(#27) · kafka(#29) · blocking(#35)
 * <p>하위(협력 모듈): AiRecommendationClient(HTTP) · CircuitBreakingAiGateway(격리 경계)
 * <p>워크플로우 단계: 큐 수신 -&gt; [서킷 판정 · AI 호출] -&gt; 대기 객체 완료 -&gt; 응답 조립
 *
 * <p>BUSINESS: <b>타입을 하나 두는 이유는 세 구현체가 같은 서킷을 지나가게 하기 위해서입니다.</b>
 * 구현체마다 다른 서킷을 두면 {@code K-7} 비교와 스레드 반납 전/후 비교(#35 arm A·B·C)의 입력이
 * 갈려, 큐 구현이 아니라 서킷 설정을 비교한 값이 됩니다 (contracts/queue.md 11.5).
 * 배선은 config/AiConfig 한 곳이고, 그 자리가 보장 수단입니다.
 *
 * <p>BUSINESS: <b>서킷이 있다고 해서 재시도 판정이 여기로 오지 않습니다.</b> 호출이 성립하지
 * 않으면 그대로 {@link AiCallFailedException}이 올라가고, 재시도할지 말지는 여전히 호출자의
 * 몫입니다 (contracts/queue.md 5절). 서킷이 바꾸는 것은 <b>열려 있을 때 호출을 아예 걸지
 * 않는다</b>는 것 하나입니다.
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import java.util.Optional;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationResult;

public interface AiRecommendationGateway {

    /**
     * 큐에서 받은 작업 하나로 AI 서버를 호출하는 단계입니다.
     *
     * @param command 큐 메시지. {@code correlationId} · {@code query} · {@code expiresAt}만 나간다
     * @return 대기 레지스트리에 넣을 결과. <b>비어 있으면 만료로 버려진 요청이다</b>.
     *     <b>서킷이 열려 있으면 HTTP를 때리지 않고</b> {@code AI_PATH_FAILED} 저하(근거 항목이
     *     빈 결과)를 그 자리에서 돌려준다 — 그 경우 예외가 아니므로 <b>호출자는 재시도하지
     *     않는다</b> (contracts/queue.md 11.2)
     * @throws AiCallFailedException 호출 자체가 성립하지 않은 경우 — 5xx · 타임아웃 · 연결 실패 ·
     *     역직렬화 실패. 호출자가 반드시 잡아 저하로 접는다 (contracts/queue.md 5절)
     */
    Optional<RecommendationResult> recommend(RecommendationCommand command);

    /**
     * 호출자가 <b>재시도까지 끝내고 포기한 시점</b>에 한 번 부릅니다 — 서킷의 실패율은 이때
     * 올라갑니다.
     *
     * <p>BUSINESS: <b>시도마다 세지 않는 이유</b>는 실패율이 실제의 두 배로 잡히기 때문입니다.
     * 자체 큐는 같은 {@code correlationId}로 1회 재시도하므로(contracts/queue.md 5절), 시도 시점에
     * 세면 실패한 요청 하나가 서킷에 둘로 잡혀 {@code failure-rate-threshold}의 의미가 설정값과
     * 달라집니다 (contracts/queue.md 11.1).
     *
     * <p>BUSINESS: <b>서킷이 열려 접은 요청에는 부르지 않습니다.</b> 호출 자체가 나가지 않았으므로
     * 실패율의 표본이 아니고, 세면 오픈이 오픈을 연장합니다. 그 건은 {@code recommendation.ai.call}의
     * {@code short_circuited}가 셉니다.
     *
     * <p>NOTE: 부르는 자리는 <b>{@code AI_PATH_FAILED} 저하를 확정하는 곳</b>입니다 — 자체 큐는
     * 재시도하지 않기로 판정한 자리(만료 폐기 · DLQ 격리), blocking 기준선은 예외를 잡는 자리.
     * 빠뜨리면 예외는 나지 않고 <b>서킷이 영영 열리지 않습니다.</b>
     *
     * @param cause 마지막으로 실패한 호출의 예외. 서킷 라이브러리의 이벤트에 그대로 실려
     *     "무엇 때문에 열렸나"가 로그에 남는다
     */
    void recordFinalFailure(AiCallFailedException cause);
}
