/**
 * 이 파일은 <b>AI 호출 자체가 성립하지 않았다</b>는 신호입니다 — 5xx · 타임아웃 · 연결 실패 ·
 * 역직렬화 실패가 여기로 접힙니다.
 *
 * <p>상위(호출자): recommendation.ai의 AiRecommendationClient가 던짐
 * <p>하위(협력 모듈): 없음 (신호 타입)
 * <p>워크플로우 단계: AI 호출 실패 -&gt; [실패 신호] -&gt; 재시도 판정(자체 큐 워커) 또는 즉시 저하(blocking)
 *
 * <p>BUSINESS: <b>재시도 대상의 경계가 이 타입입니다.</b> AI 서버가 {@code 200}으로 준
 * {@code DEGRADED}는 실패가 아니라 정상 결과라 이 예외로 오지 않습니다 — 넓게 잡으면 장애 중에
 * 유료 호출이 두 배가 됩니다 ({@code K-5}, contracts/queue.md 5절).
 *
 * <p>BUSINESS: <b>타임아웃인지를 같이 나릅니다</b>(#241). 타임아웃은 {@code ai-request-timeout}(4초)을
 * 다 쓴 실패라, 대기 예산(5초) 안에 재시도가 끝날 자리가 남지 않습니다. 그래서 재시도 판정이
 * 원인을 봐야 하고, 원인을 나누는 자리를 호출자마다 두면 두 구현체의 판정이 갈리므로 여기서 한 번
 * 정합니다 (contracts/queue.md 5절).
 *
 * <p>NOTE: <b>이 예외가 요청 경로 밖으로 새어 나가면 안 됩니다.</b> 새면 그 요청이 {@code K-1}
 * (에러율 &lt;1%)에 실패로 섞여 장애 격리가 동작한 것이 지표상 실패로 집계됩니다. 잡아서
 * {@code AI_PATH_FAILED} 저하로 접는 자리는 호출자 둘뿐입니다 —
 * {@code RecommendationWorkerPool}(재시도 뒤)과 {@code BlockingRecommendationDispatcher}(즉시)
 * (ADR-007, contracts/recommend-api.md 10절).
 */
package kr.ac.cbnu.frontier.recommendation.ai;

import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.util.concurrent.TimeoutException;

public class AiCallFailedException extends RuntimeException {

    /** 원인 사슬을 따라 내려갈 최대 깊이입니다. 순환하는 사슬에서 멈추기 위한 상한입니다. */
    private static final int MAX_CAUSE_DEPTH = 16;

    private final boolean timedOut;

    public AiCallFailedException(String message, Throwable cause) {
        super(message, cause);
        this.timedOut = causedByTimeout(cause);
    }

    /**
     * 호출이 제한 시간에 걸려 실패했는지입니다 — 연결 · 읽기 타임아웃 모두 해당합니다.
     *
     * @return {@code true}면 재시도하지 않는다 (contracts/queue.md 5절)
     */
    public boolean timedOut() {
        return timedOut;
    }

    /**
     * 원인 사슬에 타임아웃이 있는지 봅니다.
     *
     * <p>NOTE: 타입이 셋인 이유는 경로마다 다른 타입이 오기 때문이다 — 운영 HTTP 클라이언트
     * ({@code JdkClientHttpRequestFactory})는 {@link HttpTimeoutException}(연결 타임아웃은 그 하위
     * 타입), 테스트의 목 서버는 {@link SocketTimeoutException}, 비동기 대기는 {@link TimeoutException}이다.
     * RestClient가 {@code ResourceAccessException}으로 한 번 감싸므로 맨 위만 보면 놓친다.
     */
    private static boolean causedByTimeout(Throwable cause) {
        Throwable current = cause;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (current instanceof HttpTimeoutException
                    || current instanceof SocketTimeoutException
                    || current instanceof TimeoutException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
