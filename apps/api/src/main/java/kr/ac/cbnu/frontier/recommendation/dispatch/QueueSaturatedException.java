/**
 * 이 파일은 백프레셔로 큐 발행이 거부됐다는 신호입니다.
 *
 * <p>상위(호출자): 각 구현체의 발행 지점 (자체 큐의 bounded queue · Kafka 프로듀서 버퍼)
 * <p>하위(협력 모듈): 없음
 * <p>워크플로우 단계: 큐 발행 시도 -&gt; [포화 거부] -&gt; 저하 응답 조립({@code QUEUE_SATURATED})
 *
 * <p>BUSINESS: <b>이 예외를 정상 결과값으로 바꾸지 않습니다.</b> 큐가 사용자 응답 형태를 만들기
 * 시작하면 두 구현체가 각자 저하 응답을 조립하게 됩니다. 저하 표기는 {@code assembly}의
 * 책임이고, 예외 하나면 매핑이 그 한 곳에서 끝납니다 (contracts/queue.md 4절, ADR-007).
 *
 * <p>NOTE: Kafka에서도 같은 예외로 신호하지만 <b>걸리는 자리가 다릅니다</b> — 자체 큐는
 * bounded queue이고 Kafka는 프로듀서 버퍼({@code buffer.memory} · {@code max.block.ms})입니다.
 * 이 비대칭은 #29가 리포트의 해석 조건으로 적습니다 (contracts/queue.md 6절).
 */
package kr.ac.cbnu.frontier.recommendation.dispatch;

public class QueueSaturatedException extends RuntimeException {

    public QueueSaturatedException(String message) {
        super(message);
    }
}
