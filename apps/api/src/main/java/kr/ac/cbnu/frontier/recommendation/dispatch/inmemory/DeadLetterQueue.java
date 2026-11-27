/**
 * 이 파일은 자체 큐의 <b>실패 격리 자리</b>입니다 — 재시도까지 실패한 작업이 여기로 옵니다.
 *
 * <p>상위(호출자): 같은 패키지의 RecommendationWorkerPool(nack 경로)
 * <p>하위(협력 모듈): Micrometer MeterRegistry · observability의 RecommendationMetricNames
 * <p>워크플로우 단계: AI 호출 실패 -&gt; 1회 재시도 -&gt; [DLQ 격리 · 카운터] -&gt; 저하 응답으로 종료
 *
 * <p>BUSINESS: <b>적재 수는 {@code K-1} 에러율이 아닙니다.</b> DLQ로 간 요청은 이미
 * {@code AI_PATH_FAILED} 저하 응답으로 끝난 것이라, 에러율에 세면 장애 격리가 동작한 사실이
 * 지표상 실패로 집계됩니다. 그래서 {@code recommendation.dlq}라는 <b>별도 카운터</b>로 세고,
 * #37 리포트는 이 값을 에러율과 같은 줄에 세우지 않습니다 (contracts/queue.md 5·7절).
 *
 * <p>BUSINESS: <b>상한이 있고 넘치면 가장 오래된 것부터 버립니다.</b> 인메모리에서 상한 없는
 * 리스트는 OOM의 다른 이름이고, #27이 재려는 "자체 구현 큐의 한계"가 그런 종류의 실패로
 * 가려지면 측정 자체가 무의미해집니다. 버린 수도 로그로 남깁니다 — 조용히 버리면 상한이
 * 맞았는지를 #119에서 확인할 수 없습니다.
 *
 * <p>NOTE: 영속화도 재투입 UI도 없습니다(ADR-010이 "단순 형태만"으로 잘랐다). 인메모리 큐이고
 * 이 목록은 <b>프로세스 수명 안에서만</b> 존재합니다 — 재기동하면 사라지는 것이 정상입니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.inmemory;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import kr.ac.cbnu.frontier.observability.RecommendationMetricNames;
import kr.ac.cbnu.frontier.recommendation.dispatch.RecommendationCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DeadLetterQueue {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueue.class);

    private final int capacity;
    private final Deque<DeadLetter> entries = new ArrayDeque<>();
    private final Counter deadLettered;

    public DeadLetterQueue(int capacity, MeterRegistry meterRegistry) {
        this.capacity = capacity;
        this.deadLettered = Counter.builder(RecommendationMetricNames.DLQ)
                .tag(RecommendationMetricNames.TAG_IMPL, InMemoryRecommendationDispatcher.IMPL)
                .description("재시도까지 실패해 격리한 작업 수. K-1 에러율이 아니다")
                .register(meterRegistry);
    }

    /**
     * 실패한 작업 하나를 격리합니다. 상한을 넘으면 <b>가장 오래된 항목을 버리고</b> 넣습니다.
     *
     * @param command 재시도까지 실패한 작업. {@code correlationId}는 발행 시점 그대로입니다
     * @param cause 마지막 실패 원인. 메시지만 보관합니다 — 스택은 이미 워커가 로그로 남겼고,
     *     예외 객체를 들고 있으면 격리 목록이 그 체인만큼 메모리를 더 씁니다
     */
    public synchronized void add(RecommendationCommand command, Throwable cause) {
        if (entries.size() >= capacity) {
            DeadLetter dropped = entries.removeFirst();
            log.warn("DLQ 상한({})을 넘어 가장 오래된 항목을 버린다. correlationId={}", capacity, dropped.correlationId());
        }
        entries.addLast(new DeadLetter(command.correlationId(), command.query(), String.valueOf(cause), Instant.now()));
        deadLettered.increment();
        log.error("재시도까지 실패해 DLQ로 격리한다. correlationId={} cause={}", command.correlationId(), cause.toString());
    }

    /** 지금 격리돼 있는 항목 수입니다. 상한 동작을 테스트가 확인하는 데 씁니다. */
    public synchronized int size() {
        return entries.size();
    }

    /** 격리 목록의 복사본입니다 — 오래된 것이 앞입니다. 상한 초과 시 앞에서부터 사라집니다. */
    public synchronized List<DeadLetter> entries() {
        return List.copyOf(entries);
    }

    /**
     * 격리된 작업 하나의 기록입니다.
     *
     * <p>{@code RecommendationCommand}를 통째로 들고 있지 않은 이유는 만료 시각 같은 필드가
     * 격리 목록에서 의미를 잃기 때문입니다 — 남겨야 하는 것은 <b>무엇이 왜 실패했는가</b>입니다.
     */
    public record DeadLetter(String correlationId, String query, String cause, Instant deadLetteredAt) {}
}
