/**
 * 이 파일은 Kafka 구현체<b>에만</b> 있는 설정을 바인딩하는 프로퍼티입니다.
 *
 * <p>상위(호출자): config/DispatchConfig의 Kafka 분기({@code impl=kafka}일 때만 등록됩니다)
 * <p>하위(협력 모듈): KafkaRecommendationDispatcher · RecommendationKafkaConsumer · Spring for
 *     Apache Kafka의 ProducerFactory · ConsumerFactory
 * <p>워크플로우 단계: [앱 조립 · 프로듀서 · 컨슈머 구성] -&gt; 토픽 발행 -&gt; 컨슈머 처리 -&gt; reply 발행
 *
 * <p>BUSINESS: <b>공통 노브를 여기로 옮기지 않습니다.</b> {@code parallelism} ·
 * {@code wait-timeout} · {@code retry}는 두 구현이 <b>같은 키</b>를 읽어야 측정 회차 스크립트가
 * 하나로 유지됩니다 ({@link kr.ac.cbnu.frontier.recommendation.dispatch.DispatchProperties},
 * contracts/queue.md 6절). 여기 있는 것은 자체 큐에 대응하는 자리가 <b>없는</b> 값들뿐입니다.
 *
 * <p>BUSINESS: <b>{@code capacity}에 해당하는 키가 여기 없습니다.</b> Kafka는 로그가 디스크라
 * bounded queue와 같은 자리에서 백프레셔가 걸리지 않고, 막히는 곳은 프로듀서 버퍼입니다 —
 * {@code buffer-memory}와 {@code max-block}이 그 자리의 노브입니다 (contracts/queue.md 6절).
 * 두 구현의 백프레셔 지점이 다르다는 사실은 #38 리포트의 해석 조건입니다.
 *
 * <p>NOTE: {@code max-block}은 {@code wait-timeout}보다 짧아야 합니다. 관계 검증은 두 값을 다
 * 손에 쥔 config/DispatchConfig가 기동 시점에 합니다 — 이 타입은 반대쪽 값을 모릅니다.
 */
package kr.ac.cbnu.frontier.recommendation.dispatch.kafka;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.unit.DataSize;

@ConfigurationProperties(prefix = "recommendation.dispatch.kafka")
public record KafkaDispatchProperties(
        String bootstrapServers,
        String commandTopic,
        String replyTopic,
        String dlqTopic,
        String consumerGroup,
        DataSize bufferMemory,
        Duration maxBlock) {

    public KafkaDispatchProperties {
        requireText(bootstrapServers, "recommendation.dispatch.kafka.bootstrap-servers");
        // 토픽 자동 생성을 꺼 뒀으므로(infra/compose/docker-compose.yml) 이름이 한 글자 틀리면
        // 발행이 실패한다. 비어 있는 채로 뜨는 것보다 기동을 막는 편이 낫다.
        requireText(commandTopic, "recommendation.dispatch.kafka.command-topic");
        requireText(replyTopic, "recommendation.dispatch.kafka.reply-topic");
        // BUSINESS: DLQ가 별도 토픽이라 자체 큐의 dlq-capacity에 대응하는 상한이 없다 — 상한이
        //           디스크다(contracts/queue.md 6절). 이름이 비어 있으면 2회 실패한 작업이
        //           갈 곳이 없어 조용히 사라지고, 그 양이 #37의 입력에서 빠진다.
        requireText(dlqTopic, "recommendation.dispatch.kafka.dlq-topic");
        // 그룹이 갈리면 같은 토픽을 두 그룹이 각자 처음부터 읽는다. 회차 중에 그런 일이 생기면
        // 유료 호출이 두 배가 되고(K-5) 파티션 배분이 어긋나 K-7도 같이 흐려진다.
        requireText(consumerGroup, "recommendation.dispatch.kafka.consumer-group");
        if (bufferMemory == null || bufferMemory.toBytes() <= 0) {
            throw new IllegalStateException("recommendation.dispatch.kafka.buffer-memory 는 0보다 커야 한다");
        }
        if (maxBlock == null || maxBlock.isNegative() || maxBlock.isZero()) {
            throw new IllegalStateException("recommendation.dispatch.kafka.max-block 은 0보다 큰 기간이어야 한다");
        }
    }

    private static void requireText(String value, String key) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(key + " 가 비어 있다");
        }
    }
}
