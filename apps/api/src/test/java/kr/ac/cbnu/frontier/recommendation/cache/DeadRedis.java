/**
 * 이 파일은 <b>아무도 듣지 않는 포트</b>를 보는 Redis 연결을 만들어 주는 테스트 도우미입니다.
 *
 * <p>상위(호출자): ResponseBodyCacheTest의 fail-open 검증(전체 장애 · 노드 하나 장애)
 * <p>하위(협력 모듈): Lettuce · RedisNodes · ResponseBodyCache
 * <p>워크플로우 단계: [Redis가 없는 상황 재현] -&gt; 조회 -&gt; 미스로 끝나는지 확인
 *
 * <p>NOTE: 떠 있는 컨테이너를 멈추는 대신 죽은 주소를 쓰는 이유는, 같은 컨테이너를 다른 테스트가
 * 공유하기 때문입니다. 여기서 확인하려는 것은 "예외가 올라오지 않는다" 하나입니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import tools.jackson.databind.json.JsonMapper;

final class DeadRedis {

    private DeadRedis() {}

    static ResponseBodyCache cacheAgainstNothing(MeterRegistry registry) {
        RedisNodes nodes = RedisNodes.connect(properties("redis-0=localhost:" + closedPort()));
        return new ResponseBodyCache(nodes, JsonMapper.builder().build(), registry);
    }

    /** 명령 · 연결 타임아웃을 운영값(200ms)으로 건 노드 설정입니다. */
    static CacheRedisProperties properties(String... nodes) {
        return new CacheRedisProperties(List.of(nodes), Duration.ofMillis(200), Duration.ofMillis(200));
    }

    /** 열었다가 바로 닫아, 지금 아무도 듣고 있지 않은 포트 번호 하나를 얻습니다. */
    static int closedPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
