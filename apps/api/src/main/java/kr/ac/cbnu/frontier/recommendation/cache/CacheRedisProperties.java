/**
 * 이 파일은 캐시 Redis <b>노드 목록과 명령 타임아웃</b>을 바인딩하는 설정 프로퍼티입니다 (#143).
 *
 * <p>상위(호출자): config/CacheConfig({@code @EnableConfigurationProperties})
 * <p>하위(협력 모듈): RedisNodes(노드별 연결) · ConsistentHashRing(링)
 * <p>워크플로우 단계: [앱 조립 · 노드 목록 검증] -&gt; 본문 조회 시 노드 선택
 *
 * <p>BUSINESS: <b>노드 목록은 AI 서버의 {@code CACHE_REDIS_NODES}와 같은 문자열이어야 합니다.</b>
 * 한쪽만 노드가 하나 더 있으면 두 서버가 서로 다른 링을 보고, 그 노드 몫의 키가 전부 엇갈려
 * 히트만 조용히 사라집니다. 그래서 compose가 한 값을 두 서버에 줍니다 (contracts/embedding.md 8절).
 *
 * <p>NOTE: <b>{@code spring.data.redis.*}를 쓰지 않습니다.</b> 자동 설정은 노드 하나짜리 연결만
 * 만들고, 그 연결이 컨텍스트에 남아 있으면 누군가 주입받아 링을 건너뛰는 순간 키가 조용히
 * 다른 노드로 갑니다. 자동 설정은 application.yml에서 뺐습니다.
 *
 * @param nodes {@code 이름=호스트:포트} 목록. 링 위치는 주소가 아니라 <b>이름</b>으로 정한다 — 호스트
 *     실행({@code localhost})과 컨테이너 실행({@code redis-0})이 같은 링을 봐야 한다
 * @param timeout 명령 타임아웃. <b>200ms는 잠정치이고 확정은 #35</b>다. Lettuce 기본값 60초로는
 *     fail-open이 이름만 남는다
 * @param connectTimeout 연결 타임아웃. 죽은 노드에 붙는 시간이 곧 미스 경로의 지연이다
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "recommendation.cache.redis")
public record CacheRedisProperties(List<String> nodes, Duration timeout, Duration connectTimeout) {

    public CacheRedisProperties {
        if (nodes == null || nodes.isEmpty()) {
            throw new IllegalStateException("recommendation.cache.redis.nodes 에 노드가 하나 이상 있어야 한다");
        }
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalStateException("recommendation.cache.redis.timeout 은 0보다 큰 기간이어야 한다");
        }
        if (connectTimeout == null || connectTimeout.isNegative() || connectTimeout.isZero()) {
            throw new IllegalStateException("recommendation.cache.redis.connect-timeout 은 0보다 큰 기간이어야 한다");
        }
        List<Node> parsed = nodes.stream().map(Node::parse).toList();
        if (new HashSet<>(parsed.stream().map(Node::name).toList()).size() != parsed.size()) {
            throw new IllegalStateException("recommendation.cache.redis.nodes 의 이름이 겹친다: " + nodes);
        }
    }

    /** 적힌 순서대로의 노드 목록입니다. 형식은 생성 시점에 이미 검증됐습니다. */
    public List<Node> parsedNodes() {
        return nodes.stream().map(Node::parse).toList();
    }

    /** 링에 올라가는 노드 하나입니다. */
    public record Node(String name, String host, int port) {

        static Node parse(String raw) {
            String entry = raw.strip();
            int eq = entry.indexOf('=');
            int colon = entry.lastIndexOf(':');
            if (eq <= 0 || colon <= eq + 1 || colon == entry.length() - 1) {
                throw new IllegalStateException("redis 노드는 '이름=호스트:포트' 형식이어야 한다: " + raw);
            }
            try {
                return new Node(
                        entry.substring(0, eq).strip(),
                        entry.substring(eq + 1, colon).strip(),
                        Integer.parseInt(entry.substring(colon + 1)));
            } catch (NumberFormatException e) {
                throw new IllegalStateException("redis 노드의 포트가 숫자가 아니다: " + raw, e);
            }
        }
    }
}
