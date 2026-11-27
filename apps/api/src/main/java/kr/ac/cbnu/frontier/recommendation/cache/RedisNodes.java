/**
 * 이 파일은 캐시 Redis <b>노드별 연결을 쥐고, 라우팅 키로 그중 하나를 고르는</b> 자리입니다 (#143).
 *
 * <p>상위(호출자): ResponseBodyCache(본문 조회)
 * <p>하위(협력 모듈): ConsistentHashRing(노드 선택) · Lettuce(노드별 연결)
 * <p>워크플로우 단계: cache/lookup 판정 -&gt; [responseKey로 노드 선택] -&gt; 그 노드에서 본문 GET
 *
 * <p>BUSINESS: <b>노드가 죽어도 다른 노드로 돌리지 않습니다.</b> 그 노드로 가는 키만 미스가
 * 됩니다(fail-open, ADR-012 5절). 죽은 노드를 여기서만 링에서 빼면 AI 서버와 서로 다른 링을
 * 보게 되고, 그 순간 살아 있는 노드의 키까지 엇갈립니다.
 *
 * <p>NOTE: 연결은 지연 생성이라 노드가 없어도 컨텍스트는 뜹니다. #139의 단일 노드 때와 같은 성질이고
 * fail-open의 전제입니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

public final class RedisNodes implements AutoCloseable {

    private final Map<String, StringRedisTemplate> templates;
    private final List<LettuceConnectionFactory> factories;
    private final ConsistentHashRing ring;

    RedisNodes(Map<String, StringRedisTemplate> templates, List<LettuceConnectionFactory> factories) {
        this.templates = Map.copyOf(templates);
        this.factories = List.copyOf(factories);
        this.ring = new ConsistentHashRing(templates.keySet());
    }

    /** 설정의 노드마다 연결을 하나씩 만듭니다. 실제 접속은 첫 명령에서 일어납니다. */
    public static RedisNodes connect(CacheRedisProperties properties) {
        // NOTE: 연결 타임아웃은 명령 타임아웃과 달리 소켓 옵션이라 ClientOptions로 건다.
        LettuceClientConfiguration client = LettuceClientConfiguration.builder()
                .commandTimeout(properties.timeout())
                .clientOptions(ClientOptions.builder()
                        .socketOptions(SocketOptions.builder()
                                .connectTimeout(properties.connectTimeout())
                                .build())
                        .build())
                .build();
        Map<String, StringRedisTemplate> templates = new LinkedHashMap<>();
        List<LettuceConnectionFactory> factories = new ArrayList<>();
        for (CacheRedisProperties.Node node : properties.parsedNodes()) {
            LettuceConnectionFactory factory =
                    new LettuceConnectionFactory(new RedisStandaloneConfiguration(node.host(), node.port()), client);
            factory.afterPropertiesSet();
            factory.start();
            StringRedisTemplate template = new StringRedisTemplate(factory);
            template.afterPropertiesSet();
            templates.put(node.name(), template);
            factories.add(factory);
        }
        return new RedisNodes(templates, factories);
    }

    /** 라우팅 키가 가는 노드 이름입니다. 지표의 {@code node} 태그로 나갑니다. */
    public String nodeFor(String routingKey) {
        return ring.nodeFor(routingKey);
    }

    /** 라우팅 키가 가는 노드의 연결입니다. */
    public StringRedisTemplate templateFor(String routingKey) {
        return templates.get(ring.nodeFor(routingKey));
    }

    @Override
    public void close() {
        factories.forEach(LettuceConnectionFactory::destroy);
    }
}
