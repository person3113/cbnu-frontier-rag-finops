/**
 * 이 파일은 캐시 Redis 노드를 고르는 <b>클라이언트 사이드 일관된 해싱 링</b>입니다 (#143).
 *
 * <p>상위(호출자): RedisNodes(키 하나를 어느 노드로 보낼지)
 * <p>하위(협력 모듈): JDK {@code MessageDigest}(SHA-256) — 외부 의존성이 없다
 * <p>워크플로우 단계: cache/lookup 판정 -&gt; [responseKey로 노드 선택] -&gt; 그 노드에서 본문 조회
 *
 * <p>BUSINESS: <b>관리형 로드밸런서도 Redis Cluster도 쓰지 않습니다.</b> 노드 선택을
 * 애플리케이션이 직접 하는 것이 이수계획서 4절이 약속한 산출물이고(ADR-012 결정 2번), 장비를
 * 늘리지 않는 것이 FinOps 논지입니다.
 *
 * <p>BUSINESS: <b>AI 서버({@code app/cache/ring.py})와 같은 알고리즘이어야 합니다.</b> 본문을
 * 쓰는 쪽은 그쪽(miss 경로 저장)이고 읽는 쪽은 여기라, 두 구현이 한 키를 다른 노드로 보내면
 * 오류 없이 히트만 사라집니다. 알고리즘은 contracts/embedding.md 8절에 있고, 두 언어가 같은
 * 벡터 파일({@code contracts/fixtures/hash-ring-vectors.json})로 테스트합니다.
 *
 * <p>NOTE: 노드가 하나 늘거나 줄면 <b>그 노드의 몫(약 1/N)만</b> 옮겨집니다. {@code hash % N}이면
 * 거의 전부가 옮겨져 노드를 바꾸는 순간 캐시가 통째로 식습니다 — 그 차이를
 * {@code ConsistentHashRingTest}가 잽니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;

public final class ConsistentHashRing {

    /**
     * 노드 하나가 링 위에 찍는 점의 수입니다. 3노드에서 160개면 몫이 1/3 근처 몇 % 안에 듭니다.
     * ketama(memcached)의 관행값과 같고, <b>AI 서버와 같은 값이어야 합니다.</b>
     */
    public static final int VIRTUAL_NODES = 160;

    /** 링 위치 → 노드 이름. 위치는 부호 없는 64비트로 비교합니다 (Python의 {@code int}와 같은 순서). */
    private final TreeMap<Long, String> owners = new TreeMap<>(Long::compareUnsigned);

    public ConsistentHashRing(Collection<String> names) {
        this(names, VIRTUAL_NODES);
    }

    ConsistentHashRing(Collection<String> names, int virtualNodes) {
        if (names.isEmpty()) {
            throw new IllegalArgumentException("해시 링에는 노드가 하나 이상 있어야 한다");
        }
        // NOTE: 이름 순으로 찍고, 점이 겹치면 먼저 찍은 쪽을 남긴다. 64비트라 사실상 겹치지
        //       않지만, 겹쳤을 때도 AI 서버와 같은 답을 내려면 규칙이 있어야 한다.
        names.stream().sorted().forEach(name -> {
            for (int index = 0; index < virtualNodes; index++) {
                owners.putIfAbsent(hash(name + "#" + index), name);
            }
        });
    }

    /**
     * 라우팅 키가 가는 노드 이름입니다 — 키 위치 이상인 첫 점, 없으면 처음으로 돕니다.
     *
     * @param routingKey 라우팅 키. 캐시에서는 {@code responseKey}다 (contracts/embedding.md 8절)
     */
    public String nodeFor(String routingKey) {
        Map.Entry<Long, String> owner = owners.ceilingEntry(hash(routingKey));
        return (owner != null ? owner : owners.firstEntry()).getValue();
    }

    /**
     * 문자열 하나를 링 위의 위치로 바꿉니다 — SHA-256 앞 8바이트를 big-endian으로 읽습니다.
     *
     * <p>NOTE: {@code String.hashCode()}를 쓰지 않는 이유는 AI 서버가 같은 값을 낼 수 없어서입니다.
     * 표준 알고리즘을 명시해야 두 언어가 같은 답을 냅니다.
     */
    static long hash(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest, 0, Long.BYTES).getLong();
        } catch (NoSuchAlgorithmException e) {
            // JDK 명세가 모든 구현에 SHA-256을 요구하므로 여기 오면 런타임이 깨진 것이다.
            throw new IllegalStateException("SHA-256 을 쓸 수 없다", e);
        }
    }
}
