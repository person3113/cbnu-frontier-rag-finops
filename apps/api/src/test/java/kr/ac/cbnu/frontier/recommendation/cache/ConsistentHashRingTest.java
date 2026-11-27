/**
 * 이 파일은 해시 링이 <b>AI 서버와 같은 키를 같은 노드로 보내는지</b>, 그리고 일관된 해싱이라고
 * 부를 근거(재배치 비율)를 확인합니다 (#143).
 *
 * <p>상위(호출자): ./gradlew check (CONVENTIONS.md 6절의 백엔드 검증 명령)
 * <p>하위(협력 모듈): cache/ConsistentHashRing · contracts/fixtures/hash-ring-vectors.json
 * <p>워크플로우 단계: [링 검증] -&gt; 본문 조회(ResponseBodyCacheTest)
 *
 * <p>BUSINESS: 링 버그는 <b>키가 조용히 다른 노드로 가는 형태</b>로만 나타납니다. 쓰는 쪽(AI 서버)과
 * 읽는 쪽(여기)이 어긋나도 오류는 없고 히트만 사라집니다. 그래서 AI 서버의
 * {@code tests/test_cache_ring.py}가 읽는 <b>같은 벡터 파일</b>을 여기서도 읽습니다.
 *
 * <p>NOTE: 분포 · 노드 제거 · {@code hash % N} 대조의 전체 수치는 Python 쪽 테스트가 봅니다.
 * 여기서는 벡터 일치와 노드 추가 한 가지만 다시 확인합니다 — 두 구현이 벡터로 묶여 있어서
 * 같은 측정을 두 번 둘 이유가 없습니다.
 */
package kr.ac.cbnu.frontier.recommendation.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class ConsistentHashRingTest {

    /** Gradle 테스트의 작업 디렉터리는 {@code apps/api}다. */
    private static final Path VECTORS = Path.of("../../_docs/updatable/contracts/fixtures/hash-ring-vectors.json");

    private static final List<String> KEYS =
            IntStream.range(0, 10_000).mapToObj(i -> "sc-" + i).toList();

    @Test
    void matchesTheVectorsTheAiServerAlsoReads() {
        JsonNode vectors = JsonMapper.builder().build().readTree(VECTORS.toFile());
        assertThat(vectors.get("virtualNodes").asInt()).isEqualTo(ConsistentHashRing.VIRTUAL_NODES);

        for (JsonNode hash : vectors.get("hashes")) {
            String input = hash.get("input").asString();
            assertThat(Long.toUnsignedString(ConsistentHashRing.hash(input)))
                    .as(input)
                    .isEqualTo(hash.get("hash").asString());
        }

        List<String> nodes =
                vectors.get("nodes").valueStream().map(JsonNode::asString).toList();
        ConsistentHashRing ring = new ConsistentHashRing(nodes);
        for (JsonNode route : vectors.get("routes")) {
            String key = route.get("key").asString();
            assertThat(ring.nodeFor(key)).as(key).isEqualTo(route.get("node").asString());
        }
    }

    @Test
    void addingANodeMovesAboutAQuarterAndOnlyToTheNewNode() {
        ConsistentHashRing three = new ConsistentHashRing(List.of("redis-0", "redis-1", "redis-2"));
        ConsistentHashRing four = new ConsistentHashRing(List.of("redis-0", "redis-1", "redis-2", "redis-3"));

        List<String> moved = KEYS.stream()
                .filter(key -> !three.nodeFor(key).equals(four.nodeFor(key)))
                .toList();

        // hash % N이면 3 → 4에서 약 3/4가 옮겨진다. 링은 새 노드 몫(약 1/4)만 옮긴다.
        assertThat((double) moved.size() / KEYS.size()).isBetween(0.18, 0.32);
        assertThat(moved).allMatch(key -> four.nodeFor(key).equals("redis-3"));
    }

    @Test
    void threeNodesShareTheKeysEvenly() {
        ConsistentHashRing ring = new ConsistentHashRing(List.of("redis-0", "redis-1", "redis-2"));
        Map<String, Integer> counts = new HashMap<>();
        KEYS.forEach(key -> counts.merge(ring.nodeFor(key), 1, Integer::sum));

        assertThat(counts).containsOnlyKeys("redis-0", "redis-1", "redis-2");
        counts.values()
                .forEach(count -> assertThat((double) count / KEYS.size()).isBetween(0.28, 0.39));
    }
}
