"""
이 모듈은 캐시 Redis의 해시 링이 **일관된 해싱이라고 부를 근거**를 수치로 확인합니다 (#143).

대상: app.cache.ring(링 · 노드 목록 파싱) · app.cache.redis_store(노드 라우팅 · 노드 장애)
워크플로우 단계: 키 계약(test_cache_keys) -> [노드 선택 검증] -> 판정(test_cache_lookup)

BUSINESS: 링 버그는 **키가 조용히 다른 노드로 가는 형태**로만 나타납니다. 증상이 "히트율이
          낮다" 하나라 히트율 지표로는 못 찾습니다. 그래서 세 가지를 테스트로 고정합니다.
          1) 노드별 몫이 고른가 2) 노드를 늘리고 줄일 때 옮겨지는 키가 약 1/N인가
          3) Spring과 같은 키를 같은 노드로 보내는가(공용 벡터 파일).

NOTE: 재배치 비율은 **`hash % N`과 나란히** 잽니다. 숫자 하나만 있으면 그것이 좋은 값인지
      판단할 기준이 없습니다 — 비교 대상이 있어야 "일관된 해싱을 쓴 이유"가 수치가 됩니다.
"""

import asyncio
import hashlib
import json
from collections import Counter
from pathlib import Path

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app.cache import CacheLookup, CacheResult, ExactCacheStore, RedisNodes, response_key_for
from app.cache.ring import VIRTUAL_NODES, HashRing, parse_nodes, ring_hash

_VECTORS = (
    Path(__file__).resolve().parents[3]
    / "_docs"
    / "updatable"
    / "contracts"
    / "fixtures"
    / "hash-ring-vectors.json"
)

# 실제 `responseKey`와 같은 모양(`sc-{sha256}`)의 키 1만 개.
_KEYS = [f"sc-{hashlib.sha256(str(i).encode()).hexdigest()}" for i in range(10_000)]


def _moved(before, after) -> float:
    return sum(1 for key in _KEYS if before(key) != after(key)) / len(_KEYS)


def _modulo(n: int):
    return lambda key: ring_hash(key) % n


# ---- 공용 벡터 (Spring과 같은 답) ----


def test_matches_the_shared_vectors() -> None:
    """Spring `ConsistentHashRingTest`가 읽는 것과 같은 파일이다 — 두 언어가 같은 노드를 고른다."""
    vectors = json.loads(_VECTORS.read_text(encoding="utf-8"))
    assert vectors["virtualNodes"] == VIRTUAL_NODES

    for case in vectors["hashes"]:
        assert ring_hash(case["input"]) == int(case["hash"]), case["input"]

    ring = HashRing(vectors["nodes"])
    for case in vectors["routes"]:
        assert ring.node_for(case["key"]) == case["node"], case["key"]


# ---- 분포 ----


def test_three_nodes_share_the_keys_evenly() -> None:
    """가상 노드 160개로 3노드의 몫이 각각 1/3 근처에 든다."""
    counts = Counter(HashRing(["redis-0", "redis-1", "redis-2"]).node_for(k) for k in _KEYS)

    assert set(counts) == {"redis-0", "redis-1", "redis-2"}
    for share in (count / len(_KEYS) for count in counts.values()):
        assert 0.28 < share < 0.39


def test_without_virtual_nodes_the_shares_skew() -> None:
    """가상 노드를 1개로 두면 몫이 크게 기운다 — 가상 노드를 둔 이유다."""
    counts = Counter(
        HashRing(["redis-0", "redis-1", "redis-2"], virtual_nodes=1).node_for(k) for k in _KEYS
    )

    shares = [count / len(_KEYS) for count in counts.values()]
    assert max(shares) - min(shares) > 0.15


# ---- 재배치 비율 ----


def test_adding_a_node_moves_about_a_quarter_and_only_to_the_new_node() -> None:
    """3 → 4노드: 링은 약 1/4만 옮기고, `hash % N`은 약 3/4를 옮긴다."""
    three = HashRing(["redis-0", "redis-1", "redis-2"])
    four = HashRing(["redis-0", "redis-1", "redis-2", "redis-3"])

    ring_moved = _moved(three.node_for, four.node_for)
    modulo_moved = _moved(_modulo(3), _modulo(4))

    assert 0.18 < ring_moved < 0.32
    assert modulo_moved > 0.70
    # 옮겨진 키는 전부 새 노드로 간다 — 기존 노드끼리 키를 주고받지 않는다.
    assert {four.node_for(k) for k in _KEYS if three.node_for(k) != four.node_for(k)} == {"redis-3"}


def test_removing_a_node_moves_only_the_keys_it_owned() -> None:
    """3 → 2노드: 사라진 노드의 키(약 1/3)만 옮겨지고, 나머지는 제자리다."""
    three = HashRing(["redis-0", "redis-1", "redis-2"])
    two = HashRing(["redis-0", "redis-1"])

    moved = [k for k in _KEYS if three.node_for(k) != two.node_for(k)]

    assert all(three.node_for(k) == "redis-2" for k in moved)
    assert len(moved) == sum(1 for k in _KEYS if three.node_for(k) == "redis-2")
    assert 0.28 < len(moved) / len(_KEYS) < 0.39
    assert _moved(_modulo(3), _modulo(2)) > 0.60


# ---- 노드 목록 ----


def test_parses_the_node_list_that_compose_gives_both_servers() -> None:
    nodes = parse_nodes("redis-0=redis-0:6379, redis-1=redis-1:6379")

    assert [(n.name, n.host, n.port) for n in nodes] == [
        ("redis-0", "redis-0", 6379),
        ("redis-1", "redis-1", 6379),
    ]


@pytest.mark.parametrize("spec", ["", "redis-0", "redis-0=host", "a=h:1,a=h:2", "=h:1"])
def test_rejects_a_malformed_node_list(spec: str) -> None:
    """형식이 틀리면 기동에서 막는다 — 조용히 노드가 빠지면 그 몫이 전부 다른 노드로 간다."""
    with pytest.raises(ValueError):
        parse_nodes(spec)


# ---- 노드 장애 ----


class _Node:
    def __init__(self, *, value: str | None = None, down: bool = False) -> None:
        self.value = value
        self.down = down

    async def get(self, key: str) -> str | None:
        if self.down:
            raise RedisConnectionError("node is down")
        return self.value


def test_a_dead_node_turns_only_its_keys_into_misses() -> None:
    """노드 하나가 죽으면 그 노드로 가는 질의만 miss다 — 다른 노드로 돌리지 않는다(fail-open)."""
    live = _Node(value="sc-cached")
    dead = _Node(down=True)
    nodes = RedisNodes({"redis-0": live, "redis-1": dead})
    lookup = CacheLookup(ExactCacheStore(nodes, timeout_seconds=0.2))

    queries = [f"질의 {i}" for i in range(40)]
    outcomes = {q: asyncio.run(lookup.find(q)) for q in queries}

    for query, outcome in outcomes.items():
        if nodes.node_for(response_key_for(query)) == "redis-1":
            assert outcome.result is CacheResult.MISS
        else:
            assert outcome.result is CacheResult.L0_HIT
    # 두 갈래가 모두 나와야 이 테스트가 뭔가를 확인한 것이다.
    assert {o.result for o in outcomes.values()} == {CacheResult.MISS, CacheResult.L0_HIT}
