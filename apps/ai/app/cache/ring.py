"""
이 모듈은 캐시 Redis 노드를 고르는 **클라이언트 사이드 일관된 해싱 링**입니다 (#143).

상위(호출자): app.cache.redis_store(키 하나를 어느 노드 클라이언트로 보낼지)
하위(협력 모듈): hashlib(SHA-256) — 외부 의존성이 없다
워크플로우 단계: 키 계산 -> [라우팅 키로 노드 선택] -> 그 노드에 Redis GET · SET

BUSINESS: **관리형 로드밸런서도 Redis Cluster도 쓰지 않습니다.** 노드 선택을 애플리케이션이
          직접 하는 것이 이수계획서 4절이 약속한 산출물이고(ADR-012 결정 2번), 장비를 늘리지
          않는 것이 FinOps 논지입니다.

BUSINESS: **Spring(`ConsistentHashRing.java`)과 같은 알고리즘이어야 합니다.** 본문을 쓰는 쪽은
          여기(miss 경로 저장)이고 읽는 쪽은 Spring이라, 두 구현이 한 키를 다른 노드로 보내면
          오류 없이 히트만 사라집니다. 알고리즘은 contracts/embedding.md 8절에 적혀 있고,
          두 언어가 같은 벡터 파일(`contracts/fixtures/hash-ring-vectors.json`)로 테스트합니다.

NOTE: 라우팅 키는 Redis 키가 아니라 **`responseKey`**입니다. 본문과 L0 엔트리가 같은 노드에
      있어야 `MULTI` 한 번으로 둘을 같이 심을 수 있습니다 — Redis Cluster의 hash tag와 같은
      발상입니다. 어느 키를 넣을지는 호출자(`redis_store`)가 정합니다.
"""

from __future__ import annotations

import bisect
import hashlib
from dataclasses import dataclass

# 노드 하나가 링 위에 찍는 점의 수. 점이 적으면 노드별 몫이 고르지 않다 — 3노드에서 160개면
# 몫이 1/3 근처 몇 % 안에 든다(tests/test_cache_ring.py). ketama(memcached)의 관행값과 같다.
# **Spring과 같은 값이어야 한다** — 다르면 같은 키가 다른 노드로 간다.
VIRTUAL_NODES = 160


def ring_hash(value: str) -> int:
    """문자열 하나를 링 위의 위치로 바꿉니다 — SHA-256 앞 8바이트를 부호 없는 정수로 읽습니다.

    Args:
        value: 라우팅 키, 또는 가상 노드 이름(`{노드이름}#{번호}`).

    Returns:
        `0 <= h < 2**64`. Java는 같은 비트를 `long`에 담고 부호 없는 비교를 한다.

    NOTE: 언어마다 기본 해시(`hash()`, `String.hashCode()`)가 다르고 Python은 프로세스마다
          값이 바뀐다. 두 언어가 같은 답을 내려면 표준 알고리즘을 명시해야 한다.
    """
    return int.from_bytes(hashlib.sha256(value.encode("utf-8")).digest()[:8], "big")


@dataclass(frozen=True, slots=True)
class RedisNode:
    """링에 올라가는 노드 하나. 링 위치는 `name`으로만 정한다."""

    name: str
    host: str
    port: int


def parse_nodes(spec: str) -> list[RedisNode]:
    """`이름=호스트:포트` 목록 문자열을 노드 목록으로 읽습니다.

    Args:
        spec: 예) `redis-0=redis-0:6379,redis-1=redis-1:6379`. Spring의
            `recommendation.cache.redis.nodes`와 **같은 문자열**이다(compose가 한 값을 준다).

    Returns:
        적힌 순서대로의 노드 목록.

    Raises:
        ValueError: 형식이 틀렸거나, 비었거나, 이름이 겹친다.

    NOTE: **링 위치는 주소가 아니라 이름으로 정합니다.** 주소로 정하면 호스트에서 돈
          프로세스(`localhost:6379`)와 컨테이너 안의 프로세스(`redis-0:6379`)가 같은 노드를
          다른 점으로 찍어, 같은 키가 서로 다른 노드로 갑니다.
    """
    nodes: list[RedisNode] = []
    for raw in spec.split(","):
        entry = raw.strip()
        if not entry:
            continue
        name, sep, address = entry.partition("=")
        host, colon, port = address.rpartition(":")
        if not sep or not colon or not name.strip() or not host.strip() or not port.isdigit():
            raise ValueError(f"redis node must be 'name=host:port', got {entry!r}")
        nodes.append(RedisNode(name.strip(), host.strip(), int(port)))
    if not nodes:
        raise ValueError("at least one redis node is required")
    names = [node.name for node in nodes]
    if len(set(names)) != len(names):
        raise ValueError(f"redis node names must be unique, got {names}")
    return nodes


class HashRing:
    """노드 이름 → 가상 노드 점들 → 키를 시계 방향 첫 점의 노드로 보내는 링입니다.

    노드가 하나 늘거나 줄면 **그 노드의 몫(약 1/N)만** 옮겨진다 — `hash % N`이면 거의 전부가
    옮겨져 노드를 바꾸는 순간 캐시가 통째로 식는다. 그 차이를 `tests/test_cache_ring.py`가 잰다.
    """

    def __init__(self, names: list[str], *, virtual_nodes: int = VIRTUAL_NODES) -> None:
        if not names:
            raise ValueError("a hash ring needs at least one node")
        owners: dict[int, str] = {}
        # NOTE: 이름 순으로 찍고, 점이 겹치면 먼저 찍은 쪽을 남긴다. 64비트라 사실상 겹치지
        #       않지만, 겹쳤을 때도 Java와 같은 답을 내려면 규칙이 있어야 한다.
        for name in sorted(names):
            for index in range(virtual_nodes):
                owners.setdefault(ring_hash(f"{name}#{index}"), name)
        self._points = sorted(owners)
        self._owners = [owners[point] for point in self._points]

    def node_for(self, routing_key: str) -> str:
        """라우팅 키가 가는 노드 이름을 돌려줍니다 — 키 위치 이상인 첫 점, 없으면 처음으로 돈다."""
        index = bisect.bisect_left(self._points, ring_hash(routing_key))
        return self._owners[index % len(self._owners)]
