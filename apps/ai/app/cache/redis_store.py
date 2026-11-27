"""
이 모듈은 캐시 계층의 Redis 클라이언트를 혼자 소유합니다 — L0 읽기 · miss 경로 쓰기 · 무효화입니다.

상위(호출자): app.cache.lookup(L0 분기 — 읽기) · app.cache.writer(miss 경로 저장 — 쓰기, #141) ·
            app.cache.lifecycle(적재 완료 시 무효화 — 전체 삭제, #144)
하위(협력 모듈): redis.asyncio(SDK), app.cache.ring(노드 선택, #143),
               app.config(접속 정보·데드라인·TTL), app.cache.errors
워크플로우 단계: 키 계산 -> [Redis GET · SET, 실패 분류] -> fail-open miss 판정 · 등록 실패 계측

NOTE: **읽기와 쓰기를 클래스로 나눕니다.** `cache/lookup`은 부수효과가 없는 엔드포인트라
      (contracts/cache-lookup.md 2절) 조회 경로가 쓰기 명령을 가진 객체를 쥐지 않게 합니다.
      조회가 TTL을 연장하거나 키를 만들기 시작하면 "같은 요청을 두 번 보내면 같은 판정이
      두 번 나온다"가 깨집니다. 쓰는 주체는 miss 경로의 AI 워커 하나입니다(#141).

NOTE: **Redis SDK를 여는 코드는 여기 하나뿐입니다.** 다른 계층이 직접 열면 데드라인과
      fail-open이 경로마다 갈리고, 포화 시 캐시가 조용히 꺼지는 자리가 둘이 됩니다.
      그 경계를 `tests/test_cache_boundary.py`가 고정합니다.

NOTE: **노드가 여럿이고, 어느 노드로 갈지는 `responseKey`가 정합니다**(#143). L0 키로 고르면
      본문과 L0가 다른 노드에 흩어져 `MULTI` 하나로 같이 심을 수 없습니다. 조회는 질의에서
      `responseKey`를 결정적으로 계산할 수 있어(`app.cache.keys.response_key_for`) 같은 노드를
      찾아갑니다. Spring은 같은 알고리즘으로 본문을 읽습니다(contracts/embedding.md 8절).

NOTE: **노드가 죽어도 다른 노드로 돌리지 않습니다.** 그 노드로 가는 키만 miss가 됩니다
      (fail-open). 죽은 노드를 링에서 빼면 이 프로세스와 Spring이 서로 다른 링을 보게 되고,
      그 순간 살아 있는 노드의 키까지 엇갈립니다.

NOTE: 재시도를 켜지 않습니다. 조회 몫이 `1초` 미만인데(contracts/cache-lookup.md 5절)
      재시도는 그 예산을 배로 쓰고, 미스일 때 그 시간이 큐 발행 앞에 그대로 더해집니다.
      쓰기도 재시도하지 않습니다 — 실패해도 다음 미스가 같은 키로 다시 심습니다.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from redis.asyncio import Redis
from redis.exceptions import RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.cache.errors import CacheTimeoutError, CacheUnavailableError
from app.cache.keys import CACHE_KEY_PATTERNS, response_cache_key
from app.cache.ring import HashRing, parse_nodes
from app.config import Settings, get_settings

logger = logging.getLogger(__name__)

# 쓰기 한 건의 데드라인. 조회와 달리 응답 뒤(백그라운드)에서 돌아 사용자 지연에 더해지지
# 않으므로 조회 예산(`CACHE_LOOKUP_TIMEOUT_SECONDS`)에 묶지 않는다. 그래도 상한은 둔다 —
# SDK 기본값(무한 대기)이면 Redis가 멈춘 동안 백그라운드 작업이 워커에 쌓인다.
_WRITE_TIMEOUT_SECONDS = 1.0

# 노드 하나를 비우는 데드라인. 오프라인 배치라 사용자 지연과 무관하지만, 노드가 멈춘 채로
# 적재 파이프라인 전체가 서 있으면 안 된다. 노드당 300 MB 상한(compose)의 키를 `SCAN`으로
# 훑는 시간을 넉넉히 덮는 값이다.
_FLUSH_TIMEOUT_SECONDS = 30.0

# `SCAN COUNT`와 `UNLINK` 한 번의 키 수. 한 명령이 노드를 오래 붙잡지 않게 끊는다.
_FLUSH_BATCH = 500


class RedisNodes:
    """노드별 클라이언트를 쥐고, 라우팅 키로 그중 하나를 고릅니다."""

    def __init__(self, clients: dict[str, Redis]) -> None:
        self._clients = dict(clients)
        self._ring = HashRing(list(self._clients))

    @classmethod
    def single(cls, client: Redis) -> RedisNodes:
        """노드 하나짜리 링 — 라우팅이 판정과 무관한 테스트가 쓴다."""
        return cls({"redis-0": client})

    def node_for(self, routing_key: str) -> str:
        """라우팅 키가 가는 노드 이름. 실패 로그에 싣는다 — 노드 하나만 죽은 상황의 단서다."""
        return self._ring.node_for(routing_key)

    def client_for(self, routing_key: str) -> Redis:
        """라우팅 키가 가는 노드의 클라이언트."""
        return self._clients[self._ring.node_for(routing_key)]

    def all(self) -> dict[str, Redis]:
        """노드 전체 — 링을 거치지 않는다. 키를 모르는 채 전부 지우는 무효화(#144)만 쓴다."""
        return dict(self._clients)


class ExactCacheStore:
    """L0 엔트리(`semantic-cache:exact:*`)를 읽는 포트입니다.

    실패를 예외로 올리고 흡수는 하지 않는다 — miss로 접는 판단은 `app.cache.lookup`의
    몫이고, 그 판단이 한 곳에 있어야 `lookupTimedOut` 표기가 경로마다 갈리지 않는다.
    """

    def __init__(self, nodes: RedisNodes, *, timeout_seconds: float) -> None:
        self._nodes = nodes
        self._timeout_seconds = timeout_seconds

    async def find_response_key(self, key: str, *, routing_key: str) -> str | None:
        """L0 키 하나를 읽습니다 — 조회 경로의 유일한 Redis 명령입니다.

        Args:
            key: `app.cache.keys.exact_cache_key`가 만든 불투명 키.
            routing_key: 노드를 고를 `responseKey`. 저장 경로가 같은 값으로 심었다.

        Returns:
            히트한 엔트리의 `responseKey`. 키가 없으면 `None`.

        Raises:
            CacheTimeoutError: 내부 데드라인 안에 답이 오지 않았다.
            CacheUnavailableError: 연결 실패 등 그 밖의 Redis 실패다.

        NOTE: SDK의 소켓 타임아웃과 별개로 `wait_for`를 겹칩니다. 소켓이 살아 있는 채로
              응답만 늦는 경우(서버 포화)는 소켓 타임아웃이 잡지 못하는데, 큐 앞에서는
              그 대기가 곧 사용자 지연입니다.
        """
        try:
            value = await asyncio.wait_for(
                self._nodes.client_for(routing_key).get(key), timeout=self._timeout_seconds
            )
        except (TimeoutError, RedisTimeoutError) as exc:
            raise CacheTimeoutError(
                f"redis node {self._nodes.node_for(routing_key)} did not answer"
                f" within {self._timeout_seconds}s"
            ) from exc
        except RedisError as exc:
            raise CacheUnavailableError(
                f"redis lookup failed on node {self._nodes.node_for(routing_key)}"
            ) from exc

        return value


class CacheEntryStore:
    """miss 경로가 응답 본문과 L0 엔트리를 **한 트랜잭션으로** 심는 포트입니다 (#141).

    실패를 예외로 올린다. 흡수하고 계측하는 판단은 `app.cache.writer`의 몫이다 —
    `ExactCacheStore`와 같은 분업이다.
    """

    def __init__(self, nodes: RedisNodes, *, timeout_seconds: float) -> None:
        self._nodes = nodes
        self._timeout_seconds = timeout_seconds

    async def put(
        self,
        *,
        response_key: str,
        body: str,
        exact_key: str,
        ttl_seconds: int,
    ) -> None:
        """응답 본문과 L0 엔트리를 같은 TTL로 씁니다.

        Args:
            response_key: 불투명 키(`sc-*`). 본문의 Redis 키는 `app.cache.keys`가 여기서 만든다.
            body: 직렬화된 응답 본문 JSON (contracts/embedding.md 6절).
            exact_key: L0 키(`semantic-cache:exact:*`). 값은 `responseKey`다.
            ttl_seconds: 두 키에 거는 TTL. 계약 5절이 "같은 정책"을 요구한다.

        Raises:
            CacheTimeoutError: 데드라인 안에 끝나지 않았다.
            CacheUnavailableError: 연결 실패 등 그 밖의 Redis 실패다.

        NOTE: **`MULTI`로 묶습니다.** 따로 쓰면 L0만 있고 본문이 없는 상태가 생기는데, 그건
              조회가 L0 히트를 내고 Spring이 본문을 못 찾아 miss로 재분류하는 경로 — 히트율만
              부풀리는 상태입니다. 다중 노드(#143)에서도 성립합니다 — 두 키 모두 `responseKey`로
              노드를 고르므로 항상 같은 노드에 갑니다.
        """
        try:
            async with self._nodes.client_for(response_key).pipeline(transaction=True) as pipe:
                pipe.set(response_cache_key(response_key), body, ex=ttl_seconds)
                pipe.set(exact_key, response_key, ex=ttl_seconds)
                await asyncio.wait_for(pipe.execute(), timeout=self._timeout_seconds)
        except (TimeoutError, RedisTimeoutError) as exc:
            raise CacheTimeoutError(
                f"redis write on node {self._nodes.node_for(response_key)} did not finish"
                f" within {self._timeout_seconds}s"
            ) from exc
        except RedisError as exc:
            raise CacheUnavailableError(
                f"redis write failed on node {self._nodes.node_for(response_key)}"
            ) from exc


@dataclass(frozen=True)
class FlushResult:
    """노드 전체 무효화 1회의 결과.

    Attributes:
        deleted: 지운 키 수(본문 + L0, 노드 합계).
        failed_nodes: 연결 실패 · 타임아웃으로 못 지운 노드 이름. 비어 있어야 성공이다.
    """

    deleted: int
    failed_nodes: tuple[str, ...]


class CacheFlushStore:
    """캐시 이름공간(`semantic-cache:*`)을 **모든 노드에서** 지우는 포트입니다 (#144).

    적재 완료 시 무효화가 부른다. 어느 질의가 낡았는지 모르므로 링으로 고르지 않고
    노드를 전부 훑는다.
    """

    def __init__(self, nodes: RedisNodes, *, timeout_seconds: float) -> None:
        self._nodes = nodes
        self._timeout_seconds = timeout_seconds

    async def flush(self) -> FlushResult:
        """노드마다 캐시 키를 `SCAN` → `UNLINK`로 지웁니다 — 노드 하나가 실패해도 나머지는 지웁니다.

        Returns:
            지운 키 수와 실패한 노드 목록. **예외를 올리지 않는다** — 노드 하나가 죽었다고
            나머지 노드의 낡은 엔트리를 남길 이유가 없고, 실패는 결과로 호출자가 판정한다.

        NOTE: `FLUSHDB`를 쓰지 않는다. 캐시 Redis에 지금은 캐시 키뿐이지만, 이름공간 밖의 키까지
              지우는 명령을 두면 나중에 같은 노드에 무언가 얹히는 날 그게 매일 00시에 사라진다.

        NOTE: `KEYS`가 아니라 `SCAN`이다. 노드가 온라인 조회를 받는 중에 도는데, `KEYS`는 키
              전체를 한 번에 훑는 동안 그 노드의 다른 명령을 전부 세운다.
        """
        deleted = 0
        failed: list[str] = []
        for name, client in self._nodes.all().items():
            try:
                deleted += await asyncio.wait_for(
                    _unlink_matching(client), timeout=self._timeout_seconds
                )
            except (TimeoutError, RedisError):
                logger.exception("cache flush failed on redis node %s", name)
                failed.append(name)
        return FlushResult(deleted=deleted, failed_nodes=tuple(failed))


async def _unlink_matching(client: Redis) -> int:
    """한 노드에서 캐시 이름공간의 키를 전부 지우고 지운 수를 돌려줍니다."""
    deleted = 0
    for pattern in CACHE_KEY_PATTERNS:
        batch: list[str] = []
        async for key in client.scan_iter(match=pattern, count=_FLUSH_BATCH):
            batch.append(key)
            if len(batch) >= _FLUSH_BATCH:
                deleted += await client.unlink(*batch)
                batch.clear()
        if batch:
            deleted += await client.unlink(*batch)
    return deleted


def build_exact_cache_store(settings: Settings | None = None) -> ExactCacheStore:
    """접속 정보로 읽기 전용 스토어를 조립합니다 — 연결은 첫 명령에서 열립니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        아직 연결하지 않은 `ExactCacheStore`.

    NOTE: 지연 연결이라 **Redis가 없어도 앱은 뜹니다.** 기동 시 연결을 강제하면 캐시 부재가
          기동 실패가 되고, 그건 fail-open(ADR-012 5절)을 구성으로 되돌리는 것입니다.
    """
    resolved = settings or get_settings()
    return ExactCacheStore(
        _build_nodes(resolved, timeout_seconds=resolved.cache_lookup_timeout_seconds),
        timeout_seconds=resolved.cache_lookup_timeout_seconds,
    )


def build_cache_entry_store(settings: Settings | None = None) -> CacheEntryStore:
    """접속 정보로 쓰기 스토어를 조립합니다 — 조회와 **다른 연결 풀**을 씁니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        아직 연결하지 않은 `CacheEntryStore`.

    NOTE: 풀을 나누는 이유는 소켓 타임아웃이 다르기 때문입니다. 조회 풀의 0.2초로 쓰기를
          돌리면 쓰기가 괜히 끊기고, 쓰기 풀의 1초로 조회를 돌리면 fail-open이 늦어집니다.
    """
    resolved = settings or get_settings()
    return CacheEntryStore(
        _build_nodes(resolved, timeout_seconds=_WRITE_TIMEOUT_SECONDS),
        timeout_seconds=_WRITE_TIMEOUT_SECONDS,
    )


def build_cache_flush_store(settings: Settings | None = None) -> CacheFlushStore:
    """접속 정보로 무효화 스토어를 조립합니다 — 오프라인 배치(적재)가 부릅니다.

    NOTE: 노드 목록은 온라인 경로와 **같은 설정(`CACHE_REDIS_NODES`)**에서 온다. 호스트에서
          도는 일일 파이프라인은 로컬 override가 연 포트(6379~6381)로 이 값을 덮어 준다.
    """
    resolved = settings or get_settings()
    return CacheFlushStore(
        _build_nodes(resolved, timeout_seconds=_FLUSH_TIMEOUT_SECONDS),
        timeout_seconds=_FLUSH_TIMEOUT_SECONDS,
    )


def _build_nodes(settings: Settings, *, timeout_seconds: float) -> RedisNodes:
    return RedisNodes(
        {
            node.name: _build_client(node.host, node.port, timeout_seconds=timeout_seconds)
            for node in parse_nodes(settings.cache_redis_nodes)
        }
    )


def _build_client(host: str, port: int, *, timeout_seconds: float) -> Redis:
    return Redis(
        host=host,
        port=port,
        socket_timeout=timeout_seconds,
        socket_connect_timeout=timeout_seconds,
        retry_on_timeout=False,
        # 키도 값(`responseKey`)도 문자열이다. 여기서 풀지 않으면 호출자마다 디코딩이 생긴다.
        decode_responses=True,
    )
