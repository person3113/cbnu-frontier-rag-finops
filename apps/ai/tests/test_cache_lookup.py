"""
이 모듈은 L0 판정과 L1으로 넘기는 순서, fail-open이 ADR-012 5절과 일치하는지 확인합니다.

대상: app.cache.lookup(판정 · 실패 흡수 · 예산 분배) · app.cache.redis_store(실패 분류)
워크플로우 단계: 키 계약(test_cache_keys) -> [판정 검증] -> L1 판정(test_cache_semantic)
               -> HTTP 계약(test_cache_api)

NOTE: **fail-open이 깨지는 방식은 조용합니다.** 예외가 하나라도 올라가면 캐시 장애가
      서비스 장애가 되는데, 정상 경로 테스트는 전부 통과합니다. 그래서 실패 종류마다
      "예외가 아니라 miss"를 따로 확인합니다.

NOTE: 실제 Redis를 띄우지 않습니다. 여기서 보려는 건 연결이 아니라 **판정**이고,
      실서버 확인은 compose로 띄운 뒤의 일입니다.

NOTE: **L1 판정자도 대역으로 갈아 끼웁니다.** 거리·가드 판정 자체는
      `test_cache_semantic.py`가 보고, 여기서 보는 건 "L0 히트면 임베딩을 만들지
      않는다"와 "L1에 남은 예산만 넘긴다" 두 가지입니다 — 그 둘이 깨지면 큐 앞에서
      임베딩 CPU가 요청 100%에 붙거나, 호출자 타임아웃 밖에서 판정이 계속 돕니다.
"""

import asyncio

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.cache import (
    CacheLookup,
    CacheResult,
    ExactCacheStore,
    RedisNodes,
    SemanticOutcome,
    exact_cache_key,
)
from app.config import get_settings

_QUERY = "청주 청년 월세 지원 알려줘"
_RESPONSE_KEY = "sc-9f3c1a2e6b404f2e9d552c1f0b7a8e31"


class _FakeRedis:
    """`get` 하나만 흉내 내는 대역. 조회 경로의 유일한 명령이라 이걸로 충분하다."""

    def __init__(self, *, value: str | None = None, error: Exception | None = None) -> None:
        self.value = value
        self.error = error
        self.seen: list[str] = []

    async def get(self, key: str) -> str | None:
        self.seen.append(key)
        if self.error is not None:
            raise self.error
        return self.value


class _HangingRedis:
    """데드라인을 넘기도록 답을 늦추는 대역 — 포화한 Redis 서버를 흉내 낸다."""

    async def get(self, key: str) -> str | None:
        await asyncio.sleep(10)
        return None


class _FakeSemantic:
    """L1 판정을 고정한 대역 — 넘겨받은 예산을 기록해 둔다."""

    def __init__(self, outcome: SemanticOutcome | None = None) -> None:
        self.outcome = outcome or SemanticOutcome(hit=False)
        self.budgets: list[float] = []

    async def find(self, query: str, *, deadline_seconds: float) -> SemanticOutcome:
        self.budgets.append(deadline_seconds)
        return self.outcome


def _lookup(client, *, timeout_seconds: float = 0.2, semantic=None) -> CacheLookup:
    return CacheLookup(
        ExactCacheStore(RedisNodes.single(client), timeout_seconds=timeout_seconds),
        semantic=semantic,
    )


# ---- 히트 · 미스 ----


def test_exact_match_hits_without_embedding() -> None:
    """문자열이 같은 질의는 임베딩 없이 히트한다 (#71 완료 조건).

    `embeddingLatencyMs`가 `null`인 것이 "임베딩을 만들지 않았다"의 증거다(계약 4절).
    """
    client = _FakeRedis(value=_RESPONSE_KEY)

    outcome = asyncio.run(_lookup(client).find(_QUERY))

    assert outcome.result is CacheResult.L0_HIT
    assert outcome.response_key == _RESPONSE_KEY
    assert outcome.embedding_latency_ms is None
    assert outcome.cosine_distance is None
    assert outcome.timed_out is False


def test_lookup_reads_the_contract_key() -> None:
    """조회가 보는 키는 저장 경로(#141)가 쓰는 것과 같은 함수에서 나온다."""
    client = _FakeRedis(value=None)

    asyncio.run(_lookup(client).find(_QUERY))

    assert client.seen == [exact_cache_key(_QUERY, get_settings())]


def test_missing_entry_without_l1_falls_through_to_miss() -> None:
    """L1 판정자가 없으면 L0 미스는 그대로 miss다 — L0 전용 경로의 모양이다."""
    outcome = asyncio.run(_lookup(_FakeRedis(value=None)).find(_QUERY))

    assert outcome.result is CacheResult.MISS
    assert outcome.response_key is None
    assert outcome.timed_out is False


# ---- L0 -> L1 순서와 예산 (#140) ----


def test_l0_hit_never_reaches_l1() -> None:
    """문자열이 같은 질의에 임베딩을 만들지 않는다 (ADR-013 결정 5번).

    이 순서가 깨지면 2 vCPU의 임베딩 처리량이 곧 서비스 처리량 상한이 된다.
    """
    semantic = _FakeSemantic()

    outcome = asyncio.run(_lookup(_FakeRedis(value=_RESPONSE_KEY), semantic=semantic).find(_QUERY))

    assert outcome.result is CacheResult.L0_HIT
    assert semantic.budgets == []


def test_l0_miss_delegates_to_l1_and_carries_its_fields() -> None:
    """L1 히트는 `l1-hit`으로 나가고 거리·임베딩 시간이 같이 실린다 (계약 4절)."""
    semantic = _FakeSemantic(
        SemanticOutcome(
            hit=True, response_key=_RESPONSE_KEY, cosine_distance=0.07, embedding_latency_ms=38
        )
    )

    outcome = asyncio.run(_lookup(_FakeRedis(value=None), semantic=semantic).find(_QUERY))

    assert outcome.result is CacheResult.L1_HIT
    assert outcome.response_key == _RESPONSE_KEY
    assert outcome.cosine_distance == 0.07
    assert outcome.embedding_latency_ms == 38


def test_l1_miss_keeps_the_distance() -> None:
    """L1까지 갔다가 미스면 거리가 응답에 남는다 — `T` 재판정의 근거다(계약 7절)."""
    semantic = _FakeSemantic(
        SemanticOutcome(hit=False, cosine_distance=0.31, embedding_latency_ms=41)
    )

    outcome = asyncio.run(_lookup(_FakeRedis(value=None), semantic=semantic).find(_QUERY))

    assert outcome.result is CacheResult.MISS
    assert outcome.response_key is None
    assert outcome.cosine_distance == 0.31


def test_l1_gets_only_the_budget_l0_left_over() -> None:
    """내부 데드라인은 두 계층이 나눠 쓴다 (contracts/cache-lookup.md 5절).

    계층마다 예산을 따로 주면 두 계층의 합이 호출자 타임아웃(300ms)을 넘어, AI 서버가
    재는 `lookupTimedOut`이 정작 포화한 회차에서 빈다.
    """
    semantic = _FakeSemantic()
    budget = get_settings().cache_lookup_timeout_seconds

    asyncio.run(_lookup(_FakeRedis(value=None), semantic=semantic).find(_QUERY))

    assert len(semantic.budgets) == 1
    assert 0.0 < semantic.budgets[0] <= budget


# ---- fail-open (ADR-012 5절) ----


def test_connection_failure_is_absorbed_as_miss() -> None:
    """캐시 장애가 서비스 장애가 되면 안 된다 — 예외를 올리지 않는다."""
    client = _FakeRedis(error=RedisConnectionError("redis is down"))

    outcome = asyncio.run(_lookup(client).find(_QUERY))

    assert outcome.result is CacheResult.MISS
    # 연결 실패는 타임아웃이 아니다. 둘을 합치면 포화 판정의 근거가 사라진다.
    assert outcome.timed_out is False


def test_redis_failure_skips_l1_too() -> None:
    """Redis가 죽었으면 L1으로 내려가지 않는다 — 응답 본문이 그 Redis에 있다(계약 6절).

    시맨틱 히트를 내도 호출자가 본문을 못 찾아 miss로 재분류하므로, 임베딩 CPU만 태운다.
    """
    semantic = _FakeSemantic(SemanticOutcome(hit=True, response_key=_RESPONSE_KEY))
    client = _FakeRedis(error=RedisConnectionError("redis is down"))

    outcome = asyncio.run(_lookup(client, semantic=semantic).find(_QUERY))

    assert outcome.result is CacheResult.MISS
    assert semantic.budgets == []


def test_redis_timeout_is_absorbed_and_flagged() -> None:
    """SDK가 낸 타임아웃도 miss지만 `lookupTimedOut`으로 남는다."""
    client = _FakeRedis(error=RedisTimeoutError("socket timeout"))

    outcome = asyncio.run(_lookup(client).find(_QUERY))

    assert outcome.result is CacheResult.MISS
    assert outcome.timed_out is True


def test_slow_redis_is_cut_by_the_internal_deadline() -> None:
    """소켓이 살아 있는 채로 응답만 늦는 경우도 데드라인이 끊는다.

    큐 앞에서는 이 대기가 곧 사용자 지연이라, SDK 소켓 타임아웃만으로는 부족하다.
    """
    semantic = _FakeSemantic(SemanticOutcome(hit=True, response_key=_RESPONSE_KEY))

    outcome = asyncio.run(
        _lookup(_HangingRedis(), timeout_seconds=0.01, semantic=semantic).find(_QUERY)
    )

    assert outcome.result is CacheResult.MISS
    assert outcome.timed_out is True
    # 예산을 다 썼다. L1을 시작하면 호출자 데드라인 밖에서 임베딩이 돈다.
    assert semantic.budgets == []
