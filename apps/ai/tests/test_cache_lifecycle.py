"""
이 모듈은 캐시 수명의 두 끝 — 적재 완료 시 무효화와 상한 초과 축출 — 을 확인합니다.

대상: app.cache.lifecycle · app.cache.redis_store(`CacheFlushStore`) ·
      app.store(`recreate_collection`)
워크플로우 단계: 적재 완료 -> [Redis 비우기 · semantic_cache 재생성] · miss 경로 저장 -> [상한 축출]

NOTE: 실제 Redis도 Chroma도 띄우지 않습니다. 여기서 보려는 건 연결이 아니라 **무엇을 어떤
      순서로 지우고, 무엇을 남기는가**입니다 — 세 저장소 중 하나만 비면 나머지가 낡은 채
      히트합니다.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError as RedisConnectionError

from app.cache.lifecycle import evict_over_capacity, invalidate_all
from app.cache.redis_store import CacheFlushStore, FlushResult, RedisNodes
from app.store import SEMANTIC_CACHE, CollectionHandle, get_semantic_cache

_NOW = datetime(2026, 9, 23, 12, 0, tzinfo=UTC)


def _instant(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


class _FakeRedis:
    """`scan_iter` · `unlink`만 흉내 내는 대역. `glob` 패턴은 접두사 + `*`만 지원한다."""

    def __init__(self, keys: set[str], *, error: Exception | None = None) -> None:
        self.keys = set(keys)
        self.error = error

    async def scan_iter(self, *, match: str, count: int):
        if self.error is not None:
            raise self.error
        prefix = match.rstrip("*")
        for key in sorted(self.keys):
            if key.startswith(prefix):
                yield key

    async def unlink(self, *keys: str) -> int:
        removed = self.keys & set(keys)
        self.keys -= removed
        return len(removed)


class _FakeCollection:
    def __init__(self, entries: dict[str, dict] | None = None) -> None:
        self.entries = dict(entries or {})
        self.deleted_batches: list[list[str]] = []

    def count(self) -> int:
        return len(self.entries)

    def get(self, *, include) -> dict:
        return {"ids": list(self.entries), "metadatas": list(self.entries.values())}

    def delete(self, *, ids) -> None:
        self.deleted_batches.append(list(ids))
        for entry_id in ids:
            self.entries.pop(entry_id, None)


def _eviction_count(reason: str) -> float:
    value = REGISTRY.get_sample_value("recommendation_cache_eviction_total", {"reason": reason})
    return value or 0.0


# ---- Redis 전체 삭제 ----


def test_flush_removes_both_cache_namespaces_on_every_node() -> None:
    first = _FakeRedis({"semantic-cache:exact:a", "semantic-cache:response:sc-a", "other:x"})
    second = _FakeRedis({"semantic-cache:response:sc-b"})
    store = CacheFlushStore(RedisNodes({"redis-0": first, "redis-1": second}), timeout_seconds=1.0)

    result = asyncio.run(store.flush())

    assert result == FlushResult(deleted=3, failed_nodes=())
    # 이름공간 밖의 키는 남긴다 — `FLUSHDB`가 아닌 이유다.
    assert first.keys == {"other:x"}
    assert second.keys == set()


def test_one_dead_node_does_not_stop_the_others() -> None:
    dead = _FakeRedis({"semantic-cache:exact:a"}, error=RedisConnectionError("down"))
    alive = _FakeRedis({"semantic-cache:exact:b"})
    store = CacheFlushStore(RedisNodes({"redis-0": dead, "redis-1": alive}), timeout_seconds=1.0)

    result = asyncio.run(store.flush())

    assert result.failed_nodes == ("redis-0",)
    assert alive.keys == set()


# ---- 적재 완료 시 무효화 ----


class _RecordingFlush:
    def __init__(self, log: list[str], *, failed: tuple[str, ...] = ()) -> None:
        self.log = log
        self.failed = failed

    async def flush(self) -> FlushResult:
        self.log.append("redis")
        return FlushResult(deleted=4, failed_nodes=self.failed)


class _ServerCollection:
    """서버 쪽 컬렉션 대역. **지워진 뒤의 호출은 실패한다** — 서버가 옛 id를 모르는 것과 같다."""

    def __init__(self, configuration: dict, entries: dict[str, dict]) -> None:
        self.configuration = configuration
        self.entries = dict(entries)
        self.dropped = False

    def count(self) -> int:
        self._ensure_alive()
        return len(self.entries)

    def query(self, **_kwargs) -> dict:
        self._ensure_alive()
        return {"ids": [list(self.entries)[:1]]}

    def _ensure_alive(self) -> None:
        if self.dropped:
            raise RuntimeError("Collection does not exist")


class _FakeChroma:
    """`get_or_create_collection` · `delete_collection`만 흉내 내는 클라이언트 대역.

    NOTE: `delete(ids=...)`를 가진 컬렉션을 돌려주지 않는다. 무효화가 id 삭제로 되돌아가면
          `AttributeError`가 `semantic_failed`로 드러난다.
    """

    def __init__(self, log: list[str], entries: dict[str, dict], *, drop_error=None) -> None:
        self.log = log
        self.collections: dict[str, _ServerCollection] = {}
        self.opened = 0
        self._seed = dict(entries)
        self._drop_error = drop_error

    def get_or_create_collection(self, *, name, configuration, embedding_function):
        self.opened += 1
        if name not in self.collections:
            self.collections[name] = _ServerCollection(configuration, self._seed)
            self._seed = {}
        return self.collections[name]

    def delete_collection(self, name: str) -> None:
        self.log.append("semantic")
        if self._drop_error is not None:
            raise self._drop_error
        self.collections.pop(name).dropped = True


def test_invalidation_clears_redis_before_the_semantic_cache() -> None:
    """본문이 Redis에 있으므로 Redis를 먼저 비우면 그 순간부터 낡은 답이 안 나간다."""
    log: list[str] = []
    client = _FakeChroma(log, {"sc-a": {}, "sc-b": {}})

    result = invalidate_all(flush_store=_RecordingFlush(log), client=client)

    assert log == ["redis", "semantic"]
    assert (result.redis_deleted, result.semantic_deleted) == (4, 2)
    assert result.succeeded is True


def test_invalidation_recreates_the_semantic_cache_instead_of_deleting_ids() -> None:
    """id로 지운 이력이 남은 컬렉션은 엔트리 100개째에서 레코드를 잃는다(#360) — 새로 만든다."""
    client = _FakeChroma([], {"sc-a": {}})
    get_semantic_cache(client)
    previous = client.collections[SEMANTIC_CACHE]

    invalidate_all(flush_store=_RecordingFlush([]), client=client)

    fresh = client.collections[SEMANTIC_CACHE]
    assert fresh is not previous and previous.dropped
    assert fresh.entries == {}
    assert fresh.configuration == {"hnsw": {"space": "cosine"}}


def test_a_redis_failure_still_clears_the_semantic_cache_and_is_reported() -> None:
    log: list[str] = []
    client = _FakeChroma(log, {"sc-a": {}})

    result = invalidate_all(flush_store=_RecordingFlush(log, failed=("redis-2",)), client=client)

    assert client.collections[SEMANTIC_CACHE].entries == {}
    assert result.redis_failed_nodes == ("redis-2",)
    assert result.succeeded is False


def test_a_chroma_failure_is_reported_not_raised() -> None:
    """적재는 이미 끝났다 — 무효화 실패는 결과로 돌려주고 종료 코드는 호출자가 정한다."""
    client = _FakeChroma([], {"sc-a": {}}, drop_error=RuntimeError("chroma down"))

    result = invalidate_all(flush_store=_RecordingFlush([]), client=client)

    assert result.semantic_failed is True
    assert result.succeeded is False


def test_an_online_handle_misses_once_then_opens_the_recreated_collection() -> None:
    """AI 프로세스는 옛 컬렉션을 들고 있다 — 한 번 실패(fail-open 미스)하고 새 컬렉션을 연다."""
    client = _FakeChroma([], {"sc-a": {}})
    handle = CollectionHandle(lambda: get_semantic_cache(client))
    with handle.use() as collection:
        assert collection.count() == 1

    invalidate_all(flush_store=_RecordingFlush([]), client=client)

    with pytest.raises(RuntimeError, match="does not exist"), handle.use() as collection:
        collection.query(query_embeddings=[[0.0]], n_results=1)
    with handle.use() as collection:
        assert collection is client.collections[SEMANTIC_CACHE]
        assert collection.count() == 0


# ---- 상한 초과 축출 ----


def _entry(*, created: datetime, expires: datetime) -> dict:
    return {"createdAt": _instant(created), "expiresAt": _instant(expires)}


def test_under_the_cap_nothing_is_read_or_deleted() -> None:
    collection = _FakeCollection({"sc-a": _entry(created=_NOW, expires=_NOW)})

    result = evict_over_capacity(collection, max_entries=1, now=_NOW)

    assert (result.expired, result.capacity) == (0, 0)
    assert collection.deleted_batches == []


def test_over_the_cap_expired_go_first_then_the_oldest_down_to_ninety_percent() -> None:
    later = _NOW + timedelta(hours=1)
    entries = {
        f"sc-{index}": _entry(created=_NOW - timedelta(minutes=index), expires=later)
        for index in range(11)
    }
    entries["sc-expired"] = _entry(created=_NOW, expires=_NOW - timedelta(seconds=1))
    entries["sc-unreadable"] = {"createdAt": _instant(_NOW), "expiresAt": "not-a-time"}
    collection = _FakeCollection(entries)
    expired_before = _eviction_count("expired")
    capacity_before = _eviction_count("capacity")

    result = evict_over_capacity(collection, max_entries=10, now=_NOW)

    # 상한 10의 90% = 9건까지. 살아 있는 11건 중 가장 먼저 심은 2건(sc-10, sc-9)이 나간다.
    assert (result.expired, result.capacity) == (2, 2)
    assert set(collection.entries) == {f"sc-{index}" for index in range(9)}
    assert _eviction_count("expired") == expired_before + 2
    assert _eviction_count("capacity") == capacity_before + 2
