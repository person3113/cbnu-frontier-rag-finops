"""
이 모듈은 캐시 엔트리의 수명을 끝내는 두 경로를 담당합니다 — 적재 완료 시 무효화와 상한 축출입니다.

상위(호출자): batch.ingest(적재 완료 — 무효화) · app.cache.writer(저장 직후 — 축출)
하위(협력 모듈): app.cache.redis_store(노드 전체 삭제) · app.store(semantic_cache 컬렉션) ·
               app.cache.instrumentation(축출 계측)
워크플로우 단계: 적재 완료 -> [Redis 본문 · L0 삭제 -> semantic_cache 재생성] -> 다음 조회는 miss
                miss 경로 저장 -> [상한 초과면 만료 -> 오래된 순으로 삭제]

BUSINESS: **재적재가 끝나면 캐시를 통째로 비웁니다.** 캐시된 답변의 근거 항목은 적재 전
          `rag_documents`에서 나왔고, 적재가 끝난 행사를 지우고(`prune_stale`) 새 항목을 넣은
          뒤에도 캐시는 예전 근거를 그대로 돌려줍니다. 어느 답변이 어느 청크를 썼는지 캐시가
          기억하지 않으므로 골라 지울 수 없고, 전부 지우는 것이 유일하게 맞는 방법입니다.

NOTE: **세 저장소를 모두 지웁니다.** 하나만 비우면 나머지가 낡은 채 히트합니다 —
      본문만 지우면 L0 · L1이 히트해도 본문이 없어 Spring이 miss로 재분류하지만(안전),
      `semantic_cache`만 지우면 L0가 낡은 본문을 그대로 돌려줍니다.

NOTE: **Redis를 먼저, Chroma를 나중에 지웁니다.** 낡은 답이 나가려면 L0(또는 L1)와 본문이
      **둘 다** 살아 있어야 하는데, 본문이 Redis에 있으므로 Redis를 먼저 비우면 그 순간부터
      낡은 답은 안 나갑니다. 남은 벡터는 `body-missing` miss가 될 뿐입니다.
      Redis 노드가 실패해도 Chroma는 지웁니다 — 남겨 둘 이유가 없습니다.

NOTE: **축출은 LRU가 아니라 만료 → 오래 전에 심은 순(FIFO)입니다.** LRU를 하려면 히트마다
      "마지막 사용 시각"을 써야 하는데, 조회는 부수효과가 없다는 계약(contracts/cache-lookup.md
      2절)이 그걸 막습니다. 게다가 매일 비워지는 캐시라 하루 안에서 FIFO와 LRU의 차이는 작습니다.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from app.cache.instrumentation import record_eviction
from app.cache.redis_store import CacheFlushStore, build_cache_flush_store
from app.config import Settings, get_settings
from app.store import SEMANTIC_CACHE, recreate_collection

logger = logging.getLogger(__name__)

# 상한을 넘으면 이 비율까지 내려 둔다. 상한에 딱 맞춰 지우면 다음 저장마다 축출이 돌아
# 엔트리 전체 메타데이터를 매번 읽는다 — 10%를 비워 두면 그 비용이 1,000번에 한 번이 된다.
EVICTION_TARGET_RATIO = 0.9

# Chroma `delete(ids=...)` 한 번에 넘기는 id 수. 서버의 최대 배치 크기 아래로 끊는다.
_DELETE_BATCH = 1_000

_EXPIRES_AT = "expiresAt"
_CREATED_AT = "createdAt"
_REASON_EXPIRED = "expired"
_REASON_CAPACITY = "capacity"


@dataclass(frozen=True)
class InvalidationResult:
    """적재 완료 시 무효화 1회의 결과. 적재 회차 통계(`stats.json`)에 그대로 실린다.

    Attributes:
        invalidated_at: 무효화를 마친 시각(UTC, `...Z`).
            **히트율이 떨어진 시각과 맞춰 보는 값이다.**
        redis_deleted: 지운 Redis 키 수(본문 + L0).
        redis_failed_nodes: 못 지운 노드. 그 노드의 낡은 엔트리는 TTL(최대 24시간)까지 남는다.
        semantic_deleted: 지운 `semantic_cache` 엔트리 수.
        semantic_failed: `semantic_cache`를 못 지웠다.
    """

    invalidated_at: str
    redis_deleted: int
    redis_failed_nodes: tuple[str, ...]
    semantic_deleted: int
    semantic_failed: bool

    @property
    def succeeded(self) -> bool:
        return not self.redis_failed_nodes and not self.semantic_failed


@dataclass(frozen=True)
class EvictionResult:
    """축출 1회의 결과. 상한 안이면 둘 다 0이다."""

    expired: int = 0
    capacity: int = 0


def invalidate_all(
    settings: Settings | None = None,
    *,
    flush_store: CacheFlushStore | None = None,
    client=None,
) -> InvalidationResult:
    """캐시 세 저장소를 전부 비웁니다 — **적재 배치가 끝나는 자리에서 부릅니다.**

    Args:
        settings: 노드 목록이 있는 설정. 생략하면 프로세스 설정을 쓴다.
        flush_store: 주입할 Redis 포트. 테스트가 대역을 넣는 자리다.
        client: 주입할 Chroma 클라이언트. 생략하면 프로세스 클라이언트를 쓴다.

    Returns:
        지운 수와 실패 여부. **예외를 올리지 않는다** — 적재는 이미 끝났고, 무효화 실패를
        판정하는 건 호출자(`batch.ingest`의 종료 코드)의 몫이다.

    NOTE: 오프라인 배치에서 부르는 동기 함수다. Redis SDK가 비동기라 여기서 이벤트 루프를
          하나 연다 — 적재 배치에는 돌고 있는 루프가 없다.

    NOTE: **`semantic_cache`는 id로 지우지 않고 컬렉션을 새로 만든다**(#363). id로 수백 건 이상
          지운 컬렉션은 엔트리 100개째에서 일부 레코드를 `query()`에서 영구히 잃는다(chromadb
          1.5.9, #360). 이 함수는 매일 · 캐시 회차 사이마다 돌므로 그 조건이 매번 성립했다.
          `semantic_deleted`는 지우기 직전의 `count()`다.
    """
    resolved = settings or get_settings()
    store = flush_store if flush_store is not None else build_cache_flush_store(resolved)

    try:
        flushed = asyncio.run(store.flush())
        redis_deleted, redis_failed = flushed.deleted, flushed.failed_nodes
    except Exception:  # noqa: BLE001 - 노드 목록 파싱 실패 등. 그래도 Chroma는 지운다
        logger.exception("cache flush could not start; clearing semantic_cache anyway")
        redis_deleted, redis_failed = 0, ("*",)

    semantic_failed = False
    semantic_deleted = 0
    try:
        _, semantic_deleted = recreate_collection(SEMANTIC_CACHE, client)
    except Exception:  # noqa: BLE001 - Chroma SDK 실패가 여러 타입으로 온다
        logger.exception("semantic_cache invalidation failed")
        semantic_failed = True

    return InvalidationResult(
        invalidated_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        redis_deleted=redis_deleted,
        redis_failed_nodes=redis_failed,
        semantic_deleted=semantic_deleted,
        semantic_failed=semantic_failed,
    )


def evict_over_capacity(
    collection, *, max_entries: int, now: datetime | None = None
) -> EvictionResult:
    """`semantic_cache`가 상한을 넘었으면 상한의 90%까지 지웁니다 — **스레드에서 부릅니다.**

    Args:
        collection: `semantic_cache` 컬렉션. `count` · `get` · `delete`만 쓴다.
        max_entries: 상한(`SEMANTIC_CACHE_MAX_ENTRIES`).
        now: 만료 판정 기준 시각. 테스트가 고정하는 자리다.

    Returns:
        이유별로 지운 수. 상한 안이면 `count()` 한 번으로 끝난다.

    NOTE: **만료된 엔트리는 상한과 무관하게 전부 지운다.** 어차피 히트하지 않고
          (`expiresAt > now`), 남겨 두면 top-1 자리를 차지해 살아 있는 이웃을 가린다.
          `expiresAt`을 못 읽는 엔트리도 만료로 본다 — L1 판정(`app.cache.semantic`)과
          같은 규칙이다. 블로킹 HTTP라 이벤트 루프에서 직접 부르지 않는다.

    NOTE: Redis의 본문 · L0는 건드리지 않는다. 지운 벡터의 L0는 본문과 함께 살아 있어 정상
          히트하고, 둘 다 TTL로 끝난다 — 어긋난 상태가 생기지 않는다.
    """
    if collection.count() <= max_entries:
        return EvictionResult()

    moment = now or datetime.now(UTC)
    rows = collection.get(include=["metadatas"])
    entries = list(zip(rows["ids"], rows["metadatas"] or [], strict=False))

    expired = [entry_id for entry_id, meta in entries if not _alive(meta, moment)]
    alive = sorted(
        ((entry_id, meta) for entry_id, meta in entries if _alive(meta, moment)),
        key=lambda item: str((item[1] or {}).get(_CREATED_AT, "")),
    )
    target = int(max_entries * EVICTION_TARGET_RATIO)
    overflow = max(0, len(alive) - target)
    oldest = [entry_id for entry_id, _ in alive[:overflow]]

    _delete_ids(collection, expired)
    _delete_ids(collection, oldest)
    record_eviction(_REASON_EXPIRED, len(expired))
    record_eviction(_REASON_CAPACITY, len(oldest))
    return EvictionResult(expired=len(expired), capacity=len(oldest))


def _alive(metadata: dict | None, now: datetime) -> bool:
    """엔트리의 `expiresAt`이 `now` 뒤인가. 없거나 못 읽으면 만료다."""
    value = (metadata or {}).get(_EXPIRES_AT)
    if not isinstance(value, str):
        return False
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return False
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment > now


def _delete_ids(collection, ids: list[str]) -> int:
    """id 목록을 배치로 끊어 지우고 지운 수를 돌려줍니다."""
    for start in range(0, len(ids), _DELETE_BATCH):
        collection.delete(ids=ids[start : start + _DELETE_BATCH])
    return len(ids)
