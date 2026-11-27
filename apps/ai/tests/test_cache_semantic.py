"""
이 모듈은 L1 시맨틱 판정이 contracts/embedding.md 4절 히트 조건과 일치하는지 확인합니다.

대상: app.cache.semantic(거리·가드 판정 · fail-open) · app.cache.keys(가드 메타데이터)
워크플로우 단계: L0 판정(test_cache_lookup) -> [L1 판정 검증] -> HTTP 계약(test_cache_api)

NOTE: **오히트가 미스보다 나쁩니다.** 잘못된 히트가 시연에 한 번 나오면 RAG 신뢰성 논지가
      무너지므로, 히트 조건 일곱(거리 + 가드 다섯 + 만료) 각각을 **하나씩 깨뜨려** 미스가
      되는지 따로 확인합니다. 정상 경로 테스트 하나로는 가드가 아예 비교되지 않는 구현도
      통과합니다.

NOTE: **미스여도 `cosineDistance`가 남아야 합니다**(계약 7절). 임계값 `T`를 다시 볼 근거가
      그 분포이고, 값이 빠지면 #32를 다시 돌리는 수밖에 없습니다.

NOTE: 실제 Chroma도 실제 모델도 띄우지 않습니다. 여기서 보려는 건 연결이 아니라 **판정**이고,
      임계값 자체의 근거는 `scripts/measure/cache_threshold.py`의 회차입니다.
"""

import asyncio
from datetime import UTC, datetime, timedelta

from app.cache import (
    SemanticCacheLookup,
    build_semantic_cache_lookup,
    guard_metadata,
    normalize_query,
)
from app.config import get_settings
from app.embedding import EmbeddingTimeoutError
from app.store import StoreUnavailableError

_QUERY = "청주  맛집 알려줘"
_RESPONSE_KEY = "sc-9f3c1a2e6b404f2e9d552c1f0b7a8e31"
_MAX_DISTANCE = 0.15

# 넉넉한 예산. 데드라인 자체를 보는 테스트만 이 값을 줄인다.
_BUDGET = 5.0


class _FakeProvider:
    """`embed_query` 하나만 흉내 내는 대역. L1 경로가 쓰는 유일한 임베딩 호출이다."""

    def __init__(self, *, error: Exception | None = None, delay_seconds: float = 0.0) -> None:
        self.error = error
        self.delay_seconds = delay_seconds
        self.seen: list[str] = []

    async def embed_query(self, text: str) -> list[float]:
        self.seen.append(text)
        if self.delay_seconds:
            await asyncio.sleep(self.delay_seconds)
        if self.error is not None:
            raise self.error
        return [1.0, 0.0, 0.0]


class _FakeCollection:
    """`query` 하나만 흉내 내는 대역 — Chroma의 2차원 배열 모양을 그대로 돌려준다."""

    def __init__(
        self,
        *,
        distance: float | None = None,
        metadata: dict | None = None,
        error: Exception | None = None,
    ) -> None:
        self.distance = distance
        self.metadata = metadata
        self.error = error
        self.calls: list[dict] = []

    def query(self, **kwargs) -> dict:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        if self.distance is None:
            return {"ids": [[]], "metadatas": [[]], "distances": [[]]}
        return {
            "ids": [["entry-1"]],
            "metadatas": [[self.metadata]],
            "distances": [[self.distance]],
        }


def _entry(**overrides) -> dict:
    """히트하는 엔트리 메타데이터 — 가드는 코드가 소유한 값을 그대로 쓴다(계약 4절)."""
    metadata = {
        **guard_metadata(get_settings()),
        "responseKey": _RESPONSE_KEY,
        "expiresAt": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
    }
    metadata.update(overrides)
    return metadata


def _lookup(provider, collection) -> SemanticCacheLookup:
    return SemanticCacheLookup(provider, max_distance=_MAX_DISTANCE, collection=collection)


def _find(provider, collection, *, budget: float = _BUDGET):
    return asyncio.run(_lookup(provider, collection).find(_QUERY, deadline_seconds=budget))


# ---- 히트 조건 (contracts/embedding.md 4절) ----


def test_close_entry_with_matching_guards_hits() -> None:
    """거리가 `T` 안이고 가드가 전부 맞으면 `l1-hit`이다."""
    collection = _FakeCollection(distance=0.07, metadata=_entry())

    outcome = _find(_FakeProvider(), collection)

    assert outcome.hit is True
    assert outcome.response_key == _RESPONSE_KEY
    assert outcome.cosine_distance == 0.07
    assert outcome.embedding_latency_ms is not None
    assert outcome.timed_out is False


def test_the_threshold_boundary_is_inclusive() -> None:
    """히트 조건은 `distance <= T`다 — 경계값에서 미스로 접지 않는다(ADR-012)."""
    outcome = _find(_FakeProvider(), _FakeCollection(distance=_MAX_DISTANCE, metadata=_entry()))

    assert outcome.hit is True


def test_far_entry_misses_but_keeps_the_distance() -> None:
    """거리가 `T`를 넘으면 미스지만 **거리는 남는다** — `T` 재판정의 근거다(계약 7절)."""
    outcome = _find(_FakeProvider(), _FakeCollection(distance=0.31, metadata=_entry()))

    assert outcome.hit is False
    assert outcome.response_key is None
    assert outcome.cosine_distance == 0.31


def test_every_version_guard_can_break_the_hit_on_its_own() -> None:
    """가드 **하나만 달라도** 미스다. 거리는 히트 구간에 있어도 소용없다(계약 4절).

    가드가 바뀌었는데 히트가 나오면 **낡은 프롬프트·낡은 모델의 답변이 그대로 나간다** —
    무효화가 이 판정 하나에 걸려 있다.
    """
    for guard in guard_metadata(get_settings()):
        collection = _FakeCollection(distance=0.01, metadata=_entry(**{guard: "다른-값"}))

        outcome = _find(_FakeProvider(), collection)

        assert outcome.hit is False, f"{guard}가 달라도 히트했다"
        # 미스 사유가 거리가 아니어도 거리는 남는다.
        assert outcome.cosine_distance == 0.01


def test_a_missing_guard_field_misses() -> None:
    """가드 필드가 아예 없는 엔트리도 미스다 — `None != 기대값`이 그 판정이다."""
    metadata = _entry()
    del metadata["promptVersion"]

    outcome = _find(_FakeProvider(), _FakeCollection(distance=0.01, metadata=metadata))

    assert outcome.hit is False


def test_expired_entry_misses() -> None:
    """`expiresAt > now`도 히트 조건이다. Chroma에는 TTL이 없어 이 비교가 유일한 수명 판정이다."""
    expired = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    collection = _FakeCollection(distance=0.01, metadata=_entry(expiresAt=expired))

    outcome = _find(_FakeProvider(), collection)

    assert outcome.hit is False


def test_unreadable_expiry_is_treated_as_expired() -> None:
    """만료 시각을 못 읽으면 살아 있는 쪽으로 접지 않는다 — 접으면 수명 판정이 사라진다."""
    outcome = _find(
        _FakeProvider(), _FakeCollection(distance=0.01, metadata=_entry(expiresAt="어제"))
    )

    assert outcome.hit is False


def test_entry_without_response_key_misses() -> None:
    """돌려줄 키가 없으면 히트로 세지 않는다 — 호출자가 본문을 못 찾는다(계약 5절)."""
    metadata = _entry()
    del metadata["responseKey"]

    outcome = _find(_FakeProvider(), _FakeCollection(distance=0.01, metadata=metadata))

    assert outcome.hit is False


# ---- 조회 방식 (`S-06` · ADR-012 결정 6번) ----


def test_the_query_is_embedded_after_normalization() -> None:
    """임베딩 입력은 L0 해시와 **같은 정규화 함수**를 지난다(계약 3절).

    프리픽스(`query: `)를 붙이는 자리는 `EmbeddingProvider` 안이라 여기서는 안 보인다 —
    호출자가 문자열을 조립하지 않는 것이 계약 2절이다.
    """
    provider = _FakeProvider()

    _find(provider, _FakeCollection(distance=0.5, metadata=_entry()))

    assert provider.seen == [normalize_query(_QUERY)]


def test_the_lookup_asks_for_top_1_without_personalization() -> None:
    """조회 조건은 **질문만의 함수**다 — 사용자·지역·연령 필터를 걸지 않는다(`S-06`).

    개인화 조건이 섞이면 캐시 키가 사용자 수만큼 갈라져 히트율이 구조적으로 0에 수렴한다.
    """
    collection = _FakeCollection(distance=0.07, metadata=_entry())

    _find(_FakeProvider(), collection)

    assert len(collection.calls) == 1
    call = collection.calls[0]
    assert call["n_results"] == 1
    assert "where" not in call
    assert "where_document" not in call


def test_an_empty_collection_misses_without_a_distance() -> None:
    """엔트리가 없으면 거리도 없다 — 계약 4절 값 조합표의 마지막 행이다."""
    outcome = _find(_FakeProvider(), _FakeCollection(distance=None))

    assert outcome.hit is False
    assert outcome.cosine_distance is None
    # 임베딩은 이미 만들었다. 그 비용은 미스에도 든다(ADR-013).
    assert outcome.embedding_latency_ms is not None


def test_the_threshold_comes_from_its_own_setting() -> None:
    """`T`는 `NO_EVIDENCE` 하한과 **다른 설정 키**다 (contracts/embedding.md 4절).

    한 키로 묶으면 캐시를 조이는 순간 근거가 같이 사라진다 — 두 값이 재는 대상이 다르다.
    그쪽은 질문과 문서, 이쪽은 질문과 질문이다.
    """
    settings = get_settings()

    assert build_semantic_cache_lookup(settings).max_distance == (
        settings.semantic_cache_max_distance
    )
    assert settings.semantic_cache_max_distance != settings.retrieval_max_distance


# ---- fail-open (ADR-012 5절) ----


def test_chroma_failure_is_absorbed_as_miss() -> None:
    """Chroma 장애가 서비스 장애가 되면 안 된다 — 예외를 올리지 않는다."""
    collection = _FakeCollection(error=StoreUnavailableError("chroma is down"))

    outcome = _find(_FakeProvider(), collection)

    assert outcome.hit is False
    assert outcome.cosine_distance is None
    # 연결 실패는 타임아웃이 아니다. 합치면 포화 판정의 근거가 사라진다.
    assert outcome.timed_out is False


def test_embedding_timeout_is_absorbed_and_flagged() -> None:
    """동시성 상한에서 밀린 것은 miss지만 `lookupTimedOut`으로 남는다(ADR-013 결정 5번)."""
    provider = _FakeProvider(error=EmbeddingTimeoutError("concurrency limit"))

    outcome = _find(provider, _FakeCollection(distance=0.01, metadata=_entry()))

    assert outcome.hit is False
    assert outcome.timed_out is True


def test_a_slow_embedding_is_cut_by_the_remaining_budget() -> None:
    """예산을 넘기면 판정을 기다리지 않는다 — 큐 앞에서 그 대기가 곧 사용자 지연이다."""
    provider = _FakeProvider(delay_seconds=10.0)

    outcome = _find(provider, _FakeCollection(distance=0.01, metadata=_entry()), budget=0.01)

    assert outcome.hit is False
    assert outcome.timed_out is True


def test_no_budget_left_skips_the_embedding_entirely() -> None:
    """L0가 예산을 다 썼으면 임베딩을 시작하지 않는다 — 호출자 데드라인 밖의 CPU다."""
    provider = _FakeProvider()

    outcome = _find(provider, _FakeCollection(distance=0.01, metadata=_entry()), budget=0.0)

    assert outcome.hit is False
    assert outcome.timed_out is True
    assert provider.seen == []
