"""
이 모듈은 miss 경로 저장이 조회 계층과 **같은 키 · 같은 가드**로 세 곳을 심는지 확인합니다.

대상: app.cache.writer(저장 판정 · 순서 · fail-open) · app.cache.redis_store(트랜잭션 쓰기) ·
      app.api.recommend(응답 뒤 백그라운드 저장)
워크플로우 단계: 추천 체인 -> 응답 -> [저장 검증] -> L0 조회 · L1 판정(test_cache_semantic)

NOTE: **저장한 것을 조회 코드로 다시 읽어 봅니다.** 저장 쪽만 따로 검증하면 가드 이름 하나가
      어긋나도 두 테스트 파일이 각자 통과하고, 증상은 운영에서 "L1이 영영 안 맞는다"로만
      보입니다(contracts/embedding.md 4절).

NOTE: 실제 Redis도 Chroma도 띄우지 않습니다. 여기서 보려는 건 연결이 아니라 **무엇을 어디에
      같은 키로 넣었는가**입니다.
"""

import asyncio
import json
from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from app.api.recommend import get_cache_writer, get_chain
from app.cache import (
    CACHE_SCHEMA_VERSION,
    GUARD_METADATA_KEYS,
    RESPONSE_KEY_PREFIX,
    CacheEntryStore,
    CacheUnavailableError,
    CacheWriter,
    RedisNodes,
    SemanticCacheLookup,
    exact_cache_key,
    guard_metadata,
    response_key_for,
)
from app.config import get_settings
from app.llm import LLMProvider, LLMUsage, ProviderRouter
from app.main import app
from app.rag import PROMPT_VERSION, RecommendationChain
from app.rag.fixtures import DEFAULT_FIXTURES, FixtureRetriever
from app.store import StoreUnavailableError

_QUERY = "청주  맛집 알려줘"
_ITEM = {
    "contentId": "126508",
    "contentType": "TOURIST_SPOT",
    "title": "국립중앙과학관",
    "description": "대전 유성구의 과학관",
    "address": "대전 유성구 대덕대로 481",
    "eventPeriod": None,
}


def _response(**overrides) -> dict:
    """`POST /internal/recommend` 응답 본문의 JSON 모양 — 저장자가 받는 그대로다."""
    body = {
        "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
        "outcome": "ANSWERED",
        "answer": "국립중앙과학관이 무난합니다.",
        "items": [_ITEM],
        "degradedReason": None,
        "meta": {"model": "mock-answering", "promptVersion": PROMPT_VERSION},
    }
    body.update(overrides)
    return body


class _FakeEntryStore:
    """`CacheEntryStore.put`만 흉내 내는 대역."""

    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.puts: list[dict] = []

    async def put(self, **kwargs) -> None:
        if self.error is not None:
            raise self.error
        self.puts.append(kwargs)


class _FakeProvider:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.seen: list[str] = []

    async def embed_query(self, text: str) -> list[float]:
        self.seen.append(text)
        if self.error is not None:
            raise self.error
        return [1.0, 0.0, 0.0]


class _FakeCollection:
    """`upsert`로 받은 엔트리를 `query`로 돌려주는 대역 — 저장과 조회를 한 컬렉션에서 잇는다."""

    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.entries: dict[str, dict] = {}

    def upsert(self, *, ids, embeddings, metadatas) -> None:
        if self.error is not None:
            raise self.error
        for entry_id, vector, metadata in zip(ids, embeddings, metadatas, strict=True):
            self.entries[entry_id] = {"vector": vector, "metadata": metadata}

    def query(self, **_kwargs) -> dict:
        (entry_id, entry), *_ = self.entries.items()
        return {"ids": [[entry_id]], "metadatas": [[entry["metadata"]]], "distances": [[0.0]]}

    # 상한 확인(#144)이 부르는 셋. 축출 규칙 자체는 test_cache_lifecycle.py가 본다.
    def count(self) -> int:
        return len(self.entries)

    def get(self, *, include) -> dict:
        return {
            "ids": list(self.entries),
            "metadatas": [entry["metadata"] for entry in self.entries.values()],
        }

    def delete(self, *, ids) -> None:
        for entry_id in ids:
            self.entries.pop(entry_id, None)


def _writer(store=None, provider=None, collection=None) -> CacheWriter:
    return CacheWriter(
        store or _FakeEntryStore(),
        provider or _FakeProvider(),
        get_settings(),
        collection=collection if collection is not None else _FakeCollection(),
    )


def _write_count(target: str, result: str) -> float:
    value = REGISTRY.get_sample_value(
        "recommendation_cache_write_total", {"target": target, "result": result}
    )
    return value or 0.0


def _skip_count(outcome: str) -> float:
    value = REGISTRY.get_sample_value(
        "recommendation_cache_write_skipped_total", {"outcome": outcome}
    )
    return value or 0.0


# ---- 세 등록이 같은 responseKey를 가리킨다 ----


def test_three_registrations_point_to_the_same_response_key() -> None:
    store, collection = _FakeEntryStore(), _FakeCollection()

    asyncio.run(_writer(store, collection=collection).store(_QUERY, _response()))

    (put,) = store.puts
    response_key = response_key_for(_QUERY)
    assert put["response_key"] == response_key
    # L0 키는 조회가 쓰는 함수 그대로다 — 다른 코드로 해시를 만들면 영원히 안 맞는다.
    assert put["exact_key"] == exact_cache_key(_QUERY)
    assert list(collection.entries) == [response_key]
    assert collection.entries[response_key]["metadata"]["responseKey"] == response_key


def test_response_key_is_opaque_and_deterministic() -> None:
    """같은 질의는 같은 키 — 동시 미스 두 건이 본문을 두 벌 쌓지 않는다."""
    key = response_key_for(_QUERY)

    assert key.startswith("sc-")
    assert len(key.removeprefix("sc-")) == 64
    assert key == response_key_for(_QUERY)
    # 정규화 후 같은 질의는 같은 키다(contracts/embedding.md 3절).
    assert key == response_key_for("청주 맛집 알려줘")
    assert key != response_key_for("대전 맛집 알려줘")


def test_a_guard_change_moves_the_response_key() -> None:
    """가드가 바뀌면 키도 바뀐다 — 새 규칙의 답이 낡은 엔트리를 덮어쓰지 않는다."""
    settings = get_settings().model_copy(update={"embedding_revision": "other-revision"})

    assert response_key_for(_QUERY, settings) != response_key_for(_QUERY)


# ---- 저장 대상 판정 ----


def test_degraded_response_is_stored_nowhere() -> None:
    store, provider, collection = _FakeEntryStore(), _FakeProvider(), _FakeCollection()
    before = _skip_count("DEGRADED")

    degraded = _response(outcome="DEGRADED", answer=None, degradedReason="AI_TIMEOUT")
    asyncio.run(_writer(store, provider, collection).store(_QUERY, degraded))

    assert store.puts == []
    assert provider.seen == []
    assert collection.entries == {}
    assert _skip_count("DEGRADED") == before + 1


def test_degraded_reason_alone_blocks_the_write() -> None:
    """`outcome`이 뭐든 `degradedReason`이 있으면 넣지 않는다 — 판정 필드가 둘이라 둘 다 본다."""
    store = _FakeEntryStore()

    asyncio.run(_writer(store).store(_QUERY, _response(degradedReason="AI_TIMEOUT")))

    assert store.puts == []


def test_no_evidence_response_is_stored_nowhere() -> None:
    """`NO_EVIDENCE`는 넣지 않는다 — 근거는 contracts/cache-lookup.md 7절."""
    store, collection = _FakeEntryStore(), _FakeCollection()
    before = _skip_count("NO_EVIDENCE")

    no_evidence = _response(outcome="NO_EVIDENCE", answer=None, items=[])
    asyncio.run(_writer(store, collection=collection).store(_QUERY, no_evidence))

    assert store.puts == []
    assert collection.entries == {}
    assert _skip_count("NO_EVIDENCE") == before + 1


# ---- 값의 모양 ----


def test_body_has_exactly_the_seven_contract_fields() -> None:
    store = _FakeEntryStore()

    asyncio.run(_writer(store).store(_QUERY, _response()))

    body = json.loads(store.puts[0]["body"])
    assert set(body) == {
        "answer",
        "items",
        "model",
        "promptVersion",
        "cacheSchemaVersion",
        "createdAt",
        "expiresAt",
    }
    assert body["answer"] == "국립중앙과학관이 무난합니다."
    # 사용자에게 나간 `items[]`를 그대로 담는다 — 히트와 미스가 같은 본문을 내야 `S-06`이 선다.
    assert body["items"] == [_ITEM]
    assert body["model"] == "mock-answering"
    assert body["promptVersion"] == PROMPT_VERSION
    assert body["cacheSchemaVersion"] == CACHE_SCHEMA_VERSION


def test_every_expiry_follows_one_ttl() -> None:
    """Redis TTL · 본문의 `expiresAt` · `semantic_cache`의 `expiresAt`이 같은 값이다."""
    store, collection = _FakeEntryStore(), _FakeCollection()
    ttl = get_settings().cache_ttl_seconds

    asyncio.run(_writer(store, collection=collection).store(_QUERY, _response()))

    put = store.puts[0]
    body = json.loads(put["body"])
    metadata = collection.entries[put["response_key"]]["metadata"]
    assert put["ttl_seconds"] == ttl
    assert body["createdAt"].endswith("Z")
    assert body["expiresAt"] == metadata["expiresAt"]
    assert body["createdAt"] == metadata["createdAt"]
    lifetime = datetime.fromisoformat(body["expiresAt"]) - datetime.fromisoformat(body["createdAt"])
    assert lifetime.total_seconds() == ttl


def test_semantic_entry_matches_the_contract_schema() -> None:
    """메타데이터는 `responseKey` + 가드 다섯 + `createdAt` · `expiresAt`이다(embedding.md 4절)."""
    collection = _FakeCollection()

    asyncio.run(_writer(collection=collection).store(_QUERY, _response()))

    (entry,) = collection.entries.values()
    assert set(entry["metadata"]) == {"responseKey", *GUARD_METADATA_KEYS, "createdAt", "expiresAt"}
    for field, value in guard_metadata().items():
        assert entry["metadata"][field] == value


def test_the_semantic_entry_embeds_the_normalized_query() -> None:
    """조회와 같은 정규화를 지난 문자열로 임베딩한다 — 다르면 같은 질문의 거리가 0이 아니다."""
    provider = _FakeProvider()

    asyncio.run(_writer(provider=provider).store(_QUERY, _response()))

    assert provider.seen == ["청주 맛집 알려줘"]


def test_the_lookup_side_hits_what_the_writer_stored() -> None:
    """저장한 엔트리를 **L1 판정자가 그대로 히트로 읽는다** — 가드 이름이 갈리면 깨진다."""
    collection = _FakeCollection()
    asyncio.run(_writer(collection=collection).store(_QUERY, _response()))

    lookup = SemanticCacheLookup(
        _FakeProvider(), max_distance=0.15, settings=get_settings(), collection=collection
    )
    outcome = asyncio.run(lookup.find(_QUERY, deadline_seconds=5.0))

    assert outcome.hit is True
    assert outcome.response_key == response_key_for(_QUERY)


# ---- 부분 실패 ----


def test_redis_failure_skips_the_semantic_entry_without_raising() -> None:
    """본문 없이 벡터만 심으면 L1 히트가 전부 `body-missing`이 된다 — 그래서 건너뛴다."""
    provider, collection = _FakeProvider(), _FakeCollection()
    failed_before = _write_count("redis", "failed")
    skipped_before = _write_count("semantic", "skipped")

    store = _FakeEntryStore(error=CacheUnavailableError("down"))
    asyncio.run(_writer(store, provider, collection).store(_QUERY, _response()))

    assert provider.seen == []
    assert collection.entries == {}
    assert _write_count("redis", "failed") == failed_before + 1
    assert _write_count("semantic", "skipped") == skipped_before + 1


def test_chroma_failure_keeps_the_redis_entries_and_is_counted() -> None:
    store = _FakeEntryStore()
    stored_before = _write_count("redis", "stored")
    failed_before = _write_count("semantic", "failed")

    collection = _FakeCollection(error=StoreUnavailableError("down"))
    asyncio.run(_writer(store, collection=collection).store(_QUERY, _response()))

    assert len(store.puts) == 1
    assert _write_count("redis", "stored") == stored_before + 1
    assert _write_count("semantic", "failed") == failed_before + 1


def test_a_write_over_the_cap_evicts_the_oldest_entry() -> None:
    """저장 직후 상한을 본다(#144) — 넘으면 방금 넣은 것이 아니라 오래된 것이 나간다."""
    collection = _FakeCollection()
    alive = (datetime.now(UTC) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for index in range(2):
        collection.entries[f"sc-old-{index}"] = {
            "vector": [1.0, 0.0, 0.0],
            "metadata": {"createdAt": f"2026-01-0{index + 1}T00:00:00Z", "expiresAt": alive},
        }
    # 상한 2에 3건이면 90%(1건)까지 내린다 — 남는 건 가장 최근에 심은 하나다.
    settings = get_settings().model_copy(update={"semantic_cache_max_entries": 2})
    writer = CacheWriter(_FakeEntryStore(), _FakeProvider(), settings, collection=collection)

    asyncio.run(writer.store(_QUERY, _response()))

    assert list(collection.entries) == [response_key_for(_QUERY, settings)]


# ---- Redis 트랜잭션 ----


class _FakePipeline:
    def __init__(self, owner) -> None:
        self.owner = owner

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc) -> None:
        return None

    def set(self, key, value, ex=None) -> None:
        self.owner.commands.append((key, value, ex))

    async def execute(self) -> list:
        return [True] * len(self.owner.commands)


class _FakeRedis:
    def __init__(self) -> None:
        self.commands: list[tuple] = []
        self.transaction: bool | None = None

    def pipeline(self, transaction: bool = True) -> _FakePipeline:
        self.transaction = transaction
        return _FakePipeline(self)


def test_redis_writes_body_and_l0_in_one_transaction_with_one_ttl() -> None:
    client = _FakeRedis()
    store = CacheEntryStore(RedisNodes.single(client), timeout_seconds=1.0)

    asyncio.run(
        store.put(
            response_key="sc-abc", body="{}", exact_key="semantic-cache:exact:x", ttl_seconds=60
        )
    )

    assert client.transaction is True
    assert client.commands == [
        (f"{RESPONSE_KEY_PREFIX}sc-abc", "{}", 60),
        ("semantic-cache:exact:x", "sc-abc", 60),
    ]


# ---- 엔드포인트 ----


class _Answering(LLMProvider):
    def __init__(self) -> None:
        super().__init__(model="mock-answering", timeout_seconds=1.0)
        self.name = "stub"

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        return "국립중앙과학관이 무난합니다.", LLMUsage(
            model=self._model, input_tokens=2431, output_tokens=218
        )


def _chain() -> RecommendationChain:
    return RecommendationChain(
        FixtureRetriever(documents=DEFAULT_FIXTURES),
        ProviderRouter([_Answering()], failure_threshold=3, reset_seconds=30.0),
        max_items=5,
    )


def _payload() -> dict:
    return {
        "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
        "query": _QUERY,
        "expiresAt": (datetime.now(UTC) + timedelta(seconds=30)).isoformat(),
    }


class _RecordingWriter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def store(self, query: str, response: dict) -> None:
        self.calls.append((query, response))


def test_endpoint_hands_the_exact_response_body_to_the_writer() -> None:
    """저장자가 받는 값이 **사용자에게 나간 본문 그대로**다 — 따로 조립하면 `items[]`가 갈린다."""
    writer = _RecordingWriter()
    app.dependency_overrides[get_chain] = lambda: _chain()
    app.dependency_overrides[get_cache_writer] = lambda: writer
    try:
        response = TestClient(app).post("/internal/recommend", json=_payload())
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    ((query, stored),) = writer.calls
    assert query == _payload()["query"]
    assert stored == response.json()


def test_endpoint_skips_writing_when_the_writer_is_disabled() -> None:
    """`CACHE_WRITE_ENABLED=false`면 응답은 그대로 나가고 저장만 없다."""
    app.dependency_overrides[get_chain] = lambda: _chain()
    app.dependency_overrides[get_cache_writer] = lambda: None
    try:
        response = TestClient(app).post("/internal/recommend", json=_payload())
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
