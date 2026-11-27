"""
이 모듈은 두 컬렉션이 `cosine`으로, 그리고 재사용 가능하게 확보되는지 검증합니다.

대상: apps/ai/app/store (Chroma 클라이언트와 컬렉션 정의)
워크플로우 단계: [계약 검증] -> 적재(#26) · 검색(#26) · 시맨틱 캐시(#31)가 같은 컬렉션을 연다

NOTE: 실제 서버 없이 도는 테스트입니다. 클라이언트를 대역으로 넣어 **무엇을 요구했는지**를
      봅니다. 서버가 그 요구를 실제로 반영했는지는 `test_store_server.py`(`-m chroma`)가
      되읽어서 확인합니다 — 둘을 합치면 매 PR 검증이 Docker를 요구하게 됩니다.
"""

from __future__ import annotations

import pytest

from app.store import (
    COLLECTION_NAMES,
    DISTANCE_METRIC,
    RAG_DOCUMENTS,
    SEMANTIC_CACHE,
    CollectionHandle,
    StoreConfigurationError,
    StoreUnavailableError,
    collection_configuration,
    evaluation_collection_name,
    get_collection,
    get_rag_documents,
    get_semantic_cache,
)


class FakeCollection:
    """이름과 생성 설정만 기억하는 컬렉션 대역."""

    def __init__(self, name: str, configuration: dict) -> None:
        self.name = name
        self.configuration = configuration


class FakeClient:
    """`get_or_create_collection`의 호출 인자를 기록하고, 같은 이름에는 같은 객체를 돌려준다."""

    def __init__(self) -> None:
        self.calls: list[dict] = []
        self._collections: dict[str, FakeCollection] = {}

    def get_or_create_collection(self, *, name, configuration, embedding_function):
        self.calls.append(
            {
                "name": name,
                "configuration": configuration,
                "embedding_function": embedding_function,
            }
        )
        return self._collections.setdefault(name, FakeCollection(name, configuration))


class BrokenClient:
    """연결이 끊긴 서버 대역 — SDK가 어떤 예외를 내든 계층의 어휘로 바뀌는지 본다."""

    def get_or_create_collection(self, **_kwargs):
        raise RuntimeError("connection refused")


def test_both_collections_are_created_with_cosine() -> None:
    """`rag_documents`와 `semantic_cache` 모두 `hnsw:space=cosine`으로 생성된다."""
    client = FakeClient()

    get_rag_documents(client)
    get_semantic_cache(client)

    assert [call["name"] for call in client.calls] == [RAG_DOCUMENTS, SEMANTIC_CACHE]
    for call in client.calls:
        assert call["configuration"] == {"hnsw": {"space": "cosine"}}


def test_the_distance_metric_matches_the_contract() -> None:
    """거리 지표의 정본은 `contracts/embedding.md` 4절의 `cosine` 하나다."""
    assert DISTANCE_METRIC == "cosine"
    assert collection_configuration()["hnsw"]["space"] == DISTANCE_METRIC


def test_the_two_collections_are_not_merged() -> None:
    """두 컬렉션을 합치지 않는다 (ADR-012 결정 1번)."""
    assert COLLECTION_NAMES == (RAG_DOCUMENTS, SEMANTIC_CACHE)
    assert RAG_DOCUMENTS != SEMANTIC_CACHE


def test_chroma_never_embeds_on_its_own() -> None:
    """벡터를 만드는 자리는 `EmbeddingProvider` 하나다 — Chroma에 임베딩 함수를 붙이지 않는다."""
    client = FakeClient()

    get_rag_documents(client)

    assert client.calls[0]["embedding_function"] is None


def test_an_existing_collection_is_reused() -> None:
    """온디맨드 재기동이 정상 경로다 — 두 번째 호출이 새 컬렉션을 만들지 않는다 (ADR-003)."""
    client = FakeClient()

    first = get_rag_documents(client)
    second = get_rag_documents(client)

    assert first is second


def test_unknown_collections_are_refused() -> None:
    """이 계층이 소유하지 않은 이름은 만들지 않는다 — 오타가 빈 컬렉션으로 새지 않게 한다."""
    client = FakeClient()

    with pytest.raises(StoreConfigurationError):
        get_collection("rag_document", client)

    assert client.calls == []


def test_measurement_collections_are_allowed_under_a_prefix() -> None:
    """평가 회차(#275)는 `eval_` 이름공간을 쓴다 — 거리 지표는 운영과 같은 자리에서 붙는다.

    NOTE: 모델 3종을 비교하려면 같은 코퍼스가 모델 수만큼 필요하다. 운영 컬렉션을 덮어 가며
          재면 회차마다 기본 모델을 되돌려 놓아야 하고, 되돌리기 전에 검색을 한 번 돌리면
          그게 무슨 모델의 결과인지 알 수 없다.
    """
    client = FakeClient()

    collection = get_collection(evaluation_collection_name("fallback"), client)

    assert collection.name == "eval_fallback"
    assert client.calls[0]["configuration"] == {"hnsw": {"space": DISTANCE_METRIC}}


def test_connection_failures_speak_the_store_vocabulary() -> None:
    """SDK 예외를 그대로 흘리지 않는다 — 호출자가 fail-open을 판단할 어휘로 바꾼다."""
    with pytest.raises(StoreUnavailableError):
        get_rag_documents(BrokenClient())


def test_a_handle_opens_the_collection_once() -> None:
    """요청마다 `get_or_create`를 보내지 않는다 — 보내면 검색 1건이 HTTP 두 번이다 (#337)."""
    client = FakeClient()
    handle = CollectionHandle(lambda: get_rag_documents(client))

    for _ in range(3):
        with handle.use():
            pass

    assert len(client.calls) == 1


def test_a_handle_reopens_after_a_failed_call() -> None:
    """실패한 호출 뒤에는 다시 연다 — Chroma 볼륨이 초기화돼 컬렉션이 새로 생겨도 복구된다."""
    client = FakeClient()
    handle = CollectionHandle(lambda: get_rag_documents(client))

    with pytest.raises(RuntimeError), handle.use():
        raise RuntimeError("collection does not exist")
    with handle.use():
        pass

    assert len(client.calls) == 2


def test_an_injected_collection_is_never_replaced() -> None:
    """주입된 대역은 실패해도 버리지 않는다 — 버리면 테스트가 실제 Chroma를 연다."""
    injected = FakeCollection(RAG_DOCUMENTS, collection_configuration())

    def refuse_to_open():
        raise AssertionError("an injected handle must not open the process collection")

    handle = CollectionHandle(refuse_to_open, injected)

    with pytest.raises(RuntimeError), handle.use():
        raise RuntimeError("query failed")
    with handle.use() as collection:
        assert collection is injected
