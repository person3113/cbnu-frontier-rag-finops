"""
이 모듈은 캐시 미스 한 건이 질의를 몇 번 **추론**하는지를 실제 조립으로 셉니다(#352).

대상: app.embedding.base(질의 벡터 메모) — 호출자 셋(app.cache.semantic · app.rag.search ·
      app.cache.writer)은 고치지 않고 같은 provider 하나를 물린다
워크플로우 단계: L1 조회 -> RAG 검색 -> 캐시 저장 -> [임베딩 히스토그램 카운트 델타]

NOTE: 세는 값은 `recommendation_embedding_duration_seconds_count{kind="query"}`입니다.
      #145 회차가 요청당 임베딩을 이 카운트로 읽었으므로, 재측정과 같은 눈금으로 봅니다.

NOTE: Chroma도 Redis도 띄우지 않습니다. 여기서 보려는 건 연결이 아니라 **같은 provider를
      지나는 세 호출 중 몇 번이 모델까지 가는가**입니다.
"""

import asyncio

from prometheus_client import REGISTRY

from app.cache import CacheWriter, SemanticCacheLookup
from app.config import Settings, get_settings
from app.embedding import EmbeddingProvider, build_provider
from app.rag.prompt import PROMPT_VERSION
from app.rag.search import ChromaDocumentRetriever


class _EmptyCollection:
    """빈 컬렉션 — L1은 미스, 검색은 근거 없음이 된다. 둘 다 임베딩은 끝까지 돈다."""

    def query(self, **_kwargs) -> dict:
        return {"ids": [[]], "documents": [[]], "metadatas": [[]], "distances": [[]]}


class _SinkCollection:
    """저장 쪽 대역 — 받은 것을 버린다. 상한 확인(#144)이 부르는 셋도 비어 있게 답한다."""

    def upsert(self, **_kwargs) -> None:
        return None

    def count(self) -> int:
        return 0


class _SinkStore:
    async def put(self, **_kwargs) -> None:
        return None


def _answered() -> dict:
    return {
        "outcome": "ANSWERED",
        "answer": "상당산성이 무난합니다.",
        "items": [],
        "degradedReason": None,
        "meta": {"model": "mock-answering", "promptVersion": PROMPT_VERSION},
    }


def _query_inferences() -> float:
    value = REGISTRY.get_sample_value(
        "recommendation_embedding_duration_seconds_count", {"kind": "query"}
    )
    return value or 0.0


def _one_miss(provider: EmbeddingProvider, query: str) -> float:
    """조회 -> 검색 -> 저장을 한 lifespan 안에서 돌리고, 그동안의 추론 횟수를 돌려줍니다."""
    settings = get_settings()
    lookup = SemanticCacheLookup(
        provider, max_distance=0.15, settings=settings, collection=_EmptyCollection()
    )
    retriever = ChromaDocumentRetriever(
        provider, max_distance=0.5, candidate_multiplier=3, collection=_EmptyCollection()
    )
    writer = CacheWriter(_SinkStore(), provider, settings, collection=_SinkCollection())

    async def main() -> None:
        await provider.startup()
        try:
            outcome = await lookup.find(query, deadline_seconds=5.0)
            assert outcome.hit is False
            await retriever.search(query, limit=5)
            await writer.store(query, _answered())
        finally:
            await provider.shutdown()

    before = _query_inferences()
    asyncio.run(main())
    return _query_inferences() - before


def test_a_normalized_query_is_inferred_once_per_miss() -> None:
    """원문이 이미 정규화 형태면 세 자리가 벡터 하나를 나눠 쓴다 — 3회가 1회가 된다."""
    provider = build_provider("stub", settings=Settings(_env_file=None))

    assert _one_miss(provider, "청주 가볼 만한 곳") == 1.0


def test_search_keeps_its_own_vector_when_the_raw_query_differs() -> None:
    """원문이 정규화와 다르면 검색은 원문 벡터를 따로 만든다 — 검색 입력은 바뀌지 않는다.

    조회와 저장은 같은 정규화 문자열이라 여전히 한 번이다. 그래서 3회가 2회다.
    """
    provider = build_provider("stub", settings=Settings(_env_file=None))

    assert _one_miss(provider, "청주  KTX 역 근처") == 2.0


def test_without_the_memo_a_miss_infers_three_times() -> None:
    """대조군 — 메모를 끄면 #145가 잰 "미스 = 3회"로 돌아간다."""
    settings = Settings(_env_file=None, embedding_query_memo_size=0)
    provider = build_provider("stub", settings=settings)

    assert _one_miss(provider, "청주 가볼 만한 곳") == 3.0
