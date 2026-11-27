"""
이 모듈은 Chroma 검색 구현의 **되묶기 · 하한 판정 · 항목 변환**을 확인합니다.

대상: app.rag.search (`ChromaDocumentRetriever`)
워크플로우 단계: 적재(#136) -> [검색 검증] -> 체인의 `S-03` 분기(test_recommend_chain)

NOTE: 실제 Chroma도 실제 모델도 쓰지 않습니다. 컬렉션은 정해진 응답을 돌려주는 대역이고
      질의 벡터는 스텁이 냅니다 — 여기서 확인하려는 건 **"거리를 어떻게 해석하는가"**이지
      유사도 자체가 아닙니다. "관련 문서가 실제로 올라오는가"는 스모크 회차가 눈으로 봤고
      (`_docs/reports/raw/260919-retrieval-threshold.md`), 정량 평가는 #70입니다.
"""

from __future__ import annotations

import asyncio

from app.config import Settings
from app.embedding.factory import build_provider
from app.rag import ContentType
from app.rag.search import ChromaDocumentRetriever


class FakeCollection:
    """`query`에 넘어온 인자를 기록하고, 미리 정한 청크를 거리 오름차순으로 돌려준다."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows
        self.n_results: int | None = None
        self.where: dict | None = None
        self.calls = 0

    def query(self, *, query_embeddings, n_results, where=None, include) -> dict:
        self.calls += 1
        self.n_results = n_results
        self.where = where
        self.include = include
        rows = [row for row in self.rows if _passes(row["metadata"], where)][:n_results]
        return {
            "ids": [[row["id"] for row in rows]],
            "documents": [[row["text"] for row in rows]],
            "metadatas": [[row["metadata"] for row in rows]],
            "distances": [[row["distance"] for row in rows]],
        }


def _passes(metadata: dict, where: dict | None) -> bool:
    """Chroma `where`의 `sido` 조건만 흉내 낸다 — 키가 없는 메타데이터는 걸리지 않는다."""
    if where is None:
        return True
    condition = where["sido"]
    allowed = condition["$in"] if isinstance(condition, dict) else [condition]
    return metadata.get("sido") in allowed


def _chunk(content_id: str, index: int, distance: float, **metadata) -> dict:
    base = {
        "contentId": content_id,
        "chunkIndex": index,
        "contentType": ContentType.TOURIST_SPOT.value,
        "title": f"항목 {content_id}",
    }
    base.update(metadata)
    return {
        "id": f"{content_id}#{index}",
        "text": f"{content_id}번 항목의 {index}번째 청크 원문",
        "metadata": base,
        "distance": distance,
    }


def _search(
    collection,
    *,
    limit: int = 5,
    max_distance: float = 0.2,
    multiplier: int = 5,
    query: str = "아이랑 갈 만한 곳",
):
    """스텁 임베딩으로 검색 1회를 돌립니다 — provider는 온라인 경로처럼 `startup()`을 거칩니다."""

    async def run():
        provider = build_provider("stub", Settings())
        await provider.startup()
        retriever = ChromaDocumentRetriever(
            provider,
            max_distance=max_distance,
            candidate_multiplier=multiplier,
            collection=collection,
        )
        try:
            return await retriever.search(query, limit=limit)
        finally:
            await provider.shutdown()

    return asyncio.run(run())


def test_chunks_of_one_content_collapse_into_one_item() -> None:
    """같은 `contentId`의 청크가 여러 개 올라와도 항목으로는 1건이다 (`S-01`)."""
    collection = FakeCollection(
        [
            _chunk("A", 0, 0.10),
            _chunk("A", 1, 0.12),
            _chunk("A", 2, 0.13),
            _chunk("B", 0, 0.15),
        ]
    )

    items = _search(collection)

    assert [item.content_id for item in items] == ["A", "B"]


def test_representative_chunk_is_the_nearest_one() -> None:
    """대표 청크는 **가장 가까운 것 하나**다 — 합치지 않는다 (`S-02`)."""
    collection = FakeCollection([_chunk("A", 3, 0.10), _chunk("A", 0, 0.11)])

    items = _search(collection)

    assert len(items) == 1
    assert items[0].description == "A번 항목의 3번째 청크 원문"


def test_items_are_truncated_to_content_limit() -> None:
    """상한은 청크가 아니라 콘텐츠에 걸린다."""
    collection = FakeCollection(
        [_chunk(name, 0, 0.1) for name in ("A", "B", "C", "D", "E", "F", "G")]
    )

    items = _search(collection, limit=5)

    assert len(items) == 5


def test_candidates_are_over_fetched_by_the_multiplier() -> None:
    """되묶기 전에 `limit × 배수`만큼 받아 온다 — 청크로 자르면 콘텐츠가 모자란다."""
    collection = FakeCollection([_chunk("A", 0, 0.1)])

    _search(collection, limit=5, multiplier=5)

    assert collection.n_results == 25


def test_everything_beyond_the_threshold_yields_no_evidence() -> None:
    """전부 하한 미만이면 빈 목록이다 — 호출자가 여기서 `S-03`으로 간다."""
    collection = FakeCollection([_chunk("A", 0, 0.45), _chunk("B", 0, 0.50)])

    assert _search(collection, max_distance=0.2) == ()


def test_threshold_is_inclusive_and_filters_only_the_far_ones() -> None:
    """경계값은 근거로 인정하고, 그보다 먼 것만 뺀다."""
    collection = FakeCollection([_chunk("A", 0, 0.2), _chunk("B", 0, 0.2001)])

    items = _search(collection, max_distance=0.2)

    assert [item.content_id for item in items] == ["A"]


def test_empty_collection_yields_no_evidence() -> None:
    """빈 컬렉션이 예외가 아니라 빈 목록으로 온다 — 적재 전에도 서버는 응답해야 한다."""
    assert _search(FakeCollection([])) == ()


def test_event_period_is_rebuilt_from_the_two_flattened_keys() -> None:
    """적재가 펴서 넣은 두 키를 응답 객체로 되묶는 자리가 검색이다 (계약 4.1절)."""
    collection = FakeCollection(
        [
            _chunk(
                "culture:1",
                0,
                0.1,
                contentType=ContentType.CULTURAL_EVENT.value,
                eventStartDate="2026-10-16",
                eventEndDate="2026-10-20",
                address="대전광역시 유성구 대덕대로 480",
            )
        ]
    )

    item = _search(collection)[0]

    assert item.content_type is ContentType.CULTURAL_EVENT
    assert item.event_period is not None
    assert (item.event_period.start_date, item.event_period.end_date) == (
        "2026-10-16",
        "2026-10-20",
    )


def test_missing_optional_metadata_becomes_none() -> None:
    """주소가 없는 항목이 있다 — 적재가 `None` 키를 빼고 넣기 때문이다 (계약 4.1절)."""
    item = _search(FakeCollection([_chunk("A", 0, 0.1)]))[0]

    assert item.address is None
    assert item.event_period is None


# ---- 지역 필터 (#272) ----


def test_query_without_region_searches_every_region() -> None:
    """질문에 시도가 없으면 조건을 걸지 않는다 — #272 이전과 같은 검색이다."""
    collection = FakeCollection([_chunk("A", 0, 0.1, sido="대전광역시"), _chunk("B", 0, 0.1)])
    items = _search(collection, query="아이랑 갈 만한 곳")

    assert collection.where is None
    assert [item.content_id for item in items] == ["A", "B"]


def test_region_in_query_keeps_only_that_sido() -> None:
    """ "대전을 물었는데 양주가 나온다"(#137 스모크)가 이 테스트의 사건이다."""
    collection = FakeCollection(
        [
            _chunk("YANGJU", 0, 0.05, sido="경기도"),
            _chunk("DAEJEON", 0, 0.10, sido="대전광역시"),
            _chunk("UNKNOWN", 0, 0.12),
        ]
    )
    items = _search(collection, query="비 오는 날 대전에서 아이와 갈 만한 곳")

    assert collection.where == {"sido": "대전광역시"}
    # 미상(`sido` 키 없음)은 시도를 건 질의에서 걸리지 않는다.
    assert [item.content_id for item in items] == ["DAEJEON"]


def test_no_evidence_in_that_sido_does_not_widen_to_other_regions() -> None:
    """그 시도에 근거가 없으면 다른 지역으로 넓히지 않고 `NO_EVIDENCE`(빈 목록)다."""
    collection = FakeCollection([_chunk("YANGJU", 0, 0.05, sido="경기도")])
    items = _search(collection, query="대전에서 아이와 갈 만한 곳")

    assert items == ()
    assert collection.calls == 1


def test_several_regions_become_an_in_condition() -> None:
    collection = FakeCollection(
        [
            _chunk("SEOUL", 0, 0.1, sido="서울특별시"),
            _chunk("BUSAN", 0, 0.1, sido="부산광역시"),
            _chunk("GYEONGGI", 0, 0.1, sido="경기도"),
        ]
    )
    items = _search(collection, query="서울이나 경기에서 갈 만한 곳")

    assert collection.where == {"sido": {"$in": ["서울특별시", "경기도"]}}
    assert [item.content_id for item in items] == ["SEOUL", "GYEONGGI"]
