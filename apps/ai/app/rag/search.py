"""
이 모듈은 RAG 계층의 검색 포트를 **Chroma `rag_documents` 실검색으로** 구현합니다.

상위(호출자): app.rag.chain(포트를 통해서만 호출)
하위(협력 모듈): app.embedding(질의 벡터) · app.store(컬렉션) · app.rag.documents(포트·결과 타입) ·
                app.region(질의 시도 추출)
워크플로우 단계: 캐시 미스 -> [질의 임베딩 -> 지역 필터 · 최근접 이웃 -> 하한 -> 되묶기] -> 프롬프트

NOTE: **체인은 여전히 Chroma를 모릅니다.** 이 파일이 `DocumentRetriever` 뒤에 있는 유일한
      이유이고, `app.rag.fixtures`는 지우지 않고 테스트용으로 남습니다 — 체인 테스트가
      "검색이 무엇을 돌려주든"을 고정하려면 유사도를 보지 않는 구현이 하나 필요합니다.

NOTE: **거리 하한이 `S-03`(NO_EVIDENCE)의 판정선입니다.** Chroma가 돌려주는 값은 유사도가
      아니라 거리이고, 히트 조건은 `distance <= RETRIEVAL_MAX_DISTANCE`입니다
      (contracts/embedding.md 4절). 이 값은 시맨틱 캐시 임계값 `T`(#32)와 **다른 설정 키**입니다 —
      같은 값으로 묶으면 "캐시를 조이면 근거가 사라지는" 결합이 생깁니다.

NOTE: **검색이 실패한 것을 `NO_EVIDENCE`로 흡수하지 않습니다.** 계약 7절의 `NO_EVIDENCE`는
      "검색은 됐는데 근거가 없었다"이고, Chroma에 닿지 못한 것은 그 사건이 아닙니다.
      흡수하면 저장소가 죽은 날의 응답이 "추천할 데이터가 없다"로 보이고, 그 상태가
      #37의 가용성 표에서 정상으로 집계됩니다.

NOTE: **질문에 시도가 적혀 있으면 그 시도만 검색합니다**(#272, ADR-041). 하한으로는 못 거릅니다 —
      틀린 지역 항목의 거리(`0.30~0.38`)가 맞는 항목과 겹쳐서, 조이면 맞는 것이 먼저 떨어집니다
      (`_docs/reports/raw/260920-retrieval-quality.md`). 그 시도에 하한 안쪽 근거가 없으면
      다른 지역으로 넓히지 않고 **빈 목록(`NO_EVIDENCE`)** 입니다 — 넓히면 "대전을 물었는데
      양주를 답한다"로 되돌아갑니다.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from app.embedding import EmbeddingProvider
from app.rag.documents import ContentType, DocumentRetriever, EventPeriod, RetrievedDocument
from app.region import extract_sido
from app.store import CollectionHandle, get_rag_documents

# Chroma에서 받아 올 필드. `ids`는 요청하지 않아도 항상 온다.
_INCLUDE = ["documents", "metadatas", "distances"]


class ChromaDocumentRetriever(DocumentRetriever):
    """`rag_documents`에서 질문과 가까운 청크를 찾아 **콘텐츠 단위로** 돌려줍니다.

    한 콘텐츠가 여러 청크로 갈려 있으므로(contracts/embedding.md 1.1절) 상한 `limit`은
    청크가 아니라 콘텐츠에 걸린다. 그래서 `limit`보다 많이 받아 와서 되묶은 뒤 자른다.
    """

    def __init__(
        self,
        provider: EmbeddingProvider,
        *,
        max_distance: float,
        candidate_multiplier: int,
        collection=None,
    ) -> None:
        self._provider = provider
        self._max_distance = max_distance
        self._candidate_multiplier = candidate_multiplier
        # `None`이면 첫 검색에서 연다. 조립 시점에 열면 Chroma가 늦게 뜬 날 기동이 막힌다.
        self._collection = CollectionHandle(get_rag_documents, collection)

    async def search(self, query: str, *, limit: int) -> Sequence[RetrievedDocument]:
        """질문을 임베딩해 근접 청크를 찾고, 하한을 넘긴 것만 콘텐츠로 되묶어 돌려줍니다.

        Args:
            query: 사용자 질문 원문.
            limit: 가져올 최대 **콘텐츠** 수. 호출자가 `S-01`의 5건을 넘겨준다.

        Returns:
            거리가 가까운 순으로 정렬된 콘텐츠. 하한을 넘긴 청크가 하나도 없으면
            **빈 목록**이고, 그 경우 호출자는 LLM을 호출하지 않는다(`S-03`).

        Raises:
            StoreUnavailableError: Chroma에 닿지 못했다. **빈 목록으로 바꾸지 않는다.**
            EmbeddingTimeoutError: 질의 임베딩이 동시성 상한에서 밀렸다.
        """
        vector = await self._provider.embed_query(query)
        candidates = await asyncio.to_thread(
            self._query_nearest, vector, limit * self._candidate_multiplier, region_filter(query)
        )
        return _collapse_by_content(candidates, max_distance=self._max_distance, limit=limit)

    def _query_nearest(self, vector: list[float], n_results: int, where: dict | None) -> list[dict]:
        """컬렉션에 최근접 이웃을 묻습니다 — **블로킹 HTTP라 스레드에서 돕니다.**

        NOTE: `chromadb` 클라이언트는 동기 HTTP다. 이벤트 루프에서 그대로 부르면 검색 한 건이
              워커 전체를 멈춰 세우고, 그건 K-3(평균 2초)를 요청 수만큼 곱한다.
        """
        with self._collection.use() as collection:
            result = collection.query(
                query_embeddings=[vector], n_results=n_results, where=where, include=_INCLUDE
            )
        return _flatten(result)


def region_filter(query: str) -> dict | None:
    """질문에서 뽑은 시도를 Chroma `where` 조건으로 만듭니다.

    Returns:
        시도가 하나면 `{"sido": 시도}`, 여럿이면 `{"sido": {"$in": [...]}}`. 없으면 `None`이고
        그때는 #272 이전처럼 전 지역을 검색한다.

    NOTE: `None`을 그대로 넘기는 것은 "조건 없음"이다. 빈 dict(`{}`)는 Chroma가 잘못된
          조건으로 거부하므로 만들지 않는다.
    """
    sidos = extract_sido(query)
    if not sidos:
        return None
    if len(sidos) == 1:
        return {"sido": sidos[0]}
    return {"sido": {"$in": list(sidos)}}


def _flatten(result: dict) -> list[dict]:
    """Chroma의 질의 응답(질의별 2차원 배열)을 청크 1건씩의 목록으로 폅니다.

    NOTE: 질의를 하나만 넣었으므로 바깥 배열의 길이는 1이다. 비어 있을 수 있어
          (빈 컬렉션) 인덱스로 바로 꺼내지 않는다.
    """
    ids = _first(result, "ids")
    return [
        {
            "chunk_id": chunk_id,
            "document": document,
            "metadata": metadata or {},
            "distance": distance,
        }
        for chunk_id, document, metadata, distance in zip(
            ids,
            _first(result, "documents"),
            _first(result, "metadatas"),
            _first(result, "distances"),
            strict=False,
        )
    ]


def _first(result: dict, key: str) -> list:
    rows = result.get(key) or []
    return rows[0] if rows else []


def _collapse_by_content(
    candidates: Sequence[dict], *, max_distance: float, limit: int
) -> tuple[RetrievedDocument, ...]:
    """하한을 넘긴 청크를 `contentId`로 되묶어 앞에서 `limit`건을 돌려줍니다.

    Args:
        candidates: 거리 오름차순으로 온 청크 후보.
        max_distance: 근거로 인정하는 코사인 거리의 상한.
        limit: 가져올 최대 콘텐츠 수.

    Returns:
        콘텐츠별 **최근접 청크 하나**를 대표로 삼은 항목들.

    NOTE: **합치지 않고 최고 점수 청크를 대표로 쓴다.** 이어 붙이면 `description`이 더 이상
          "검색된 청크 원문 그대로"가 아니게 되어(계약 6절) `S-02` 검증의 대조 원본이
          사라지고, 항목 5건 × 응답 크기가 K-3에 걸린다. 겹침 100자가 섞이는 것도 덤이다.
    """
    picked: dict[str, RetrievedDocument] = {}
    for candidate in candidates:
        if candidate["distance"] is None or candidate["distance"] > max_distance:
            # 거리 오름차순이라 여기서 끊어도 되지만, 정렬을 신뢰하지 않고 전부 본다.
            continue

        content_id = candidate["metadata"].get("contentId")
        if content_id is None or content_id in picked:
            # 이미 있는 콘텐츠면 지금 것이 더 멀다 — 대표는 먼저 온 쪽이다.
            continue

        picked[content_id] = _to_document(content_id, candidate)
        if len(picked) >= limit:
            break

    return tuple(picked.values())


def _to_document(content_id: str, candidate: dict) -> RetrievedDocument:
    """청크 1건을 응답 항목으로 옮깁니다 — `description`은 **본문 그대로**입니다.

    NOTE: 적재는 `eventPeriod`를 두 메타데이터 키로 펴서 넣는다(계약 4.1절 — Chroma는
          스칼라만 받는다). 객체로 되묶는 자리가 여기다.
    """
    metadata = candidate["metadata"]
    start_date = metadata.get("eventStartDate")
    end_date = metadata.get("eventEndDate")

    return RetrievedDocument(
        content_id=content_id,
        content_type=ContentType(metadata["contentType"]),
        title=metadata["title"],
        description=candidate["document"],
        address=metadata.get("address"),
        event_period=(
            EventPeriod(start_date=start_date, end_date=end_date)
            if start_date and end_date
            else None
        ),
    )
