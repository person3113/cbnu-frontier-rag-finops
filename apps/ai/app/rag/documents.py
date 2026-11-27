"""
이 모듈은 RAG 계층에서 **검색 결과의 형태와 검색 포트**를 정의합니다.

상위(호출자): app.rag.chain(검색 호출) · app.rag.fixtures(포트 구현) · app.api.schemas(응답 변환)
하위(협력 모듈): 없음 — 타입과 추상 클래스만 둡니다
워크플로우 단계: 캐시 미스 -> [벡터 검색] -> 프롬프트 -> LLM 호출 -> 응답 조립

NOTE: 검색을 포트 뒤에 두는 이유는 **이 Issue(#88)가 고정 fixture로 돌기 때문**입니다.
      Chroma `rag_documents` 실제 검색은 #26이 같은 포트를 구현합니다. 체인이 Chroma를
      직접 잡으면 #26이 #25에 막혀 있는 지금 순환이 됩니다.

NOTE: 필드는 contracts/recommend-api.md 6절의 `Item` 최소 집합과 1:1입니다. 이미지 URL ·
      좌표 · 요금 같은 확장 필드를 여기서 늘리지 않습니다 — 항목 5건 × 응답 크기가
      K-3(평균 2초)에 걸리고, 확장은 TourAPI 정제본 스키마(#55) 확정 뒤에 계약부터 고칩니다.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum


class ContentType(StrEnum):
    """항목의 출처 구분. 두 소스가 한 컬렉션에 섞여 있어 필요하다(ADR-005)."""

    TOURIST_SPOT = "TOURIST_SPOT"
    CULTURAL_EVENT = "CULTURAL_EVENT"


@dataclass(frozen=True)
class EventPeriod:
    """행사 기간. `CULTURAL_EVENT`에만 있다. 날짜는 `YYYY-MM-DD` 문자열이다."""

    start_date: str
    end_date: str


@dataclass(frozen=True)
class RetrievedDocument:
    """검색된 근거 항목 하나.

    NOTE: `description`은 **검색된 청크 원문 그대로**다. 이 값이 프롬프트의 근거로도
          들어가고 응답 `items[].description`으로도 나간다. 두 값이 갈리면
          `S-02`의 검증("답변에 나온 이름이 items 안에 있는가")이 성립하지 않는다.
    """

    content_id: str
    content_type: ContentType
    title: str
    description: str
    address: str | None = None
    event_period: EventPeriod | None = None


class DocumentRetriever(ABC):
    """벡터 검색의 포트. 체인은 이 계약만 알고 Chroma를 모른다.

    구현체는 두 개가 된다 — 이 Issue의 고정 fixture(`app.rag.fixtures`)와 #26의 Chroma 검색.
    체인이 두 구현을 구분하지 않는 것이 이 포트의 유일한 목적이다.
    """

    @abstractmethod
    async def search(self, query: str, *, limit: int) -> Sequence[RetrievedDocument]:
        """질문과 유사한 항목을 검색합니다 — 생성 앞 단계입니다.

        Args:
            query: 사용자 질문 원문. 정규화는 구현체 책임이다
                (contracts/embedding.md 3절).
            limit: 가져올 최대 항목 수. 호출자가 `S-01`의 5건을 넘겨준다.

        Returns:
            유사도 순으로 정렬된 항목. **하나도 없으면 빈 목록**이고, 그 경우 호출자는
            LLM을 호출하지 않는다(`S-03`).
        """
        raise NotImplementedError
