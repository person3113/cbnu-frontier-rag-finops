"""
이 모듈은 RAG 계층의 검색 포트를 **고정 fixture로** 구현합니다 — #26이 붙기 전의 임시 구현입니다.

상위(호출자): app.rag.chain(포트를 통해서만 호출)
하위(협력 모듈): app.rag.documents(포트와 결과 타입)
워크플로우 단계: 캐시 미스 -> [검색(고정 fixture)] -> 프롬프트 -> LLM 호출 -> 응답 조립

NOTE: **유사도 판정을 하지 않습니다.** 질문과 무관하게 같은 항목을 돌려줍니다. 실제 검색과
      유사도 하한(`NO_EVIDENCE` 판정선)은 #26 · #32의 몫이고, 이 Issue는 체인의 형태와
      `S-03` 분기를 고정하는 것까지가 범위입니다. 그래서 **여기서 답변 품질을 판정하지
      않습니다** — 판정하면 fixture의 품질을 재게 됩니다.

NOTE: 데이터는 대전 지역 공개 정보에서 가져온 짧은 요약이고, TourAPI 정제본(#17 · #55)이
      들어오면 통째로 대체됩니다. 이 파일에 데이터를 늘리지 않습니다.
"""

from __future__ import annotations

from collections.abc import Sequence

from app.rag.documents import ContentType, DocumentRetriever, EventPeriod, RetrievedDocument

DEFAULT_FIXTURES: tuple[RetrievedDocument, ...] = (
    RetrievedDocument(
        content_id="126508",
        content_type=ContentType.TOURIST_SPOT,
        title="국립중앙과학관",
        description=(
            "대전 유성구에 있는 국내 최대 규모의 종합 과학관이다. 자연사관·과학기술관·"
            "천체관 등 상설 전시관과 실내 체험 공간이 있어 날씨와 무관하게 관람할 수 있고, "
            "어린이 동반 가족 단위 관람객이 많다."
        ),
        address="대전광역시 유성구 대덕대로 481",
    ),
    RetrievedDocument(
        content_id="128456",
        content_type=ContentType.TOURIST_SPOT,
        title="대전시립미술관",
        description=(
            "대전 서구 둔산대공원 안에 있는 공립 미술관이다. 기획 전시 위주로 운영하며 "
            "실내 관람 동선이 길지 않아 반나절 일정에 맞다. 인근에 이응노미술관과 "
            "한밭수목원이 붙어 있어 함께 둘러보기 좋다."
        ),
        address="대전광역시 서구 둔산대로 155",
    ),
    RetrievedDocument(
        content_id="132277",
        content_type=ContentType.TOURIST_SPOT,
        title="한밭수목원",
        description=(
            "둔산대공원 안에 조성된 도심 인공 수목원으로 동원·서원·열대식물원으로 나뉜다. "
            "열대식물원은 실내라 겨울과 우천 시에도 관람할 수 있다. 입장료가 없고 "
            "주차 공간이 넓다."
        ),
        address="대전광역시 서구 둔산대로 169",
    ),
    RetrievedDocument(
        content_id="140912",
        content_type=ContentType.CULTURAL_EVENT,
        title="대전사이언스페스티벌",
        description=(
            "대전 엑스포과학공원 일대에서 매년 가을에 열리는 과학 축제다. 체험 부스와 "
            "전시가 주를 이루며 상당수 프로그램이 실내 전시관에서 진행된다. "
            "초·중등 자녀를 동반한 관람객 비중이 높다."
        ),
        address="대전광역시 유성구 대덕대로 480",
        event_period=EventPeriod(start_date="2026-10-16", end_date="2026-10-20"),
    ),
    RetrievedDocument(
        content_id="141830",
        content_type=ContentType.CULTURAL_EVENT,
        title="대전 0시 축제",
        description=(
            "대전역에서 옛 충남도청까지 이어지는 중앙로 일대에서 열리는 도심형 축제다. "
            "야간 공연과 거리 프로그램이 중심이라 저녁 시간대 방문이 많고, "
            "행사 기간에는 중앙로 구간이 차량 통제된다."
        ),
        address="대전광역시 중구 중앙로 101",
        event_period=EventPeriod(start_date="2026-08-08", end_date="2026-08-16"),
    ),
    RetrievedDocument(
        content_id="129314",
        content_type=ContentType.TOURIST_SPOT,
        title="대전오월드",
        description=(
            "동물원과 놀이공원, 플라워랜드가 한 부지에 있는 대전 중구의 테마파크다. "
            "대부분의 시설이 야외에 있어 우천 시 이용에 제약이 있다. "
            "시내버스 접근이 가능하고 자가용 주차장이 있다."
        ),
        address="대전광역시 중구 사정공원로 70",
    ),
)


class FixtureRetriever(DocumentRetriever):
    """고정 목록을 그대로 돌려주는 검색 구현.

    빈 목록으로 만들면 `S-03`(근거 없음) 경로가 된다 — 테스트가 그 분기를 여기서 만든다.
    """

    def __init__(self, documents: Sequence[RetrievedDocument] = DEFAULT_FIXTURES) -> None:
        self._documents = tuple(documents)

    async def search(self, query: str, *, limit: int) -> Sequence[RetrievedDocument]:
        """고정 항목을 `limit`만큼 돌려줍니다. 질문을 보지 않습니다.

        Args:
            query: 사용자 질문. 이 구현은 사용하지 않는다.
            limit: 가져올 최대 항목 수.

        Returns:
            고정 목록의 앞에서 `limit`건.
        """
        return self._documents[:limit]
