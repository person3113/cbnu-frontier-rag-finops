"""
이 모듈은 질문에서 시도를 뽑는 규칙을 확인합니다 (#272).

대상: app.region (`extract_sido`)
워크플로우 단계: 질문 -> [시도 추출 검증] -> 검색 지역 필터(test_retrieval)

NOTE: 잘못 잡는 사례는 정제본 제목에서 실제로 나온 것만 넣었다(app.region `_PARTICLES` NOTE).
      못 잡는 사례는 **필터가 안 걸릴 뿐**이라 결함이 아니고, 의도한 경계로 고정한다.
"""

from __future__ import annotations

import pytest

from app.region import extract_sido


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("대전에서 아이와 함께 가기 좋은 실내 관광지", ("대전광역시",)),
        ("비 오는 날 대전 갈 만한 곳", ("대전광역시",)),
        ("대전시에서 열리는 행사", ("대전광역시",)),
        ("충북에서 가볼 만한 관광지", ("충청북도",)),
        ("강원도에서 바다가 보이는 해수욕장", ("강원특별자치도",)),
        ("제주도에서 걷기 좋은 오름", ("제주특별자치도",)),
        ("세종시에 있는 골프장", ("세종특별자치시",)),
        ("경상남도 바닷가 산책길", ("경상남도",)),
        ("(세종) 사찰", ("세종특별자치시",)),
    ],
)
def test_sido_written_in_the_query_is_extracted(query: str, expected: tuple[str, ...]) -> None:
    assert extract_sido(query) == expected


@pytest.mark.parametrize("query", ["광주 맛집 근처 공원", "광주광역시 미술관", "전라남도 섬 여행"])
def test_gwangju_and_jeonnam_map_to_the_merged_sido(query: str) -> None:
    """정제본에는 광주광역시·전라남도가 0건이다 — 전부 통합특별시로 들어와 있다."""
    assert extract_sido(query) == ("전남광주통합특별시",)


def test_several_sidos_keep_their_order_without_duplicates() -> None:
    assert extract_sido("서울이나 경기, 서울특별시 근처") == ("서울특별시", "경기도")


@pytest.mark.parametrize(
    "query",
    [
        "세종대왕박물관 정보 알려줘",
        "설악산 울산바위 정보 알려줘",
        "전주월드컵경기장",
        "2026 크리에이터 미디어대전",
        "속초등대전망대",
        "충남대학교 근처 문화 공간",
        "서울 근교 당일치기 여행 코스",
    ],
)
def test_region_words_inside_other_words_are_not_regions(query: str) -> None:
    assert extract_sido(query) == ()


@pytest.mark.parametrize(
    "query", ["청주 가볼 만한 곳", "경주에서 볼 수 있는 유적", "대전여행 코스"]
)
def test_unlisted_forms_fall_through_without_a_filter(query: str) -> None:
    """시군구와 조사 목록 밖 표기는 놓친다 — 필터가 안 걸리면 #272 이전과 같다."""
    assert extract_sido(query) == ()
