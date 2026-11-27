"""
이 모듈은 정제 규칙(#55)이 **응답에 그대로 나갈 텍스트를 어떻게 다루는지**를 고정합니다.

대상: batch.normalize(텍스트·시도 정규화) · batch.refine(레코드 변환·중복·결측·통계)
워크플로우 단계: 수집(#53·#54·#56) -> [정제 계층 검증] -> 청킹(#135) -> 적재(#26)

NOTE: 파일 I/O를 빼고 순수 변환만 보는 테스트가 대부분입니다. 실제 수집본 10,472건은
      `.gitignore`에 걸려 있어 CI에 없고, 있어도 검증이 그 데이터에 묶이면 안 됩니다.

NOTE: **K-4 건수 자체는 여기서 단언하지 않습니다.** 건수는 수집 진척에 따라 매일 바뀌는
      값이고, 증빙은 `_docs/reports/raw/260917-refined-corpus.md`와 `stats.json`입니다.
      여기서 고정하는 것은 "무엇을 세고 무엇을 떨어뜨리는가"라는 규칙입니다.
"""

from __future__ import annotations

import json
from pathlib import Path

from batch.normalize import normalize_sido, normalize_text
from batch.refine import (
    CULTURE_OUTPUT_NAME,
    STATS_OUTPUT_NAME,
    TOUR_OUTPUT_NAME,
    refine_corpus,
    refine_culture_items,
    refine_tour_items,
)


def _tour_item(**overrides: str) -> dict:
    item = {
        "contentid": "1001011",
        "contenttypeid": "12",
        "title": "전혁림미술관",
        "overview": "통영 출신 화가의 작품을 볼 수 있는 미술관이다.",
        "addr1": "경상남도 통영시 중앙로 27",
        "addr2": "(도천동)",
        "lDongRegnCd": "48",
    }
    item.update(overrides)
    return item


def _culture_item(**overrides: str) -> dict:
    item = {
        "seq": "393376",
        "title": "오백에 삼십",
        "startDate": "20260901",
        "endDate": "20261231",
        "place": "JTN아트홀",
        "realmName": "연극",
        "area": "서울",
        "sigungu": "종로구",
    }
    item.update(overrides)
    return item


# ---- 텍스트 정규화 ----


def test_html_태그와_엔티티를_모두_지운다():
    """`S-02`가 원문을 그대로 싣게 했으므로 태그가 남으면 응답에 그대로 나간다."""
    raw = "첫 줄<br>둘째 줄&nbsp;계속&amp;끝<p>문단</p>"
    assert normalize_text(raw) == "첫 줄\n둘째 줄 계속&끝\n문단"


def test_엔티티로_감싼_태그도_지운다():
    """`&lt;br&gt;`는 엔티티를 먼저 풀어야 태그로 보인다 — 순서가 뒤집히면 본문에 남는다."""
    assert normalize_text("앞&lt;br&gt;뒤") == "앞\n뒤"


def test_공백과_빈줄을_줄이되_문단은_남긴다():
    """문단 구분은 표현이 아니라 내용이라 빈 줄 하나까지 남긴다."""
    assert normalize_text("앞   사이\n\n\n\n뒤  ") == "앞 사이\n\n뒤"


def test_보이지_않는_문자를_지운다():
    assert normalize_text("제로​폭﻿문자") == "제로폭문자"


def test_내용이_없으면_빈_문자열이다():
    assert normalize_text(None) == ""
    assert normalize_text("  <br> &nbsp; ") == ""


# ---- 시도 정규화 ----


def test_법정동_코드를_표준_시도명으로_바꾼다():
    assert normalize_sido(code="48") == "경상남도"
    assert normalize_sido(code="36110") == "세종특별자치시"


def test_개편_전후_코드가_같은_시도로_모인다():
    """강원 42/51, 전북 45/52가 원본에 섞여 들어온다."""
    assert normalize_sido(code="42") == normalize_sido(code="51") == "강원특별자치도"
    assert normalize_sido(code="45") == normalize_sido(code="52") == "전북특별자치도"


def test_코드가_없으면_이름으로_맞춘다():
    assert normalize_sido(name="서울") == "서울특별시"
    assert normalize_sido(name="경기도 수원시 팔달구") == "경기도"


def test_광주_전남_축약명은_통합특별시로_모인다():
    """문화정보 `area="광주"`에 옛 전남 시군이 섞여 있고, 관광지에는 광주광역시가 없다 (#389)."""
    assert normalize_sido(name="광주") == "전남광주통합특별시"
    assert normalize_sido(name="전남") == "전남광주통합특별시"
    assert normalize_sido(name="전남광주통합") == "전남광주통합특별시"


def test_코드가_이름보다_우선한다():
    """이름은 축약·오타가 섞이지만 코드는 갈리지 않는다."""
    assert normalize_sido(code="11", name="경기") == "서울특별시"


def test_맞출_수_없으면_미상으로_둔다():
    """틀린 지역이 붙은 항목은 지역 필터에서 없는 것보다 나쁘다 (ADR-017)."""
    assert normalize_sido(code="99", name="포항시") is None
    assert normalize_sido() is None


# ---- 관광지 정제 ----


def test_overview가_없으면_적재하지_않는다():
    """ADR-016의 집행 지점 — 원문이 없는 항목은 근거로 쓸 수 없다."""
    records, stats = refine_tour_items([_tour_item(overview="   ")])

    assert records == []
    assert stats.dropped == {"missing_description": 1}
    assert stats.output_items == 0


def test_같은_contentid는_한_번만_남는다():
    records, stats = refine_tour_items([_tour_item(), _tour_item()])

    assert len(records) == 1
    assert stats.dropped == {"duplicate_content_id": 1}


def test_id가_달라도_제목과_본문이_같으면_중복이다():
    """같은 콘텐츠가 여러 분류에 걸쳐 들어오는 경우다 (#55 완료 조건)."""
    records, stats = refine_tour_items([_tour_item(), _tour_item(contentid="2002022")])

    assert len(records) == 1
    assert stats.dropped == {"duplicate_text": 1}


def test_관광지_레코드는_계약_필드를_갖춘다():
    """`contracts/recommend-api.md` 6절 `Item`의 최소 집합과 1:1이다 (#135가 이걸 청킹한다)."""
    records, _ = refine_tour_items([_tour_item()])

    assert records[0] == {
        "contentId": "1001011",
        "contentType": "TOURIST_SPOT",
        "title": "전혁림미술관",
        "description": "통영 출신 화가의 작품을 볼 수 있는 미술관이다.",
        "address": "경상남도 통영시 중앙로 27 (도천동)",
        "sido": "경상남도",
        "category": "관광지",
        "eventPeriod": None,
    }


def test_주소가_없으면_null이다():
    records, _ = refine_tour_items([_tour_item(addr1="", addr2="")])

    assert records[0]["address"] is None


# ---- 여행코스 (#278 · ADR-027) ----


def _course_item(**overrides: str) -> dict:
    # 실제 코스처럼 단일 주소가 없고 `overview`가 홍보 문구다.
    fields = {
        "contentid": "2360837",
        "contenttypeid": "25",
        "title": "생태환경과 과학으로 꿈꾸는 멋진 도시",
        "overview": "오감을 자극하는 감각적인 체험여행",
        "addr1": "",
        "addr2": "",
        "lDongRegnCd": "",
    }
    fields.update(overrides)
    return _tour_item(**fields)


def _place(subnum: str, sub_id: str, name: str) -> dict:
    return {"contentid": "2360837", "subnum": subnum, "subcontentid": sub_id, "subname": name}


def test_코스_설명문은_구성_장소를_순서대로_잇는다():
    """홍보 문구 대신 실제로 도는 장소가 근거가 된다. `subnum`은 0부터다."""
    places = [_place("1", "b", "국립중앙과학관"), _place("0", "a", "대전 시민천문대")]

    records, stats = refine_tour_items([_course_item()], course_places={"2360837": places})

    assert records[0]["description"] == "대전 시민천문대 → 국립중앙과학관 순서로 도는 코스."
    assert records[0]["category"] == "여행코스"
    assert stats.courses["composed"] == 1


def test_코스_설명문의_중복은_이름으로_지운다():
    """같은 장소가 두 번 오는 행은 지우되, 같은 식별자에 이름이 다른 행은 둘 다 남긴다 (#284)."""
    places = [
        _place("0", "a", "강하면 농작물수확체험"),
        _place("0", "a", "강하면 농작물수확체험"),
        _place("1", "a", "강하면 사계절자연체험"),
    ]

    records, _ = refine_tour_items([_course_item()], course_places={"2360837": places})

    assert records[0]["description"] == (
        "강하면 농작물수확체험 → 강하면 사계절자연체험 순서로 도는 코스."
    )


def test_구성_장소가_있으면_overview가_비어도_남는다():
    records, _ = refine_tour_items(
        [_course_item(overview="")], course_places={"2360837": [_place("0", "a", "고대산")]}
    )

    assert records[0]["description"] == "고대산 한 곳을 도는 코스."


def test_구성_장소가_없으면_overview를_그대로_쓴다():
    """ADR-027의 되돌리는 법 — 코스 수집본이 없으면 예전 정제와 같다."""
    records, stats = refine_tour_items([_course_item()])

    assert records[0]["description"] == "오감을 자극하는 감각적인 체험여행"
    assert records[0]["sido"] is None
    assert stats.courses == {}


def test_코스_시도는_구성_장소의_다수결이고_한_장소는_한_표다():
    places = [
        _place("0", "a", "갑"),
        _place("0", "a", "갑"),  # 중복 행 — 두 표가 되면 충청남도가 이긴다
        _place("1", "b", "을"),
        _place("2", "c", "병"),
        _place("3", "d", "정"),
    ]
    place_sido = {"a": "충청남도", "b": "대전광역시", "c": "대전광역시"}  # d는 목록에 없다

    records, stats = refine_tour_items(
        [_course_item()], course_places={"2360837": places}, place_sido=place_sido
    )

    assert records[0]["sido"] == "대전광역시"
    assert stats.courses["sido_inferred"] == 1


def test_코스_시도가_동수면_먼저_도는_장소의_시도다():
    places = [_place("1", "b", "을"), _place("0", "a", "갑")]
    place_sido = {"a": "대전광역시", "b": "충청남도"}

    records, stats = refine_tour_items(
        [_course_item()], course_places={"2360837": places}, place_sido=place_sido
    )

    assert records[0]["sido"] == "대전광역시"
    assert stats.courses["sido_tie"] == 1


def test_코스_자신의_시도가_역산보다_우선한다():
    places = [_place("0", "a", "갑")]

    records, stats = refine_tour_items(
        [_course_item(lDongRegnCd="28")],
        course_places={"2360837": places},
        place_sido={"a": "경기도"},
    )

    assert records[0]["sido"] == "인천광역시"
    assert stats.courses["sido_own"] == 1


def test_붙는_장소가_없으면_코스_시도는_미상이다():
    records, stats = refine_tour_items(
        [_course_item()], course_places={"2360837": [_place("0", "zz", "갑")]}, place_sido={}
    )

    assert records[0]["sido"] is None
    assert stats.courses["sido_unresolved"] == 1


# ---- 문화행사 정제 ----


def test_행사_설명문은_구조_필드에서_조합된다():
    """문화정보 목록에는 서술형 필드가 없다 — 조합문이 색인 텍스트의 전부다 (ADR-017)."""
    records, _ = refine_culture_items([_culture_item()], today="2026-09-17")

    assert records[0]["description"] == (
        "서울 종로구 JTN아트홀에서 열리는 연극 오백에 삼십. 2026-09-01 ~ 2026-12-31."
    )
    assert records[0]["eventPeriod"] == {"startDate": "2026-09-01", "endDate": "2026-12-31"}
    assert records[0]["sido"] == "서울특별시"


def test_끝난_행사는_빠진다():
    """지난 행사가 추천에 올라오면 그 항목 자체가 틀린 답이다."""
    records, stats = refine_culture_items([_culture_item(endDate="20260916")], today="2026-09-17")

    assert records == []
    assert stats.dropped == {"expired": 1}


def test_오늘_끝나는_행사는_남는다():
    records, _ = refine_culture_items([_culture_item(endDate="20260917")], today="2026-09-17")

    assert len(records) == 1


def test_기간을_읽을_수_없으면_빠진다():
    """기간이 만료 판정의 유일한 근거라 없으면 낡음을 영원히 알 수 없다."""
    records, stats = refine_culture_items([_culture_item(endDate="")], today="2026-09-17")

    assert records == []
    assert stats.dropped == {"missing_period": 1}


def test_행사_식별자에는_접두사가_붙는다():
    """TourAPI `contentid`와 문화정보 `seq`가 둘 다 숫자라 코퍼스 안에서 충돌할 수 있다."""
    records, _ = refine_culture_items([_culture_item()], today="2026-09-17")

    assert records[0]["contentId"] == "culture:393376"


def test_장소가_없으면_설명문에서_장소_구절이_빠진다():
    records, _ = refine_culture_items(
        [_culture_item(place="", area="", sigungu="")], today="2026-09-17"
    )

    assert records[0]["description"] == "연극 오백에 삼십. 2026-09-01 ~ 2026-12-31."
    assert records[0]["address"] is None


# ---- 산출물 ----


def _write_sources(root: Path, *, completed: bool = True) -> tuple[Path, Path]:
    tour_dir, culture_dir = root / "tour", root / "culture"
    (tour_dir / "tour-detail").mkdir(parents=True)
    (culture_dir / "culture-event-list").mkdir(parents=True)

    (tour_dir / "tour-detail" / "detail-000000.json").write_text(
        json.dumps({"items": [_tour_item(), _tour_item(contentid="2", title="다른 곳")]}),
        encoding="utf-8",
    )
    (culture_dir / "culture-event-list" / "snapshot-2026-09-07.json").write_text(
        json.dumps({"completed": completed, "items": [_culture_item()]}),
        encoding="utf-8",
    )
    return tour_dir, culture_dir


def test_정제본과_통계를_새로_쓴다(tmp_path: Path):
    tour_dir, culture_dir = _write_sources(tmp_path)
    output_dir = tmp_path / "refined"

    result = refine_corpus(
        tour_dir=tour_dir,
        culture_dir=culture_dir,
        output_dir=output_dir,
        today="2026-09-17",
    )

    tour_lines = (output_dir / TOUR_OUTPUT_NAME).read_text(encoding="utf-8").splitlines()
    culture_lines = (output_dir / CULTURE_OUTPUT_NAME).read_text(encoding="utf-8").splitlines()
    stats = json.loads((output_dir / STATS_OUTPUT_NAME).read_text(encoding="utf-8"))

    assert len(tour_lines) == 2
    assert len(culture_lines) == 1
    assert json.loads(tour_lines[0])["contentType"] == "TOURIST_SPOT"
    assert stats["k4"]["total"] == result.total_items == 3
    assert stats["cultureSnapshot"] == "snapshot-2026-09-07.json"


def test_다시_돌리면_이어붙이지_않고_덮어쓴다(tmp_path: Path):
    """정제 규칙이 바뀌면 다시 돌리는 것이 정상 경로다 (#55 완료 조건)."""
    tour_dir, culture_dir = _write_sources(tmp_path)
    output_dir = tmp_path / "refined"
    kwargs = {
        "tour_dir": tour_dir,
        "culture_dir": culture_dir,
        "output_dir": output_dir,
        "today": "2026-09-17",
    }

    refine_corpus(**kwargs)
    refine_corpus(**kwargs)

    assert len((output_dir / TOUR_OUTPUT_NAME).read_text(encoding="utf-8").splitlines()) == 2


def test_원본을_건드리지_않는다(tmp_path: Path):
    """재수집 10일치가 정제 한 번으로 사라지면 안 된다 (ADR-014)."""
    tour_dir, culture_dir = _write_sources(tmp_path)
    shard = tour_dir / "tour-detail" / "detail-000000.json"
    before = shard.read_bytes()

    refine_corpus(
        tour_dir=tour_dir,
        culture_dir=culture_dir,
        output_dir=tmp_path / "refined",
        today="2026-09-17",
    )

    assert shard.read_bytes() == before


def test_부분_스냅샷은_정제하지_않는다(tmp_path: Path):
    """절반만 든 스냅샷을 쓰면 행사 절반이 조용히 사라진다 (culture-collection 계약 2절)."""
    tour_dir, culture_dir = _write_sources(tmp_path, completed=False)
    output_dir = tmp_path / "refined"

    result = refine_corpus(
        tour_dir=tour_dir,
        culture_dir=culture_dir,
        output_dir=output_dir,
        today="2026-09-17",
    )

    assert result.culture.output_items == 0
    assert result.source_snapshot is None
    assert (output_dir / CULTURE_OUTPUT_NAME).read_text(encoding="utf-8") == ""
