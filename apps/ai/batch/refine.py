"""
이 모듈은 수집 원본을 **임베딩에 바로 넣을 수 있는 정제본 한 벌**로 만듭니다.

상위(호출자): 사람 또는 스케줄러 — `python -m batch.refine`
하위(협력 모듈): batch.normalize(텍스트·시도 정규화) · batch.state(원자적 쓰기)
워크플로우 단계: 수집(#53·#54·#56) -> [정제 = 중복·결측·정규화] -> 청킹(#135) -> 적재(#26)

BUSINESS: `S-02`가 항목 상세를 **원문 그대로** 싣게 했으므로 정제 결과가 곧 사용자에게 보이는
          텍스트다. 동시에 이 배치의 산출 건수가 **K-4(10,000건+)의 증빙**이고, 그 근거는
          `_docs/reports/raw/`에 남는 통계다 — 받은 건수가 아니라 **적재 대상 건수로 센다**
          (ADR-016: `overview`가 빈 항목은 적재하지 않는다).

NOTE: 두 소스의 텍스트 성격이 정반대다. 관광지는 `overview` 한 덩어리(중앙값 332자)가 원문
      그대로 실리지만, **문화행사는 서술형 필드가 아예 없어** `title`·`realmName`·`place`·기간을
      한 문장으로 조합한 것이 색인 텍스트의 전부다(ADR-017). 그래서 `description`의 출처가
      소스마다 다르고, 그 사실은 `contracts/refined-corpus.md`가 계약으로 못 박는다.

NOTE: 관광지 안에서도 **여행코스(`25`)는 예외다.** `overview`가 "오감을 자극하는 감각적인
      체험여행" 같은 홍보 문구라 넓은 질의마다 먼저 올라오고(#275 실측 4.5배 과대표집),
      단일 주소가 없어 `sido`가 비었다. 그래서 `description`을 구성 장소(#280 수집본)로
      다시 쓰고, `sido`는 구성 장소를 목록에 붙여 역산한다(ADR-027 · #278).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

from app.config import Settings, get_settings
from batch.normalize import normalize_sido, normalize_text
from batch.state import KST, today_kst, write_json

# 정제본이 나오는 파일 이름. 소스마다 하나이고, 재실행하면 통째로 다시 쓴다.
TOUR_OUTPUT_NAME = "tourist-spots.jsonl"
CULTURE_OUTPUT_NAME = "cultural-events.jsonl"
STATS_OUTPUT_NAME = "stats.json"

# K-4 정량 채점 기준. 정제 후 건수가 이 아래면 수집(#54)으로 되돌아간다 — 기준을 낮추지 않는다.
K4_THRESHOLD = 10_000

# 문화행사 식별자 접두사. TourAPI `contentid`와 문화정보 `seq`가 둘 다 숫자라 그대로 두면
# 한 코퍼스 안에서 충돌할 수 있다. 접두사는 `contentType`과 중복이지만, 식별자 하나만 들고
# 다니는 자리(캐시 키·중복 제거)가 있어 **식별자 자체가 유일**해야 한다.
CULTURE_ID_PREFIX = "culture:"

# TourAPI 관광타입 코드 -> 사람이 읽는 분류명. 대상 5종은 ADR-016이 정했다.
CONTENT_TYPE_LABELS = {
    "12": "관광지",
    "14": "문화시설",
    "15": "축제공연행사",
    "25": "여행코스",
    "28": "레포츠",
}

# 여행코스 관광타입 코드. 이 타입만 `description`·`sido`의 출처가 다르다(ADR-027).
COURSE_CONTENT_TYPE = "25"


@dataclass
class SourceStats:
    """소스 하나의 정제 결과. 그대로 `stats.json`에 실려 K-4 증빙이 된다.

    Attributes:
        input_items: 원본에서 읽은 건수.
        output_items: 정제본에 남은 건수. **K-4는 이 값들의 합으로 센다.**
        dropped: 탈락 사유별 건수. 합이 `input_items - output_items`와 같다.
        field_coverage: 정제본 필드별 값이 있는 건수.
        description_length: 정규화 후 설명문 길이 통계(자).
        by_category: 분류별 건수.
        by_sido: 시도별 건수. 미상은 `(미상)`으로 센다.
        courses: 여행코스 처리 내역(#278) — 본문을 조합한 건수와 `sido`를 어디서 얻었는지.
            관광지에만 있고, 코스 수집본이 없으면 비어 있다.
    """

    input_items: int = 0
    output_items: int = 0
    dropped: dict[str, int] = field(default_factory=dict)
    field_coverage: dict[str, int] = field(default_factory=dict)
    description_length: dict[str, float] = field(default_factory=dict)
    by_category: dict[str, int] = field(default_factory=dict)
    by_sido: dict[str, int] = field(default_factory=dict)
    courses: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class RefineResult:
    """정제 1회 실행의 요약. 표준출력에 찍히고 `stats.json`으로도 남는다."""

    refined_at: str
    tour: SourceStats
    culture: SourceStats
    output_dir: Path
    source_snapshot: str | None

    @property
    def total_items(self) -> int:
        return self.tour.output_items + self.culture.output_items

    @property
    def k4_satisfied(self) -> bool:
        return self.total_items >= K4_THRESHOLD


# ---- 소스별 레코드 변환 ----


def refine_tour_items(
    items: list[dict],
    *,
    course_places: dict[str, list[dict]] | None = None,
    place_sido: dict[str, str] | None = None,
) -> tuple[list[dict], SourceStats]:
    """TourAPI 상세 응답을 정제본 레코드로 바꿉니다.

    Args:
        items: 상세 샤드에서 읽은 원본 항목들.
        course_places: 코스 `contentId` -> `detailInfo2` 구성 장소 행(#280 수집본).
            여기 있는 여행코스는 `description`을 구성 장소로 다시 쓴다.
        place_sido: 장소 `contentId` -> 표준 시도명. 코스 `sido` 역산의 조인 대상이다.

    Returns:
        (정제본 레코드 목록, 통계).

    NOTE: `overview`가 빈 항목을 여기서 떨어뜨리는 것이 ADR-016의 집행 지점이다.
          `S-02`가 요구하는 원문이 없는 항목은 근거로 쓸 수 없고, 주소·분류 코드로
          대체하면 의미 기반 검색이 성립하지 않는다. **구성 장소가 있는 여행코스는
          `overview`를 쓰지 않으므로 이 규칙에 걸리지 않는다** — 근거가 구성 장소다.
    """
    course_places = course_places or {}
    place_sido = place_sido or {}
    records: list[dict] = []
    dropped: Counter[str] = Counter()
    courses: Counter[str] = Counter()
    seen_ids: set[str] = set()
    seen_texts: set[tuple[str, str]] = set()

    for item in items:
        content_id = str(item.get("contentid") or "").strip()
        title = normalize_text(item.get("title"))
        content_type = str(item.get("contenttypeid") or "").strip()
        sido = normalize_sido(code=item.get("lDongRegnCd"), name=item.get("addr1"))
        places = course_places.get(content_id) if content_type == COURSE_CONTENT_TYPE else None
        if places:
            description = _compose_course_description(places)
        else:
            description = normalize_text(item.get("overview"))

        if not content_id or not title:
            dropped["missing_identity"] += 1
            continue
        if not description:
            dropped["missing_description"] += 1
            continue
        if content_id in seen_ids:
            dropped["duplicate_content_id"] += 1
            continue
        if (title, description) in seen_texts:
            dropped["duplicate_text"] += 1
            continue

        if places:
            courses["composed"] += 1
            if sido:
                courses["sido_own"] += 1
            else:
                sido, tied = _infer_course_sido(places, place_sido)
                courses["sido_inferred" if sido else "sido_unresolved"] += 1
                courses["sido_tie"] += int(tied)

        seen_ids.add(content_id)
        seen_texts.add((title, description))
        records.append(
            {
                "contentId": content_id,
                "contentType": "TOURIST_SPOT",
                "title": title,
                "description": description,
                "address": _join_address(item.get("addr1"), item.get("addr2")),
                "sido": sido,
                "category": CONTENT_TYPE_LABELS.get(content_type, "기타"),
                "eventPeriod": None,
            }
        )

    stats = _summarize(records, input_items=len(items), dropped=dropped)
    stats.courses = dict(sorted(courses.items()))
    return records, stats


def _ordered_places(places: list[dict]) -> list[dict]:
    """구성 장소 행을 코스 순서(`subnum`, **0부터**)로 정렬합니다. 번호가 없으면 뒤로 보낸다."""

    def key(place: dict) -> int:
        digits = str(place.get("subnum") or "").strip()
        return int(digits) if digits.isdigit() else 1_000_000

    return sorted(places, key=key)


def _compose_course_description(places: list[dict]) -> str:
    """여행코스의 색인 텍스트를 구성 장소 이름에서 조합합니다.

    BUSINESS: ADR-017이 문화행사에 쓴 방식 그대로다 — **원본 필드(`subname`)만 쓰고 연결어만
              고정 문구**이므로 생성물이 아니고, `S-02`의 근거 대조가 성립한다(ADR-027).

    NOTE: **`subname`으로 중복을 지운다.** 같은 장소가 같은 `subnum`으로 두 번 오는 코스가 있고
          (74개), 같은 `subcontentid`에 이름이 다른 행도 있다(`1928391`). 식별자로 지우면 뒤쪽
          이름 하나를 잃고, 이름으로 지우면 두 경우가 다 맞게 처리된다(#284 보고서).

    NOTE: `subdetailoverview`(장소 설명문)는 쓰지 않는다. 장소마다 문단을 붙이면 본문이 다시
          길어지고 홍보 문구가 섞여, 이 조합으로 줄이려던 과대표집이 되살아난다(ADR-027).

    Returns:
        "<장소1> → <장소2> → … 순서로 도는 코스." 장소가 하나면 "<장소> 한 곳을 도는 코스.".
        이름이 하나도 없으면 빈 문자열 — 호출자가 `missing_description`으로 떨어뜨린다.
    """
    names: list[str] = []
    for place in _ordered_places(places):
        name = normalize_text(place.get("subname"))
        if name and name not in names:
            names.append(name)
    if not names:
        return ""
    if len(names) == 1:
        return f"{names[0]} 한 곳을 도는 코스."
    return f"{' → '.join(names)} 순서로 도는 코스."


def _infer_course_sido(places: list[dict], place_sido: dict[str, str]) -> tuple[str | None, bool]:
    """구성 장소의 시도로 다수결해 코스의 시도를 하나 고릅니다.

    BUSINESS: 코스 자신에게 법정동 코드·주소가 있으면 호출자가 그걸 먼저 쓴다. 원본 필드가
              추론보다 앞선다는 시도 정규화 규칙(`refined-corpus.md` 3절)과 같은 이유다.
              여기는 그게 없는 코스(943건, #284 실측)만 온다.

    NOTE: **한 장소는 한 표다.** 같은 `subcontentid`가 중복 행으로 오는 응답이 있어(#284),
          그대로 세면 그 장소의 시도가 두 표를 갖는다.

    NOTE: **동수면 코스 순서상 먼저 나오는 장소의 시도를 고른다** (#284 실측 7건, 전부 이웃한
          두 시도). 미상으로 두면 둘 다 맞는 시도인데 두 시도 질의에서 모두 빠진다 — 지역이
          틀린 것이 아니므로 "추측하지 않고 미상" 규칙의 대상이 아니다. 출발지 쪽을 고른다.

    Returns:
        (시도, 동수였는지). 시도가 풀린 장소가 하나도 없으면 `(None, False)`.
    """
    votes: Counter[str] = Counter()
    first_seen: dict[str, int] = {}
    seen_ids: set[str] = set()
    for place in _ordered_places(places):
        sub_id = str(place.get("subcontentid") or "").strip()
        if not sub_id or sub_id in seen_ids:
            continue
        seen_ids.add(sub_id)
        sido = place_sido.get(sub_id)
        if sido:
            votes[sido] += 1
            first_seen.setdefault(sido, len(first_seen))
    if not votes:
        return None, False
    top = max(votes.values())
    leaders = [sido for sido, count in votes.items() if count == top]
    return min(leaders, key=first_seen.__getitem__), len(leaders) > 1


def refine_culture_items(items: list[dict], *, today: str) -> tuple[list[dict], SourceStats]:
    """문화정보 행사 목록을 정제본 레코드로 바꿉니다.

    Args:
        items: 스냅샷에서 읽은 원본 항목들.
        today: 만료 판정 기준일(`YYYY-MM-DD`, KST).

    Returns:
        (정제본 레코드 목록, 통계).

    NOTE: **끝난 행사를 여기서 뺀다.** 스냅샷은 하루만 지나도 낡고(ADR-017), 지난 행사가
          추천에 올라오면 그 항목은 그 자체로 틀린 답이다. 정제는 재실행 가능하므로
          스냅샷을 다시 받으면 기준일도 다시 계산된다.
    """
    records: list[dict] = []
    dropped: Counter[str] = Counter()
    seen_ids: set[str] = set()
    seen_texts: set[tuple[str, str]] = set()

    for item in items:
        seq = str(item.get("seq") or "").strip()
        title = normalize_text(item.get("title"))
        period = _event_period(item.get("startDate"), item.get("endDate"))

        if not seq or not title:
            dropped["missing_identity"] += 1
            continue
        if period is None:
            dropped["missing_period"] += 1
            continue
        if period["endDate"] < today:
            dropped["expired"] += 1
            continue

        area = normalize_text(item.get("area"))
        sigungu = normalize_text(item.get("sigungu"))
        place = normalize_text(item.get("place"))
        realm = normalize_text(item.get("realmName")) or "행사"
        address = _join_address(f"{area} {sigungu}".strip(), place)
        description = _compose_event_description(
            address=address, realm=realm, period=period, title=title
        )

        content_id = f"{CULTURE_ID_PREFIX}{seq}"
        if content_id in seen_ids:
            dropped["duplicate_content_id"] += 1
            continue
        if (title, description) in seen_texts:
            dropped["duplicate_text"] += 1
            continue

        seen_ids.add(content_id)
        seen_texts.add((title, description))
        records.append(
            {
                "contentId": content_id,
                "contentType": "CULTURAL_EVENT",
                "title": title,
                "description": description,
                "address": address or None,
                "sido": normalize_sido(name=area),
                "category": realm,
                "eventPeriod": period,
            }
        )

    return records, _summarize(records, input_items=len(items), dropped=dropped)


def _compose_event_description(
    *, address: str | None, realm: str, period: dict[str, str], title: str
) -> str:
    """행사의 색인 텍스트를 구조 필드에서 조합합니다.

    BUSINESS: 문화정보 목록에는 서술형 필드가 없다 — `title`·`realmName`·`place`·기간이
              색인 대상 텍스트의 전부다(ADR-017). **없는 사실을 지어내지 않는 것이 규칙이고,**
              그래서 조합에 쓰는 값은 전부 원본 필드 그대로다. 관광지 `description`이
              원문 인용인 것과 성격이 다르다는 사실은 `refined-corpus.md` 2절에 있다.

    Returns:
        "<장소>에서 열리는 <분야> <제목>. <시작> ~ <종료>." 형태의 한 문장.
        장소가 없으면 장소 구절을 빼고, 나머지는 그대로 둔다.
    """
    head = f"{address}에서 열리는 {realm} {title}." if address else f"{realm} {title}."
    return f"{head} {period['startDate']} ~ {period['endDate']}."


def _event_period(start: str | None, end: str | None) -> dict[str, str] | None:
    """`YYYYMMDD` 두 값을 `YYYY-MM-DD` 기간으로 바꿉니다. 하나라도 없으면 `None`."""
    parsed = [_to_iso_date(value) for value in (start, end)]
    if not all(parsed):
        return None
    start_date, end_date = parsed
    return {"startDate": start_date, "endDate": end_date}


def _to_iso_date(value: str | None) -> str | None:
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    if len(digits) != 8:
        return None
    try:
        return datetime.strptime(digits, "%Y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        return None


def _join_address(*parts: str | None) -> str | None:
    """주소 조각을 공백으로 잇습니다. 남는 조각이 없으면 `None`."""
    joined = " ".join(normalize_text(part) for part in parts if normalize_text(part))
    return joined or None


def _summarize(records: list[dict], *, input_items: int, dropped: Counter[str]) -> SourceStats:
    """정제본 레코드에서 증빙 통계를 뽑습니다. K-4 보고의 원본이 이 값이다."""
    lengths = [len(record["description"]) for record in records]
    return SourceStats(
        input_items=input_items,
        output_items=len(records),
        dropped=dict(sorted(dropped.items())),
        field_coverage={
            key: sum(1 for record in records if record.get(key))
            for key in ("title", "description", "address", "sido", "category", "eventPeriod")
        },
        description_length=_length_stats(lengths),
        by_category=dict(Counter(record["category"] for record in records).most_common()),
        by_sido=dict(Counter(record["sido"] or "(미상)" for record in records).most_common()),
    )


def _length_stats(lengths: list[int]) -> dict[str, float]:
    if not lengths:
        return {}
    return {
        "min": min(lengths),
        "median": round(statistics.median(lengths), 1),
        "mean": round(statistics.fmean(lengths), 1),
        "max": max(lengths),
    }


# ---- 입출력 ----


def load_tour_details(detail_dir: Path) -> list[dict]:
    """상세 샤드 전체를 읽어 한 줄로 폅니다 (`contracts/tour-collection.md` 3.2절)."""
    shards = sorted(detail_dir.glob("detail-*.json"))
    if not shards:
        raise FileNotFoundError(
            f"상세 수집 결과가 없다 ({detail_dir}). "
            "`python -m batch.collect_tour_detail`을 먼저 돌린다 (#54)."
        )
    items: list[dict] = []
    for shard in shards:
        items.extend(json.loads(shard.read_text(encoding="utf-8"))["items"])
    return items


def load_course_places(course_dir: Path) -> dict[str, list[dict]]:
    """여행코스 샤드를 코스 `contentId` -> 구성 장소 행으로 읽습니다 (`tour-collection.md` 3.3절).

    NOTE: **없으면 빈 사전이다 — 실패가 아니다.** 코스 수집본이 없으면 여행코스는 예전처럼
          `overview`로 정제된다. ADR-027의 "되돌리는 법"이 이 경로이기도 하다.
    """
    courses: dict[str, list[dict]] = {}
    for shard in sorted(course_dir.glob("course-*.json")):
        for course in json.loads(shard.read_text(encoding="utf-8"))["items"]:
            courses[str(course["contentId"])] = course.get("places") or []
    return courses


def load_list_sido(list_dir: Path) -> dict[str, str]:
    """목록 페이지 전체를 `contentid` -> 표준 시도명으로 읽습니다. 시도가 안 풀린 항목은 뺀다.

    BUSINESS: 코스 `sido` 역산의 조인 대상을 **정제본이 아니라 목록**으로 잡았다. 목록은 전
              관광타입(음식점·숙박 포함)을 덮고 법정동 코드를 전 항목이 가져 코스 단위 커버리지가
              99.8%다(정제본 99.2%). 상세 수집 범위(ADR-016)와도 무관해진다(#284 보고서).
    """
    sidos: dict[str, str] = {}
    for page in sorted(list_dir.glob("page-*.json")):
        for item in json.loads(page.read_text(encoding="utf-8"))["items"]:
            # 정제와 같은 규칙이어야 역산 결과가 관광지 쪽 시도와 만난다.
            sido = normalize_sido(code=item.get("lDongRegnCd"), name=item.get("addr1"))
            if sido:
                sidos[str(item["contentid"])] = sido
    return sidos


def load_latest_culture_snapshot(snapshot_dir: Path) -> tuple[list[dict], str] | None:
    """가장 최근 `completed: true` 스냅샷을 읽습니다.

    Returns:
        (항목 목록, 스냅샷 파일 이름). 온전한 스냅샷이 없으면 `None`.

    NOTE: 부분 스냅샷(`completed: false`)을 건너뛰는 것이 계약이다
          (`contracts/culture-collection.md` 2절). 한도에 먼저 닿아 절반만 든 파일을
          정제하면 행사 절반이 조용히 사라진다.
    """
    snapshots = sorted(snapshot_dir.glob("snapshot-*.json"), reverse=True)
    for snapshot in snapshots:
        payload = json.loads(snapshot.read_text(encoding="utf-8"))
        if payload.get("completed"):
            return payload.get("items", []), snapshot.name
    return None


def write_jsonl(path: Path, records: list[dict]) -> None:
    """정제본을 JSONL로 원자적으로 씁니다.

    NOTE: `write_json`과 같은 이유로 임시 파일을 거친다 — 쓰는 도중 끊기면 다음 단계(#135)가
          **깨진 줄이 섞인 파일**을 읽게 되고, JSONL은 그 줄만 조용히 건너뛰기 쉽다.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    os.replace(tmp, path)


def refine_corpus(
    *,
    tour_dir: Path,
    culture_dir: Path,
    output_dir: Path,
    today: str | None = None,
    tour_job: str = "tour-detail",
    culture_job: str = "culture-event-list",
    course_job: str = "tour-course",
    list_job: str = "tour-area-list",
) -> RefineResult:
    """수집 원본을 읽어 정제본과 통계를 새로 씁니다.

    **원본을 건드리지 않고, 재실행하면 산출물을 통째로 다시 쓴다.** 정제 규칙이 바뀌면
    다시 돌리는 것이 정상 경로이므로(#55 완료 조건), 이어붙이기를 하지 않는다.

    Args:
        tour_dir: TourAPI 수집 출력 디렉터리 (`tour-detail/`의 부모).
        culture_dir: 문화정보 수집 출력 디렉터리 (`culture-event-list/`의 부모).
        output_dir: 정제본이 나갈 디렉터리.
        today: 행사 만료 판정 기준일(`YYYY-MM-DD`). 기본값은 오늘(KST).
        tour_job: 상세 수집 디렉터리 이름.
        culture_job: 문화행사 스냅샷 디렉터리 이름.
        course_job: 여행코스 구성 장소 디렉터리 이름(#280). 없으면 코스는 `overview`로 정제된다.
        list_job: 목록 수집 디렉터리 이름. 코스 `sido` 역산의 조인 대상이다.

    Returns:
        소스별 건수·탈락 사유·필드 통계를 담은 요약.

    Raises:
        FileNotFoundError: 상세 수집 결과가 없다. 정제할 원본이 없으면 시작하지 않는다.
    """
    today = today or today_kst()

    tour_records, tour_stats = refine_tour_items(
        load_tour_details(tour_dir / tour_job),
        course_places=load_course_places(tour_dir / course_job),
        place_sido=load_list_sido(tour_dir / list_job),
    )

    snapshot = load_latest_culture_snapshot(culture_dir / culture_job)
    if snapshot is None:
        culture_records, culture_stats, snapshot_name = [], SourceStats(), None
    else:
        culture_items, snapshot_name = snapshot
        culture_records, culture_stats = refine_culture_items(culture_items, today=today)

    write_jsonl(output_dir / TOUR_OUTPUT_NAME, tour_records)
    write_jsonl(output_dir / CULTURE_OUTPUT_NAME, culture_records)

    result = RefineResult(
        refined_at=datetime.now(KST).isoformat(timespec="seconds"),
        tour=tour_stats,
        culture=culture_stats,
        output_dir=output_dir,
        source_snapshot=snapshot_name,
    )
    write_json(output_dir / STATS_OUTPUT_NAME, _stats_payload(result, today=today))
    return result


def _stats_payload(result: RefineResult, *, today: str) -> dict:
    """`stats.json`의 내용. K-4 증빙 문서가 이 값을 그대로 옮겨 적는다."""
    return {
        "refinedAt": result.refined_at,
        "expiryBaseDate": today,
        "cultureSnapshot": result.source_snapshot,
        "k4": {
            "threshold": K4_THRESHOLD,
            "total": result.total_items,
            "satisfied": result.k4_satisfied,
        },
        "sources": {
            "tourist-spots": asdict(result.tour),
            "cultural-events": asdict(result.culture),
        },
    }


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m batch.refine",
        description="수집 원본을 정제본(JSONL)과 K-4 증빙 통계로 바꾼다. 원본은 건드리지 않는다.",
    )
    parser.add_argument("--tour-dir", type=Path, default=settings.tour_api_output_path)
    parser.add_argument("--culture-dir", type=Path, default=settings.culture_api_output_path)
    parser.add_argument("--output-dir", type=Path, default=settings.refined_output_path)
    parser.add_argument(
        "--today",
        default=None,
        help="행사 만료 판정 기준일(YYYY-MM-DD). 기본값은 오늘(KST).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI 진입점. **K-4 미달이면 종료 코드가 1입니다.**

    Returns:
        종료 코드. 미달은 오류가 아니라 "수집(#54)으로 되돌아가라"는 신호다 —
        기준을 낮추는 대신 더 받는다(#55 위험 항목).
    """
    settings = get_settings()
    args = _parse_args(argv, settings)

    result = refine_corpus(
        tour_dir=args.tour_dir,
        culture_dir=args.culture_dir,
        output_dir=args.output_dir,
        today=args.today,
    )

    print(
        f"tourist_spots={result.tour.output_items} "
        f"cultural_events={result.culture.output_items} "
        f"total={result.total_items} k4_threshold={K4_THRESHOLD} "
        f"k4_satisfied={result.k4_satisfied} out={result.output_dir}"
    )
    print(f"tour_dropped={result.tour.dropped} culture_dropped={result.culture.dropped}")
    print(f"tour_courses={result.tour.courses}")
    return 0 if result.k4_satisfied else 1


if __name__ == "__main__":
    raise SystemExit(main())
