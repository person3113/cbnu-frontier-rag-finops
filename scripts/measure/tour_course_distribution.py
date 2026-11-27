"""
이 스크립트는 측정 계층에서 **여행코스 구성 장소의 조인율과 다시도 코스 비율**을 잽니다.

상위(호출자): 사람이 직접 실행한다 (#284). 수집 배치·온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): batch.refine(상세 샤드 로드) · batch.normalize(시도 정규화) · app.config
워크플로우 단계: 여행코스 수집본(#280) 로드 -> [구성 장소를 목록·상세·정제본에 조인] ->
                조인율 · 코스별 시도 분포 집계 -> 원본 CSV

BUSINESS: ADR-027은 코스의 `sido`를 **콜 없이 역산**하기로 했다 — 구성 장소의 `subcontentid`를
          이미 받은 관광지에 붙여 다수결로 하나를 고른다. 이 스크립트는 그 전에 두 숫자를 잰다.
          ① 조인율 — 역산이 `null`을 얼마나 줄일 수 있나 (#278)
          ② 다시도 코스 비율 — 다수결 하나로 뭉개면 나머지 시도 질의에서 탈락하는 코스가
             얼마나 되나. 하드 `where`냐 사후 가중치냐가 여기서 갈린다 (#272)

BUSINESS: **조인 대상을 세 층으로 나눠 잰다.** 역산에 필요한 것은 법정동 코드 하나라 목록
          (`areaBasedList2`, 전 관광타입)만으로도 된다. 상세·정제본은 그 부분집합이고, 정제본은
          상세 수집(#54)이 진행 중이라 날마다 커진다. 어느 층에 붙일지는 #278이 고른다.

NOTE: API를 호출하지 않는다. 디스크의 수집 원본만 읽으므로 몇 번을 돌려도 0콜이다.

실행 방법 (저장소 루트에서):

    apps/ai/.venv/Scripts/python.exe scripts/measure/tour_course_distribution.py \
        --csv _docs/reports/raw/260926-tour-course-distribution.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from collections import Counter
from pathlib import Path

from app.config import get_settings
from batch.normalize import normalize_sido
from batch.refine import load_tour_details

COURSE_JOB = "tour-course"
LIST_JOB = "tour-area-list"
DETAIL_JOB = "tour-detail"
REFINED_TOUR_FILE = "tourist-spots.jsonl"

# 다시도 코스의 예시를 몇 개 싣을지. 보고서에서 "어떤 코스가 걸치나"를 눈으로 보는 용도다.
EXAMPLE_LIMIT = 10


def load_courses(course_dir: Path) -> list[dict]:
    """여행코스 샤드를 읽어 코스 항목 목록으로 폅니다 (`tour-collection.md` 3.3절)."""
    shards = sorted(course_dir.glob("course-*.json"))
    if not shards:
        raise SystemExit(f"여행코스 수집 결과가 없다: {course_dir}")
    courses: list[dict] = []
    for shard in shards:
        courses.extend(json.loads(shard.read_text(encoding="utf-8"))["items"])
    return courses


def load_list_items(list_dir: Path) -> dict[str, dict]:
    """목록 페이지 전체를 `contentid` -> 항목으로 읽습니다."""
    items: dict[str, dict] = {}
    for page in sorted(list_dir.glob("page-*.json")):
        for item in json.loads(page.read_text(encoding="utf-8"))["items"]:
            items[str(item["contentid"])] = item
    return items


def load_refined(path: Path) -> dict[str, dict]:
    """정제본 관광지 JSONL을 `contentId` -> 레코드로 읽습니다. 없으면 빈 사전."""
    if not path.exists():
        return {}
    records: dict[str, dict] = {}
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            record = json.loads(line)
            records[record["contentId"]] = record
    return records


def _sido_of(item: dict) -> str | None:
    # 정제(`refine_tour_items`)와 같은 규칙이어야 역산 결과가 관광지 쪽 시도와 만난다.
    return normalize_sido(code=item.get("lDongRegnCd"), name=item.get("addr1"))


def _percentile(values: list[int], q: float) -> int:
    ordered = sorted(values)
    return ordered[min(int(len(ordered) * q), len(ordered) - 1)]


def _rate(part: int, whole: int) -> float | None:
    return round(part / whole, 4) if whole else None


def summarize(
    courses: list[dict],
    list_items: dict[str, dict],
    detail_ids: set[str],
    refined: dict[str, dict],
) -> tuple[dict, list[dict]]:
    """조인율과 코스별 시도 분포를 집계합니다. 장소 수는 코스 안에서 고유한 장소 기준입니다.

    코스의 시도는 **목록 층에서 시도가 풀린 구성 장소**로만 정한다. 목록이 상세·정제본의
    상위 집합이고 법정동 코드를 전부 갖고 있어, 다른 층으로 정하면 같은 코스의 시도가
    층마다 달라지는 것 말고 얻는 것이 없다.

    Returns:
        (요약, 코스별 행). 코스별 행은 CSV 원본이 된다.
    """
    place_counts: list[int] = []
    rows_total = 0
    places_total = 0
    duplicated_courses = 0
    missing_sub_id = 0
    joined = Counter()
    joined_type = Counter()
    rows: list[dict] = []

    for course in courses:
        course_id = str(course["contentId"])
        places = course.get("places") or []
        rows_total += len(places)

        # NOTE: 같은 장소가 같은 `subnum`으로 두 번 오는 응답이 있다(#284 실측). 중복을 그대로
        #       세면 그 장소가 다수결에서 두 표를 갖고 조인율도 부풀므로, 코스 안에서 고유한
        #       `subcontentid`만 센다.
        sub_ids: list[str] = []
        for place in places:
            sub_id = str(place.get("subcontentid") or "").strip()
            if not sub_id:
                missing_sub_id += 1
            elif sub_id not in sub_ids:
                sub_ids.append(sub_id)
        if len(sub_ids) < len(places) - missing_sub_id:
            duplicated_courses += 1
        place_counts.append(len(sub_ids))

        sidos: list[str] = []
        course_joined = Counter()
        for sub_id in sub_ids:
            places_total += 1
            list_item = list_items.get(sub_id)
            if list_item is not None:
                course_joined["list"] += 1
                joined_type[str(list_item.get("contenttypeid"))] += 1
                sido = _sido_of(list_item)
                if sido:
                    course_joined["list_sido"] += 1
                    sidos.append(sido)
            if sub_id in detail_ids:
                course_joined["detail"] += 1
            if sub_id in refined:
                course_joined["refined"] += 1
                if refined[sub_id].get("sido"):
                    course_joined["refined_sido"] += 1

        joined.update(course_joined)

        ranked = Counter(sidos).most_common()
        top_sido, top_n = ranked[0] if ranked else ("", 0)
        own = list_items.get(course_id)
        rows.append(
            {
                "contentId": course_id,
                "title": (own or {}).get("title", ""),
                "rows": len(places),
                "places": len(sub_ids),
                "joined_list": course_joined["list"],
                "joined_list_sido": course_joined["list_sido"],
                "joined_detail": course_joined["detail"],
                "joined_refined": course_joined["refined"],
                "distinct_sido": len(ranked),
                "majority_sido": top_sido,
                "majority_share": round(top_n / len(sidos), 4) if sidos else "",
                # 1·2위가 같은 수면 다수결이 하나를 정하지 못한다.
                "majority_tie": int(len(ranked) > 1 and ranked[0][1] == ranked[1][1]),
                "sidos": "|".join(f"{name}:{n}" for name, n in ranked),
                "own_sido": (_sido_of(own) if own else None) or "",
            }
        )

    total = len(rows)
    resolvable = [r for r in rows if r["distinct_sido"] > 0]
    multi = [r for r in resolvable if r["distinct_sido"] > 1]
    with_own = [r for r in resolvable if r["own_sido"]]

    def course_level(key: str) -> dict:
        return {
            "any": sum(1 for r in rows if r[key] > 0),
            "all": sum(1 for r in rows if r["places"] and r[key] == r["places"]),
        }

    summary = {
        "courses": total,
        "places": {
            "rows": rows_total,
            "unique": places_total,
            "duplicated_rows": rows_total - missing_sub_id - places_total,
            "courses_with_duplicates": duplicated_courses,
            "per_course": {
                "min": min(place_counts),
                "median": statistics.median(place_counts),
                "p90": _percentile(place_counts, 0.90),
                "max": max(place_counts),
            },
            "subcontentid_missing": missing_sub_id,
        },
        "join_place_level": {
            "list": {"n": joined["list"], "rate": _rate(joined["list"], places_total)},
            "list_with_sido": {
                "n": joined["list_sido"],
                "rate": _rate(joined["list_sido"], places_total),
            },
            "detail": {"n": joined["detail"], "rate": _rate(joined["detail"], places_total)},
            "refined": {"n": joined["refined"], "rate": _rate(joined["refined"], places_total)},
            "refined_with_sido": {
                "n": joined["refined_sido"],
                "rate": _rate(joined["refined_sido"], places_total),
            },
            "joined_content_types": dict(joined_type.most_common()),
        },
        "join_course_level": {
            "list": course_level("joined_list"),
            "list_with_sido": course_level("joined_list_sido"),
            "detail": course_level("joined_detail"),
            "refined": course_level("joined_refined"),
        },
        "sido": {
            "resolvable": len(resolvable),
            "resolvable_rate": _rate(len(resolvable), total),
            "distinct_sido_distribution": dict(
                sorted(Counter(r["distinct_sido"] for r in rows).items())
            ),
            "multi_sido": len(multi),
            "multi_sido_rate_of_resolvable": _rate(len(multi), len(resolvable)),
            "multi_sido_rate_of_all": _rate(len(multi), total),
            "majority_tie": sum(r["majority_tie"] for r in resolvable),
            "multi_majority_share": (
                {
                    "min": min(r["majority_share"] for r in multi),
                    "median": statistics.median(r["majority_share"] for r in multi),
                }
                if multi
                else None
            ),
            # 코스 자신의 목록 항목에 시도가 있는 소수로 다수결을 대조한다.
            "own_sido_known": len(with_own),
            "own_sido_agrees_with_majority": sum(
                1 for r in with_own if r["own_sido"] == r["majority_sido"]
            ),
            "majority_by_sido": dict(Counter(r["majority_sido"] for r in resolvable).most_common()),
        },
        "multi_sido_examples": [
            {"contentId": r["contentId"], "title": r["title"], "sidos": r["sidos"]}
            for r in sorted(multi, key=lambda r: r["majority_share"])[:EXAMPLE_LIMIT]
        ],
    }
    return summary, rows


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        prog="tour_course_distribution.py",
        description="여행코스 구성 장소의 조인율과 다시도 코스 비율을 잰다 (#284). 0콜.",
    )
    parser.add_argument("--csv", type=Path, default=None, help="코스별 행 CSV 경로")
    args = parser.parse_args(argv)

    tour_dir = settings.tour_api_output_path
    course_checkpoint = json.loads(
        (tour_dir / COURSE_JOB / "checkpoint.json").read_text(encoding="utf-8")
    )
    detail_checkpoint = json.loads(
        (tour_dir / DETAIL_JOB / "checkpoint.json").read_text(encoding="utf-8")
    )

    courses = load_courses(tour_dir / COURSE_JOB)
    list_items = load_list_items(tour_dir / LIST_JOB)
    detail_ids = {str(item["contentid"]) for item in load_tour_details(tour_dir / DETAIL_JOB)}
    refined = load_refined(settings.refined_output_path / REFINED_TOUR_FILE)

    summary, rows = summarize(courses, list_items, detail_ids, refined)
    summary = {
        # 상세·정제본 층은 #54가 끝나기 전까지 자란다. 어느 시점의 숫자인지를 같이 남긴다.
        "course_checkpoint": {
            key: course_checkpoint[key]
            for key in ("target_count", "collected", "place_rows", "empty", "completed")
        },
        "detail_progress": f"{detail_checkpoint['next_index']}/{detail_checkpoint['target_count']}",
        "list_items": len(list_items),
        "detail_items": len(detail_ids),
        "refined_tour_records": len(refined),
        **summary,
    }

    if args.csv and rows:
        args.csv.parent.mkdir(parents=True, exist_ok=True)
        with args.csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
