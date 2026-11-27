"""
이 스크립트는 측정 계층에서 **문화행사 상세(`detail2`) 필드의 보유율**을 실측합니다.

상위(호출자): 사람이 직접 실행한다 (#101). 수집 배치·온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): batch.cultureapi(상세 1콜) · batch.state(일일 장부) ·
                batch.normalize(서술형 정규화 · 시도 정규화) · app.config
워크플로우 단계: 목록 스냅샷 로드 -> [상세 조회(캐시 우선)] -> 보유율 · 길이 분포 집계 -> 원본 CSV

BUSINESS: #56은 `contents1` 결측률 82.5%를 **표본 40건**으로 보고 상세 수집을 뺐다(ADR-017).
          표본이 작아 그 판단이 불확실하다는 것이 #101의 출발점이다. 전량이 1,000여 콜이고
          일일 한도가 10,000콜이라 **표본을 늘리는 대신 전수로 잰다** — 표집 오차가 사라진다.

BUSINESS: 판정 질문은 셋이다 — ① `contents1`이 얼마나 채워지나 ② 채워진 것이 색인할 만큼 긴가
          ③ `placeAddr`가 목록의 `area` · `sigungu`로 못 푸는 지역을 풀어 주나.

BUSINESS: **상한을 주지 않으면 실행되지 않는다.** `--max-calls`는 필수이고 `MAX_CALLS_CEILING`을
          넘길 수 없다(`AGENTS.md` 3절). 장부(`quota.json`)는 수집 배치와 같은 파일을 쓴다 —
          같은 키 · 같은 한도이기 때문이다.

NOTE: 상세 응답은 `data/raw/culture/culture-event-detail/<seq>.json`에 캐시한다. 캐시가 있는
      항목은 호출하지 않으므로 **`--max-calls 0`은 0콜로 집계만 다시 낸다.** 캐시는 커밋하지
      않는다(`data/`는 .gitignore). 행사는 상시 갱신되므로 캐시는 받은 날의 사진이다.

실행 방법 (저장소 루트에서):

    # 전수 — 최신 목록 스냅샷의 전 항목, 상한 1,200콜. `.env`에 DATA_GO_KR_SERVICE_KEY 필요
    apps/ai/.venv/Scripts/python.exe scripts/measure/culture_detail_coverage.py --max-calls 1200

    # 캐시만으로 다시 집계 — 0콜
    apps/ai/.venv/Scripts/python.exe scripts/measure/culture_detail_coverage.py --max-calls 0
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
import time
from pathlib import Path

import httpx
from app.config import get_settings
from batch.cultureapi import CultureApiClient
from batch.normalize import normalize_sido, normalize_text
from batch.state import DailyQuota, write_json

# 전수가 1,000여 건이다. 이보다 크게 부르는 건 오타로 본다.
MAX_CALLS_CEILING = 2000

# 호출 사이 간격. **일일 한도와 별개로 초당 10건 제한이 있다** — 넘기면 게이트웨이가 HTTP 429 ·
# `returnReasonCode 23`을 주고 1분 넘게 잠가서, 클라이언트의 재시도 백오프(1+2+4초)로는
# 풀리지 않는다(2026-09-26 실측: 0.05초 간격으로 17건째에 걸림). 초당 5건 이하로 둔다.
DEFAULT_INTERVAL_SECONDS = 0.2

# 관광지 `overview` 중앙값(ADR-016)과 행사 조합문 중앙값(refined-corpus.md 2절). 비교 기준선이다.
TOUR_OVERVIEW_MEDIAN_CHARS = 332
EVENT_COMPOSED_MEDIAN_CHARS = 74

LIST_JOB = "culture-event-list"
DETAIL_JOB = "culture-event-detail"


def latest_snapshot(output_dir: Path) -> Path:
    """목록 스냅샷 중 가장 최근 것을 고릅니다. 파일 이름의 날짜가 정렬 키입니다."""
    snapshots = sorted((output_dir / LIST_JOB).glob("snapshot-*.json"))
    if not snapshots:
        raise SystemExit(f"목록 스냅샷이 없다: {output_dir / LIST_JOB}")
    return snapshots[-1]


def fetch_details(
    *,
    client: CultureApiClient | None,
    seqs: list[str],
    cache_dir: Path,
    quota_path: Path,
    daily_limit: int,
    max_calls: int,
    interval: float,
) -> tuple[dict[str, dict | None], int]:
    """캐시에 없는 항목만 상세를 받아 캐시에 쌓고, 전 항목의 상세를 돌려줍니다.

    Returns:
        (`seq` -> 상세 항목, 이번 실행이 쓴 호출 수). 상한 · 한도 때문에 못 받은 항목은
        결과에 없다. 받았는데 API가 항목을 주지 않은 경우는 값이 `None`이다.
    """
    quota = DailyQuota.load_or_create(quota_path, limit=daily_limit)
    details: dict[str, dict | None] = {}
    calls = 0

    for seq in seqs:
        cached = cache_dir / f"{seq}.json"
        if cached.exists():
            details[seq] = json.loads(cached.read_text(encoding="utf-8"))["item"]
            continue
        if client is None or calls >= max_calls or quota.remaining == 0:
            continue

        # 수집 배치와 같은 규칙 — 호출 직전에 장부부터 쓴다.
        quota.consume(quota_path)
        calls += 1
        detail = client.fetch_event_detail(seq=seq)
        if detail.quota_exceeded:
            quota.mark_exhausted(quota_path)
            print("일일 한도 초과 — 받은 데까지 집계한다", file=sys.stderr)
            break

        write_json(cached, {"seq": seq, "item": detail.item})
        details[seq] = detail.item
        if calls % 100 == 0:
            print(f"  상세 {calls}콜", file=sys.stderr)
        time.sleep(interval)

    return details, calls


def _percentile(values: list[int], q: float) -> int:
    ordered = sorted(values)
    return ordered[min(int(len(ordered) * q), len(ordered) - 1)]


def summarize(events: list[dict], details: dict[str, dict | None]) -> tuple[dict, list[dict]]:
    """보유율 · 길이 분포 · 지역 보완 효과를 집계합니다.

    Returns:
        (요약, 건별 행). 건별 행은 CSV 원본이 된다 — 본문은 싣지 않고 길이와 여부만 싣는다.
    """
    rows: list[dict] = []
    for event in events:
        seq = event["seq"]
        if seq not in details:
            continue
        item = details[seq] or {}
        contents = normalize_text(item.get("contents1"))
        place_addr = (item.get("placeAddr") or "").strip()
        list_sido = normalize_sido(name=event.get("area"))
        addr_sido = normalize_sido(name=place_addr) if place_addr else None
        rows.append(
            {
                "seq": seq,
                "realmName": event.get("realmName", ""),
                "list_area": event.get("area", ""),
                "list_sigungu": event.get("sigungu", ""),
                "detail_present": int(details[seq] is not None),
                "contents1_raw_len": len(item.get("contents1") or ""),
                "contents1_len": len(contents),
                "has_placeAddr": int(bool(place_addr)),
                "list_sido": list_sido or "",
                "placeAddr_sido": addr_sido or "",
                "has_price": int(bool((item.get("price") or "").strip())),
                "has_url": int(bool((item.get("url") or "").strip())),
            }
        )

    total = len(rows)
    filled = [r["contents1_len"] for r in rows if r["contents1_len"] > 0]
    with_addr = [r for r in rows if r["has_placeAddr"]]
    no_list_sido = [r for r in rows if not r["list_sido"]]
    no_list_sigungu = [r for r in rows if not r["list_sigungu"].strip()]
    both_sido = [r for r in rows if r["list_sido"] and r["placeAddr_sido"]]

    by_realm: dict[str, list[int]] = {}
    for r in rows:
        by_realm.setdefault(r["realmName"] or "(없음)", []).append(int(r["contents1_len"] > 0))

    summary = {
        "measured": total,
        "detail_missing": sum(1 - r["detail_present"] for r in rows),
        "contents1": {
            "filled": len(filled),
            "missing_rate": round(1 - len(filled) / total, 4) if total else None,
            "length_chars": (
                {
                    "p10": _percentile(filled, 0.10),
                    "p25": _percentile(filled, 0.25),
                    "median": int(statistics.median(filled)),
                    "p75": _percentile(filled, 0.75),
                    "p90": _percentile(filled, 0.90),
                    "max": max(filled),
                    f"ge_{EVENT_COMPOSED_MEDIAN_CHARS}": sum(
                        n >= EVENT_COMPOSED_MEDIAN_CHARS for n in filled
                    ),
                    f"ge_{TOUR_OVERVIEW_MEDIAN_CHARS}": sum(
                        n >= TOUR_OVERVIEW_MEDIAN_CHARS for n in filled
                    ),
                }
                if filled
                else None
            ),
            "filled_rate_by_realm": {
                realm: {"n": len(flags), "filled": sum(flags)}
                for realm, flags in sorted(by_realm.items(), key=lambda kv: -len(kv[1]))
            },
        },
        "placeAddr": {
            "present": len(with_addr),
            "present_rate": round(len(with_addr) / total, 4) if total else None,
            "resolves_sido": sum(1 for r in with_addr if r["placeAddr_sido"]),
            # 목록으로 시도를 못 푼 항목 중 placeAddr가 풀어 주는 수.
            # #55의 지역 정규화가 상세에서 얻을 수 있는 몫의 전부다.
            "list_sido_unknown": len(no_list_sido),
            "list_sido_unknown_rescued": sum(1 for r in no_list_sido if r["placeAddr_sido"]),
            "list_sigungu_empty": len(no_list_sigungu),
            "list_sigungu_empty_with_placeAddr": sum(
                1 for r in no_list_sigungu if r["has_placeAddr"]
            ),
            "sido_agree": sum(1 for r in both_sido if r["list_sido"] == r["placeAddr_sido"]),
            "sido_both_known": len(both_sido),
        },
        "price_present": sum(r["has_price"] for r in rows),
        "url_present": sum(r["has_url"] for r in rows),
    }
    return summary, rows


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(
        prog="culture_detail_coverage.py",
        description="문화행사 상세(detail2) 필드 보유율을 전수로 잰다 (#101).",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        required=True,
        help=f"이번 실행의 호출 상한 (<= {MAX_CALLS_CEILING})",
    )
    parser.add_argument("--snapshot", type=Path, default=None, help="목록 스냅샷. 비우면 최신")
    parser.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_SECONDS)
    parser.add_argument("--csv", type=Path, default=None, help="건별 행 CSV 경로")
    args = parser.parse_args(argv)

    if not 0 <= args.max_calls <= MAX_CALLS_CEILING:
        parser.error(f"--max-calls는 0 ~ {MAX_CALLS_CEILING}이어야 한다")

    output_dir = settings.culture_api_output_path
    snapshot_path = args.snapshot or latest_snapshot(output_dir)
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    events = snapshot["items"]
    seqs = [event["seq"] for event in events]

    client: CultureApiClient | None = None
    http: httpx.Client | None = None
    if args.max_calls > 0:
        if settings.data_go_kr_service_key is None:
            print("DATA_GO_KR_SERVICE_KEY가 없다. 저장소 루트 .env에 넣는다.", file=sys.stderr)
            return 2
        http = httpx.Client(timeout=settings.culture_api_timeout_seconds)
        client = CultureApiClient(
            service_key=settings.data_go_kr_service_key.get_secret_value(),
            base_url=settings.culture_api_base_url,
            client=http,
            max_retries=settings.culture_api_max_retries,
        )

    try:
        details, calls = fetch_details(
            client=client,
            seqs=seqs,
            cache_dir=output_dir / DETAIL_JOB,
            quota_path=output_dir / "quota.json",
            daily_limit=settings.culture_api_daily_call_limit,
            max_calls=args.max_calls,
            interval=args.interval,
        )
    finally:
        if http is not None:
            http.close()

    summary, rows = summarize(events, details)
    summary = {
        "snapshot": snapshot_path.name,
        "snapshot_items": len(events),
        "calls_used": calls,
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
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
