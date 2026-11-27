"""
이 스크립트는 측정 계층에서 **캐시 회차의 Spring 조회 로그를 시간대 · 유사 질의별로**
가릅니다(#357).

상위(호출자): 사람 또는 run-cache-round.ps1 — `cache_effect.py report` 뒤에 부른다
하위(협력 모듈): Spring `CacheLookupClient`의 로그 줄(`queryDigest=`) — 앱 인스턴스의
                 round-snapshot-agent.sh가 부하 후 스냅샷에 붙여 올린다 ·
                 `queries/cache-similar.tsv`(보낸 유사 세트)
워크플로우 단계: 부하 후 스냅샷(`cache_effect.py capture --phase after`) ->
                 [시간대 · 변형별 분해] ->
                 회차 기록(`_docs/reports/raw/*.md`)

BUSINESS: **지표는 회차 합계뿐이라 두 질문에 답하지 못한다**(#355 4.4절).
          (1) 조회 타임아웃 · 격벽 생략이 시작 구간(첫 요청 `[0, 3초)`) 버스트에 몰리는가.
          (2) 유사 질의 `l1` 변형이 **처음 미스가 된 이유**가 거리 `T` 밖인가, 타임아웃인가.
          `l1` 변형은 한 번 미스가 되면 그 답이 자기 문자열로 저장돼 이후 L0 히트로 굳는다 —
          그래서 (2)는 "첫 비히트 이벤트의 종류"로 가른다.

NOTE: **판정 종류는 Spring 로그 필드만으로 나눈다.** AI 서버의 `lookupTimedOut`(내부 데드라인)은
      `lookupLatencyMs`가 실려 오고, Spring 호출자 타임아웃은 판정을 못 받아 그 값이 비어 있다
      (`CacheLookupResponse.absorbedAsMiss`). 격벽 생략은 조회를 아예 안 해서 별도 줄이다.

NOTE: **비용 0원이다.** 받은 로그 파일만 읽는다.

실행 방법 (저장소 루트에서):

    PY=apps/ai/.venv/Scripts/python.exe
    $PY scripts/measure/cache_timeline.py --round-key cache-s50-vu75 --date 260926
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

_MEASURE_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _MEASURE_DIR.parents[1]
DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
DEFAULT_SIMILAR_FILE = _MEASURE_DIR / "queries" / "cache-similar.tsv"

# 시작 구간을 잘게 본다. 첫 요청이 `[0, think)` = `[0, 3초)`에 흩어지므로(#342) 그 폭으로 자르고,
# 그 뒤는 발생기 `OUTCOME_CSV`와 같은 30초 칸이다.
START_SLICE_SECONDS = 3
START_WINDOW_SECONDS = 30
BUCKET_SECONDS = 30

# 판정 종류. 앞 둘만 히트다 — 나머지는 전부 그 요청이 AI 경로로 갔다는 뜻이다.
HIT_KINDS = ("l0-hit", "l1-hit")
KINDS = (
    "l0-hit",
    "l1-hit",
    "miss-distance",  # L1 top-1이 `T` 밖 — 판정이 정상적으로 miss다
    "miss-no-top1",  # L1 판정을 냈지만 거리가 없다 — 빈 컬렉션 · L1 실패
    "ai-timeout",  # AI 내부 데드라인(0.2초)이 끊겼다
    "caller-timeout",  # Spring 호출자 타임아웃(300ms)
    "absorbed",  # 연결 실패 · 5xx · 4xx
    "rejected",  # 격벽(조회 슬롯) 포화로 조회를 건너뛰었다
)

_FIELD = re.compile(r"(\w+)=(\S+)")


@dataclass(frozen=True, slots=True)
class LookupEvent:
    """로그 한 줄 = 요청 하나의 캐시 판정."""

    at: datetime
    digest: str
    kind: str
    cosine_distance: float | None
    lookup_latency_ms: int | None
    embedding_latency_ms: int | None = None


def query_digest(query: str) -> str:
    """Spring `CacheLookupClient.queryDigest`와 같은 식 — 원문 UTF-8의 SHA-256 앞 12자."""
    return hashlib.sha256(query.encode("utf-8")).hexdigest()[:12]


def _nullable(raw: str | None) -> str | None:
    return None if raw in (None, "null") else raw


def classify(fields: dict[str, str]) -> str:
    """로그 필드로 판정 종류를 정합니다. 모듈 머리말 NOTE의 규칙이다."""
    result = fields.get("cacheResult")
    if result is None:
        return "rejected"
    if result in HIT_KINDS:
        return result
    latency = _nullable(fields.get("lookupLatencyMs"))
    timed_out = fields.get("lookupTimedOut") == "true"
    if timed_out:
        return "ai-timeout" if latency is not None else "caller-timeout"
    if latency is None:
        return "absorbed"
    return (
        "miss-distance" if _nullable(fields.get("cosineDistance")) is not None else "miss-no-top1"
    )


def parse_line(line: str) -> LookupEvent | None:
    """`docker logs --timestamps` 한 줄을 읽습니다. 형식이 아니면 `None`입니다."""
    stamp, _, rest = line.strip().partition(" ")
    fields = dict(_FIELD.findall(rest))
    digest = fields.get("queryDigest")
    if not digest:
        return None
    try:
        # 도커는 나노초 9자리를 찍는다. 3.11+의 `fromisoformat`은 6자리 뒤를 버리고 읽는다.
        at = datetime.fromisoformat(stamp)
    except ValueError:
        return None
    distance = _nullable(fields.get("cosineDistance"))
    latency = _nullable(fields.get("lookupLatencyMs"))
    embedding = _nullable(fields.get("embeddingLatencyMs"))
    return LookupEvent(
        at=at,
        digest=digest,
        kind=classify(fields),
        cosine_distance=float(distance) if distance is not None else None,
        lookup_latency_ms=int(latency) if latency is not None else None,
        embedding_latency_ms=int(embedding) if embedding is not None else None,
    )


def read_events(path: Path) -> list[LookupEvent]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8", errors="replace") as handle:
        events = [event for line in handle if (event := parse_line(line)) is not None]
    return sorted(events, key=lambda event: event.at)


def read_similar(path: Path) -> list[dict[str, str]]:
    """유사 세트를 `kind · intent · query · digest`로 읽습니다. 첫 줄은 머리글이다."""
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines()[1:]:
        if not line.strip():
            continue
        kind, intent, query = line.split("\t", 2)
        rows.append({"kind": kind, "intent": intent, "query": query, "digest": query_digest(query)})
    return rows


def bucket_label(offset: float) -> str:
    """회차 시작부터의 초로 칸 이름을 냅니다 — 시작 30초는 3초 칸, 그 뒤는 30초 칸."""
    if offset < START_WINDOW_SECONDS:
        low = int(offset // START_SLICE_SECONDS) * START_SLICE_SECONDS
        return f"{low:03d}-{low + START_SLICE_SECONDS:03d}"
    low = int(offset // BUCKET_SECONDS) * BUCKET_SECONDS
    return f"{low:03d}-{low + BUCKET_SECONDS:03d}"


def percentile(values: list[int], q: float) -> int | None:
    """최근접 순위 분위수. 칸 하나가 수백 건이라 보간할 이유가 없다."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, round(q * len(ordered)) - 1))]


def timeline(events: list[LookupEvent]) -> list[dict[str, object]]:
    """칸마다 판정 종류별 건수와 조회 · 임베딩 지연 분위수. 칸 순서는 시간순이다.

    NOTE: 지연은 **AI가 판정을 돌려준 조회만** 센다(`lookupLatencyMs`가 있는 줄). 호출자
          타임아웃 · 격벽 생략은 값이 없다 — 타임아웃이 시간이 갈수록 느는지, 그게 조회 한 건이
          느려져서인지를 같은 칸에서 본다.
    """
    start = events[0].at
    buckets: dict[str, list[LookupEvent]] = {}
    for event in events:
        buckets.setdefault(bucket_label((event.at - start).total_seconds()), []).append(event)
    rows = []
    for label, members in buckets.items():
        counts = Counter(event.kind for event in members)
        lookup = [e.lookup_latency_ms for e in members if e.lookup_latency_ms is not None]
        embedding = [e.embedding_latency_ms for e in members if e.embedding_latency_ms is not None]
        rows.append(
            {
                "window": label,
                "total": len(members),
                **{kind: counts.get(kind, 0) for kind in KINDS},
                "lookupMsP50": percentile(lookup, 0.5),
                "lookupMsP95": percentile(lookup, 0.95),
                "embeddingMsP50": percentile(embedding, 0.5),
                "embeddingMsP95": percentile(embedding, 0.95),
            }
        )
    return rows


def variant_story(
    events: list[LookupEvent], row: dict[str, str], start: datetime
) -> dict[str, object]:
    """변형 하나가 언제 · 왜 처음 히트가 아니게 됐는지 적습니다."""
    mine = [event for event in events if event.digest == row["digest"]]
    first_non_hit = next((event for event in mine if event.kind not in HIT_KINDS), None)
    before = mine[: mine.index(first_non_hit)] if first_non_hit else mine
    story: dict[str, object] = {
        "intent": row["intent"],
        "query": row["query"],
        "digest": row["digest"],
        "sent": len(mine),
        "hitsBeforeFirstNonHit": Counter(event.kind for event in before),
        "firstNonHit": None,
        "kinds": Counter(event.kind for event in mine),
        # 히트한 조회의 거리 — `T`와 얼마나 떨어져 있었는지 본다.
        "l1HitDistance": sorted(
            event.cosine_distance
            for event in mine
            if event.kind == "l1-hit" and event.cosine_distance is not None
        ),
    }
    if first_non_hit is not None:
        story["firstNonHit"] = {
            "kind": first_non_hit.kind,
            "offsetSeconds": round((first_non_hit.at - start).total_seconds(), 3),
            "cosineDistance": first_non_hit.cosine_distance,
            "lookupLatencyMs": first_non_hit.lookup_latency_ms,
        }
    return story


def analyze(events: list[LookupEvent], similar: list[dict[str, str]]) -> dict[str, object]:
    if not events:
        raise ValueError("조회 로그에 `queryDigest=` 줄이 없다")
    start = events[0].at
    known = {row["digest"]: row["kind"] for row in similar}
    by_sent: dict[str, Counter[str]] = {}
    for event in events:
        by_sent.setdefault(known.get(event.digest, "miss"), Counter())[event.kind] += 1
    return {
        "start": start.isoformat(),
        "end": events[-1].at.isoformat(),
        "events": len(events),
        "kinds": Counter(event.kind for event in events),
        # 보낸 몫(`l0` · `l1` · 고유 풀 `miss`)별 판정. 발생기 OUTCOME_CSV의 보낸 몫과 대조한다.
        "bySentKind": {sent: dict(counts) for sent, counts in sorted(by_sent.items())},
        "timeline": timeline(events),
        "l1Variants": [variant_story(events, row, start) for row in similar if row["kind"] == "l1"],
    }


def print_summary(result: dict[str, object]) -> None:
    print(f"조회 이벤트 {result['events']}건 · {result['start']} ~ {result['end']}")
    print(f"판정 {dict(result['kinds'])}")
    print("\n보낸 몫별 판정")
    for sent, counts in result["bySentKind"].items():
        print(f"  {sent}: {counts}")
    shown = (
        "total",
        "ai-timeout",
        "caller-timeout",
        "rejected",
        "miss-distance",
        "l1-hit",
        "lookupMsP50",
        "lookupMsP95",
        "embeddingMsP50",
        "embeddingMsP95",
    )
    print("\n| 칸 (초) | " + " | ".join(shown) + " |")
    print("| --- |" + " --- |" * len(shown))
    for row in result["timeline"]:
        print(f"| {row['window']} | " + " | ".join(str(row[k]) for k in shown) + " |")
    print("\n| 의도 | 변형 | 보냄 | 첫 비히트 전 히트 | 첫 비히트 | 시점(초) | 거리 | 조회 ms |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for story in result["l1Variants"]:
        first = story["firstNonHit"] or {}
        hits = dict(story["hitsBeforeFirstNonHit"])
        print(
            f"| {story['intent']} | {story['query']} | {story['sent']} | {hits} | "
            f"{first.get('kind', '없음')} | {first.get('offsetSeconds', '')} | "
            f"{first.get('cosineDistance', '')} | {first.get('lookupLatencyMs', '')} |"
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="캐시 회차 조회 로그를 시간대 · 변형별로 가른다 (#357)"
    )
    parser.add_argument("--round-key", required=True, help="예: cache-s50-vu75")
    parser.add_argument("--date", required=True, help="원본 파일 날짜 접두사 (yyMMdd)")
    parser.add_argument(
        "--log", type=Path, help="비우면 <out-dir>/<date>-lookup-log-<round-key>.log.gz"
    )
    parser.add_argument("--similar-file", type=Path, default=DEFAULT_SIMILAR_FILE)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    log_path = args.log or args.out_dir / f"{args.date}-lookup-log-{args.round_key}.log.gz"
    if not log_path.exists():
        print(f"조회 로그가 없다: {log_path}")
        return 2
    result = analyze(read_events(log_path), read_similar(args.similar_file))
    out = args.out_dir / f"{args.date}-cache-timeline-{args.round_key}.json"
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print_summary(result)
    print(f"\n저장: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
