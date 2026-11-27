"""
이 모듈은 캐시 회차 조회 로그 분해(#357)의 **판정 분류 · 시간 칸 · 변형별 첫 비히트**를 고정합니다.

대상: scripts/measure/cache_timeline.py
워크플로우 단계: 부하 후 스냅샷 -> [시간대 · 변형별 분해] -> 회차 기록

BUSINESS: **분류가 틀리면 "타임아웃 탓"과 "거리 탓"이 뒤바뀐 채 기록된다.** 회차를 다시 돌지
          않고는 되짚을 수 없으므로 합성한 로그 줄로 고정한다. 줄 모양은 Spring
          `CacheLookupClient`의 로그 패턴 앞에 `docker logs --timestamps`가 붙인 시각이다.

NOTE: `queryDigest`의 식은 Java 쪽 `CacheLookupClientTest`가 같은 기대값으로 고정한다.
"""

import importlib.util
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MEASURE_DIR = _REPO_ROOT / "scripts" / "measure"


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location(
        "cache_timeline", _MEASURE_DIR / "cache_timeline.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


timeline = _load_script()

_PREFIX = "INFO 1 --- [frontier-api] [cache-lookup-1] k.a.c.f.r.cache.CacheLookupClient : "


def _lookup(
    second: float,
    digest: str,
    result: str,
    *,
    latency: str = "12",
    distance: str = "null",
    timed_out: str = "false",
) -> str:
    stamp = f"2026-09-26T02:00:{second:09.6f}123Z"
    return (
        f"{stamp} 2026-09-26T11:00:00.000+09:00  {_PREFIX}캐시 조회 완료. correlationId=c "
        f"cacheResult={result} embeddingLatencyMs=null lookupLatencyMs={latency} "
        f"cosineDistance={distance} lookupTimedOut={timed_out} queryDigest={digest}"
    )


def _rejected(second: float, digest: str) -> str:
    stamp = f"2026-09-26T02:00:{second:09.6f}123Z"
    return (
        f"{stamp} 2026-09-26T11:00:00.000+09:00  WARN 1 --- [x] [y] k : "
        "조회 슬롯이 포화해 캐시를 건너뛴다 — 미스로 흡수하고 큐로 보낸다. "
        f"correlationId=c queryDigest={digest}"
    )


def test_digest_matches_the_java_side() -> None:
    assert timeline.query_digest("청주 관광지 추천") == "045fa29c5c06"


def test_classifies_each_way_a_request_can_fail_to_hit() -> None:
    cases = {
        _lookup(1, "a", "l1-hit", distance="0.08"): "l1-hit",
        _lookup(1, "a", "miss", distance="0.31"): "miss-distance",
        _lookup(1, "a", "miss", latency="201", timed_out="true"): "ai-timeout",
        _lookup(1, "a", "miss", latency="null", timed_out="true"): "caller-timeout",
        _lookup(1, "a", "miss", latency="null"): "absorbed",
        _lookup(1, "a", "miss"): "miss-no-top1",
        _rejected(1, "a"): "rejected",
    }
    for line, expected in cases.items():
        event = timeline.parse_line(line)
        assert event is not None
        assert event.kind == expected, line


def test_ignores_lines_without_a_digest() -> None:
    assert timeline.parse_line("2026-09-26T02:00:01.000000000Z INFO 다른 로그") is None


def test_start_window_is_sliced_by_think_time_then_thirty_seconds() -> None:
    assert timeline.bucket_label(0.5) == "000-003"
    assert timeline.bucket_label(4.0) == "003-006"
    assert timeline.bucket_label(29.9) == "027-030"
    assert timeline.bucket_label(30.0) == "030-060"
    assert timeline.bucket_label(95.0) == "090-120"


def test_first_non_hit_of_a_variant_names_its_cause() -> None:
    similar = [
        {"kind": "l0", "intent": "i01", "query": "원문", "digest": "d0"},
        {"kind": "l1", "intent": "i01", "query": "변형", "digest": "d1"},
        {"kind": "l1", "intent": "i02", "query": "안 깨진 변형", "digest": "d2"},
    ]
    lines = [
        _lookup(0.2, "d0", "l0-hit"),
        _lookup(1.0, "d1", "l1-hit", distance="0.09"),
        _lookup(5.0, "d1", "l1-hit", distance="0.09"),
        _lookup(9.0, "d1", "miss", latency="201", timed_out="true"),
        _lookup(13.0, "d1", "l0-hit"),
        _lookup(2.0, "d2", "l1-hit", distance="0.12"),
        _rejected(3.0, "pool"),
    ]
    events = sorted(
        (event for line in lines if (event := timeline.parse_line(line)) is not None),
        key=lambda event: event.at,
    )

    result = timeline.analyze(events, similar)

    first, never = result["l1Variants"]
    assert first["hitsBeforeFirstNonHit"] == {"l1-hit": 2}
    assert first["firstNonHit"]["kind"] == "ai-timeout"
    assert first["firstNonHit"]["offsetSeconds"] == 8.8
    assert first["l1HitDistance"] == [0.09, 0.09]
    assert never["firstNonHit"] is None
    assert result["bySentKind"]["miss"] == {"rejected": 1}
    assert result["timeline"][0]["window"] == "000-003"
    assert result["timeline"][0]["l1-hit"] == 2


def test_bucket_latency_uses_only_lookups_the_ai_answered() -> None:
    lines = [
        _lookup(0.1, "a", "miss", latency="40", distance="0.4"),
        _lookup(0.2, "a", "miss", latency="200", timed_out="true"),
        _lookup(0.3, "a", "miss", latency="null", timed_out="true"),
        _rejected(0.4, "a"),
    ]
    events = [event for line in lines if (event := timeline.parse_line(line)) is not None]

    row = timeline.timeline(events)[0]

    assert row["total"] == 4
    assert row["lookupMsP50"] == 40
    assert row["lookupMsP95"] == 200
    assert timeline.percentile([], 0.5) is None
