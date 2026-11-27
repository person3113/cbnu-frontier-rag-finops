"""
이 모듈은 진단 회차 자동 중단 판정의 **경계값**을 고정합니다 (#463).

대상: scripts/measure/round_abort.py
워크플로우 단계: ngrinder_round.py run 폴링 -> [중단 판정] -> stop API -> 원본 수신

BUSINESS: **계약의 경계를 글자 그대로 옮긴다**(`contracts/load-test.md` 13절). 에러율은 1% **초과**,
          메모리는 90% **이상**, 지속은 60초다. 59초 · 1.0% · 89.9%에서 끊으면 회차를 일찍 버리고,
          60초 · 1.01% · 90%에서 안 끊으면 계약이 막으려던 회차가 끝까지 돈다.

NOTE: Controller · S3에 붙지 않습니다.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_MEASURE_DIR = Path(__file__).resolve().parents[3] / "scripts" / "measure"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _MEASURE_DIR / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def ra():
    return _load("round_abort")


# ---- 지속 ----


def test_held_at_60_seconds_not_59(ra):
    assert not ra.held(1000.0, 1059.0)
    assert ra.held(1000.0, 1060.0)
    assert not ra.held(None, 9999.0)


def test_sustained_resets_on_clear_and_keeps_on_unknown(ra):
    since = ra.sustained_since(None, 10.0, True)
    assert since == 10.0
    assert ra.sustained_since(since, 20.0, True) == 10.0
    assert ra.sustained_since(since, 20.0, None) == 10.0
    assert ra.sustained_since(since, 20.0, False) is None


# ---- 에러율 ----


def test_error_rate_one_percent_is_not_a_breach(ra):
    assert ra.error_rate_breached(tests=990, errors=10) is False  # 1.00%
    assert ra.error_rate_breached(tests=9899, errors=101) is True  # 1.01%
    assert ra.error_rate_breached(tests=0, errors=0) is None


def _watch_abort(ra, polls):
    watch = ra.ErrorRateWatch()
    result = None
    for now, totals in polls:
        result = watch.observe(now, totals) or result
    return result


def test_error_watch_aborts_at_60_seconds_of_breach(ra):
    # 0초는 기준점, 20초부터 매 구간 2% 에러.
    polls = [(0, (0, 0)), (20, (98, 2)), (40, (196, 4)), (60, (294, 6)), (79, (392, 8))]
    assert _watch_abort(ra, polls) is None  # 20초 -> 79초 = 59초
    abort = _watch_abort(ra, [*polls, (80, (490, 10))])
    assert abort is not None and abort.reason == "error_rate"


def test_error_watch_restarts_after_a_clean_interval(ra):
    polls = [
        (0, (0, 0)),
        (20, (98, 2)),
        (40, (198, 2)),  # 깨끗한 구간 — 다시 센다
        (60, (296, 4)),
        (100, (394, 6)),
    ]
    assert _watch_abort(ra, polls) is None
    assert _watch_abort(ra, [*polls, (120, (492, 8))]).reason == "error_rate"


def test_error_watch_counts_consecutive_sample_failures(ra):
    watch = ra.ErrorRateWatch()
    assert watch.observe(0, None) is None
    assert watch.observe(20, None) is None
    assert watch.observe(40, None).reason == "collector"


def test_sample_totals_reads_measured_3_5_8_shape(ra):
    # 2026-10-28 스모크 감시 기록 첫 줄에서 뗀 모양. 숫자가 실수로 온다.
    sample = {
        "agent": {},
        "status": {},
        "perf": {
            "totalStatistics": {"Tests": 26.0, "Errors": 0.0, "TPS": 2.59},
            "lastSampleStatistics": [{"Tests": 6.0, "Errors": 0.0, "testNumber": 1}],
        },
    }
    assert ra.sample_totals(sample) == (26, 0)


def test_sample_totals_reads_total_then_cumulative(ra):
    assert ra.sample_totals({"perf": {"totalStatistics": {"Tests": 5, "Errors": 1}}}) == (5, 1)
    rows = [{"Tests": 3, "Errors": 1}, {"Tests": 2, "Errors": 0}]
    assert ra.sample_totals({"perf": {"cumulativeStatistics": rows}}) == (5, 1)
    assert ra.sample_totals({"perf": {}}) is None
    assert ra.sample_totals({}) is None


# ---- 메모리 ----


def test_parse_docker_csv_reads_binary_and_decimal_units(ra):
    text = "\n".join(
        [
            "epoch|container|cpu_percent|mem_usage",
            "100|compose-api-1|12.5%|900MiB / 1GiB",
            "100|compose-ai-1|1.0%|800kB / 1MB",
            "100|broken",
        ]
    )
    rows = ra.parse_docker_csv(text)
    assert rows[0][:2] == (100, "compose-api-1")
    assert rows[0][2] == pytest.approx(900 / 1024)
    assert rows[1][2] == pytest.approx(0.8)
    assert len(rows) == 2


def _mem(ratio_by_epoch):
    return [(epoch, "compose-api-1", ratio) for epoch, ratio in ratio_by_epoch]


def test_memory_90_percent_for_60_seconds(ra):
    samples = [(t, 0.90) for t in range(0, 60, 3)]  # 0 ~ 57초
    assert ra.memory_abort(_mem(samples + [(59, 0.90)]), start_epoch=0) is None
    abort = ra.memory_abort(_mem(samples + [(60, 0.90)]), start_epoch=0)
    assert abort is not None and abort.reason == "memory"


def test_memory_below_90_resets_and_pre_round_samples_are_ignored(ra):
    assert ra.memory_abort(_mem([(0, 0.95), (30, 0.899), (61, 0.95)]), start_epoch=0) is None
    assert ra.memory_abort(_mem([(t, 0.95) for t in range(0, 100, 3)]), start_epoch=1000) is None


# ---- 컨테이너 · 수집기 ----


def _containers(*rows):
    return list(rows)


def test_restart_counts_only_after_round_start(ra):
    rows = _containers(
        (90, "compose-api-1", 2, False, "running"),  # 회차 전 재시작은 기준값
        (100, "compose-api-1", 2, False, "running"),
    )
    assert ra.container_abort(rows, start_epoch=95) is None
    rows.append((103, "compose-api-1", 3, False, "running"))
    assert ra.container_abort(rows, start_epoch=95).reason == "restart"


def test_oom_and_down_are_immediate(ra):
    oom = [(100, "compose-ai-1", 0, True, "running")]
    assert ra.container_abort(oom, start_epoch=0).reason == "oom"
    down = [(100, "compose-chroma-1", 0, False, "exited")]
    assert ra.container_abort(down, start_epoch=0).reason == "container_down"


def test_parse_containers_csv(ra):
    text = "epoch|container|restart_count|oom_killed|status\n100|compose-api-1|0|false|running\n"
    assert ra.parse_containers_csv(text) == [(100, "compose-api-1", 0, False, "running")]


def test_collector_stale_after_120_seconds(ra):
    assert ra.collector_abort(1000, now=1120, watch_start=900, source="app") is None
    assert ra.collector_abort(1000, now=1121, watch_start=900, source="app").reason == "collector"
    # 첫 업로드 주기 동안은 파일이 없어도 기다린다.
    assert ra.collector_abort(None, now=1100, watch_start=1000, source="app") is None
    assert ra.collector_abort(None, now=1121, watch_start=1000, source="app") is not None


def test_host_sources_follow_agent_file_prefix(ra):
    sources = ra.host_sources("s3://b/measure/ai-capacity/result/i463-dx-x/")
    assert sources[0] == (
        "app",
        "s3://b/measure/ai-capacity/result/i463-dx-x/i463-dx-x-docker.csv",
        "s3://b/measure/ai-capacity/result/i463-dx-x/i463-dx-x-containers.csv",
    )
    assert sources[1][1].endswith("/ai/i463-dx-x-ai-docker.csv")


# ---- 장부 ----


def test_aborted_round_still_counts_in_ledger():
    """장부 줄은 부하 직전에 남는다 — 중단된 회차도 이미 1회로 들어가 있다."""
    dm = _load("diag_manifest")
    entries = [{"issue": 459, "roundKey": "dx-blocking-t600-vu1000-obs1-imp0-r1", "smoke": False}]
    problems = dm.budget_problems(
        entries * 8, issue=459, smoke=False, round_key="dx-blocking-t800-vu1000-obs1-imp0-r1"
    )
    assert any("#459 8회 사용" in p for p in problems)
