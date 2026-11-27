"""
이 모듈은 nGrinder 프로세스 로그에서 **마지막 온전한 CSV 스냅샷 하나만** 고르는 규칙을 고정합니다.

대상: scripts/measure/ngrinder_round.py (`last_csv_snapshot`)
워크플로우 단계: nGrinder 회차 -> [fetch: 로그에서 분류 원본 떼기] -> summarize -> 판정 리포트(#212)

BUSINESS: **스냅샷은 누적이다**(#428). 덤프를 모두 합치면 같은 요청이 여러 번 세지고, 끝 표시가
          없는 덤프를 쓰면 프로세스가 덤프 도중 죽은 회차에서 일부만 센다. 둘 다 원본 수치가 조용히
          틀리는 길이라 합성 로그로 고정한다.

NOTE: Controller에 붙지 않습니다.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_MEASURE_DIR = Path(__file__).resolve().parents[3] / "scripts" / "measure"


@pytest.fixture(scope="module")
def ngrinder_round():
    spec = importlib.util.spec_from_file_location(
        "ngrinder_round", _MEASURE_DIR / "ngrinder_round.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _dump(seq: str, count: int, *, end: bool = True) -> list[str]:
    lines = [
        f"2026-10-07 01:05:00,000 INFO  CSV_SNAPSHOT_BEGIN {seq}",
        "2026-10-07 01:05:00,001 INFO  OUTCOME_CSV bucket_epoch_sec,label,count",
        f"2026-10-07 01:05:00,001 INFO  OUTCOME_CSV 1791000000,ANSWERED,{count}",
        "2026-10-07 01:05:00,002 INFO  http://x/api/v1/recommendations -> 200 , 79 bytes",
        "2026-10-07 01:05:00,003 INFO  LATENCY_CSV bucket_epoch_sec,label,le_ms,count",
        f"2026-10-07 01:05:00,003 INFO  LATENCY_CSV 1791000000,ANSWERED,6000,{count}",
    ]
    if end:
        lines.append(f"2026-10-07 01:05:00,004 INFO  CSV_SNAPSHOT_END {seq}")
    return lines


def test_takes_only_the_last_complete_snapshot(ngrinder_round) -> None:
    text = "\n".join(_dump("1", 10) + _dump("2", 20) + _dump("final", 25))

    outcome, latency = ngrinder_round.last_csv_snapshot(text)

    assert outcome == ["bucket_epoch_sec,label,count", "1791000000,ANSWERED,25"]
    assert latency == ["bucket_epoch_sec,label,le_ms,count", "1791000000,ANSWERED,6000,25"]


def test_drops_a_dump_cut_by_process_kill(ngrinder_round) -> None:
    # 끝 표시 전에 프로세스가 내려간 회차(#288의 0~3번) — 직전 주기 덤프를 쓴다.
    text = "\n".join(_dump("1", 10) + _dump("2", 20) + _dump("final", 25, end=False))

    outcome, _ = ngrinder_round.last_csv_snapshot(text)

    assert outcome[-1] == "1791000000,ANSWERED,20"


def test_drops_a_dump_whose_begin_was_rotated_away(ngrinder_round) -> None:
    # 로그 회전으로 앞이 잘려 시작 표시 없이 몸통과 끝 표시만 남은 덤프
    text = "\n".join(_dump("1", 10)[2:] + _dump("2", 20))

    outcome, _ = ngrinder_round.last_csv_snapshot(text)

    assert outcome[-1] == "1791000000,ANSWERED,20"


def test_legacy_log_without_markers_keeps_every_tag_line(ngrinder_round) -> None:
    # #428 이전 리비전은 `@AfterProcess`에서 한 번만 찍어 표시가 없다.
    text = "\n".join(line for line in _dump("x", 7) if "CSV_SNAPSHOT" not in line)

    outcome, latency = ngrinder_round.last_csv_snapshot(text)

    assert outcome == ["bucket_epoch_sec,label,count", "1791000000,ANSWERED,7"]
    assert len(latency) == 2


def _exact(seq="final", process=0, rows=None):
    return {
        "seq": seq,
        "identity": ["v1", "round", "0", str(process)],
        "rows": rows if rows is not None else [[390, "ANSWERED", 2, 3_000_000_000]],
    }


def test_exact_window_excludes_errors_degraded_and_boundaries(ngrinder_round):
    rows = [
        [389, "ANSWERED", 1, 99_000_000_000],
        [390, "ANSWERED", 2, 3_000_000_001],
        [869, "NO_EVIDENCE", 1, 600_000_000],
        [870, "ANSWERED", 1, 99_000_000_000],
        [400, "DEGRADED:WAIT_TIMEOUT", 1, 5_000_000_000],
        [400, "HTTP_500", 1, 8_000_000_000],
        [400, "TRANSPORT_ERROR", 1, 9_000_000_000],
    ]
    snapshot = _exact(rows=rows)
    result = ngrinder_round.summarize_exact(
        [snapshot, snapshot],
        {"agentCount": 1, "processes": 1, "tests": 6, "errors": 2},
        "round",
        (390, 870),
    )
    assert result["coverage"] == "census"
    assert result["means"]["window"]["normal_count"] == 3
    assert result["means"]["window"]["normal_mean_ms"] == pytest.approx(1200.000000333)
    assert result["k3_below_2000ms"] is True
    assert result["by_reason"]["window"]["ANSWERED"]["latency_sum_ns"] == 3_000_000_001


@pytest.mark.parametrize(
    "snapshots,reason",
    [
        ([_exact("2")], "missing_final"),
        ([_exact()], "missing_or_unexpected_process"),
        ([], "legacy_30s_boundary_and_no_exact_sum"),
    ],
)
def test_incomplete_exact_never_claims_kpi(ngrinder_round, snapshots, reason):
    result = ngrinder_round.summarize_exact(
        snapshots,
        {"agentCount": 1, "processes": 2, "tests": 2, "errors": 0},
        "round",
        (390, 870),
    )
    assert reason in result["problems"]
    assert result["coverage"] == "sample"
    assert result["k3_below_2000ms"] is None


def test_zero_normal_is_not_zero_average(ngrinder_round):
    result = ngrinder_round.summarize_exact(
        [_exact(rows=[[390, "DEGRADED:QUEUE_SATURATED", 1, 10]])],
        {"agentCount": 1, "processes": 1, "tests": 1, "errors": 0},
        "round",
        (390, 870),
    )
    assert result["coverage"] == "census"
    assert result["means"]["window"]["normal_mean_ms"] is None
    assert result["k3_below_2000ms"] is None


def test_exact_truncated_final_and_rotated_prefix(ngrinder_round):
    text = "\n".join(
        [
            "EXACT_META v1,round,0,0",
            "EXACT_CSV 390,ANSWERED,9,90",
            "CSV_SNAPSHOT_END 1",
            "CSV_SNAPSHOT_BEGIN 2",
            "EXACT_META v1,round,0,0",
            "EXACT_CSV 390,ANSWERED,2,20",
            "CSV_SNAPSHOT_END 2",
            "CSV_SNAPSHOT_BEGIN final",
            "EXACT_META v1,round,0,0",
            "EXACT_CSV 390,ANSWERED,3,30",
        ]
    )
    assert ngrinder_round.read_exact_snapshots(text) == [
        _exact("2", rows=[[390, "ANSWERED", 2, 20]])
    ]


def test_controller_mismatch_and_conflicting_final_are_samples(ngrinder_round):
    result = ngrinder_round.summarize_exact(
        [_exact(), _exact(rows=[[390, "ANSWERED", 3, 30]])],
        {"agentCount": 1, "processes": 1, "tests": 4, "errors": 0},
        "round",
        (390, 870),
    )
    assert "conflicting_snapshot" in result["problems"]
    assert "controller_count_mismatch_or_missing" in result["problems"]
    assert result["k3_below_2000ms"] is None


@pytest.mark.parametrize("final_complete", [True, False])
def test_late_exact_dumps_keep_final_or_sample_semantics(ngrinder_round, final_complete):
    # #466: 810초 전에는 분류·히스토그램만 남는다. 전수 final 누락을 승격하지 않는다.
    def exact_dump(seq, count, *, end=True):
        lines = _dump(seq, count, end=end)
        lines[1:1] = ["EXACT_META v1,round,0,0", f"EXACT_CSV 840,ANSWERED,{count},{count * 11}"]
        return lines

    text = "\n".join(
        _dump("26", 10) + exact_dump("27", 20) + exact_dump("final", 25, end=final_complete)
    )
    snapshots = ngrinder_round.read_exact_snapshots(text)
    assert [s["seq"] for s in snapshots] == (["27", "final"] if final_complete else ["27"])
    outcome, latency = ngrinder_round.last_csv_snapshot(text)
    count = 25 if final_complete else 20
    assert outcome[-1] == f"1791000000,ANSWERED,{count}"
    assert latency[-1] == f"1791000000,ANSWERED,6000,{count}"
    result = ngrinder_round.summarize_exact(
        snapshots,
        {"agentCount": 1, "processes": 1, "tests": count, "errors": 0},
        "round",
        (390, 870),
    )
    assert result["coverage"] == ("census" if final_complete else "sample")
    if not final_complete:
        assert "missing_final" in result["problems"]
        assert result["k3_below_2000ms"] is None


def test_multiple_processes_choose_final_and_ignore_older_dump(ngrinder_round):
    result = ngrinder_round.summarize_exact(
        [_exact("1"), _exact(), _exact(process=1), _exact("2")],
        {"agentCount": 1, "processes": 2, "tests": 4, "errors": 0},
        "round",
        (390, 870),
    )
    assert result["coverage"] == "census"
    assert result["means"]["window"]["normal_count"] == 4


def test_summarize_without_outcome_reports_legacy_gap(ngrinder_round, tmp_path, capsys):
    import argparse
    import json

    (tmp_path / "261024-ngrinder-round.json").write_text(
        json.dumps({"result": {"startTime": 0}}), encoding="utf-8"
    )
    ngrinder_round.cmd_summarize(
        argparse.Namespace(out_dir=str(tmp_path), stamp="261024", round_key="round")
    )
    result = json.loads(capsys.readouterr().out)
    assert result["exact"]["coverage"] == "sample"
    assert result["exact"]["schema"] == "legacy"
