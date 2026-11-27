"""#459 집계가 누락·중단 회차를 전수 답변 성능으로 오인하지 않는지 검증합니다.

대상: scripts/measure/thread_sweep.py. 외부 서비스 없이 작은 완료 초·히스토그램 원본을 씁니다.
단계: 원본 수신 -> [집계 경계와 후보 제외 검사] -> 보고서.
"""

import json
import math
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/measure"))
import thread_sweep as sweep  # noqa: E402

KEY = "dx-blocking-t200-vu1000-obs1-imp0-r1"


@pytest.fixture
def round_files(tmp_path, monkeypatch):
    """완료 초와 누락만 바꾸어 비교하는 회차 원본입니다."""
    monkeypatch.setattr(sweep.diag_manifest, "check_problems", lambda *args: [])

    def write(kind, data):
        (tmp_path / f"261106-{kind}-{KEY}.json").write_text(json.dumps(data), encoding="utf-8")

    write(
        "config",
        {
            "before": {
                "applied": {
                    "llm": {"provider": "stub", "stub_latency_ms": "1100"},
                    "embedding": {"backend": "stub", "max_concurrency": "2"},
                    "cache": {"lookup_enabled": "false"},
                    "cacheWrite": {"enabled": "false"},
                    "retrieval": {"max_distance": "2.0"},
                    "dispatch": {"impl": "blocking"},
                    "tomcatThreadsConfigMax": 200,
                }
            }
        },
    )
    write(
        "ngrinder",
        {
            "result": {
                "status": {"name": "FINISHED", "category": "FINISHED"},
                "startTime": 1000000,
                "finishTime": 1870000,
                "agentCount": 1,
                "processes": 10,
                "tests": 10,
                "errors": 0,
            }
        },
    )
    write(
        "exact",
        [
            {
                "identity": ["v1", KEY, "0", str(i)],
                "seq": "final",
                "rows": [[1400, "ANSWERED", 1, 1200000000]],
            }
            for i in range(10)
        ],
    )
    queries = {
        name: {
            "series": [
                {
                    "values": [
                        [sec, 200 if name == "tomcat_threads_max" else 1]
                        for sec in range(1390, 1871, 5)
                    ]
                }
            ]
        }
        for name in sweep.REQUIRED_SERIES
    }
    queries["up"] = {
        "series": [
            {"metric": {"job": job}, "values": [[sec, 1] for sec in range(1390, 1871, 5)]}
            for job in ("app", "ai", "prometheus")
        ]
    }
    write("prom", {"queries": queries})
    (tmp_path / f"261106-latency-{KEY}.csv").write_text(
        "bucket_epoch_sec,label,le_ms,count\n1400,ANSWERED,1200,10\n", encoding="utf-8"
    )
    (tmp_path / f"261106-queue-{KEY}.csv").write_text(
        "DateTime,Tests,Errors,Mean_Test_Time_(ms)\n"
        + "".join(
            f"{datetime.fromtimestamp(sec, UTC):%Y-%m-%d %H:%M:%S},"
            f"{10 if sec == 1400 else 0},0,1200\n"
            for sec in range(1390, 1870, 2)
        ),
        encoding="utf-8",
    )
    label = f"i459-{KEY}"
    host_dir = tmp_path / f"261106-ai-capacity-{label}"
    for prefix, folder in ((label, host_dir), (label + "-ai", host_dir / "ai")):
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{prefix}-host.csv").write_text(
            "epoch|cpu_busy_ticks|cpu_total_ticks|mem_available_kb\n"
            + "".join(f"{sec}|{sec}|{sec * 10}|1048576\n" for sec in range(1380, 1881, 5)),
            encoding="utf-8",
        )
        (folder / f"{prefix}-docker.csv").write_text(
            "epoch|container|cpu_percent|mem_usage\n"
            + "".join(f"{sec}|api|20%|400MiB / 2GiB\n" for sec in range(1380, 1881, 5)),
            encoding="utf-8",
        )
    return tmp_path, write


def collect(raw):
    return sweep.collect_round(raw, {"stamp": "261106", "roundKey": KEY}, {})


def test_census_answered_tps_uses_same_completion_window(round_files):
    raw, _ = round_files
    result = collect(raw)
    assert result["status"] == "complete"
    assert result["answeredTPS"] == pytest.approx(10 / 480)
    assert result["observed"]["answeredMeanMs"] == 1200
    assert result["resources"]["app"]["containers"]["api"]["memoryLimitPct"]["max"] < 20


def test_observed_timeline_preserves_window_counts_and_missing_bins(round_files):
    raw, _ = round_files
    point = collect(raw)
    rows = sweep.observed_timeline(raw, point)
    window = [row for row in rows if 390 <= row["elapsedStartSec"] < 870]
    assert sum(row["answeredCount"] for row in window) == point["observed"]["answeredCount"]
    assert sum(row["observedCompletionCount"] for row in window) == 10
    assert window[0]["answeredMeanMs"] == 1200
    assert rows[0]["answeredPerSecond"] is None
    assert rows[0]["answeredRate"] is None
    assert rows[0]["answeredMeanMs"] is None


def test_missing_worker_never_becomes_full_answered_tps(round_files):
    raw, write = round_files
    snapshots = sweep.read_json(raw / f"261106-exact-{KEY}.json")
    write("exact", snapshots[:-1])
    result = collect(raw)
    assert result["status"] == "sample"
    assert result["answeredTPS"] is None
    assert result["observedAnsweredPerSecond"] == pytest.approx(9 / 480)
    assert sweep.choose_candidate([result])["threads"] is None


def test_terminal_error_is_not_a_successful_round(round_files):
    raw, write = round_files
    meta = sweep.read_json(raw / f"261106-ngrinder-{KEY}.json")
    meta["result"]["status"] = {"name": "STOP_BY_ERROR", "category": "FINISHED"}
    write("ngrinder", meta)
    result = collect(raw)
    assert "not_finished" in result["problems"]
    assert result["answeredTPS"] is None


def test_abort_and_wrong_applied_threads_are_excluded(round_files):
    raw, write = round_files
    meta = sweep.read_json(raw / f"261106-ngrinder-{KEY}.json")
    meta["abort"] = {"reason": "memory_limit"}
    meta["result"]["finishTime"] = 1500000
    write("ngrinder", meta)
    config = sweep.read_json(raw / f"261106-config-{KEY}.json")
    config["before"]["applied"]["tomcatThreadsConfigMax"] = 400
    write("config", config)
    result = collect(raw)
    assert result["status"] == "incomplete"
    assert result["answeredTPS"] is None
    assert {"aborted", "incomplete_window", "applied_config_max_threads_mismatch"} <= set(
        result["problems"]
    )


def _as_virtual_round(raw, dest, vkey):
    """플랫폼 스레드 회차 원본을 가상 스레드(tvirt) 키·#406 라벨로 옮겨 씁니다."""
    for src in sorted(raw.rglob("*")):
        rel = str(src.relative_to(raw)).replace("i459-" + KEY, "i406-" + vkey).replace(KEY, vkey)
        target = dest / rel
        if src.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(src.read_text(encoding="utf-8").replace(KEY, vkey), encoding="utf-8")


def test_virtual_thread_round_needs_no_tomcat_series(round_files, tmp_path_factory):
    """D(가상 스레드)는 Tomcat 지표가 `absent`다. 그 부재가 회차를 깨뜨리지 않아야 합니다(#406)."""
    raw, _ = round_files
    vkey = "dx-blocking-tvirt-vu1000-obs1-imp0-r1"
    virtual_dir = tmp_path_factory.mktemp("virtual")
    _as_virtual_round(raw, virtual_dir, vkey)
    config_path = virtual_dir / f"261106-config-{vkey}.json"
    config = sweep.read_json(config_path)
    config["before"]["applied"]["tomcatThreadsConfigMax"] = -1
    config_path.write_text(json.dumps(config), encoding="utf-8")
    prom_path = virtual_dir / f"261106-prom-{vkey}.json"
    prom = sweep.read_json(prom_path)
    for name in ("tomcat_threads_busy", "tomcat_threads_current", "tomcat_threads_max"):
        prom["queries"][name]["series"] = []
    prom_path.write_text(json.dumps(prom), encoding="utf-8")
    entry = {"stamp": "261106", "roundKey": vkey, "issue": 406}
    result = sweep.collect_round(virtual_dir, entry, {})
    assert result["virtual"] is True
    assert result["status"] == "complete", result["problems"]
    config["before"]["applied"]["tomcatThreadsConfigMax"] = 200
    config_path.write_text(json.dumps(config), encoding="utf-8")
    result = sweep.collect_round(virtual_dir, entry, {})
    assert "applied_config_max_threads_mismatch" in result["problems"]


def test_partial_scrape_is_reported_but_empty_core_blocks(round_files):
    raw, write = round_files
    prom = sweep.read_json(raw / f"261106-prom-{KEY}.json")
    prom["queries"]["up"]["series"][0]["values"][4][1] = 0
    write("prom", prom)
    result = collect(raw)
    assert result["status"] == "complete"
    assert "scrape_partial:app:1/96" in result["warnings"]
    prom["queries"]["tomcat_threads_busy"]["series"] = []
    write("prom", prom)
    result = collect(raw)
    assert result["status"] == "incomplete"
    assert "missing_series:tomcat_threads_busy" in result["problems"]


def test_p95_uses_adjacent_defined_bin_even_when_empty(tmp_path):
    path = tmp_path / "latency.csv"
    path.write_text(
        "bucket_epoch_sec,label,le_ms,count\n1000,ANSWERED,1200,100\n2000,ANSWERED,60000,100\n",
        encoding="utf-8",
    )
    result = sweep.p95_interval(path, 1000, 2000)
    assert result["lowerMs"] == 1150
    assert result["upperMs"] == 1200
    assert result["sampleCount"] == 100


def test_missing_sources_and_no_rounds_do_not_invent_data(tmp_path):
    result = collect(tmp_path)
    assert result["status"] == "incomplete"
    assert len(result["problems"]) == 6
    assert sweep.choose_candidate([])["threads"] is None
    assert sweep.stats([]) is None
    sweep.write_outputs({"rounds": []}, tmp_path / "figures")
    assert not (tmp_path / "figures/thread-sweep.png").exists()


def test_prom_labels_are_summed_only_at_same_second():
    record = {
        "queries": {
            "heap": {
                "series": [
                    {"values": [[1390, 10], [1395, 20]]},
                    {"values": [[1390, 3], [1400, 4]]},
                ]
            }
        }
    }
    assert sweep.prom_values(record, "heap", 1390, 1400) == {1390: 13, 1395: 20}


def test_chart_does_not_draw_through_missing_samples():
    xs, ys = sweep.display_points({100: 1, 105: 2, 120: 3}, 100, 5)
    assert xs[:2] == [0, 5] and xs[-1] == 20
    assert math.isnan(xs[2]) and math.isnan(ys[2])


def test_input_guard_rejects_changed_data_before_upload(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text("{}\n", encoding="utf-8")
    inputs = {
        "chunks": sweep.diag_manifest.chunk_record(tmp_path),
        "queries": {"sha256": sweep.diag_manifest.sha256_file(sweep.diag_manifest.QUERY_FILE)},
        "scenarioSha256": sweep.diag_manifest.sha256_file(sweep.diag_manifest.SCENARIO_FILE),
    }
    assert sweep.input_problems({"inputs": inputs}, tmp_path) == []
    path.write_text("{}\n{}\n", encoding="utf-8")
    assert sweep.input_problems({"inputs": inputs}, tmp_path) == [
        "로컬 청크 해시 불일치",
        "로컬 청크 건수 불일치",
    ]


def point(threads, tps, rate=1.0, mean=1200):
    return {
        "threads": threads,
        "answeredTPS": tps,
        "status": "complete",
        "observed": {"answeredRate": rate, "answeredMeanMs": mean},
        "answeredP95": {"lowerMs": 1300, "upperMs": 1500},
    }


def test_candidate_prefers_small_setting_but_rejects_bad_quality():
    assert sweep.choose_candidate([point(200, 190), point(400, 200)])["threads"] == 200
    assert sweep.choose_candidate([point(200, 190, rate=0.98), point(400, 200)])["threads"] == 400
    assert sweep.choose_candidate([point(200, 190, mean=2000), point(400, 200)])["threads"] == 400
    assert sweep.choose_candidate([point(200, 190)])["threads"] is None
    assert sweep.choose_candidate([point(200, 190), point(400, 210, rate=0.6)])["threads"] is None
    assert sweep.choose_candidate([point(400, 190), point(600, 200)])["threads"] is None
