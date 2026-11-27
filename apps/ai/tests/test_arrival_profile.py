"""고정 유입률의 요청 한도·전수 집계·출발 지연·안전한 작업 계약을 검사합니다 (#485).

상위: pytest. 하위: 발생기 표준 라이브러리 수집/작업 모듈.
단계: 유한 결과 재생 -> 누계/원본 -> 유입률 판정. AWS/외부 LLM을 호출하지 않습니다.
"""

import base64
import csv
import importlib
import io
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

MEASURE = Path(__file__).resolve().parents[3] / "scripts/measure"
sys.path.insert(0, str(MEASURE))
collect = importlib.import_module("arrival_collect")
worker = importlib.import_module("arrival_worker")
profile = importlib.import_module("arrival_profile")
snapshot = importlib.import_module("round_snapshot")
manifest_module = importlib.import_module("diag_manifest")
round_module = importlib.import_module("arrival_round")
worker_report = importlib.import_module("worker_arrival_report")


def record(
    seq, *, rate=100, latency=1_100_000_000, delay=0, code=200, error="", outcome="ANSWERED"
):
    start = 1_700_000_000_000_000_000 + seq * 1_000_000_000 // rate + delay
    date = datetime.fromtimestamp(start // 1_000_000_000, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return {
        "seq": seq,
        "timestamp": f"{date}.{start % 1_000_000_000:09d}Z",
        "latency": latency,
        "code": code,
        "error": error,
        "body": base64.b64encode(
            json.dumps({"outcome": outcome, "degradedReason": "AI_PATH_FAILED"}).encode()
        ).decode(),
    }


def config(rate=100, seconds=5):
    return {
        "rate": rate,
        "durationSec": seconds,
        "maxRequests": rate * seconds + 1,
        "windowStartSec": 0,
        "windowEndSec": seconds,
    }


def test_timestamp_preserves_nanoseconds_and_offsets():
    assert collect.timestamp_ns("1970-01-01T00:00:01.123456789Z") == 1_123_456_789
    assert collect.timestamp_ns("1970-01-01T09:00:01.123456789+09:00") == 1_123_456_789
    with pytest.raises(ValueError):
        collect.timestamp_ns("invalid")


def test_exact_totals_and_independent_arrival_rate(tmp_path):
    values = [record(i) for i in range(500)]
    result = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(), tmp_path
    )
    assert result["sourceValid"]
    assert result["actualRate"] == 100
    assert result["maxScheduleLagMs"] == 0
    assert result["allCounts"] == {"ANSWERED": 500}
    assert result["allP95Ms"] == 1100
    with (tmp_path / "exact.csv").open() as stream:
        assert sum(int(r["count"]) for r in csv.DictReader(stream)) == 500


@pytest.mark.parametrize("change", ["missing", "duplicate", "late"])
def test_source_must_reach_rate_without_duplicate_or_late_sends(tmp_path, change):
    values = [record(i) for i in range(500)]
    if change == "missing":
        values = values[:400]
    elif change == "duplicate":
        values[-1] = values[-2]
    else:
        values[-1] = record(499, delay=500_000_000)
    result = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(), tmp_path
    )
    assert not result["sourceValid"]


def test_target_errors_are_measured_but_source_fd_failure_is_invalid(tmp_path):
    values = [record(i, code=503) for i in range(100)]
    a = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(seconds=1), tmp_path
    )
    assert a["sourceValid"] and a["allCounts"] == {"HTTP_503": 100}
    values[0] = record(0, code=0, error="dial: cannot assign requested address")
    b = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(seconds=1), tmp_path
    )
    assert not b["sourceValid"] and b["sourceErrors"]


def test_local_port_exhaustion_is_a_source_error(tmp_path):
    values = [record(i) for i in range(100)]
    values[0] = record(0, code=0, error="dial tcp 10.20.10.10:8080: bind: address already in use")
    result = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(seconds=1), tmp_path
    )
    assert not result["sourceValid"] and result["sourceErrors"]


def test_decode_failure_does_not_disappear(tmp_path):
    a = collect.consume(
        io.StringIO(json.dumps(record(0)) + "\nnot json"), config(rate=1, seconds=1), tmp_path
    )
    assert not a["sourceValid"] and a["decodeErrors"] == 1


def test_late_source_fd_errors_are_not_hidden_by_sample_limit(tmp_path):
    values = [record(i, code=0, error="context deadline exceeded") for i in range(101)]
    values[-1] = record(100, code=0, error="socket: too many open files")
    result = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(seconds=2), tmp_path
    )
    assert len(result["errors"]) == 100
    assert result["sourceErrors"] == {"too many open files": 1}
    assert not result["sourceValid"]


def test_fast_degraded_answers_do_not_fake_answer_latency(tmp_path):
    values = [
        record(
            i,
            latency=1_100_000_000 if i % 2 else 1_000_000,
            outcome="ANSWERED" if i % 2 else "DEGRADED",
        )
        for i in range(100)
    ]
    result = collect.consume(
        io.StringIO("\n".join(json.dumps(r) for r in values)), config(seconds=1), tmp_path
    )
    assert result["allMeanMs"] == 550.5
    assert result["allAnsweredRate"] == 0.5
    assert result["windowAnsweredRate"] == 0


def test_zero_think_does_not_allow_unbounded_rate_or_duration():
    job = {
        "jobId": "test",
        "rate": 100,
        "durationSec": 5,
        "maxRequests": 501,
        "binarySha256": worker.LINUX_BINARY_SHA,
        "binaryKey": f"measure/arrival/assets/{worker.LINUX_BINARY_SHA}/vegeta",
        "targetsSha256": "a" * 64,
        "targetsKey": f"measure/arrival/targets/{'a' * 64}.jsonl",
    }
    worker.validate_job(job)
    for key, value in (
        ("rate", 0),
        ("durationSec", 0),
        ("rate", 1601),
        ("jobId", "../escape"),
        ("binarySha256", "b" * 64),
        ("maxRequests", 999),
    ):
        with pytest.raises(ValueError):
            worker.validate_job({**job, key: value})


def test_callback_keeps_job_identity(monkeypatch, tmp_path):
    calls = []

    class Result:
        returncode = 1

    monkeypatch.setattr(worker, "aws", lambda region, args, **kw: calls.append(args) or Result())
    a = worker.job_callback("b", "region", tmp_path / "a", "s3://b/a", "job-a")
    b = worker.job_callback("b", "region", tmp_path / "b", "s3://b/b", "job-b")
    a()
    b()
    assert any("measure/arrival/stop/job-a" in call for call in calls)
    assert any("measure/arrival/stop/job-b" in call for call in calls)


def test_arrival_keys_and_legacy_keys_stay_distinct():
    key = snapshot.parse_round_key("dx-blocking-tvirt-rps300-obs1-imp0-r1")
    assert key.arrival_rate == 300 and key.vusers == 0 and key.virtual
    old = snapshot.parse_round_key("dx-blocking-t400-vu1000-obs1-imp0-r1")
    assert old.arrival_rate is None and old.vusers == 1000
    with pytest.raises(ValueError):
        snapshot.parse_round_key("dx-blocking-tvirt-rps0-obs1-imp0-r1")


def test_new_zero_profile_has_finite_rate_bound_and_legacy_unchanged():
    a = profile.profile(300)
    assert a["thinkMs"] == a["thinkJitterMs"] == 0
    assert a["maxRequests"] == 261001
    assert manifest_module.max_requests(1000, 870) == 348000
    assert not manifest_module.profile_problems(
        vusers=0, duration_sec=870, smoke=False, arrival_rate=300
    )
    with pytest.raises(ValueError):
        profile.request_bound(0, 10)
    with pytest.raises(ValueError):
        profile.request_bound(1600, 1200)
    assert profile.request_bound(1600, 870) == 1_392_001


def test_selection_uses_predefined_rate_and_source_health_rules():
    def candidate(rate):
        return {
            "rate": rate,
            "sourceValid": True,
            "allAnsweredRate": 1,
            "allP95Ms": 1100,
            "sourceCpuMaxRatio": 0.2,
            "sourceAvailableRatio": 0.7,
        }

    assert profile.select_rate([candidate(50)]) is None
    assert profile.select_rate([candidate(150), candidate(300)]) == 300
    assert profile.select_rate([candidate(150), {**candidate(300), "allP95Ms": 2001}]) == 150
    assert profile.select_rate([{**candidate(300), "sourceCpuMaxRatio": 0.9}]) is None


def test_manifest_records_distinct_arrival_engine(tmp_path):
    chunks = tmp_path / "chunks"
    chunks.mkdir()
    (chunks / "a.jsonl").write_text('{"id":1}\n')
    dest = tmp_path / "manifest.json"
    assert (
        manifest_module.main(
            [
                "build",
                "--out",
                str(dest),
                "--image-tag",
                "abc123",
                "--chunk-dir",
                str(chunks),
                "--skip-aws",
                "--ai-fixed-delay",
                "--arrival-rate",
                "300",
            ]
        )
        == 0
    )
    value = json.loads(dest.read_text())
    assert value["profile"]["engine"] == profile.ENGINE and value["profile"]["thinkMs"] == 0
    assert value["generator"]["binarySha256"] == worker.LINUX_BINARY_SHA
    assert value["generator"]["python"] is None


def test_host_scripts_parse_as_python39():
    import ast

    for name in ("arrival_worker.py", "arrival_collect.py", "arrival_assets.py"):
        ast.parse((MEASURE / name).read_text(encoding="utf8"), feature_version=(3, 9))


def test_source_failures_abort_but_target_errors_are_metrics():
    assert round_module.source_abort({"epoch": 100, "counts": {"HTTP_503": 100}}, 90, 100) is None
    assert (
        round_module.source_abort(
            {"epoch": 100, "sourceErrors": {"too many open files": 1}}, 90, 100
        ).reason
        == "generator"
    )
    assert (
        round_module.source_abort({"epoch": 100, "decodeErrors": 1}, 90, 100).reason == "generator"
    )
    assert round_module.source_abort(None, 100, 281).reason == "collector"


def test_worker_arrival_report_counter_diff_and_final_summary():
    sample_config = {
        "before": {
            "queue": {"processCount": {"impl=inmemory": 2.0}},
            "waiting": {"waitTimeout": {"(라벨 없음)": 0.0}},
        },
        "after": {
            "queue": {"processCount": {"impl=inmemory": 15754.0}},
            "waiting": {"waitTimeout": {"(라벨 없음)": 10.0}},
        },
    }
    assert (
        worker_report._counter_diff(sample_config, "queue", "processCount", "impl=inmemory")
        == 15752.0
    )
    assert (
        worker_report._counter_diff(sample_config, "waiting", "waitTimeout", "(라벨 없음)") == 10.0
    )

    summary_path = worker_report.RAW / "261116-i475-final-summary.json"
    if summary_path.exists():
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        assert summary["issue"] == 475
        assert summary["validRounds"] == 6
        assert summary["newRounds"] == 4 and summary["reusedFrom474"] == 2
        keys = [r["key"] for r in summary["rows"]]
        assert keys == [
            "dx-inmemory-t200-p20-rps300-obs1-imp0-r1",
            "dx-inmemory-t200-p40-rps300-obs1-imp0-r1",
            "dx-inmemory-t200-p80-rps300-obs1-imp0-r1",
            "dx-kafka-t200-p20-rps300-obs1-imp0-r1",
            "dx-kafka-t200-p40-rps300-obs1-imp0-r1",
            "dx-kafka-t200-p80-rps300-obs1-imp0-r1",
        ]
        for row in summary["rows"]:
            assert (
                row["sourceValid"] and row["sequenceComplete"] and row["replayedRecords"] == 261000
            )
            if row["impl"] == "kafka":
                assert row["kafkaSnapshot"]["partitionCount"] == row["workers"]
                assert (
                    row["kafkaSnapshot"]["groups"]["recommendation-api"]["assignedCount"]
                    == row["workers"]
                )
            else:
                assert row["workerThreadsCheck"]["workerCount"] == row["workers"]
