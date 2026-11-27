"""
이 모듈은 `#460` 워커 처리 범위 탐색 및 Kafka 대조 집계 스크립트(`worker_sweep.py`)의
검증 규칙·중단 조건·후보 선정·표본/전수 분리 원칙을 단위 테스트로 고정합니다.

상위(호출자): pytest 테스트 스위트
하위(협력 모듈): `scripts/measure/worker_sweep.py`
워크플로우 단계: 진단 회차 원본 수신 -> [워커·파티션·중단 규칙·후보 판정 검증] -> 리포트 생성
"""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts/measure"))
import worker_sweep as ws  # noqa: E402

INMEM_KEY = "dx-inmemory-t200-p24-vu1000-obs1-imp0-r1"
KAFKA_KEY = "dx-kafka-t200-p24-vu1000-obs1-imp0-r1"


def _write_fixture_round(
    raw_dir: Path,
    *,
    stamp: str = "261107",
    issue: int = 460,
    round_key: str = INMEM_KEY,
    impl: str = "inmemory",
    parallelism: int = 24,
    worker_lines: int = 24,
    process_count: int = 10,
    answered_per_proc: int = 100,
    degraded_per_proc: int = 500,
    server_process_delta: float = 1000.0,
    server_degraded_delta: float = 5000.0,
) -> dict:
    def write_json(kind: str, payload: dict | list) -> None:
        (raw_dir / f"{stamp}-{kind}-{round_key}.json").write_text(
            json.dumps(payload, ensure_ascii=False), encoding="utf-8"
        )

    write_json(
        "config",
        {
            "before": {
                "applied": {
                    "dispatch": {
                        "impl": impl,
                        "parallelism": str(parallelism),
                        "capacity": "10" if impl == "inmemory" else "",
                        "dlq_capacity": "100" if impl == "inmemory" else "",
                        "wait_timeout": "PT5S",
                        "ai_request_timeout": "PT4S",
                        "retry": "1",
                    },
                    "llm": {"provider": "stub", "stub_latency_ms": "1100"},
                    "embedding": {"backend": "stub", "max_concurrency": "2"},
                    "cache": {"lookup_enabled": "false"},
                    "cacheWrite": {"enabled": "false"},
                    "retrieval": {"max_distance": "2.0"},
                    "tomcatThreadsConfigMax": 200,
                }
            }
        },
    )
    write_json(
        "ngrinder",
        {
            "result": {
                "status": {"name": "FINISHED", "category": "FINISHED"},
                "startTime": 1000000,
                "finishTime": 1870000,
                "agentCount": 1,
                "processes": 10,
                "tests": process_count * (answered_per_proc + degraded_per_proc),
                "errors": 0,
            }
        },
    )
    deg_label = "DEGRADED:QUEUE_SATURATED" if impl == "inmemory" else "DEGRADED:WAIT_TIMEOUT"
    write_json(
        "exact",
        [
            {
                "identity": ["v1", round_key, "0", str(i)],
                "seq": "final",
                "rows": [
                    [1400, "ANSWERED", answered_per_proc, answered_per_proc * 1_400_000_000],
                    [1400, deg_label, degraded_per_proc, degraded_per_proc * 10_000_000],
                ],
            }
            for i in range(process_count)
        ],
    )

    queries: dict[str, dict] = {}
    for name in ws.REQUIRED_PROM_SERIES:
        queries[name] = {
            "series": [
                {
                    "metric": {"impl": impl, "reason": "QUEUE_SATURATED", "stage": "queue"},
                    "values": [[sec, 1.0] for sec in range(1390, 1871, 5)],
                }
            ]
        }
    queries["up"] = {
        "series": [
            {"metric": {"job": job}, "values": [[sec, 1.0] for sec in range(1390, 1871, 5)]}
            for job in ("app", "ai", "prometheus")
        ]
    }
    queries["queue_process_count"] = {
        "series": [
            {
                "metric": {"impl": impl},
                "values": [[1390, 100.0], [1870, 100.0 + server_process_delta]],
            }
        ]
    }
    queries["queue_process_sum"] = {
        "series": [
            {
                "metric": {"impl": impl},
                "values": [[1390, 110.0], [1870, 110.0 + server_process_delta * 1.15]],
            }
        ]
    }
    queries["degraded_total"] = {
        "series": [
            {
                "metric": {"reason": "QUEUE_SATURATED" if impl == "inmemory" else "WAIT_TIMEOUT"},
                "values": [[1390, 50.0], [1870, 50.0 + server_degraded_delta]],
            }
        ]
    }
    queries["queue_expired_total"] = {
        "series": [
            {
                "metric": {"impl": impl, "stage": "queue"},
                "values": [[1390, 0.0], [1870, 0.0]],
            },
            {
                "metric": {"impl": impl, "stage": "ai"},
                "values": [[1390, 0.0], [1870, 0.0]],
            },
        ]
    }
    write_json("prom", {"queries": queries})

    (raw_dir / f"{stamp}-latency-{round_key}.csv").write_text(
        "bucket_epoch_sec,label,le_ms,count\n1400,ANSWERED,1500,1000\n", encoding="utf-8"
    )
    (raw_dir / f"{stamp}-queue-{round_key}.csv").write_text(
        "DateTime,Tests,Errors,Mean_Test_Time_(ms)\n"
        + "".join(
            f"{datetime.fromtimestamp(sec, UTC):%Y-%m-%d %H:%M:%S},25,0,250\n"
            for sec in range(1390, 1870, 2)
        ),
        encoding="utf-8",
    )

    label = f"i{issue}-{round_key}"
    host_dir = raw_dir / f"{stamp}-ai-capacity-{label}"
    for prefix, folder in ((label, host_dir), (f"{label}-ai", host_dir / "ai")):
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{prefix}-host.csv").write_text(
            "epoch|cpu_busy_ticks|cpu_total_ticks|mem_available_kb\n"
            + "".join(f"{sec}|{sec}|{sec * 4}|4194304\n" for sec in range(1380, 1881, 5)),
            encoding="utf-8",
        )
        cname = "compose-api-1" if folder == host_dir else "compose-ai-1"
        (folder / f"{prefix}-docker.csv").write_text(
            "epoch|container|cpu_percent|mem_usage\n"
            + "".join(f"{sec}|{cname}|35%|450MiB / 2GiB\n" for sec in range(1380, 1881, 5)),
            encoding="utf-8",
        )
    worker_text = "\n".join(
        f'"recommendation-queue-worker-{i + 1}" #40 daemon' for i in range(worker_lines)
    )
    (host_dir / f"{label}-queue-workers.txt").write_text(
        (worker_text + "\n") if worker_text else "", encoding="utf-8"
    )

    if impl == "kafka":
        for phase in ("before", "after"):
            k_snap = {
                "phase": phase,
                "topics": {
                    "offsetsTopicPresent": True,
                    "describe": {
                        t: {"partitionCount": parallelism} for t in ws.EXPECTED_TOPIC_NAMES
                    },
                },
                "groups": {
                    g: {
                        "state": "Stable",
                        "memberCount": parallelism,
                        "assignedPartitions": list(range(parallelism)),
                        "unassignedPartitions": [],
                        "offsets": [
                            {"partition": p, "current": 10, "logEnd": 10, "lag": 0}
                            for p in range(parallelism)
                        ],
                        "lagTotal": 0,
                    }
                    for g in ws.EXPECTED_KAFKA_GROUPS
                },
                "consumer": {"maxPollRecords": 37, "maxPollIntervalMs": 300000},
                "settle": {"waitedSeconds": 30.0, "lagDrained": True if phase == "after" else None},
                "guardRequests": {"outcomes": {"ANSWERED": 3}} if phase == "before" else None,
            }
            (raw_dir / f"{stamp}-kafka-{round_key}-{phase}.json").write_text(
                json.dumps(k_snap), encoding="utf-8"
            )

    return {"stamp": stamp, "issue": issue, "roundKey": round_key}


def test_inmemory_census_round_and_worker_thread_check(tmp_path, monkeypatch):
    monkeypatch.setattr(ws.diag_manifest, "check_problems", lambda *args: [])
    entry = _write_fixture_round(tmp_path)
    res = ws.collect_round(tmp_path, entry, {})
    assert res["status"] == "complete"
    assert res["problems"] == []
    assert res["workerCheck"]["matchesParallelism"] is True
    assert res["workerCheck"]["workerCount"] == 24
    assert res["answeredTPS"] == pytest.approx(1000 / 480)
    assert res["effectiveAnsweredTPS"] == pytest.approx(1000 / 480)
    assert res["effectiveAnsweredTPSSource"] == "exact_10_workers"


def test_worker_thread_count_mismatch_is_flagged(tmp_path, monkeypatch):
    monkeypatch.setattr(ws.diag_manifest, "check_problems", lambda *args: [])
    entry = _write_fixture_round(tmp_path, parallelism=24, worker_lines=12)
    res = ws.collect_round(tmp_path, entry, {})
    assert res["status"] == "incomplete"
    assert "worker_thread_count_mismatch" in res["problems"]
    assert res["answeredTPS"] is None
    assert res["effectiveAnsweredTPS"] is None


def test_kafka_snapshot_verification_and_mismatch_detection(tmp_path, monkeypatch):
    monkeypatch.setattr(ws.diag_manifest, "check_problems", lambda *args: [])
    entry = _write_fixture_round(
        tmp_path, round_key=KAFKA_KEY, impl="kafka", parallelism=24, worker_lines=0
    )
    res = ws.collect_round(tmp_path, entry, {})
    assert res["status"] == "complete"
    assert res["kafka"]["status"] == "verified"

    # 파티션 수 불일치 및 사후 lag 미소진 주입
    after_path = tmp_path / f"261107-kafka-{KAFKA_KEY}-after.json"
    after_data = ws.read_json(after_path)
    after_data["topics"]["describe"]["recommendation-command"]["partitionCount"] = 12
    after_data["settle"]["lagDrained"] = False
    after_path.write_text(json.dumps(after_data), encoding="utf-8")

    res_bad = ws.collect_round(tmp_path, entry, {})
    assert res_bad["status"] == "incomplete"
    assert (
        "kafka_after_topic_partition_mismatch:recommendation-command:12!=24" in res_bad["problems"]
    )
    assert "kafka_after_lag_not_drained" in res_bad["problems"]


def test_sample_workers_keeps_answered_tps_none_and_uses_server_counter_for_effective(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(ws.diag_manifest, "check_problems", lambda *args: [])
    entry = _write_fixture_round(
        tmp_path,
        process_count=5,
        answered_per_proc=100,
        degraded_per_proc=500,
        server_process_delta=1000.0,
        server_degraded_delta=5000.0,
    )
    res = ws.collect_round(tmp_path, entry, {})
    assert res["status"] == "sample_workers"
    assert res["answeredTPS"] is None
    assert res["observed"]["answeredPerSecond"] == pytest.approx(500 / 480)
    assert res["observed"]["workerScaledAnsweredPerSecond"] == pytest.approx(1000 / 480)
    assert res["effectiveAnsweredTPS"] == pytest.approx(1000 / 480)
    assert res["effectiveAnsweredTPSSource"] == "prometheus_480s_server_counter_delta"


def _mock_round(
    p: int,
    tps: float,
    *,
    impl: str = "inmemory",
    rep: int = 1,
    rate: float = 0.5,
    mean_ms: float = 1400.0,
    p95_ms: int = 1800,
    circuit_open: float = 0.0,
) -> dict:
    return {
        "roundKey": f"dx-{impl}-t200-p{p}-vu1000-obs1-imp0-r{rep}",
        "impl": impl,
        "parallelism": p,
        "rep": rep,
        "status": "complete",
        "problems": [],
        "effectiveAnsweredTPS": tps,
        "effectiveAnsweredRate": rate,
        "observed": {
            "answeredMeanMs": mean_ms,
            "httpOrTransportErrorCount": 0,
        },
        "answeredP95": {"lowerMs": p95_ms - 50, "upperMs": p95_ms},
        "circuit": {"openTransitionDelta": circuit_open},
    }


def test_stopping_rule_triggers_after_two_consecutive_steps_under_5pct():
    rounds = [
        _mock_round(12, 10.7, rate=0.033, mean_ms=2048.0, p95_ms=2500),
        _mock_round(24, 21.4, rate=0.068, mean_ms=1580.0, p95_ms=1800),
        _mock_round(48, 42.1, rate=0.145, mean_ms=1380.0, p95_ms=1600),
        _mock_round(96, 81.0, rate=0.320, mean_ms=1320.0, p95_ms=1550),
        _mock_round(192, 83.0, rate=0.322, mean_ms=1590.0, p95_ms=1900),
        _mock_round(384, 84.0, rate=0.321, mean_ms=2400.0, p95_ms=2800),
    ]
    sweep_eval = ws.evaluate_inmemory_sweep(rounds)
    assert sweep_eval["stoppedAtParallelism"] == 384
    assert sweep_eval["stopReason"] == "two_consecutive_steps_under_5pct_tps_gain"
    assert sweep_eval["upperBoundReachedWithoutPlateau"] is False


def test_candidate_selection_and_representative_points():
    rounds = [
        _mock_round(12, 10.7, rate=0.033, mean_ms=2048.0, p95_ms=2500),
        _mock_round(24, 21.4, rate=0.068, mean_ms=1580.0, p95_ms=1800),
        _mock_round(48, 42.1, rate=0.145, mean_ms=1380.0, p95_ms=1600),
        _mock_round(96, 81.0, rate=0.320, mean_ms=1320.0, p95_ms=1550),
        _mock_round(192, 121.0, rate=0.520, mean_ms=1620.0, p95_ms=1950),
        _mock_round(384, 122.0, rate=0.520, mean_ms=2600.0, p95_ms=3100),
    ]
    cand_r1 = ws.choose_candidate(rounds, impl="inmemory")
    assert cand_r1["provisionalParallelism"] == 192
    assert cand_r1["confirmed"] is False

    rounds.append(_mock_round(192, 120.4, rep=2, rate=0.518, mean_ms=1630.0, p95_ms=1950))
    cand_r2 = ws.choose_candidate(rounds, impl="inmemory")
    assert cand_r2["parallelism"] == 192
    assert cand_r2["confirmed"] is True

    # Kafka 비교점이 p192로 동일할 때와 더 작은 공통 비교점(예: p48)일 때 모두 검증
    rounds_with_kafka_same = [
        *rounds,
        _mock_round(12, 0.35, impl="kafka"),
        _mock_round(192, 5.0, impl="kafka"),
    ]
    rep_same = ws.select_representative_points(rounds_with_kafka_same, cand_r2)
    assert rep_same["inmemoryRepresentativePoints"] == [12, 192]
    assert rep_same["sameCandidateParallelismCompared"] is True

    rounds_with_kafka_smaller = [
        *rounds,
        _mock_round(12, 0.35, impl="kafka"),
        _mock_round(48, 2.5, impl="kafka"),
    ]
    rep_smaller = ws.select_representative_points(rounds_with_kafka_smaller, cand_r2)
    assert rep_smaller["inmemoryRepresentativePoints"] == [12, 192]
    assert rep_smaller["kafkaComparedPoints"] == [12, 48]
    assert rep_smaller["sameCandidateParallelismCompared"] is False


def test_reused_416_baselines_load_cleanly():
    summary = ws.build_summary(ws.RAW_DIR, ws.MANIFEST_PATH, ws.LEDGER_PATH)
    by_key = {r["roundKey"]: r for r in summary["rounds"]}
    assert "dx-inmemory-t200-p12-vu1000-obs1-imp0-r1" in by_key
    assert "dx-kafka-t200-p12-vu1000-obs1-imp0-r1" in by_key
    inmem_p12 = by_key["dx-inmemory-t200-p12-vu1000-obs1-imp0-r1"]
    kafka_p12 = by_key["dx-kafka-t200-p12-vu1000-obs1-imp0-r1"]
    assert inmem_p12["problems"] == []
    assert kafka_p12["problems"] == []
    assert inmem_p12["workerCheck"]["workerCount"] == 12
    assert kafka_p12["kafka"]["status"] == "verified"


def test_recover_rolled_logs_from_named_texts():
    round_key = "dx-inmemory-t200-p48-vu1000-obs1-imp0-r1"
    win_start = 1000
    rolled_ok = "\n".join(
        [
            "2026-11-07 05:30:32,877 INFO  EXACT_CSV 900,ANSWERED,3,3000000000",
            "2026-11-07 05:30:32,878 INFO  EXACT_CSV 1050,ANSWERED,6,6000000000",
            "2026-11-07 05:30:32,879 INFO  OUTCOME_CSV bucket_epoch_sec,label,count",
            "2026-11-07 05:30:32,880 INFO  OUTCOME_CSV 1020,ANSWERED,60",
            "2026-11-07 05:30:32,880 INFO  LATENCY_CSV bucket_epoch_sec,label,le_ms,count",
            "2026-11-07 05:30:32,880 INFO  LATENCY_CSV 1020,ANSWERED,1500,60",
            "2026-11-07 05:30:32,881 INFO  CSV_SNAPSHOT_END final",
        ]
    )
    rolled_late = "\n".join(
        [
            "2026-11-07 05:30:32,877 INFO  EXACT_CSV 1100,ANSWERED,4,4000000000",
            "2026-11-07 05:30:32,879 INFO  OUTCOME_CSV bucket_epoch_sec,label,count",
            "2026-11-07 05:30:32,880 INFO  OUTCOME_CSV 1020,ANSWERED,50",
            "2026-11-07 05:30:32,880 INFO  LATENCY_CSV bucket_epoch_sec,label,le_ms,count",
            "2026-11-07 05:30:32,880 INFO  LATENCY_CSV 1020,ANSWERED,1500,50",
            "2026-11-07 05:30:32,881 INFO  CSV_SNAPSHOT_END final",
        ]
    )
    snaps, oc, lc = ws.recover_rolled_logs_from_named_texts(
        [("host-0.log", rolled_ok), ("host-6.log", rolled_late)],
        round_key=round_key,
        win_start=win_start,
    )
    # first_sec <= win_start 인 host-0 만 exact로 복원되고, OUTCOME/LATENCY는 둘 다 복원된다.
    assert len(snaps) == 1
    assert snaps[0]["identity"] == ["v1", round_key, "0", "0"]
    assert snaps[0]["seq"] == "final_rolled"
    assert len(oc) == 4
    assert len(lc) == 4


def test_read_cloudwatch_cpu_supports_round_snapshot_schema(tmp_path: Path):
    """`round_snapshot.py`의 `metrics.CPUUtilization`(`avg`·`max`) 형식을 파싱하는지 검증합니다."""
    round_key = "dx-kafka-t200-p96-vu1000-obs1-imp0-r1"
    cw_path = tmp_path / f"261107-cloudwatch-broker-{round_key}.json"
    cw_path.write_text(
        json.dumps(
            {
                "instanceId": "i-test",
                "metrics": {
                    "CPUUtilization": [
                        {"t": "2026-11-07T16:28:00+09:00", "avg": 40.0, "max": 50.0},
                        {"t": "2026-11-07T16:33:00+09:00", "avg": 46.0, "max": 56.4},
                    ]
                },
            }
        ),
        encoding="utf-8",
    )
    res = ws.read_cloudwatch_cpu(tmp_path, "261107", "broker", round_key)
    assert res == {"datapoints": 2, "averagePct": 43.0, "maximumPct": 56.4}
