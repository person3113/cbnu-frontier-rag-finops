"""부하 후 target 복구가 집계 중 관측 누락을 숨기지 않는지 검증합니다(#474)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/measure"))
import diag_manifest as manifest  # noqa: E402
import diag_obs_export as obs  # noqa: E402
import management_saturation as saturation  # noqa: E402
import round_snapshot as snapshot  # noqa: E402


def complete_record():
    epochs = list(range(0, 240, 5))
    series = [
        {"metric": {"job": job}, "values": [[t, 1] for t in epochs]}
        for job in ("app", "ai", "prometheus")
    ]
    queries = {
        "up": {"series": series},
        "scrape_sample_timestamp": {
            "series": [
                {"metric": {"job": job}, "values": [[t, t] for t in epochs]}
                for job in ("app", "ai", "prometheus")
            ]
        },
    }
    for name in (
        "api_process_cpu",
        "api_heap_used_bytes",
        "ai_inflight",
        "ai_cpu_cores",
        "tomcat_threads_busy",
        "tomcat_threads_current",
        "tomcat_threads_max",
    ):
        queries[name] = {"series": [{"metric": {}, "values": [[t, 1] for t in epochs]}]}
    return {"window": {"startEpochSec": 0, "endEpochSec": 240}, "queries": queries}


def test_rejects_sustained_failure_even_if_last_target_has_recovered():
    record = complete_record()
    record["queries"]["up"]["series"][0]["values"] = [[t, int(t >= 180)] for t in range(0, 240, 5)]
    assert any("app: up=0 지속180초" in p for p in obs.arrival_observation_problems(record))


def test_accepts_transient_failure_and_full_resource_series():
    record = complete_record()
    record["queries"]["up"]["series"][0]["values"] = [[t, int(t >= 175)] for t in range(0, 240, 5)]
    assert obs.arrival_observation_problems(record) == []


def test_detects_old_samples_carried_forward_by_prometheus_lookback():
    record = complete_record()
    record["queries"]["scrape_sample_timestamp"]["series"][0]["values"] = [
        [t, 0] for t in range(0, 240, 5)
    ]
    assert any("실제 scrape" in p for p in obs.arrival_observation_problems(record))


def test_virtual_absence_is_allowed_but_missing_heap_is_not():
    record = complete_record()
    for name in ("tomcat_threads_busy", "tomcat_threads_current", "tomcat_threads_max"):
        record["queries"].pop(name)
    assert obs.arrival_observation_problems(record, virtual=True) == []
    record["queries"].pop("api_heap_used_bytes")
    assert "필수 지표 없음:api_heap_used_bytes" in obs.arrival_observation_problems(
        record, virtual=True
    )


def test_business_connector_wins_when_management_samples_appear_first():
    metrics = snapshot.parse_metrics(
        'tomcat_threads_current_threads{name="http-nio-8081"} 10\n'
        'tomcat_threads_current_threads{name="http-nio-8080"} 100\n'
    )
    assert snapshot.gauge_value(metrics, "tomcat_threads_current") == 100


def test_seventeenth_main_attempt_is_allowed_but_eighteenth_is_not():
    entries = [
        {"issue": 474, "roundKey": f"old-{n}", "smoke": False, "maxRequests": 261001}
        for n in range(16)
    ]
    assert manifest.budget_problems(entries, issue=474, smoke=False, round_key="new-17") == []
    entries.append({"issue": 474, "roundKey": "new-17", "smoke": False, "maxRequests": 261001})
    assert manifest.budget_problems(entries, issue=474, smoke=False, round_key="new-18")


def test_bounded_probe_is_separate_from_main_attempts(monkeypatch, tmp_path):
    from types import SimpleNamespace

    import pytest

    ledger = tmp_path / "ledger.jsonl"
    monkeypatch.setattr(manifest, "DEFAULT_LEDGER", ledger)
    with pytest.raises(ValueError):
        saturation.reserve(SimpleNamespace(key="probe", requests=901, record=True))
    assert not ledger.exists()
    saturation.reserve(SimpleNamespace(key="probe", requests=900, record=True))
    rows = manifest.read_ledger(ledger)
    assert len(rows) == 1 and rows[0]["smoke"] is True and rows[0]["maxRequests"] == 1000
