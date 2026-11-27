"""
이 모듈은 진단 회차 관측 추출 스크립트(`diag_obs_export.py`)의 전수 집계(`census`) 및
UTC epoch 시간축 정합 검증을 테스트로 고정합니다 (#416).

대상: scripts/measure/diag_obs_export.py
워크플로우 단계: 진단 회차(`obs1`) -> Prometheus 추출 -> [시간축 정합 검증] -> 리포트 집계

BUSINESS: **핵심 시계열이 비거나 발생기 프로세스 일부가 빠진 채로 뒤 스윕(#459 · #460)에 넘어가면
          "왜 꺾였는가"를 설명할 근거가 사라진다**(#416 완료 조건). 검증 함수가 누락을 잡는지
          단위 테스트로 고정한다.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MEASURE = _REPO_ROOT / "scripts" / "measure"


@pytest.fixture(scope="module")
def exporter():
    spec = importlib.util.spec_from_file_location(
        "diag_obs_export", _MEASURE / "diag_obs_export.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _write_round_fixture(
    tmp_path: Path,
    exporter,
    *,
    round_key: str = "dx-inmemory-t200-p12-vu1000-obs1-imp0-r1",
    date_prefix: str = "261101",
    issue: int = 416,
    coverage: str = "census",
    source_count: int = 10,
    omit_series: str | None = None,
) -> dict:
    exact_path = tmp_path / f"{date_prefix}-exact-{round_key}.json"
    exact_path.write_text(
        json.dumps({"coverage": coverage, "sources": [f"p{i}" for i in range(source_count)]}),
        encoding="utf-8",
    )
    label = f"i{issue}-{round_key}"
    host_dir = tmp_path / f"{date_prefix}-ai-capacity-{label}"
    (host_dir / "ai").mkdir(parents=True)
    csv_body = "epoch_sec,val\n1000,1\n1390,2\n1870,3\n1900,4\n"
    (host_dir / f"{label}-docker.csv").write_text(csv_body, encoding="utf-8")
    (host_dir / f"{label}-host.csv").write_text(csv_body, encoding="utf-8")
    (host_dir / "ai" / f"{label}-ai-docker.csv").write_text(csv_body, encoding="utf-8")
    (host_dir / "ai" / f"{label}-ai-host.csv").write_text(csv_body, encoding="utf-8")

    queries = {}
    for key in exporter.REQUIRED_WINDOW_SERIES:
        values = [] if key == omit_series else [[1390, 1.0], [1600, 2.0], [1870, 1.5]]
        queries[key] = {"expr": key, "series": [{"metric": {}, "values": values}]}
    return {
        "window": {"startEpochSec": 1390, "endEpochSec": 1870},
        "queries": queries,
    }


class TestVerifyRoundObservability:
    def test_concurrent_reads_keep_every_query_and_its_time_window(self, exporter, monkeypatch):
        calls = []

        def query(base, expression, *, start, end, step):
            calls.append((base, expression, start, end, step))
            return [{"values": [[start, 1.0], [end, 2.0]]}]

        monkeypatch.setattr(exporter, "query_range", query)
        result = exporter.fetch_queries("http://local", start=100, end=200, step=5)
        assert list(result) == list(exporter.PROM_QUERIES)
        assert {item[1] for item in calls} == set(exporter.PROM_QUERIES.values())
        assert all(item[0] == "http://local" and item[2:] == (100, 200, 5) for item in calls)
        assert all(
            value["series"][0]["values"] == [[100, 1.0], [200, 2.0]] for value in result.values()
        )

    def test_blocking_does_not_require_nonexistent_queue_gauges(self, exporter, tmp_path):
        round_key = "dx-blocking-t200-vu1000-obs1-imp0-r1"
        record = _write_round_fixture(tmp_path, exporter, round_key=round_key)
        record["queries"].pop("queue_depth")
        record["queries"].pop("queue_active")
        assert (
            exporter.verify_round_observability(
                raw_dir=tmp_path,
                date_prefix="261101",
                issue=416,
                round_key=round_key,
                prom_record=record,
            )
            == []
        )

    def test_passes_when_census_and_all_time_axes_cover_the_window(self, exporter, tmp_path):
        round_key = "dx-inmemory-t200-p12-vu1000-obs1-imp0-r1"
        prom_record = _write_round_fixture(tmp_path, exporter, round_key=round_key)
        problems = exporter.verify_round_observability(
            raw_dir=tmp_path,
            date_prefix="261101",
            issue=416,
            round_key=round_key,
            prom_record=prom_record,
        )
        assert problems == []

    def test_flags_non_census_coverage(self, exporter, tmp_path):
        round_key = "dx-inmemory-t200-p12-vu1000-obs1-imp0-r1"
        prom_record = _write_round_fixture(
            tmp_path, exporter, round_key=round_key, coverage="partial", source_count=9
        )
        problems = exporter.verify_round_observability(
            raw_dir=tmp_path,
            date_prefix="261101",
            issue=416,
            round_key=round_key,
            prom_record=prom_record,
        )
        assert any("발생기 전수 집계 불일치" in p for p in problems)

    def test_flags_missing_prometheus_window_samples(self, exporter, tmp_path):
        round_key = "dx-inmemory-t200-p12-vu1000-obs1-imp0-r1"
        prom_record = _write_round_fixture(
            tmp_path, exporter, round_key=round_key, omit_series="ai_inflight"
        )
        problems = exporter.verify_round_observability(
            raw_dir=tmp_path,
            date_prefix="261101",
            issue=416,
            round_key=round_key,
            prom_record=prom_record,
        )
        assert any("ai_inflight" in p for p in problems)

    def test_supports_pipe_delimited_epoch_column(self, exporter, tmp_path):
        csv_path = tmp_path / "agent.csv"
        csv_path.write_text(
            "epoch|container|cpu_percent\n1300|api|10%\n1880|api|15%\n", encoding="utf-8"
        )
        assert exporter._csv_epoch_bounds(csv_path) == (1300, 1880, 2)
        assert exporter.PROM_QUERIES["api_process_cpu"] == 'process_cpu_usage{job="app"}'
