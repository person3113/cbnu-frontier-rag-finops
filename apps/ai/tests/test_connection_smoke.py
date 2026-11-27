"""실제 연결 프로브의 요청 상한과 모드 가드를 외부 호출 없이 검증합니다 (#483).

상위: pytest. 하위: connection_smoke. 단계: 사전 가드 -> 유한 요청 -> 실패 원본 보존.
"""

import argparse
import asyncio
import importlib.util
import time
from pathlib import Path

import pytest


@pytest.fixture
def probe():
    path = Path(__file__).resolve().parents[3] / "scripts/measure/connection_smoke.py"
    spec = importlib.util.spec_from_file_location("connection_smoke", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_requires_fixed_delay_1100_and_disabled_circuit(probe):
    ai = 'recommendation_ai_fixed_delay_config_info{enabled="true",latency_ms="1100"} 1\n'
    api = 'recommendation_ai_circuit_config_info{enabled="false"} 1\n'
    probe.assert_mode(ai, api)
    for bad_ai, bad_api in (
        (ai.replace('"1100"', '"1000"'), api),
        (ai, api.replace('"false"', '"true"')),
        ("", api),
    ):
        with pytest.raises(ValueError):
            probe.assert_mode(bad_ai, bad_api)


def test_request_cap_rejects_before_network(probe, monkeypatch, tmp_path):
    monkeypatch.setattr(probe, "probe", lambda *a: pytest.fail("상한 밖 요청 금지"))
    with pytest.raises(SystemExit):
        probe.main(
            [
                "--ai-base",
                "http://unused",
                "--label",
                "test",
                "--requests",
                "1601",
                "--out-dir",
                str(tmp_path),
            ]
        )


def test_guard_failure_still_saves_result(probe, monkeypatch, tmp_path):
    async def fail(*args):
        raise ValueError("mode mismatch")

    monkeypatch.setattr(probe, "probe", fail)
    assert (
        probe.main(
            [
                "--ai-base",
                "http://unused",
                "--label",
                "test",
                "--requests",
                "1",
                "--out-dir",
                str(tmp_path),
            ]
        )
        == 3
    )
    assert '"passed": false' in (tmp_path / "test-connection-smoke.json").read_text()


@pytest.mark.parametrize("fail_one", [False, True])
def test_sends_exactly_one_request_per_slot_and_never_retries(
    probe, monkeypatch, tmp_path, fail_one
):
    requests = []

    def respond(request):
        if request.url.path == "/internal/metrics":
            return probe.httpx.Response(
                200,
                text=(
                    "recommendation_ai_fixed_delay_config_info"
                    '{enabled="true",latency_ms="1100"} 1\n'
                    "recommendation_inflight 2\n"
                ),
            )
        if request.url.path == "/actuator/prometheus":
            return probe.httpx.Response(
                200, text='recommendation_ai_circuit_config_info{enabled="false"} 1\n'
            )
        requests.append(request)
        return probe.httpx.Response(
            500 if fail_one and len(requests) == 1 else 200, json={"outcome": "ANSWERED"}
        )

    client = probe.httpx.AsyncClient
    transport = probe.httpx.MockTransport(respond)
    monkeypatch.setattr(probe.httpx, "AsyncClient", lambda **kwargs: client(transport=transport))
    result = {"records": [], "metrics": []}
    args = argparse.Namespace(
        out_dir=tmp_path,
        api_base="http://api",
        ai_base="http://ai",
        label="test",
        requests=3,
        query="test",
    )
    summary = asyncio.run(probe.probe(args, result))
    assert len(requests) == 3
    assert len(summary["records"]) == 3
    assert summary["passed"] is not fail_one


def test_rate_limited_probe_spreads_actual_sends_and_keeps_fixed_count(
    probe, monkeypatch, tmp_path
):
    sent = []

    def respond(request):
        if request.url.path == "/internal/metrics":
            return probe.httpx.Response(
                200,
                text=(
                    "recommendation_ai_fixed_delay_config_info"
                    '{enabled="true",latency_ms="1100"} 1\n'
                ),
            )
        if request.url.path == "/actuator/prometheus":
            return probe.httpx.Response(
                200, text='recommendation_ai_circuit_config_info{enabled="false"} 1\n'
            )
        sent.append(time.perf_counter())
        return probe.httpx.Response(200, json={"outcome": "ANSWERED"})

    client = probe.httpx.AsyncClient
    transport = probe.httpx.MockTransport(respond)
    monkeypatch.setattr(probe.httpx, "AsyncClient", lambda **kwargs: client(transport=transport))
    args = argparse.Namespace(
        out_dir=tmp_path,
        api_base="http://api",
        ai_base="http://ai",
        label="test",
        requests=5,
        query="test",
        rate_rps=100,
        metric_samples=1,
    )
    summary = asyncio.run(probe.probe(args, {"records": [], "metrics": []}))
    assert len(sent) == 5 and summary["passed"]
    assert sent[-1] - sent[0] >= 0.02
