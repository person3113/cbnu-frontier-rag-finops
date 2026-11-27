"""
이 모듈은 예비 부하 스크립트의 **분류 · 계단 · 단계 집계 규칙**을 테스트로 고정합니다 (#119).

대상: scripts/measure/preliminary_load.py
워크플로우 단계: [규칙 검증] -> arm 재기동 -> 스냅샷(before) -> 계단식 부하 -> 단계 요약

BUSINESS: **저하를 에러로 세지 않는 규칙이 nGrinder 시나리오와 같아야 한다**(계약 9절, ADR-007).
          예비 회차와 본 측정(#35)이 서로 다른 분류로 세면 "어디서 막혔나"의 결론이
          도구의 함수가 된다.

BUSINESS: **부하 arm은 LLM 스텁 경로를 타야 한다.** 스텁 임베딩만 두면 전 요청이 `NO_EVIDENCE`로
          끝나 스텁 지연이 한 번도 안 걸린다(#119 스모크). 그 노브가 arm 환경에서 빠지지 않게
          고정한다.

NOTE: 스택을 띄우지 않습니다. 실제 수치는 회차 원본이 답합니다.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "measure" / "preliminary_load.py"

# `(VUser, 반복 번호)` -> think time(ms). 평균 3000 · 반폭 500. `parse-check.groovy`와 같은 표다.
THINK_VECTORS = [(0, 0), (7, 3), (999, 1000), (123456, 77)]
THINK_EXPECTED = [2500, 2751, 3054, 2970]
OFFSET_VECTORS = [0, 1, 150, 999]
OFFSET_EXPECTED = [0, 619, 2850, 381]


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("preliminary_load", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (200, {"outcome": "ANSWERED"}, "ANSWERED"),
        (200, {"outcome": "NO_EVIDENCE"}, "NO_EVIDENCE"),
        (200, {"outcome": "DEGRADED", "degradedReason": "WAIT_TIMEOUT"}, "DEGRADED:WAIT_TIMEOUT"),
        (200, {"outcome": "DEGRADED", "degradedReason": None}, "DEGRADED:UNKNOWN"),
        (200, None, "UNPARSED"),
        (503, {"error": {}}, "HTTP_503"),
        (0, None, "TRANSPORT_ERROR"),
    ],
)
def test_classify_matches_ngrinder_labels(script, status, body, expected):
    assert script.classify(status, body) == expected


def test_degraded_is_not_an_error(script):
    assert not script.is_error("DEGRADED:QUEUE_SATURATED")
    assert script.is_error("HTTP_500")
    assert script.is_error("TRANSPORT_ERROR")


def test_steps_must_increase_and_respect_ceiling(script):
    steps = script.build_steps([5, 10], 60)
    assert [(s.vusers, s.start_s, s.end_s) for s in steps] == [(5, 0, 60), (10, 60, 120)]
    with pytest.raises(ValueError):
        script.build_steps([10, 5], 60)
    with pytest.raises(ValueError):
        script.build_steps([10, script.MAX_VUSERS_CEILING + 1], 60)
    with pytest.raises(ValueError):
        script.build_steps([10], script.MAX_STEP_SECONDS + 1)


def test_every_arm_reaches_llm_stub_path_with_cache_off(script):
    for env in script.ARM_ENV.values():
        assert env["LLM_PROVIDER"] == "stub"
        assert env["EMBEDDING_BACKEND"] == "stub"
        assert env["RECOMMENDATION_CACHE_LOOKUP_ENABLED"] == "false"
        assert env["CACHE_WRITE_ENABLED"] == "false"
        assert env["RETRIEVAL_MAX_DISTANCE"] == "2.0"
        assert env["SERVER_TOMCAT_THREADS_MAX"] == "200"


def test_step_summary_excludes_settle_window_and_errors_from_latency(script):
    step = script.build_steps([10], 60)[0]
    record = script.RequestRecord
    records = [
        record(0, 0.0, 5.0, 9999.0, 200, "ANSWERED"),  # 과도 구간 — 빠진다
        record(1, 19.0, 20.0, 1000.0, 200, "ANSWERED"),
        record(2, 25.0, 30.0, 5000.0, 200, "DEGRADED:WAIT_TIMEOUT"),
        record(3, 30.0, 31.0, 50.0, 0, "TRANSPORT_ERROR"),
    ]
    row = script.summarize_step(step, records, [], settle_s=15, think_s=3)
    assert row["completed"] == 3
    assert row["error_rate"] == round(1 / 3, 4)
    assert row["avg_ms"] == 3000.0  # 에러는 빼고 저하는 포함한다
    assert row["answered_avg_ms"] == 1000.0
    assert row["labels"] == {"ANSWERED": 1, "DEGRADED:WAIT_TIMEOUT": 1, "TRANSPORT_ERROR": 1}


def test_cache_lookup_label_is_read_from_exposed_name(script):
    text = (
        "recommendation_cache_config_info{"
        'lookup_enabled="false",lookup_timeout="PT0.3S",ttl="PT24H"} 1.0'
    )
    assert script.cache_lookup_enabled(text) == "false"
    assert script.cache_lookup_enabled("other 1.0") is None


def test_cache_writes_sum_only_stored_results(script):
    text = "\n".join(
        [
            'recommendation_cache_write_total{result="stored",target="redis"} 3.0',
            'recommendation_cache_write_total{result="stored",target="semantic"} 3.0',
            'recommendation_cache_write_total{result="failed",target="redis"} 7.0',
        ]
    )
    assert script.cache_writes_stored(text) == 6.0
    assert script.cache_writes_stored("") == 0.0


def test_think_time_is_jittered_around_mean_without_randomness(script):
    # 계약 4절 — 평균 3초 유지(요청률 산식 `1000 / (3 + R)`의 전제) · 균등 2.5~3.5초.
    # 한 주기(1,001회)를 돌면 모든 값을 한 번씩 거쳐 평균이 정확히 3,000ms다.
    values = [script.think_ms(7, i, 3000, 500) for i in range(1001)]
    assert min(values) == 2500
    assert max(values) == 3500
    assert sum(values) == 3000 * 1001
    assert len(set(values)) == 1001
    # 같은 반복 번호라도 VUser마다 값이 달라 박자가 풀린다.
    assert len({script.think_ms(v, 0, 3000, 500) for v in range(100)}) > 90
    assert script.think_ms(7, 3, 3000, 0) == 3000


def test_think_time_matches_ngrinder_scenario_vectors(script):
    # `ngrinder/parse-check.groovy`가 같은 입력으로 같은 값을 확인한다 — 두 도구가 같은 박자다.
    assert [script.think_ms(v, i, 3000, 500) for v, i in THINK_VECTORS] == THINK_EXPECTED
    assert [script.start_offset_ms(v, 3000) for v in OFFSET_VECTORS] == OFFSET_EXPECTED


def test_start_offsets_spread_one_ramp_step(script):
    # 한 계단(100 VUser)의 첫 요청이 [0, 3초)에 흩어진다 — 같은 순간에 몰리지 않는다.
    offsets = [script.start_offset_ms(v, 3000) for v in range(100, 200)]
    assert all(0 <= o < 3000 for o in offsets)
    assert len(set(offsets)) == 100
    buckets = [sum(1 for o in offsets if k * 500 <= o < (k + 1) * 500) for k in range(6)]
    assert min(buckets) >= 10


def test_concurrency_counts_in_flight_requests(script):
    step = script.build_steps([10], 20)[0]
    record = script.RequestRecord
    records = [
        record(0, 0.0, 30.0, 0, 200, "ANSWERED"),
        record(1, 15.05, 17.05, 0, 200, "ANSWERED"),
    ]
    [row] = script.concurrency_by_step([step], records, settle_s=10)
    assert row["min"] == 1
    assert row["max"] == 2
