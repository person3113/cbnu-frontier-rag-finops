"""
이 모듈은 장애 주입 회차 하네스의 **상한 집행과 대조 계산**을 테스트로 고정합니다 (#205).

대상: scripts/measure/fault_injection_scenarios.py
워크플로우 단계: [하네스 검증] -> 시나리오 실행 -> `_docs/reports/raw/` 원본 -> #37 보고서

BUSINESS: **회차 표가 유료 경로로 새지 않는지를 테스트가 본다.** 시나리오 하나에 `LLM_PROVIDER`를
          빠뜨리면 컨테이너가 코드 기본값(`gemini`)으로 뜨고, 그 회차는 조용히 실호출이 된다 —
          #175와 #177이 같은 자리에서 두 번 샜다(compose 주석). 사람이 표를 눈으로 훑는 방식으로
          두면 시나리오가 늘 때마다 같은 실수를 반복한다.

BUSINESS: **상한 없이 도는 측정 스크립트를 만들지 않는다**(`AGENTS.md` 3절). 코드를 읽어서가
          아니라 상한을 넘긴 인자를 실제로 줘 봐서 확인한다.

NOTE: 스택을 띄우지 않습니다. 여기서 검증하는 것은 회차를 돌리기 **전에** 틀릴 수 있는 것들 —
      인자 · 시나리오 표 · 스크레이프 대조 — 이고, 실제 전이 판정은 회차 원본이 답합니다.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "measure" / "fault_injection_scenarios.py"


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("fault_injection_scenarios", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


def test_scenario_table_covers_seven_scenarios(script):
    """#205의 시나리오 여섯에 #37의 지연 대조군 하나를 더한 일곱이 있고 키가 겹치지 않는다."""
    keys = [scenario.key for scenario in script.SCENARIOS]
    assert len(keys) == 7
    assert len(set(keys)) == 7


def test_every_scenario_pins_the_llm_away_from_paid_calls(script):
    """어떤 시나리오도 유료 실호출로 샐 수 없다 — #205 경계("LLM 실호출을 하지 않는다")다."""
    for scenario in script.SCENARIOS:
        provider = scenario.ai_env.get("LLM_PROVIDER")
        assert provider is not None, (
            f"{scenario.key}: LLM_PROVIDER를 명시하지 않으면 컨테이너가 코드 기본값으로 뜬다"
        )
        if provider == "stub":
            continue
        # 스텁이 아니면 키를 비워 체인에서 빼는 방식이어야 한다(④ 벤더 전면 장애).
        assert scenario.ai_env.get("GEMINI_API_KEY") == ""
        assert scenario.ai_env.get("OPENAI_API_KEY") == ""


def test_only_the_control_arms_disable_the_circuit(script):
    """대조군 둘(⑥ 에러 · ⑦ 지연)만 서킷을 끈다. 각자 짝이 되는 켠 회차(②·①)가 하나씩이다."""
    disabled = [
        scenario.key
        for scenario in script.SCENARIOS
        if scenario.api_env.get("RECOMMENDATION_AI_CIRCUIT_ENABLED") == "false"
    ]
    assert disabled == ["6-control", "7-control-delay"]


def test_parse_metrics_reads_labels_and_skips_comments(script):
    """스크레이프 본문에서 이름 · 라벨 · 값을 뽑고 주석은 버린다."""
    text = "\n".join(
        (
            "# HELP recommendation_ai_circuit_state 서킷 상태",
            "# TYPE recommendation_ai_circuit_state gauge",
            "recommendation_ai_circuit_state 2.0",
            'recommendation_ai_call_total{outcome="failure"} 6.0',
            'recommendation_ai_call_total{outcome="success"} 0.0',
        )
    )
    metrics = script.parse_metrics(text)
    assert script.metric_value(metrics, "recommendation_ai_circuit_state") == 2.0
    assert script.metric_value(metrics, "recommendation_ai_call_total", outcome="failure") == 6.0
    assert script.metric_value(metrics, "recommendation_ai_call_total", outcome="missing") is None


def test_counter_delta_keeps_rows_that_did_not_move(script):
    """움직이지 않은 카운터도 남긴다 — 원본에서 "0이었다"와 "재지 않았다"가 갈려야 한다."""
    before = script.parse_metrics('recommendation_dlq_total{impl="inmemory"} 0.0')
    after = script.parse_metrics('recommendation_dlq_total{impl="inmemory"} 0.0')
    rows = script.counter_delta(before, after, ("recommendation_dlq_total",))
    assert rows == [('recommendation_dlq_total{impl="inmemory"}', 0.0, 0.0)]


def test_requests_ceiling_is_not_overridable(script):
    """상한을 넘긴 요청 수는 회차를 시작조차 못 한다."""
    with pytest.raises(SystemExit) as exit_info:
        script.parse_args(["--requests", str(script.MAX_REQUESTS_CEILING + 1)])
    assert exit_info.value.code == 2


def test_concurrency_ceiling_is_not_overridable(script):
    """동시성도 같다. 로컬 한 호스트에서 상한을 풀면 재는 대상이 전이가 아니라 CPU 포화가 된다."""
    with pytest.raises(SystemExit) as exit_info:
        script.parse_args(["--concurrency", str(script.MAX_CONCURRENCY_CEILING + 1)])
    assert exit_info.value.code == 2


def test_unknown_scenario_is_rejected(script):
    """오타 난 시나리오 이름을 조용히 전체 실행으로 흡수하지 않는다."""
    with pytest.raises(SystemExit) as exit_info:
        script.parse_args(["--scenario", "7-typo"])
    assert exit_info.value.code == 2


def test_sustained_rate_ceiling_is_not_overridable(script):
    """지속 부하의 도착률·시간·총 호출량 상한도 인자로 풀 수 없다 (#422)."""
    for argv in (
        ["--scenario", "1-delay", "--rate", str(script.MAX_RATE_CEILING + 1)],
        ["--scenario", "1-delay", "--rate", "0"],
        ["--scenario", "1-delay", "--rate", "1", "--duration-seconds", "61"],
        # 5/s x 60s = 300건: 도착률도 시간도 상한 안이지만 총 호출량 상한(200)을 넘는다.
        ["--scenario", "1-delay", "--rate", "5", "--duration-seconds", "60"],
    ):
        with pytest.raises(SystemExit) as exit_info:
            script.parse_args(argv)
        assert exit_info.value.code == 2, argv


def test_sustained_mode_rejects_scenarios_with_follow_up_probes(script):
    """②(오픈 구간 재타격)·⑤(복구 관측)는 버스트 전제라 지속 부하와 섞지 않는다."""
    for scenario in ("all", "2-error-all", "5-recovery"):
        with pytest.raises(SystemExit) as exit_info:
            script.parse_args(["--scenario", scenario, "--rate", "2"])
        assert exit_info.value.code == 2, scenario


def test_sustained_mode_accepts_the_delay_pair(script):
    """①·⑦ 쌍이 이 이슈가 비교하려는 조합이다."""
    for scenario in ("1-delay", "7-control-delay"):
        args = script.parse_args(["--scenario", scenario, "--rate", "2"])
        assert (args.rate, args.duration_seconds) == (2.0, script.DEFAULT_DURATION_SECONDS)


def _record(script, seq, elapsed_ms, reason):
    return script.RequestRecord(
        seq=seq,
        started_offset_ms=0.0,
        elapsed_ms=elapsed_ms,
        status=200,
        outcome="DEGRADED",
        degraded_reason=reason,
        item_count=0,
        body="",
    )


def test_summarize_accepted_leaves_queue_rejections_out(script):
    """큐 거절은 수락된 요청의 분포에서 빠진다 — 거절 비율이 서킷 켬/끔의 차이를 가리지 않게."""
    records = [
        _record(script, 0, 230.0, "QUEUE_SATURATED"),
        _record(script, 1, 240.0, "QUEUE_SATURATED"),
        _record(script, 2, 4200.0, "AI_PATH_FAILED"),
        _record(script, 3, 5100.0, "WAIT_TIMEOUT"),
        _record(script, 4, 5200.0, "WAIT_TIMEOUT"),
    ]
    summary = script.summarize_accepted(records)
    assert (summary["total"], summary["accepted"], summary["rejected"]) == (5, 3, 2)
    assert summary["wait_timeout"] == 2
    assert summary["wait_timeout_ratio"] == pytest.approx(2 / 3)
    assert summary["p50_ms"] == 5100.0
    assert summary["max_ms"] == 5200.0


def test_summarize_accepted_survives_an_all_rejected_run(script):
    """전부 거절된 회차도 0으로 나누지 않고 비어 있음으로 남는다."""
    summary = script.summarize_accepted([_record(script, 0, 230.0, "QUEUE_SATURATED")])
    assert summary["accepted"] == 0
    assert summary["wait_timeout_ratio"] is None
    assert summary["p50_ms"] is None
