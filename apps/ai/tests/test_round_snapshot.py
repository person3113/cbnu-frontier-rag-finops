"""
이 모듈은 회차 스냅샷 스크립트의 **프리플라이트 가드와 이름 규칙**을 테스트로 고정합니다 (#210).

대상: scripts/measure/round_snapshot.py
워크플로우 단계: [가드 검증] -> 부하 전 스냅샷 -> nGrinder 회차(#209) -> 부하 후 스냅샷 ->
                 판정 리포트(#35)

BUSINESS: **가드가 실제로 멈추는지를 테스트가 본다.** 스텁인 줄 알고 돌린 실호출 회차가 약
          399,000원이고(ADR-004, #175 · #177), 그 사고는 "가드를 넣었다"가 아니라 "가드가
          그 입력에서 멈춘다"로만 막힌다. 사람이 콘솔 출력을 눈으로 훑는 절차로 두면 회차를
          자동화했을 때 실패가 조용히 지나간다 — `prompt_regression.py`와 같은 이유다.

BUSINESS: **회차 키가 기대값의 인덱스다.** 이름에 `-a-`가 붙었는데 `tomcat.threads.config.max`가
          400으로 떴으면 그 파일 이름이 거짓말을 하고 리포트가 그걸 옮긴다. arm 표(계약 3절)와
          측정 원본의 대조를 여기서 고정한다.

NOTE: 스택을 띄우지 않습니다. 확인 대상은 회차를 걸기 **전에** 틀릴 수 있는 것들 — 회차 키 ·
      가드 판정 · 계약 8절 파일 이름 — 이고, 실제 수치는 회차 원본이 답합니다.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "measure" / "round_snapshot.py"


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("round_snapshot", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


# 스텁 arm으로 정상 기동한 회차의 최소 스크레이프다. 실제 본문은 수백 줄이지만, 가드가 보는
# 줄만 남겨 두면 "무엇이 판정을 뒤집는가"가 테스트에서 한눈에 읽힌다.
AI_STUB = """
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_retrieval_config_info{max_distance="2.0"} 1.0
recommendation_cache_write_config_info{enabled="false"} 1.0
"""

# 프로메테우스 한 줄이 곧 한 샘플이라 줄을 쪼갤 수 없다. 긴 `config_info` 줄만 이어 붙인다.
# NOTE: 라벨 키는 **노출된 모양(밑줄)**으로 쓴다. Micrometer가 태그 키의 `-`를 `_`로 바꿔
#       내보내므로, 코드의 태그 이름(`dlq-capacity`)을 쓰면 가드와 같은 착각을 해 못 잡는다(#331).
_DISPATCH_A = (
    "recommendation_dispatch_config_info{"
    'impl="blocking",wait_timeout="PT5S",ai_request_timeout="PT4S"} 1.0'
)
_DISPATCH_C = (
    "recommendation_dispatch_config_info{"
    'impl="inmemory",parallelism="3",capacity="10",retry="1",dlq_capacity="100",'
    'wait_timeout="PT5S",ai_request_timeout="PT4S"} 1.0'
)

# 캐시 on/off는 회차를 가르는 축이라 적용값이 스크레이프에 실린다(#321, 계약 2·7절).
# 큐 회차는 네 arm 모두 `false`다 — 가드가 arm과 무관하게 본다(#334).
_CACHE_OFF = (
    "recommendation_cache_config_info{"
    'lookup_enabled="false",lookup_timeout="PT0.3S",lookup_parallelism="16",ttl="PT24H"} 1.0'
)

API_ARM_A = f"""
{_DISPATCH_A}
{_CACHE_OFF}
tomcat_threads_config_max_threads 200.0
recommendation_pending 0.0
"""

API_ARM_C = f"""
{_DISPATCH_C}
{_CACHE_OFF}
tomcat_threads_config_max_threads 200.0
recommendation_pending 0.0
"""

# arm D(가상 스레드)는 arm A와 **같은 `blocking` 경로**로 뜨고 스레드 지표만 `-1`이 된다.
# 셀 풀이 없다는 뜻의 센티넬이고, 실측으로 확인했다(#316, `VirtualThreadArmTest`).
API_ARM_D = f"""
{_DISPATCH_A}
{_CACHE_OFF}
tomcat_threads_config_max_threads -1.0
tomcat_threads_busy_threads -1.0
tomcat_threads_current_threads -1.0
tomcat_connections_current_connections 42.0
recommendation_pending 0.0
"""


def _snapshot(script, api_text: str, ai_text: str):
    return script.Snapshot(
        api_text=api_text,
        ai_text=ai_text,
        source="test",
        api=script.parse_metrics(api_text),
        ai=script.parse_metrics(ai_text),
    )


def _fatal_failures(checks) -> list[str]:
    return [check.name for check in checks if check.fatal and not check.ok]


def test_config_records_fixed_delay_and_disabled_circuit(script):
    ai = (
        AI_STUB
        + '\nrecommendation_ai_fixed_delay_config_info{enabled="true",latency_ms="1100"} 1\n'
    )
    api = 'recommendation_ai_circuit_config_info{enabled="false"} 1\n'
    record = script.build_config_record(
        _snapshot(script, api, ai),
        script.parse_round_key("dx-blocking-t1600-vu1000-obs1-imp0-r1"),
        queries_sha="test",
    )
    assert record["applied"]["aiFixedDelay"] == {"enabled": "true", "latency_ms": "1100"}
    assert record["applied"]["aiCircuit"]["enabled"] == "false"


class TestRoundKey:
    """회차 키 파싱 — 계약 8절의 `<impl>-<arm>-vu<N>[-p<K>]`."""

    def test_parses_the_contract_shape(self, script):
        key = script.parse_round_key("inmemory-c-vu1000")
        assert (key.impl, key.arm, key.vusers, key.parallelism) == ("inmemory", "c", 1000, None)

    def test_keeps_the_parallelism_token_for_sweep_rounds(self, script):
        assert script.parse_round_key("kafka-c-vu1000-p6").parallelism == 6

    @pytest.mark.parametrize(
        "bad",
        [
            "inmemory-c-1000",  # vu 접두가 없다
            "inmemory-vu1000",  # arm 토큰이 없다 — 한 회차에 A·B·C를 돌리므로 파일이 겹친다
            "rabbitmq-c-vu1000",  # 쓰지 않는 구현체
            "inmemory-z-vu1000",  # arm 표에 없는 arm
        ],
    )
    def test_refuses_names_that_would_collide_or_lie(self, script, bad):
        """**추측해서 진행하지 않는다.** 이름이 틀리면 산출물이 다른 회차의 것과 섞인다."""
        with pytest.raises(ValueError):
            script.parse_round_key(bad)


class TestPreflightGuard:
    """계약 7절의 프리플라이트 표 — 통과해야 부하를 건다."""

    def test_passes_a_clean_arm_a_round(self, script):
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_A, AI_STUB),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == []
        assert all(check.ok for check in checks)

    def test_passes_a_clean_arm_c_round(self, script):
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_C, AI_STUB),
            script.parse_round_key("inmemory-c-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert all(check.ok for check in checks)

    def test_stops_when_the_llm_is_not_a_stub(self, script):
        """약 399,000원짜리 사고를 막는 자리다 (ADR-004, #175)."""
        ai = AI_STUB.replace('provider="stub"', 'provider="gemini"')
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_A, ai),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert "recommendation_llm_config_info{provider}" in _fatal_failures(checks)

    def test_stops_when_the_embedding_backend_is_not_a_stub(self, script):
        """`local`로 뜨면 재려던 큐가 아니라 임베딩 CPU를 잰 값이 된다 (ADR-013, #177)."""
        ai = AI_STUB.replace('backend="stub"', 'backend="local"')
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_A, ai),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert "recommendation_embedding_config_info{backend}" in _fatal_failures(checks)

    def test_stops_when_the_arm_label_is_missing_entirely(self, script):
        """지표가 아예 없으면 "스텁이었다"가 아니라 "확인하지 못했다"다 — 그때도 멈춘다."""
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_A, ""),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        failures = _fatal_failures(checks)
        assert "recommendation_llm_config_info{provider}" in failures
        assert "recommendation_embedding_config_info{backend}" in failures

    def test_stops_when_the_thread_knob_does_not_match_the_arm_table(self, script):
        """arm A와 C가 같은 값으로 돌았다는 증빙이 이 지표다 (계약 3절)."""
        api = API_ARM_A.replace("200.0", "400.0")
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert "tomcat.threads.config.max" in _fatal_failures(checks)

    def test_accepts_the_same_scrape_for_arm_b(self, script):
        """arm B는 `400`이 기대값이다 — 같은 스크레이프가 arm에 따라 통과/실패로 갈린다."""
        api = API_ARM_A.replace("200.0", "400.0")
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-b-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == []

    def test_passes_an_arm_d_round_where_the_thread_metrics_are_gone(self, script):
        """**arm D는 `-1`이 정상이다.** 스레드 풀이 없다는 뜻이고 그게 전제다 (ADR-031)."""
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_D, AI_STUB),
            script.parse_round_key("blocking-d-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == []

    def test_stops_an_arm_d_round_that_still_has_a_thread_pool(self, script):
        """`200`으로 떴으면 가상 스레드가 안 켜진 것이다 — arm A를 arm D 이름으로 재게 된다."""
        api = API_ARM_D.replace(
            "tomcat_threads_config_max_threads -1.0",
            "tomcat_threads_config_max_threads 200.0",
        )
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-d-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert "tomcat.threads.config.max" in _fatal_failures(checks)

    @pytest.mark.parametrize(
        ("side", "old", "new", "guard"),
        [
            (
                "api",
                'lookup_enabled="false"',
                'lookup_enabled="true"',
                "recommendation_cache_config_info{lookup_enabled}",
            ),
            (
                "ai",
                'recommendation_cache_write_config_info{enabled="false"}',
                'recommendation_cache_write_config_info{enabled="true"}',
                "recommendation_cache_write_config_info{enabled}",
            ),
            (
                "ai",
                'max_distance="2.0"',
                'max_distance="0.38"',
                "recommendation_retrieval_config_info{max_distance}",
            ),
        ],
    )
    @pytest.mark.parametrize("round_key", ["blocking-a-vu1000", "blocking-d-vu1000"])
    def test_stops_when_a_queue_round_knob_fell_back_to_the_default(
        self, script, side, old, new, guard, round_key
    ):
        """compose가 노브를 안 넘겨 `.env`가 조용히 무시된 회차를 부하 전에 막는다 (#119 · #334).

        세 값 모두 컨테이너 기본값이 운영값이라, 빠지면 **에러 없이 다른 회차가 돈다.**
        """
        api = API_ARM_D if round_key.startswith("blocking-d") else API_ARM_A
        ai = AI_STUB
        if side == "api":
            api = api.replace(old, new)
        else:
            ai = ai.replace(old, new)
        checks = script.evaluate_preflight(
            _snapshot(script, api, ai),
            script.parse_round_key(round_key),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == [guard]

    def test_stops_when_the_queue_round_knobs_are_not_exposed_at_all(self, script):
        """지표가 없으면 "꺼져 있었다"가 아니라 "확인하지 못했다"다 — 옛 이미지로 뜬 경우다."""
        ai = "\n".join(
            line
            for line in AI_STUB.splitlines()
            if "retrieval_config" not in line and "cache_write_config" not in line
        )
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_A, ai),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == [
            "recommendation_cache_write_config_info{enabled}",
            "recommendation_retrieval_config_info{max_distance}",
        ]

    def test_stops_when_the_impl_is_not_the_one_in_the_name(self, script):
        api = API_ARM_C.replace('impl="inmemory"', 'impl="kafka"')
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("inmemory-c-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert "recommendation_dispatch_config_info{impl}" in _fatal_failures(checks)

    def test_stops_when_the_registry_still_holds_requests_before_the_load(self, script):
        """앞 회차의 잔여가 남아 있으면 이번 회차의 누수 판정이 성립하지 않는다 (계약 7절)."""
        api = API_ARM_A.replace("recommendation_pending 0.0", "recommendation_pending 7.0")
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        assert "recommendation.pending" in _fatal_failures(checks)

    def test_only_warns_about_a_leaking_registry_after_the_load(self, script):
        """부하가 끝난 뒤의 누수는 **기록해서 해석할 값**이다 — 멈출 이유가 없다 (ADR-011)."""
        api = API_ARM_A.replace("recommendation_pending 0.0", "recommendation_pending 7.0")
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-a-vu1000"),
            phase="after",
            allow_live=False,
        )
        assert _fatal_failures(checks) == []
        pending = next(check for check in checks if check.name == "recommendation.pending")
        assert not pending.ok and not pending.fatal

    def test_allow_live_lowers_the_stub_guard_but_nothing_else(self, script):
        """유료 회차를 일부러 돌릴 때도 **arm 노브 가드는 그대로 멈춘다.**"""
        ai = AI_STUB.replace('provider="stub"', 'provider="openai"')
        api = API_ARM_A.replace("200.0", "400.0")
        checks = script.evaluate_preflight(
            _snapshot(script, api, ai),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=True,
        )
        assert _fatal_failures(checks) == ["tomcat.threads.config.max"]

    def test_warns_when_a_blocking_round_shows_queue_knobs(self, script):
        """`blocking`에는 큐가 없어 읽는 코드가 없다 — 라벨이 채워져 있으면 arm 표가
        어긋난 것이다(#213)."""
        api = API_ARM_A.replace('impl="blocking"', 'impl="blocking",capacity="10"')
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-a-vu1000"),
            phase="before",
            allow_live=False,
        )
        knobs = next(check for check in checks if check.name == "큐 노브 라벨")
        assert not knobs.ok and not knobs.fatal


class TestRawFilenames:
    """계약 8절의 원본 파일 이름 — 회차 키 하나를 모든 산출물이 공유한다."""

    def test_metrics_files_carry_the_phase(self, script):
        key = script.parse_round_key("inmemory-c-vu1000")
        assert (
            script.raw_filename("metrics-api", key, phase="before", today="261101")
            == "261101-metrics-api-inmemory-c-vu1000-before.txt"
        )
        assert (
            script.raw_filename("metrics-ai", key, phase="after", today="261101")
            == "261101-metrics-ai-inmemory-c-vu1000-after.txt"
        )

    def test_the_config_file_has_no_phase_token(self, script):
        """한 회차의 적용 설정은 하나다. 부하 전·후는 파일 이름이 아니라 그 안에서 나뉜다."""
        key = script.parse_round_key("blocking-a-vu1000")
        assert (
            script.raw_filename("config", key, phase=None, today="261101")
            == "261101-config-blocking-a-vu1000.json"
        )

    def test_the_sweep_token_survives_into_the_filename(self, script):
        key = script.parse_round_key("kafka-c-vu1000-p6")
        assert (
            script.raw_filename("metrics-api", key, phase="before", today="261208")
            == "261208-metrics-api-kafka-c-vu1000-p6-before.txt"
        )


class TestConfigRecord:
    """원본에 남는 발췌 — 계약 7절의 "반드시 들어가는 항목"."""

    def test_records_the_applied_knobs_from_the_scrape_not_a_config_file(self, script):
        record = script.build_config_record(
            _snapshot(script, API_ARM_C, AI_STUB),
            script.parse_round_key("inmemory-c-vu1000"),
            queries_sha="deadbeef",
        )
        applied = record["applied"]
        assert applied["dispatch"]["impl"] == "inmemory"
        assert applied["dispatch"]["parallelism"] == "3"
        assert applied["tomcatThreadsConfigMax"] == 200.0
        assert applied["llm"]["provider"] == "stub"
        assert applied["embedding"]["backend"] == "stub"
        assert applied["retrieval"]["max_distance"] == "2.0"
        assert applied["cacheWrite"]["enabled"] == "false"
        assert record["queriesSha256"] == "deadbeef"

    def test_records_whether_the_round_ran_with_the_cache_on(self, script):
        """캐시 회차와 대조군을 **원본에서** 나누는 자리다 (#321).

        `recommendation.cache.path`의 미스 카운트로 대신하지 않는다 — "미스가 0이면 꺼진 것"은
        miss 경로 쓰기(#141)가 없는 지금만 성립하는 정황이고, 그 Issue가 닫히면 조용히
        거짓이 된다 (계약 2절).
        """
        record = script.build_config_record(
            _snapshot(script, API_ARM_C, AI_STUB),
            script.parse_round_key("inmemory-c-vu1000"),
            queries_sha="deadbeef",
        )
        assert record["applied"]["cache"]["lookup_enabled"] == "false"
        assert record["applied"]["cache"]["ttl"] == "PT24H"

    def test_writes_absent_not_a_number_for_arm_d_thread_metrics(self, script):
        """`-1`을 그대로 남기면 리포트 평균에 음수가 섞이고, `0`이면 "놀고 있었다"로 읽힌다.

        크레딧 지표에 이미 쓰는 규칙과 같다 — **"재지 않았다"와 "0이었다"를 구분한다**
        (계약 7절, ADR-031).
        """
        record = script.build_config_record(
            _snapshot(script, API_ARM_D, AI_STUB),
            script.parse_round_key("blocking-d-vu1000"),
            queries_sha=None,
        )
        assert record["applied"]["tomcatThreadsConfigMax"] == "absent"
        assert record["threads"]["tomcatBusy"] == "absent"
        assert record["threads"]["tomcatCurrent"] == "absent"
        # 커넥션은 스레드 모델과 무관하게 실제로 세어지므로 숫자 그대로 남는다.
        assert record["threads"]["tomcatConnections"] == 42.0

    def test_splits_degraded_responses_by_reason(self, script):
        """사유별로 나뉘어야 한다 — 합쳐 세면 격리가 동작한 사실을 나눠 보일 수 없다 (ADR-007)."""
        api = API_ARM_A + (
            'recommendation_degraded_total{reason="QUEUE_SATURATED"} 12.0\n'
            'recommendation_degraded_total{reason="WAIT_TIMEOUT"} 3.0\n'
            'recommendation_degraded_total{reason="AI_FAILURE"} 1.0\n'
        )
        record = script.build_config_record(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("blocking-a-vu1000"),
            queries_sha=None,
        )
        assert record["degraded"] == {
            "reason=QUEUE_SATURATED": 12.0,
            "reason=WAIT_TIMEOUT": 3.0,
            "reason=AI_FAILURE": 1.0,
        }

    def test_keeps_the_impl_label_on_queue_metrics(self, script):
        """1차 큐와 2차 큐의 수치가 같은 칸에 섞이지 않게 라벨을 살려 둔다
        (`contracts/queue.md` 7절)."""
        api = API_ARM_C + 'recommendation_queue_depth{impl="inmemory"} 4.0\n'
        record = script.build_config_record(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("inmemory-c-vu1000"),
            queries_sha=None,
        )
        assert record["queue"]["depth"] == {"impl=inmemory": 4.0}


class TestCloudWatchInterpretation:
    """인스턴스별 수집의 판정 — 앞단이 포화했으면 그 회차는 프록시를 잰 값이다."""

    def test_reports_the_edge_peak(self, script):
        cloudwatch = {
            "edge": {
                "instanceId": "i-edge",
                "metrics": {"CPUUtilization": [{"t": "x", "avg": 30.0, "max": 91.5}]},
            }
        }
        assert script.edge_saturated(cloudwatch) == 91.5

    def test_absent_credit_metrics_are_not_zero(self, script):
        """**빈칸으로 두면 "0이었다"와 "재지 않았다"가 구분되지 않는다** (계약 7절)."""
        cloudwatch = {"app": {"instanceId": "i-app", "metrics": {"CPUCreditBalance": "absent"}}}
        assert cloudwatch["app"]["metrics"]["CPUCreditBalance"] == "absent"
        assert script.edge_saturated(cloudwatch) is None


class TestDiagnosticRoundKey:
    """진단·튜닝 회차 키(계약 13절, #458) — 노브 값이 이름에 실리고 가드가 그 값과 대조한다."""

    def test_parses_a_thread_sweep_point(self, script):
        key = script.parse_round_key("dx-blocking-t300-vu1000-obs1-imp0-r2")
        assert (key.diag, key.impl, key.threads, key.parallelism) == (True, "blocking", 300, None)
        assert (key.obs, key.improved, key.rep) == (True, False, 2)

    def test_parses_a_worker_sweep_point(self, script):
        key = script.parse_round_key("dx-inmemory-t200-p48-vu1000-obs1-imp0-r1")
        assert (key.impl, key.threads, key.parallelism) == ("inmemory", 200, 48)

    def test_virtual_threads_expect_the_sentinel(self, script):
        key = script.parse_round_key("dx-blocking-tvirt-vu1000-obs0-imp0-r1")
        assert key.virtual and key.threads is None
        assert script.arm_spec(key)["tomcat_threads_max"] == -1

    @pytest.mark.parametrize(
        "bad",
        [
            "dx-blocking-t300-vu1000-r1",  # obs · imp 토큰이 없다 — 관측 on/off가 이름에서 사라진다
            "dx-inmemory-t200-vu1000-obs1-imp0-r1",  # 큐 구현인데 워커 수가 없다
            "dx-blocking-t300-p12-vu1000-obs1-imp0-r1",  # blocking에는 큐가 없다
            "dx-inmemory-tvirt-p12-vu1000-obs1-imp0-r1",  # 가상 스레드는 blocking에서만
            "dx-blocking-t0-vu1000-obs1-imp0-r1",
            "dx-blocking-a-vu1000-obs1-imp0-r1",  # 옛 arm 문자를 진단 키에 섞지 않는다
        ],
    )
    def test_refuses_keys_that_hide_a_knob(self, script, bad):
        with pytest.raises(ValueError):
            script.parse_round_key(bad)

    def test_old_arm_keys_keep_their_meaning(self, script):
        """과거 판정 회차 이름(arm A=200 · B=400)은 그대로 읽힌다 — 옛 의미를 바꾸지 않는다."""
        key = script.parse_round_key("blocking-b-vu1000")
        assert not key.diag and script.arm_spec(key)["tomcat_threads_max"] == 400

    def test_passes_when_the_thread_knob_matches_the_key(self, script):
        api = API_ARM_A.replace("max_threads 200.0", "max_threads 300.0")
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("dx-blocking-t300-vu1000-obs1-imp0-r1"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == []

    def test_stops_when_the_thread_knob_differs_from_the_key(self, script):
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_A, AI_STUB),
            script.parse_round_key("dx-blocking-t300-vu1000-obs1-imp0-r1"),
            phase="before",
            allow_live=False,
        )
        assert "tomcat.threads.config.max" in _fatal_failures(checks)

    def test_stops_when_the_worker_count_differs_from_the_key(self, script):
        checks = script.evaluate_preflight(
            _snapshot(script, API_ARM_C, AI_STUB),
            script.parse_round_key("dx-inmemory-t200-p48-vu1000-obs1-imp0-r1"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == ["recommendation_dispatch_config_info{parallelism}"]

    def test_passes_a_worker_point_with_the_fixed_capacity(self, script):
        api = API_ARM_C.replace('parallelism="3"', 'parallelism="48"')
        checks = script.evaluate_preflight(
            _snapshot(script, api, AI_STUB),
            script.parse_round_key("dx-inmemory-t200-p48-vu1000-obs1-imp0-r1"),
            phase="before",
            allow_live=False,
        )
        assert _fatal_failures(checks) == []

    def test_records_the_knobs_and_the_new_queue_metrics(self, script):
        api = (
            API_ARM_C.replace('parallelism="3"', 'parallelism="48"')
            + 'recommendation_queue_active{impl="inmemory"} 48.0\n'
            + 'recommendation_queue_expired_total{impl="inmemory",stage="queue"} 7.0\n'
            + 'jvm_info{runtime="OpenJDK",vendor="Eclipse Adoptium",version="25.0.4+7-LTS"} 1.0\n'
            + 'jvm_memory_max_bytes{area="heap",id="G1 Eden Space"} 100.0\n'
            + 'jvm_memory_max_bytes{area="heap",id="G1 Old Gen"} 300.0\n'
            + 'jvm_memory_max_bytes{area="nonheap",id="Metaspace"} 50.0\n'
        )
        ai = AI_STUB + "recommendation_inflight 3.0\n"
        record = script.build_config_record(
            _snapshot(script, api, ai),
            script.parse_round_key("dx-inmemory-t200-p48-vu1000-obs1-imp0-r1"),
            queries_sha=None,
        )
        assert record["roundKey"]["threads"] == 200 and record["roundKey"]["rep"] == 1
        assert record["queue"]["active"] == {"impl=inmemory": 48.0}
        assert record["queue"]["expired"] == {"impl=inmemory,stage=queue": 7.0}
        assert record["runtime"]["jvm"]["version"] == "25.0.4+7-LTS"
        assert record["runtime"]["heapMaxBytes"] == 400.0
        assert record["aiServer"]["inflight"] == 3.0

    def test_refuses_to_overwrite_an_existing_diagnostic_before(self, script, tmp_path):
        key = "dx-blocking-t300-vu1000-obs1-imp0-r1"
        (tmp_path / f"261101-metrics-api-{key}-before.txt").write_text("x", encoding="utf-8")
        code = script.main(
            [
                "--round-key",
                key,
                "--phase",
                "before",
                "--out-dir",
                str(tmp_path),
                "--date",
                "261101",
            ]
        )
        assert code == 2
