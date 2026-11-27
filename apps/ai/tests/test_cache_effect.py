"""
이 모듈은 캐시 효과 회차(#145)의 **집계 규칙 · 가드 · 질의 세트 모양**을 테스트로 고정합니다.

대상: scripts/measure/cache_effect.py · scripts/measure/queries/cache-similar.tsv ·
      scripts/measure/queries/cache-unique-pool.txt
워크플로우 단계: 질의 세트 생성 -> 워밍업 -> 스냅샷 -> nGrinder 회차 -> [집계] -> FinOps 리포트(#40)

BUSINESS: **히트율 세 갈래를 합치지 않고, 보낸 몫과 판정을 대조한다**(ADR-013). 그 계산이
          틀리면 회차를 다시 돌리지 않는 한 되짚을 수 없으므로 합성한 스크레이프로 고정한다.

BUSINESS: **가드의 방향이 큐 회차와 반대다.** 캐시 회차는 임베딩이 `local`이어야 하고 캐시가
          켜져 있어야 한다. 큐 회차 설정이 남은 채로 돌면 전 요청이 miss로 나와 절감이 0으로 읽힌다.

NOTE: 스택을 띄우지 않습니다. 실제 수치는 회차 원본이 답합니다.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

from app.api.schemas import MAX_QUERY_LENGTH
from app.cache.normalize import normalize_query

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MEASURE_DIR = _REPO_ROOT / "scripts" / "measure"
_SIMILAR = _MEASURE_DIR / "queries" / "cache-similar.tsv"
_POOL = _MEASURE_DIR / "queries" / "cache-unique-pool.txt"


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("cache_effect", _MEASURE_DIR / "cache_effect.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


# ---- 회차 키 ----


def test_round_key_carries_ratio_vusers_and_arm(script):
    key = script.parse_round_key("cache-s25-vu100-embstub")
    assert (key.similar_pct, key.vusers, key.embedding_stub) == (25, 100, True)
    assert script.parse_round_key("cache-s0-vu50").embedding_stub is False


@pytest.mark.parametrize("raw", ["cache-s30-vu100", "inmemory-c-vu1000", "cache-s50"])
def test_round_key_rejects_what_the_contract_does_not_allow(script, raw):
    with pytest.raises(ValueError):
        script.parse_round_key(raw)


# ---- 집계 ----

API_BEFORE = """
recommendation_cache_lookup_seconds_count{result="l0-hit"} 10.0
recommendation_cache_lookup_seconds_count{result="l1-hit"} 5.0
recommendation_cache_lookup_seconds_count{result="miss"} 20.0
recommendation_cache_queue_skipped_total 15.0
"""

# 회차 몫: l0 300 · l1 160 · miss 500 · 판정 없음(timeout) 40 · body-missing 2 → 요청 1,000
API_AFTER = """
recommendation_cache_lookup_seconds_count{result="l0-hit"} 310.0
recommendation_cache_lookup_seconds_count{result="l1-hit"} 165.0
recommendation_cache_lookup_seconds_count{result="miss"} 520.0
recommendation_cache_fallback_total{reason="timeout"} 40.0
recommendation_cache_fallback_total{reason="body-missing"} 2.0
recommendation_cache_queue_skipped_total 473.0
"""

AI_BEFORE = """
recommendation_cache_lookup_timeout_total 0.0
recommendation_llm_call_total{provider="stub",outcome="ok"} 20.0
"""

AI_AFTER = """
recommendation_cache_lookup_timeout_total 7.0
recommendation_llm_call_total{provider="stub",outcome="ok"} 562.0
recommendation_cache_lookup_duration_seconds_bucket{result="miss",le="0.05"} 400.0
recommendation_cache_lookup_duration_seconds_bucket{result="miss",le="0.1"} 490.0
recommendation_cache_lookup_duration_seconds_bucket{result="miss",le="+Inf"} 500.0
"""


def _report(script, *, sent_l1=150):
    parse = script.snap.parse_metrics
    return script.build_report(
        script.parse_round_key("cache-s50-vu100"),
        before_api=parse(API_BEFORE),
        after_api=parse(API_AFTER),
        before_ai=parse(AI_BEFORE),
        after_ai=parse(AI_AFTER),
        outcomes={
            "l0": {"ANSWERED": 300},
            "l1": {"ANSWERED": sent_l1},
            "miss": {"ANSWERED": 540, "POOL_EXHAUSTED": 3},
        },
        latencies={"l0": {"20": 250, "50": 40, "100": 10}},
        duration_seconds=50,
    )


def test_hit_rates_stay_split_and_no_verdict_counts_toward_requests(script):
    result = _report(script)
    assert result["verdicts"] == {"l0-hit": 300, "l1-hit": 160, "miss": 500}
    # body-missing은 히트 판정 뒤 재분류라 이미 l0/l1에 들어 있다 — 두 번 세지 않는다
    assert result["requests"] == 1000
    assert result["hitRate"]["l1-hit"] == 0.16


def test_timed_out_ratio_joins_ai_internal_and_caller_side(script):
    assert _report(script)["lookupTimedOut"] == {"aiInternal": 7, "caller": 40, "ratio": 0.047}


def test_avoided_calls_come_from_queue_skips_and_are_priced(script):
    avoided = _report(script)["avoided"]
    assert avoided["llmCalls"] == avoided["queuePublishes"] == 458
    assert avoided["costKrw"]["measured"] == round(458 * 0.63, 1)


def test_surplus_l1_hits_over_sent_l1_are_mis_hits(script):
    assert _report(script, sent_l1=150)["misHitLowerBound"] == 10
    assert _report(script, sent_l1=170)["misHitLowerBound"] == 0


def test_pool_exhaustion_is_reported_not_counted_as_sent(script):
    result = _report(script)
    assert result["sent"]["miss"] == 540
    assert result["poolExhausted"] == 3


def test_adr013_condition_uses_arrival_rate(script):
    # λ = 1000 / 50 = 20 TPS < C(48.2) → 필요한 h₀는 0
    adr = _report(script)["adr013"]
    assert adr["requiredH0"] == 0.0
    assert adr["holds"] is True


def test_latency_quantiles_are_bucket_upper_bounds(script):
    result = _report(script)
    assert result["latencyMs"]["l0"] == {"p50": "20", "p95": "50", "count": 300}
    assert result["lookupLatencySeconds"]["miss"] == {"p50": "0.05", "p95": "0.1"}


# ---- 가드 ----


def _snapshot(script, *, embedding="local", enabled="true", llm="stub"):
    ai = (
        f'recommendation_llm_config_info{{provider="{llm}"}} 1.0\n'
        f'recommendation_embedding_config_info{{backend="{embedding}"}} 1.0\n'
    )
    api = (
        f'recommendation_cache_config_info{{lookup_enabled="{enabled}",ttl="PT24H"}} 1.0\n'
        "recommendation_pending 0.0\n"
    )
    return script.snap.Snapshot(
        api_text=api,
        ai_text=ai,
        source="test",
        api=script.snap.parse_metrics(api),
        ai=script.snap.parse_metrics(ai),
    )


def _blocked(script, snapshot, raw="cache-s50-vu100"):
    checks = script.evaluate_preflight(snapshot, script.parse_round_key(raw), phase="before")
    return [check.name for check in checks if check.fatal and not check.ok]


def test_preflight_passes_on_a_cache_round(script):
    assert _blocked(script, _snapshot(script)) == []


def test_preflight_stops_on_queue_round_leftovers(script):
    assert _blocked(script, _snapshot(script, embedding="stub", enabled="false")) == [
        "recommendation_embedding_config_info{backend}",
        "recommendation_cache_config_info{lookup_enabled}",
    ]


def test_preflight_expects_stub_embedding_on_the_embstub_arm(script):
    assert _blocked(script, _snapshot(script, embedding="stub"), "cache-s0-vu300-embstub") == []


def test_preflight_stops_on_a_live_llm(script):
    assert _blocked(script, _snapshot(script, llm="openai")) == [
        "recommendation_llm_config_info{provider}"
    ]


# ---- 질의 세트 ----


def _similar_rows() -> list[list[str]]:
    lines = _SIMILAR.read_text(encoding="utf-8").splitlines()
    assert lines[0] == "kind\tintent\tquery"
    return [line.split("\t") for line in lines[1:]]


def _pool() -> list[str]:
    return _POOL.read_text(encoding="utf-8").splitlines()


def test_similar_set_has_one_seed_per_intent_and_only_l1_variants():
    rows = _similar_rows()
    seeds = [row for row in rows if row[0] == "l0"]
    assert len({row[1] for row in seeds}) == len(seeds) == 24
    assert {row[0] for row in rows} == {"l0", "l1"}


def test_queries_are_safe_to_splice_into_json_and_within_length():
    # 시나리오 스크립트가 JSON 파서 없이 문자열을 이어 붙인다
    for query in [row[2] for row in _similar_rows()] + _pool():
        assert '"' not in query and "\\" not in query
        assert 0 < len(query) <= MAX_QUERY_LENGTH


def test_pool_never_repeats_and_never_overlaps_the_similar_set():
    # 한 번 쓴 풀 질의가 다시 오면 L0 히트다 — 미스 몫이 히트로 바뀐다
    pool_keys = [normalize_query(query) for query in _pool()]
    assert len(pool_keys) == len(set(pool_keys))
    assert not set(pool_keys) & {normalize_query(row[2]) for row in _similar_rows()}


def test_csv_pulled_from_logs_tolerates_repeated_headers(script, tmp_path):
    # 로그의 `OUTCOME_CSV` 줄을 grep으로 떼면 프로세스마다 머리글이 한 줄씩 섞인다
    path = tmp_path / "outcome.csv"
    path.write_text(
        "bucket_epoch_sec,label,count\n1,l0:ANSWERED,3\n"
        "bucket_epoch_sec,label,count\n1,l0:ANSWERED,2\n1,miss:DEGRADED:WAIT_TIMEOUT,1\n",
        encoding="utf-8",
    )
    assert script.load_outcomes([path]) == {
        "l0": {"ANSWERED": 5},
        "miss": {"DEGRADED:WAIT_TIMEOUT": 1},
    }


def test_warmup_sends_only_seeds(script):
    seeds = script.seed_queries(_SIMILAR)
    assert seeds == [row[2] for row in _similar_rows() if row[0] == "l0"]
