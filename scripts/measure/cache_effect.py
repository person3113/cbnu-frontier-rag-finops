"""
이 스크립트는 측정 계층에서 **캐시 효과 회차(#145)의 워밍업 · 스냅샷 · 집계**를 한 곳에서 합니다.

상위(호출자): 사람이 직접 실행한다. 회차마다 warmup -> capture before -> (nGrinder) ->
              capture after -> report 순서로 돈다
하위(협력 모듈): round_snapshot.py(지표 받기 · 파싱) · 앱 `/actuator/prometheus` ·
                 AI `/internal/metrics` · nGrinder `recommendation-cache.groovy`의 CSV
워크플로우 단계: 질의 세트(`cache_query_pool.py`) -> [워밍업] -> [부하 전 스냅샷] -> 부하 ->
                 [부하 후 스냅샷] -> [집계] -> FinOps 리포트(#40)

BUSINESS: **캐시 회차는 큐 회차와 가드가 반대다.** 큐 회차(#35)는 캐시를 끄고 임베딩을 스텁으로
          고정하지만(`contracts/load-test.md` 2절), 이 회차는 **캐시를 켜고 임베딩을 실제 모델로**
          둔다 — 그래야 L1 히트와 조회 지연이 나온다. 그래서 `round_snapshot.py`의 프리플라이트를
          그대로 쓰지 않고 여기서 따로 건다. **LLM 스텁만은 두 회차가 같다**(ADR-004).

BUSINESS: **히트율은 `l0-hit` · `l1-hit` · `miss`를 합치지 않는다**(ADR-013). 합치면 시맨틱
          캐시의 기여분이 정확 일치 히트에 가려지고, 그 기여분이 `K-5` 절감 논지다.

BUSINESS: **오히트는 "보낸 것"과 "서버가 판정한 것"의 차이로 센다.** 고유 풀은 유사 세트와도
          서로도 `T`보다 멀게 걸러 두었으므로(`cache_query_pool.py`), 서버의 `l1-hit`이 발생기가
          보낸 `l1` 몫보다 많으면 그 초과분은 **설계에 없는 히트**다. 공개 응답에 캐시 결과가
          없어서 요청 단위로는 못 세고, 이 차이가 이 회차에서 낼 수 있는 하한이다.

NOTE: **비용 0원이다.** LLM이 스텁이고(가드가 확인한다) 지표만 받는다.

실행 방법 (저장소 루트에서):

    PY=apps/ai/.venv/Scripts/python.exe
    $PY scripts/measure/cache_effect.py warmup --target-url http://<앞단>/api/v1/recommendations
    $PY scripts/measure/cache_effect.py capture --round-key cache-s50-vu100 --phase before
    #   ... nGrinder 회차 ...
    $PY scripts/measure/cache_effect.py capture --round-key cache-s50-vu100 --phase after
    $PY scripts/measure/cache_effect.py report --round-key cache-s50-vu100 --date 261105 \
        --duration-seconds 300 --outcome-csv <OUTCOME_CSV> --latency-csv <LATENCY_CSV>
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

_MEASURE_DIR = Path(__file__).resolve().parent
if str(_MEASURE_DIR) not in sys.path:
    sys.path.insert(0, str(_MEASURE_DIR))

import round_snapshot as snap  # noqa: E402

_REPO_ROOT = _MEASURE_DIR.parents[1]
DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
DEFAULT_SIMILAR_FILE = _MEASURE_DIR / "queries" / "cache-similar.tsv"

# `<cache>-s<유사 비율>-vu<VUser>[-embstub]`. 큐 회차 키(`<impl>-<arm>-vu<N>`)와 모양을 달리해
# 두 회차의 원본이 파일 이름에서 섞이지 않게 한다. `embstub`은 임베딩만 스텁으로 바꾼 arm이다.
ROUND_KEY_PATTERN = re.compile(
    r"^cache-s(?P<pct>0|25|50|75)-vu(?P<vusers>\d+)(?P<embstub>-embstub)?$"
)

# 로컬 임베딩 지속 처리량 `C` (QPS). #276 실측 — `m7i-flex.large` 10분 연속
# (`_docs/reports/raw/260921-embedding-instance-bench.md`). ADR-013 성립 조건의 입력이다.
EMBEDDING_CAPACITY_QPS = 48.2

# 회피한 LLM 호출 1건의 단가(원). 실측은 `gpt-5-mini` 호출당 $0.000450(약 0.63원, #201),
# 추정은 ADR-004가 2,900토큰으로 잡은 $0.001425다. `CONVENTIONS.md` 1절의 환산표와 같은 값이다.
LLM_UNIT_COST_KRW = {"measured": 0.63, "adr004Estimate": 1.995}

# 발생기가 "보낸 몫"을 적는 라벨 접두. `recommendation-cache.groovy`와 같은 이름이다.
SENT_KINDS = ("l0", "l1", "miss")
POOL_EXHAUSTED = "POOL_EXHAUSTED"


@dataclass(frozen=True)
class CacheRoundKey:
    """캐시 회차 키 — 파일 이름과 가드의 기대값이 여기서 나옵니다."""

    raw: str
    similar_pct: int
    vusers: int
    embedding_stub: bool


def parse_round_key(raw: str) -> CacheRoundKey:
    """캐시 회차 키를 파싱합니다.

    Raises:
        ValueError: 형식이 맞지 않을 때. 추측해서 진행하지 않는다 — 이름이 틀리면 원본이
            다른 비율의 회차로 섞인다.
    """
    match = ROUND_KEY_PATTERN.match(raw)
    if not match:
        raise ValueError(
            f"캐시 회차 키 형식이 아니다: {raw!r} (예: cache-s50-vu100 · cache-s0-vu300-embstub)"
        )
    return CacheRoundKey(
        raw=raw,
        similar_pct=int(match.group("pct")),
        vusers=int(match.group("vusers")),
        embedding_stub=match.group("embstub") is not None,
    )


# ---- 지표 계산 --------------------------------------------------------------------------------


def total(metrics: dict, name: str, **labels: str) -> float:
    """라벨이 일치하는 샘플을 **전부 더합니다.** 노드 · 태그가 여러 줄로 갈려 나와도 같습니다."""
    return sum(
        value
        for sample_labels, value in metrics.get(name, [])
        if all(sample_labels.get(key) == want for key, want in labels.items())
    )


def delta(before: dict, after: dict, name: str, **labels: str) -> float:
    """부하 전후 차이. 카운터는 누적값이라 회차의 몫은 차이로만 나옵니다."""
    return total(after, name, **labels) - total(before, name, **labels)


def label_values(before: dict, after: dict, name: str, label: str) -> dict[str, float]:
    """한 라벨의 값별 부하 전후 차이 — 사유별 fail-open처럼 값 목록을 미리 모를 때 씁니다."""
    keys = {sample[label] for sample, _ in after.get(name, []) if label in sample}
    return {key: delta(before, after, name, **{label: key}) for key in sorted(keys)}


def quantile_upper_bound(buckets: dict[str, float], q: float) -> str | None:
    """버킷별 건수(누적 아님)에서 분위수가 속한 버킷의 **상한**을 돌려줍니다.

    Args:
        buckets: `le` -> 건수. `+Inf`를 포함할 수 있다.
        q: 0~1.

    NOTE: 보간하지 않는다. 버킷 안의 분포를 모르는 채로 보간하면 없는 정밀도를 만든다 —
          리포트에는 "p95 ≤ 300ms"처럼 상한으로 적는다.
    """
    ordered = sorted(
        buckets.items(), key=lambda pair: float("inf") if pair[0] == "+Inf" else float(pair[0])
    )
    count = sum(value for _, value in ordered)
    if count <= 0:
        return None
    running = 0.0
    for le, value in ordered:
        running += value
        if running >= q * count:
            return le
    return ordered[-1][0]


def histogram_delta(before: dict, after: dict, name: str, **labels: str) -> dict[str, float]:
    """Prometheus 누적 버킷(`_bucket`)의 부하 전후 차이를 **버킷별 건수**로 바꿉니다."""
    bucket_name = f"{name}_bucket"
    edges = sorted(
        {sample["le"] for sample, _ in after.get(bucket_name, []) if "le" in sample},
        key=lambda le: float("inf") if le == "+Inf" else float(le),
    )
    counts: dict[str, float] = {}
    previous = 0.0
    for le in edges:
        cumulative = delta(before, after, bucket_name, le=le, **labels)
        counts[le] = cumulative - previous
        previous = cumulative
    return counts


def load_outcomes(paths: list[Path]) -> dict[str, dict[str, int]]:
    """발생기 `OUTCOME_CSV`를 **보낸 몫 -> 라벨 -> 건수**로 합칩니다.

    NOTE: 라벨은 `<보낸 몫>:<분류>` 모양이다 — `recommendation-cache.groovy`가 그렇게 적는다.
    """
    merged: dict[str, dict[str, int]] = {}
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                if row["count"] == "count":
                    continue  # 로그에서 떼어 낸 파일은 프로세스마다 머리글이 한 줄씩 섞여 있다
                kind, _, label = row["label"].partition(":")
                bucket = merged.setdefault(kind, {})
                bucket[label] = bucket.get(label, 0) + int(row["count"])
    return merged


def load_latencies(paths: list[Path]) -> dict[str, dict[str, float]]:
    """발생기 `LATENCY_CSV`(`kind,le_ms,count`)를 **보낸 몫 -> 버킷 -> 건수**로 합칩니다."""
    merged: dict[str, dict[str, float]] = {}
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                if row["count"] == "count":
                    continue
                bucket = merged.setdefault(row["kind"], {})
                bucket[row["le_ms"]] = bucket.get(row["le_ms"], 0.0) + float(row["count"])
    return merged


def _ratio(part: float, whole: float) -> float | None:
    return round(part / whole, 4) if whole > 0 else None


def build_report(
    key: CacheRoundKey,
    *,
    before_api: dict,
    after_api: dict,
    before_ai: dict,
    after_ai: dict,
    outcomes: dict[str, dict[str, int]],
    latencies: dict[str, dict[str, float]],
    duration_seconds: float,
) -> dict:
    """회차 하나의 원본 수치를 계산합니다 — #145 "포함할 내용"의 항목 순서를 따릅니다.

    Args:
        key: 회차 키.
        before_api / after_api: 앱 지표(부하 전 · 후).
        before_ai / after_ai: AI 서버 지표(부하 전 · 후).
        outcomes: 발생기가 센 보낸 몫별 응답 분류.
        latencies: 발생기가 잰 보낸 몫별 응답 시간 버킷.
        duration_seconds: 부하를 건 시간. 유입 TPS `λ`의 분모다.
    """
    lookup = "recommendation_cache_lookup_seconds_count"
    verdicts = {
        result: delta(before_api, after_api, lookup, result=result)
        for result in ("l0-hit", "l1-hit", "miss")
    }
    fallback = label_values(before_api, after_api, "recommendation_cache_fallback_total", "reason")
    # `body-missing`은 히트 판정 뒤의 재분류라 판정 수(`l0-hit`·`l1-hit`)에 이미 들어 있다.
    no_verdict = sum(value for reason, value in fallback.items() if reason != "body-missing")
    requests = sum(verdicts.values()) + no_verdict

    ai_timeouts = delta(before_ai, after_ai, "recommendation_cache_lookup_timeout_total")
    caller_timeouts = fallback.get("timeout", 0.0)
    queue_skipped = delta(before_api, after_api, "recommendation_cache_queue_skipped_total")

    sent = {
        kind: sum(
            count for label, count in outcomes.get(kind, {}).items() if label != POOL_EXHAUSTED
        )
        for kind in SENT_KINDS
    }
    arrival_tps = requests / duration_seconds if duration_seconds > 0 else None
    h0 = _ratio(verdicts["l0-hit"], requests)
    required_h0 = (
        round(max(0.0, 1 - EMBEDDING_CAPACITY_QPS / arrival_tps), 4) if arrival_tps else None
    )

    return {
        "roundKey": key.raw,
        "similarPct": key.similar_pct,
        "vusers": key.vusers,
        "embeddingArm": "stub" if key.embedding_stub else "local",
        "durationSeconds": duration_seconds,
        "arrivalTps": round(arrival_tps, 2) if arrival_tps else None,
        "requests": requests,
        # 1. 히트율 — 세 갈래를 합치지 않는다 (ADR-013)
        "verdicts": verdicts,
        "hitRate": {result: _ratio(value, requests) for result, value in verdicts.items()},
        "fallback": fallback,
        # 2. 포화 판정 — 이 값 없이는 히트율 하락이 질의 분포 탓인지 포화 탓인지 못 가른다
        "lookupTimedOut": {
            "aiInternal": ai_timeouts,
            "caller": caller_timeouts,
            "ratio": _ratio(ai_timeouts + caller_timeouts, requests),
        },
        # 3. 절감 — 히트는 큐 앞에서 끊기므로 회피한 LLM 호출과 큐 발행이 같은 수다
        "avoided": {
            "queuePublishes": queue_skipped,
            "llmCalls": queue_skipped,
            "costKrw": {
                basis: round(queue_skipped * unit, 1) for basis, unit in LLM_UNIT_COST_KRW.items()
            },
            "llmCallsObserved": delta(before_ai, after_ai, "recommendation_llm_call_total"),
        },
        # 4. 오히트 — 보낸 `l1` 몫보다 많이 나온 `l1-hit`은 설계에 없는 히트다
        "sent": sent,
        "poolExhausted": sum(outcomes.get(kind, {}).get(POOL_EXHAUSTED, 0) for kind in SENT_KINDS),
        "misHitLowerBound": max(0.0, verdicts["l1-hit"] - sent["l1"]),
        "l1Distance": histogram_delta(
            before_ai, after_ai, "recommendation_cache_lookup_distance", result="l1-hit"
        ),
        # 5. 응답 시간 — 보낸 몫별 발생기 측 값과 AI 서버의 조회 한 건 값
        "latencyMs": {
            kind: {
                "p50": quantile_upper_bound(buckets, 0.50),
                "p95": quantile_upper_bound(buckets, 0.95),
                "count": sum(buckets.values()),
            }
            for kind, buckets in sorted(latencies.items())
        },
        "lookupLatencySeconds": {
            result: {
                "p50": quantile_upper_bound(buckets, 0.50),
                "p95": quantile_upper_bound(buckets, 0.95),
            }
            for result in ("l0-hit", "l1-hit", "miss")
            for buckets in [
                histogram_delta(
                    before_ai,
                    after_ai,
                    "recommendation_cache_lookup_duration_seconds",
                    result=result,
                )
            ]
        },
        # 6. ADR-013 성립 조건 `h₀ ≥ 1 − C/λ`
        "adr013": {
            "h0": h0,
            "requiredH0": required_h0,
            "capacityQps": EMBEDDING_CAPACITY_QPS,
            "holds": (h0 >= required_h0) if h0 is not None and required_h0 is not None else None,
        },
        "evictedByCapacity": delta(
            before_ai, after_ai, "recommendation_cache_eviction_total", reason="capacity"
        ),
    }


# ---- 가드 ------------------------------------------------------------------------------------


def evaluate_preflight(snapshot, key: CacheRoundKey, *, phase: str) -> list:
    """캐시 회차를 걸기 전에 틀릴 수 있는 것들을 확인합니다. 형식은 `round_snapshot.Check`입니다."""
    before = phase == "before"
    checks = []

    provider = snap.info_labels(snapshot.ai, "recommendation_llm_config").get("provider", "(없음)")
    checks.append(
        snap.Check(
            name="recommendation_llm_config_info{provider}",
            expected="stub",
            actual=provider,
            ok=provider == "stub",
            fatal=before,
            note="실호출로 돌리면 1회 약 399,000원이다 (ADR-004)",
        )
    )

    backend = snap.info_labels(snapshot.ai, "recommendation_embedding_config").get(
        "backend", "(없음)"
    )
    expected_backend = "stub" if key.embedding_stub else "local"
    checks.append(
        snap.Check(
            name="recommendation_embedding_config_info{backend}",
            expected=expected_backend,
            actual=backend,
            ok=backend == expected_backend,
            fatal=before,
            note=(
                "`embstub` arm은 임베딩 스텁이어야 한다. 이 arm은 캐시 지연 측정에 쓰지 않는다"
                if key.embedding_stub
                else "스텁이면 L1 히트가 나지 않는다 — 스텁 벡터는 같은 글자에만 가깝다"
            ),
        )
    )

    # NOTE: Micrometer의 Prometheus 이름 규칙이 태그 키의 `-`를 `_`로 바꿔 내보낸다.
    #       코드의 태그 이름(`lookup-enabled`)으로 찾으면 항상 비어 있어 가드가 늘 멈춘다.
    enabled = snap.info_labels(snapshot.api, "recommendation_cache_config_info").get(
        "lookup_enabled", "(없음)"
    )
    checks.append(
        snap.Check(
            name="recommendation_cache_config_info{lookup_enabled}",
            expected="true",
            actual=enabled,
            ok=enabled == "true",
            fatal=before,
            note="큐 회차(#35) 설정이 남아 있으면 전 요청이 miss다 (contracts/load-test.md 2절)",
        )
    )

    pending = snap.gauge_value(snapshot.api, "recommendation_pending")
    checks.append(
        snap.Check(
            name="recommendation.pending",
            expected="0",
            actual="(없음)" if pending is None else str(pending),
            ok=pending == 0.0,
            fatal=before,
            note="앞 회차의 잔여가 남아 있으면 이번 회차의 미스 지연에 섞인다",
        )
    )
    return checks


# ---- 워밍업 ----------------------------------------------------------------------------------


def seed_queries(similar_file: Path) -> list[str]:
    """유사 세트에서 **캐시에 심을 원문(`l0`)** 만 꺼냅니다."""
    rows = similar_file.read_text(encoding="utf-8").splitlines()[1:]
    return [row.split("\t", 2)[2] for row in rows if row.startswith("l0\t")]


def _post(target_url: str, query: str, timeout: float) -> dict:
    body = json.dumps({"query": query}, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        target_url, data=body, headers={"Content-Type": "application/json; charset=UTF-8"}
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
        return json.loads(response.read().decode("utf-8"))


def warmup(target_url: str, similar_file: Path, *, timeout: float) -> int:
    """원문을 한 번씩 보내 캐시에 심습니다. **저장되지 않는 응답이 하나라도 있으면 1을 돌려줍니다.**

    NOTE: `DEGRADED` · `NO_EVIDENCE`는 저장 대상이 아니라서(#141) 그 원문은 회차 내내 미스다.
          그 상태로 돌면 `l0` 몫이 미스로 읽혀 히트율이 설계보다 낮게 나온다.
    """
    failed = 0
    for query in seed_queries(similar_file):
        try:
            outcome = _post(target_url, query, timeout).get("outcome")
        except (urllib.error.URLError, OSError, ValueError) as error:
            outcome = f"ERROR {error}"
        mark = "OK  " if outcome == "ANSWERED" else "실패"
        failed += outcome != "ANSWERED"
        print(f"  [{mark}] {outcome}  {query}")
    print(f"워밍업: {'전부 저장 대상' if not failed else f'{failed}건이 저장되지 않는다'}")
    return 1 if failed else 0


# ---- 실행 ------------------------------------------------------------------------------------


def _metrics_path(out_dir: Path, date: str, server: str, key: CacheRoundKey, phase: str) -> Path:
    return out_dir / f"{date}-metrics-{server}-{key.raw}-{phase}.txt"


def capture(args: argparse.Namespace, key: CacheRoundKey) -> int:
    if args.mode == "local":
        snapshot = snap.collect_local(args.api_base, args.ai_base)
    else:
        snapshot = snap.collect_deploy(
            SimpleNamespace(raw=key.raw), args.phase, timeout_seconds=args.deploy_timeout
        )
    # 여러 회차를 한 줄로 돌면 자정을 넘길 수 있다 — `report --date`와 같은 값을 넘겨 받는다.
    today = args.date or datetime.now().strftime("%y%m%d")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    for server, text in (("api", snapshot.api_text), ("ai", snapshot.ai_text)):
        path = _metrics_path(args.out_dir, today, server, key, args.phase)
        path.write_text(text, encoding="utf-8")
        print(f"저장: {snap.shown(path)}")
    if args.mode == "deploy" and args.phase == "after":
        # 시간대 · 유사 질의별 분석(`cache_timeline.py`, #357)의 입력이다. 없으면 합계만 남는다.
        log_path = args.out_dir / f"{today}-lookup-log-{key.raw}.log.gz"
        if snap.fetch_deploy_lookup_log(key.raw, log_path):
            print(f"저장: {snap.shown(log_path)}")

    checks = evaluate_preflight(snapshot, key, phase=args.phase)
    print(f"\n프리플라이트 ({args.phase} · {key.raw} · {snapshot.source})")
    for check in checks:
        mark = "OK  " if check.ok else ("멈춤" if check.fatal else "경고")
        print(f"  [{mark}] {check.name}: 기대 {check.expected} / 실제 {check.actual}")
        if not check.ok and check.note:
            print(f"         {check.note}")
    if args.phase == "before":
        print(
            "\n확인: 적재 스케줄러를 멈췄는가 — 회차 중 적재가 돌면 캐시가 통째로 비워진다 (#144)"
        )
    blocked = [check for check in checks if check.fatal and not check.ok]
    if blocked:
        print(f"\n[멈춤] 프리플라이트 {len(blocked)}건이 통과하지 못했다. 부하를 걸지 않는다.")
        return 3
    return 0


def report(args: argparse.Namespace, key: CacheRoundKey) -> int:
    def read(server: str, phase: str) -> dict:
        path = _metrics_path(args.out_dir, args.date, server, key, phase)
        return snap.parse_metrics(path.read_text(encoding="utf-8"))

    result = build_report(
        key,
        before_api=read("api", "before"),
        after_api=read("api", "after"),
        before_ai=read("ai", "before"),
        after_ai=read("ai", "after"),
        outcomes=load_outcomes(args.outcome_csv),
        latencies=load_latencies(args.latency_csv),
        duration_seconds=args.duration_seconds,
    )
    path = args.out_dir / f"{args.date}-cache-effect-{key.raw}.json"
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                k: result[k]
                for k in ("hitRate", "lookupTimedOut", "avoided", "misHitLowerBound", "adr013")
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    print(f"저장: {snap.shown(path)}")
    if result["poolExhausted"]:
        print(
            f"[경고] 고유 풀이 바닥난 VUser가 {result['poolExhausted']}개다 — "
            "회차 뒷부분의 비율이 설계와 다르다"
        )
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="캐시 효과 회차 — 워밍업 · 스냅샷 · 집계 (#145)")
    sub = parser.add_subparsers(dest="command", required=True)

    warm = sub.add_parser("warmup", help="원문(l0)을 캐시에 심는다")
    warm.add_argument("--target-url", required=True, help="앞단 추천 엔드포인트")
    warm.add_argument("--similar-file", type=Path, default=DEFAULT_SIMILAR_FILE)
    warm.add_argument("--timeout", type=float, default=10.0)

    cap = sub.add_parser("capture", help="부하 전·후 지표를 뜨고 가드를 건다")
    cap.add_argument("--round-key", required=True)
    cap.add_argument("--phase", required=True, choices=("before", "after"))
    cap.add_argument("--mode", default="local", choices=("local", "deploy"))
    cap.add_argument("--api-base", default=snap.LOCAL_API_BASE)
    cap.add_argument("--ai-base", default=snap.LOCAL_AI_BASE)
    cap.add_argument("--deploy-timeout", type=int, default=snap.DEFAULT_DEPLOY_TIMEOUT_SECONDS)
    cap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    cap.add_argument("--date", default="", help="파일 이름의 YYMMDD (기본 오늘)")

    rep = sub.add_parser("report", help="부하 전·후 지표와 발생기 CSV로 회차 수치를 낸다")
    rep.add_argument("--round-key", required=True)
    rep.add_argument("--date", required=True, help="capture가 쓴 파일의 YYMMDD")
    rep.add_argument("--duration-seconds", type=float, required=True, help="부하를 건 시간")
    rep.add_argument("--outcome-csv", type=Path, nargs="+", required=True)
    rep.add_argument("--latency-csv", type=Path, nargs="+", required=True)
    rep.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.command == "warmup":
        return warmup(args.target_url, args.similar_file, timeout=args.timeout)
    try:
        key = parse_round_key(args.round_key)
    except ValueError as error:
        print(f"[거부] {error}")
        return 2
    return capture(args, key) if args.command == "capture" else report(args, key)


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    try:
        sys.exit(main())
    except (RuntimeError, urllib.error.URLError, OSError) as error:
        print(f"[실패] {error}")
        sys.exit(1)
