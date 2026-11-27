"""
이 스크립트는 측정 계층에서 **시맨틱 캐시 임계값 `T`**를 격자로 훑어 정합니다 (#32 · `Q-5`).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.cache.normalize(질의 정규화 `v1`) · app.embedding(질의 벡터)
워크플로우 단계: 모델 확정(#275) -> [임계값 격자 채점] -> `T` 확정 -> #140 L1 판정 구현

BUSINESS: **이 숫자 하나가 K-5(비용)와 서비스 품질을 동시에 좌우한다.** 낮추면 히트율이
          떨어져 LLM 호출이 그대로 나가고, 올리면 **남의 질문 답이 반환된다.** 추측해서
          박으면 나중에 "왜 이 값인가"를 FinOps 리포트에서 설명할 수 없다.

NOTE: **쌍 하나의 거리가 아니라 top-1으로 잰다.** #275의 대칭쌍은 두 질의 사이의 거리만
      봤지만, 실제 캐시는 **심겨 있는 질의 전체 중 가장 가까운 하나**와 비교한다(#140).
      쌍으로만 재면 "자기 짝보다 남이 더 가까운" 오히트가 측정에서 통째로 빠진다.

NOTE: **정답을 사람이 라벨링하지 않는다.** 질의 세트를 *의도 묶음*으로 설계해서
      (`queries/cache-threshold.json`) 정답이 설계 자체에서 나오게 한다 — 변형 질의의
      top-1이 자기 의도의 캐시 엔트리면 히트, 다른 의도면 **오히트**다.

NOTE: **Chroma를 띄우지 않는다.** `semantic_cache`에 들어갈 후보는 이 회차에서 24건이라
      완전 탐색이 HNSW 근사보다 정확하고 빠르다. 재는 대상은 인덱스가 아니라 **거리 분포**다.

실행 방법 (저장소 루트에서. LLM·외부 API 호출이 없어 0원이다):

    apps/ai/.venv/Scripts/python.exe scripts/measure/cache_threshold.py \
        --output _docs/reports/raw/260922-cache-threshold/default.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import sys
from dataclasses import dataclass
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_AI_ROOT = _REPO_ROOT / "apps" / "ai"
if str(_AI_ROOT) not in sys.path:
    sys.path.insert(0, str(_AI_ROOT))

from app.cache.normalize import QUERY_NORMALIZER_VERSION, normalize_query  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.embedding import EmbeddingProvider  # noqa: E402
from app.embedding.factory import build_provider  # noqa: E402

DEFAULT_SPEC = Path(__file__).resolve().parent / "queries" / "cache-threshold.json"

# 훑을 임계값 격자. 0.01 간격인 이유는 #275의 두 무리(같은 의미 0.0857~0.2666 · 다른 의미
# 0.2082~0.4930)가 겹치는 폭이 0.06뿐이라, 그보다 성긴 격자로는 **오히트가 시작되는 지점을
# 짚지 못하기** 때문이다.
GRID_START = 0.01
GRID_END = 0.45
GRID_STEP = 0.01

# 풀 크기 추세를 뽑을 때 쓰는 표본 수와 씨앗. 씨앗을 박는 이유는 **회차가 재현돼야
# 근거 데이터이기 때문이다** — 돌릴 때마다 벽 위치가 흔들리면 `T`의 근거로 못 쓴다.
POPULATION_TRIALS = 300
POPULATION_SEED = 32

# 한 회에서 "아직 캐시에 없는 질문"으로 빼 두는 의도 수. **회마다 고정한다** — 풀 크기와
# 같이 움직이면 벽이 내려간 것이 풀 탓인지 질의 수 탓인지 갈라지지 않는다.
POPULATION_HOLDOUT = 8


@dataclass(frozen=True, slots=True)
class PoolEntry:
    """캐시에 이미 심겨 있다고 보는 질의 1건 — 의도 하나당 하나다."""

    intent_id: str
    query: str
    vector: list[float]


@dataclass(frozen=True, slots=True)
class Probe:
    """새로 들어온 질의 1건. `intent_id`가 **맞는 답이 어느 엔트리인지**를 말한다."""

    probe_id: str
    intent_id: str
    axis: str
    query: str
    vector: list[float]


# ---- 거리 ----


def cosine_distance(left: list[float], right: list[float]) -> float:
    """L2 정규화된 두 벡터의 코사인 **거리**. Chroma가 돌려주는 값과 같은 척도다."""
    return 1.0 - sum(a * b for a, b in zip(left, right, strict=True))


def _mean(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 4) if values else None


def _summary(values: list[float]) -> dict:
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "min": round(ordered[0], 4) if ordered else None,
        "mean": _mean(ordered),
        "max": round(ordered[-1], 4) if ordered else None,
    }


# ---- 채점 ----


async def embed_all(provider: EmbeddingProvider, spec: dict) -> tuple[list[PoolEntry], list[Probe]]:
    """질의 세트를 벡터로 만듭니다 — **캐시 경로와 같은 전처리를 거칩니다.**

    Args:
        provider: `startup()`이 끝난 provider.
        spec: `queries/cache-threshold.json`을 읽은 것.

    Returns:
        (캐시에 심긴 엔트리들, 새로 들어온 질의들).

    NOTE: `normalize_query`를 통과시킨 뒤 임베딩한다. L1 판정의 입력이 정규화 질의라
          (contracts/embedding.md 3절) 여기서 원문을 넣으면 **운영과 다른 거리를 잰다.**
          `query: ` 프리픽스는 `EmbeddingProvider`가 붙인다 — 여기서 문자열을 조립하지 않는다.
    """
    pool: list[PoolEntry] = []
    probes: list[Probe] = []

    for intent in spec["intents"]:
        cached = intent["cached"]
        pool.append(
            PoolEntry(
                intent_id=intent["id"],
                query=cached,
                vector=await provider.embed_query(normalize_query(cached)),
            )
        )
        for variant in intent["variants"]:
            probes.append(
                Probe(
                    probe_id=variant["id"],
                    intent_id=intent["id"],
                    axis=variant["axis"],
                    query=variant["query"],
                    vector=await provider.embed_query(normalize_query(variant["query"])),
                )
            )

    return pool, probes


def score_probes(pool: list[PoolEntry], probes: list[Probe]) -> list[dict]:
    """질의마다 top-1과 자기 의도까지의 거리를 함께 남깁니다.

    Returns:
        질의 1건당 한 행. `top1IntentId`가 `intentId`와 다르면 **그 거리부터가 오히트 구간**이다.

    NOTE: 자기 의도 거리(`ownDistance`)를 따로 남기는 이유는 미스의 성격이 둘이기 때문이다 —
          *임계값이 짧아서* 못 잡은 것과 *남이 더 가까워서* 못 잡은 것은 다른 사건이고,
          전자는 `T`를 올리면 잡히지만 후자는 `T`를 올리면 오히트가 된다.

    NOTE: `nearestWrongDistance`는 **자기 의도가 캐시에 없을 때의 top-1**이다. 운영에서
          캐시는 대부분 차 있지 않아 이쪽이 정상 상황에 가깝고, 이 거리가 `T` 안이면
          **아무도 물은 적 없는 답이 반환된다.** `sweep`의 냉 arm이 이 값을 센다.
    """
    rows = []
    for probe in probes:
        ranked = sorted(
            ((cosine_distance(probe.vector, entry.vector), entry) for entry in pool),
            key=lambda pair: pair[0],
        )
        top_distance, top_entry = ranked[0]
        own = next(distance for distance, entry in ranked if entry.intent_id == probe.intent_id)
        wrong_distance, wrong_entry = next(
            (pair for pair in ranked if pair[1].intent_id != probe.intent_id), (None, None)
        )
        rows.append(
            {
                "probeId": probe.probe_id,
                "intentId": probe.intent_id,
                "axis": probe.axis,
                "query": probe.query,
                "top1IntentId": top_entry.intent_id,
                "top1Query": top_entry.query,
                "top1Distance": round(top_distance, 4),
                "top1Correct": top_entry.intent_id == probe.intent_id,
                "ownDistance": round(own, 4),
                "nearestWrongIntentId": wrong_entry.intent_id if wrong_entry else None,
                "nearestWrongQuery": wrong_entry.query if wrong_entry else None,
                "nearestWrongDistance": round(wrong_distance, 4) if wrong_entry else None,
            }
        )
    return rows


def sweep(rows: list[dict]) -> list[dict]:
    """임계값 격자마다 히트 · 오히트 · 미스를 셉니다 — 이 표가 `T`의 근거다.

    판정은 L1 구현(#140)과 같은 순서다: **top-1을 먼저 고르고, 그 거리가 `T` 안이면 히트다.**
    top-1이 틀린 의도인데 `T` 안이면 그것이 오히트다 — 2위에 맞는 답이 있어도 소용없다.

    arm이 둘인 이유는 **캐시가 차 있느냐가 오히트 위험을 바꾸기 때문이다.**

    | arm | 상황 | 무엇을 세나 |
    | --- | --- | --- |
    | 온(`hit` · `falseHit`) | 자기 의도가 이미 캐시에 있다 | 맞는 엔트리가 top-1을 방어한다 |
    | 냉(`coldFalseHit`) | 자기 의도가 **아직 없다** | 방어가 없어 남이 곧바로 top-1이 된다 |

    온 arm만 보면 `T`를 위험할 만큼 올려도 오히트가 잘 안 보인다 — 맞는 답이 항상 옆에
    있기 때문이다. **운영에서 처음 들어오는 질의는 전부 냉이다.**
    """
    grid = []
    steps = round((GRID_END - GRID_START) / GRID_STEP) + 1
    for index in range(steps):
        threshold = round(GRID_START + index * GRID_STEP, 4)
        hit = sum(1 for row in rows if row["top1Correct"] and row["top1Distance"] <= threshold)
        false_hit = sum(
            1 for row in rows if not row["top1Correct"] and row["top1Distance"] <= threshold
        )
        cold_false_hit = sum(
            1
            for row in rows
            if row["nearestWrongDistance"] is not None and row["nearestWrongDistance"] <= threshold
        )
        total = len(rows)
        grid.append(
            {
                "threshold": threshold,
                "hit": hit,
                "falseHit": false_hit,
                "coldFalseHit": cold_false_hit,
                "miss": total - hit - false_hit,
                "hitRate": round(hit / total, 4) if total else 0.0,
                "falseHitRate": round(false_hit / total, 4) if total else 0.0,
                "coldFalseHitRate": round(cold_false_hit / total, 4) if total else 0.0,
            }
        )
    return grid


def recommend(grid: list[dict]) -> dict:
    """**두 arm 모두 오히트 0을 지키는 가장 느슨한 격자값**을 고릅니다.

    NOTE: 히트율을 최대화하지 않는다. 오히트는 사용자가 *틀린 답을 받는* 사건이라 미스와
          대칭이 아니다 — 미스의 대가는 LLM 호출 1건(K-5)이고, 오히트의 대가는
          "충북 캠핑장"에 강원도 답을 주는 것이다(#70 · #275).

    NOTE: **냉 arm을 같이 거는 것이 이 함수의 전부다.** 온 arm만 보면 맞는 엔트리가
          top-1을 방어해 줘서 `T`를 한참 올려도 오히트가 안 보이는데, 그 방어는
          **같은 질문이 이미 캐시에 있을 때만** 존재한다.
    """
    safe = [row for row in grid if row["falseHit"] == 0 and row["coldFalseHit"] == 0]
    if not safe:
        return {"threshold": None, "rule": "격자 전 구간에서 오히트가 난다"}
    best = max(safe, key=lambda row: row["threshold"])
    first_bad = next((row for row in grid if row["falseHit"] > 0), None)
    first_cold = next((row for row in grid if row["coldFalseHit"] > 0), None)
    return {
        "threshold": best["threshold"],
        "hitRate": best["hitRate"],
        "hit": best["hit"],
        "miss": best["miss"],
        "firstFalseHitThreshold": first_bad["threshold"] if first_bad else None,
        "firstColdFalseHitThreshold": first_cold["threshold"] if first_cold else None,
        "rule": "온·냉 두 arm 모두 오히트 0을 지키는 가장 느슨한 격자값",
    }


def population_trend(pool: list[PoolEntry], probes: list[Probe]) -> list[dict]:
    """캐시에 심긴 질의가 많아질수록 **오히트의 벽이 어디까지 내려오는지** 잽니다.

    한 회는 이렇게 돈다 — 의도 `POPULATION_HOLDOUT`개를 "아직 캐시에 없는 질문"으로
    빼 두고, 남은 의도 중 `k`개를 캐시로 삼는다. 빼 둔 질의가 그 캐시의 엔트리에
    얼마나 가까워지는지가 그 회의 **가장 위험한 거리**다.

    Args:
        pool: 의도당 캐시 엔트리 1건.
        probes: 변형 질의 전체. 빼 둔 의도의 것만 그 회에 쓴다.

    Returns:
        `k`당 한 행. `minNearestWrong`은 표본 전체에서 관측된 최솟값,
        `meanNearestWrong`은 회차별 최솟값의 평균이다.

    NOTE: **빼 두는 의도 수를 고정하는 것이 이 함수의 전부다.** 고정하지 않고 `k`만
          키우면 질의 수가 같이 줄어, 풀이 커져서 가까워진 것인지 질의가 적어져서
          안 걸린 것인지 구분할 수 없다.

    NOTE: 이 회차의 의도는 24개뿐이라 `k`가 멀리 못 간다. **운영 `semantic_cache`는
          수천 건이다.** 그래서 이 표는 벽의 위치를 예측하는 것이 아니라 **벽이 한
          방향으로만 움직인다는 사실**을 보이는 데 쓴다 — 그 방향이 `T`에 여유를 두는
          근거다(리포트 "왜 격자값을 그대로 쓰지 않나").
    """
    rng = random.Random(POPULATION_SEED)
    by_intent: dict[str, list[Probe]] = {}
    for probe in probes:
        by_intent.setdefault(probe.intent_id, []).append(probe)

    available = len(pool) - POPULATION_HOLDOUT
    rows = []
    for size in (2, 4, 8, available):
        if size > available:
            continue
        observed: list[float] = []
        for _ in range(POPULATION_TRIALS):
            holdout = rng.sample(pool, POPULATION_HOLDOUT)
            holdout_ids = {entry.intent_id for entry in holdout}
            rest = [entry for entry in pool if entry.intent_id not in holdout_ids]
            sampled = rng.sample(rest, size)
            distances = [
                cosine_distance(probe.vector, cached.vector)
                for held in holdout
                for probe in by_intent.get(held.intent_id, [])
                for cached in sampled
            ]
            if distances:
                observed.append(min(distances))
        if not observed:
            continue
        rows.append(
            {
                "poolSize": size,
                "trials": len(observed),
                "minNearestWrong": round(min(observed), 4),
                "meanNearestWrong": _mean(observed),
            }
        )
    return rows


def confirmed_at(grid: list[dict], threshold: float | None) -> dict | None:
    """회차가 확정한 `T`의 격자 행을 그대로 집어 돌려줍니다 — 리포트가 인용할 한 줄입니다."""
    if threshold is None:
        return None
    return next((row for row in grid if abs(row["threshold"] - threshold) < 1e-9), None)


def by_axis(rows: list[dict], threshold: float | None) -> list[dict]:
    """변형 축마다 히트율을 나눕니다 — **어떤 재질문이 캐시를 타는지**가 여기서 보입니다."""
    axes: dict[str, list[dict]] = {}
    for row in rows:
        axes.setdefault(row["axis"], []).append(row)

    result = []
    for axis, group in sorted(axes.items()):
        hit = (
            sum(1 for row in group if row["top1Correct"] and row["top1Distance"] <= threshold)
            if threshold is not None
            else 0
        )
        result.append(
            {
                "axis": axis,
                "count": len(group),
                "hit": hit,
                "ownDistance": _summary([row["ownDistance"] for row in group]),
            }
        )
    return result


# ---- 실행 ----


async def run(args: argparse.Namespace) -> dict:
    """질의 세트를 임베딩해 격자를 훑고 결과 묶음을 돌려줍니다."""
    spec = json.loads(args.queries.read_text(encoding="utf-8"))
    settings = get_settings()

    provider = build_provider("local", settings=settings)
    await provider.startup()
    try:
        pool, probes = await embed_all(provider, spec)
    finally:
        await provider.shutdown()

    rows = score_probes(pool, probes)
    grid = sweep(rows)
    recommended = recommend(grid)
    # 격자 규칙이 고른 값과 **회차가 확정한 값은 다를 수 있다.** 규칙은 이 표본 24건에서만
    # 오히트 0을 보장하고, 운영 풀은 그보다 크다(`population_trend`). 확정값은 사람이
    # 여유를 얹어 정하므로 `--confirm`으로 받아 같이 기록한다.
    applied = args.confirm if args.confirm is not None else recommended["threshold"]

    same = [row["ownDistance"] for row in rows]
    wrong = [row["nearestWrongDistance"] for row in rows if row["nearestWrongDistance"] is not None]
    return {
        "model": {
            "name": settings.embedding_model,
            "revision": settings.embedding_revision,
            "dimension": settings.embedding_dimension,
            "queryNormalizerVersion": QUERY_NORMALIZER_VERSION,
        },
        "querySetVersion": spec.get("version"),
        "counts": {"intents": len(pool), "pool": len(pool), "probes": len(rows)},
        "sameIntent": _summary(same),
        "nearestWrongIntent": _summary(wrong),
        # 같은 의도의 최대 거리가 다른 의도의 최소 거리보다 작아야 **깨끗하게 갈리는 `T`**가 있다.
        "separated": bool(same and wrong and max(same) < min(wrong)),
        "gap": round(min(wrong) - max(same), 4) if same and wrong else None,
        "recommended": recommended,
        "confirmed": confirmed_at(grid, applied),
        "populationTrend": population_trend(pool, probes),
        "byAxis": by_axis(rows, applied),
        "sweep": grid,
        "probes": rows,
    }


def print_summary(report: dict) -> None:
    """사람이 읽는 요약. 상세는 `--output` JSON에 있습니다."""
    model = report["model"]
    counts = report["counts"]
    recommended = report["recommended"]

    print(f"\n===== 시맨틱 캐시 임계값 T (#32) · {model['name']} =====")
    print(
        f"리비전 {model['revision'][:12]} · {model['dimension']}차원 · "
        f"정규화 {model['queryNormalizerVersion']}"
    )
    print(
        f"질의 세트 {report['querySetVersion']} — "
        f"의도 {counts['intents']} · 변형 질의 {counts['probes']}"
    )

    print("\n[거리 분포]")
    print(f"  같은 의도        {report['sameIntent']}")
    print(f"  가장 가까운 남   {report['nearestWrongIntent']}")
    print(f"  깨끗하게 갈리는가={report['separated']} 간격={report['gap']}")

    print("\n[임계값 격자] T · 히트 · 오히트(온) · 오히트(냉) · 미스")
    for row in report["sweep"]:
        if row["hit"] == 0 and row["falseHit"] == 0 and row["coldFalseHit"] == 0:
            continue
        mark = " <-- 권장" if row["threshold"] == recommended["threshold"] else ""
        flag = "  !!" if row["falseHit"] or row["coldFalseHit"] else "    "
        print(
            f"  {row['threshold']:.2f}  히트 {row['hit']:>2}  "
            f"오히트 온 {row['falseHit']:>2} 냉 {row['coldFalseHit']:>2}{flag}"
            f"  미스 {row['miss']:>2}  히트율 {row['hitRate']:.1%}{mark}"
        )

    confirmed = report.get("confirmed")
    if confirmed and confirmed["threshold"] != recommended["threshold"]:
        print(
            f"\n[확정] T = {confirmed['threshold']} — 히트 {confirmed['hit']} · "
            f"오히트 온 {confirmed['falseHit']} 냉 {confirmed['coldFalseHit']} · "
            f"히트율 {confirmed['hitRate']:.1%}"
        )
    print(f"\n[권장] T = {recommended['threshold']} — {recommended['rule']}")
    print(
        f"  히트율 {recommended.get('hitRate', 0):.1%} · 오히트가 처음 나는 T = "
        f"온 {recommended.get('firstFalseHitThreshold')} · "
        f"냉 {recommended.get('firstColdFalseHitThreshold')}"
    )

    print("\n[풀 크기와 벽] 캐시가 찰수록 남이 가까워진다")
    for row in report["populationTrend"]:
        print(
            f"  엔트리 {row['poolSize']:>2}건  가장 위험한 거리 {row['minNearestWrong']:.4f}  "
            f"(표본 {row['trials']}회 평균 {row['meanNearestWrong']:.4f})"
        )

    applied = report.get("confirmed") or {}
    print(f"\n[변형 축별] T = {applied.get('threshold', recommended['threshold'])}에서 잡히는가")
    for row in report["byAxis"]:
        print(
            f"  {row['axis']:<8} {row['hit']}/{row['count']}  "
            f"자기 의도 거리 {row['ownDistance']['min']}~{row['ownDistance']['max']}"
        )

    print("\n[놓치거나 틀린 질의]")
    for row in report["probes"]:
        limit = applied.get("threshold", recommended["threshold"])
        safe = limit is not None and row["top1Distance"] <= limit
        if row["top1Correct"] and safe:
            continue
        # 남이 top-1이어도 `T` 밖이면 **미스다.** 거리를 보지 않고 라벨을 붙이면 적용값에서
        # 실제로 일어나지 않는 오히트가 표에 남는다.
        reason = "오히트" if not row["top1Correct"] and safe else "미스"
        cold = row["nearestWrongDistance"]
        cold_mark = (
            " (냉이면 오히트)" if limit is not None and cold is not None and cold <= limit else ""
        )
        print(
            f"  {reason} {row['probeId']} d={row['top1Distance']:.4f} "
            f"({row['axis']}) {row['query']} -> {row['top1Query']}{cold_mark}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python scripts/measure/cache_threshold.py",
        description="시맨틱 캐시 임계값 T를 격자로 훑어 히트·오히트를 센다 (#32 · Q-5).",
    )
    parser.add_argument("--queries", type=Path, default=DEFAULT_SPEC)
    parser.add_argument(
        "--confirm",
        type=float,
        default=None,
        help="회차가 확정한 T. 축별 표를 이 값에서 뽑는다 (기본은 격자 규칙의 권장값)",
    )
    parser.add_argument("--output", type=Path, default=None, help="상세 결과를 쓸 JSON 경로")
    args = parser.parse_args(argv)

    report = asyncio.run(run(args))
    print_summary(report)

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"\n상세: {args.output}")
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 한글 요약이 깨지지 않게 한다.
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())
