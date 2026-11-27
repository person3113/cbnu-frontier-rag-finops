"""
이 모듈은 캐시 임계값 회차의 **질의 세트와 판정 규칙**을 테스트로 고정합니다 (#32).

대상: scripts/measure/cache_threshold.py · scripts/measure/queries/cache-threshold.json
워크플로우 단계: [질의 세트·판정 고정] -> 임계값 회차 -> `T` 확정 -> #140 L1 판정

BUSINESS: **확정한 `T`는 이 질의 세트 위에서만 뜻을 가진다.** 의도가 조용히 늘거나 변형
          질의가 바뀌면 `0.15`를 정한 표와 다음에 뽑는 표가 다른 것을 잰 표가 되고,
          그 위에서 "임계값을 올린다/내린다"를 정하게 된다.

NOTE: **냉 arm 규칙이 이 회차 판정의 전부다.** 자기 의도가 캐시에 있으면 맞는 엔트리가
      top-1 자리를 방어해 줘서 위험한 `T`도 안전해 보인다. 그 방어가 없는 경우를
      `recommend`가 반드시 같이 보는지를 여기서 고정한다.

NOTE: 판정 함수는 실제 모델 없이 돈다. 벡터를 만드는 부분이 아니라 **거리를 세는
      부분**이라서다 — 거리 계산만 순수 함수로 따로 확인한다.
"""

import json
import sys
from pathlib import Path

import pytest

from app.config import Settings

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MEASURE_DIR = _REPO_ROOT / "scripts" / "measure"
if str(_MEASURE_DIR) not in sys.path:
    sys.path.insert(0, str(_MEASURE_DIR))

import cache_threshold  # noqa: E402

_SPEC_PATH = _MEASURE_DIR / "queries" / "cache-threshold.json"

# 회차의 입력 크기. 2026-09-22 회차가 이 크기로 `T = 0.15`를 정했고, 바꾸려면 회차를
# 다시 돌려 리포트부터 고친다.
EXPECTED_INTENTS = 24
EXPECTED_PROBES = 34


@pytest.fixture(scope="module")
def spec() -> dict:
    return json.loads(_SPEC_PATH.read_text(encoding="utf-8"))


def test_query_set_keeps_its_size(spec: dict) -> None:
    """의도와 변형 질의의 수가 회차와 같다."""
    probes = [variant for intent in spec["intents"] for variant in intent["variants"]]

    assert len(spec["intents"]) == EXPECTED_INTENTS
    assert len(probes) == EXPECTED_PROBES


def test_every_query_is_distinct(spec: dict) -> None:
    """같은 문자열이 두 의도에 들어가 있지 않다.

    들어가 있으면 그 질의의 top-1이 **어느 의도의 엔트리인지가 순서에 달리고**, 히트와
    오히트가 실행마다 뒤집힌다.
    """
    queries = [intent["cached"] for intent in spec["intents"]]
    queries += [variant["query"] for intent in spec["intents"] for variant in intent["variants"]]

    assert len(queries) == len(set(queries))


def test_ids_and_labels_resolve(spec: dict) -> None:
    """의도 ID가 유일하고, 변형 축과 `confusable`이 문서에 선언된 것만 가리킨다."""
    intent_ids = [intent["id"] for intent in spec["intents"]]
    assert len(intent_ids) == len(set(intent_ids))

    for intent in spec["intents"]:
        for target in intent.get("confusable", []):
            assert target in intent_ids
            assert target != intent["id"]
        for variant in intent["variants"]:
            assert variant["axis"] in spec["axes"]


def test_cosine_distance_matches_chroma_scale() -> None:
    """같은 벡터는 0, 직교는 1 — Chroma가 돌려주는 값과 같은 척도다."""
    assert cache_threshold.cosine_distance([1.0, 0.0], [1.0, 0.0]) == pytest.approx(0.0)
    assert cache_threshold.cosine_distance([1.0, 0.0], [0.0, 1.0]) == pytest.approx(1.0)


def _row(*, correct: bool, top1: float, wrong: float) -> dict:
    return {
        "top1Correct": correct,
        "top1Distance": top1,
        "nearestWrongDistance": wrong,
        "axis": "표현",
        "ownDistance": top1 if correct else 1.0,
    }


def test_sweep_counts_both_arms() -> None:
    """온 arm은 top-1이 남일 때만, 냉 arm은 **자기 의도가 없다고 보고** 센다."""
    rows = [
        _row(correct=True, top1=0.10, wrong=0.30),
        _row(correct=True, top1=0.10, wrong=0.18),
        _row(correct=False, top1=0.25, wrong=0.25),
    ]

    grid = {round(row["threshold"], 2): row for row in cache_threshold.sweep(rows)}

    assert (grid[0.10]["hit"], grid[0.10]["falseHit"], grid[0.10]["coldFalseHit"]) == (2, 0, 0)
    # 0.18에서는 히트 수가 그대로인데 **냉 arm만 하나 터진다** — 맞는 엔트리가 방어해 준
    # 질의가 실제로는 위험하다는 사실이 여기서만 보인다.
    assert (grid[0.18]["hit"], grid[0.18]["falseHit"], grid[0.18]["coldFalseHit"]) == (2, 0, 1)
    assert (grid[0.25]["hit"], grid[0.25]["falseHit"], grid[0.25]["coldFalseHit"]) == (2, 1, 2)


def test_recommend_stops_at_the_cold_arm() -> None:
    """냉 arm이 먼저 터지면 권장값이 **그 아래**에서 끊긴다."""
    rows = [
        _row(correct=True, top1=0.10, wrong=0.30),
        _row(correct=True, top1=0.10, wrong=0.18),
        _row(correct=False, top1=0.25, wrong=0.25),
    ]

    recommended = cache_threshold.recommend(cache_threshold.sweep(rows))

    assert recommended["threshold"] == pytest.approx(0.17)
    assert recommended["firstColdFalseHitThreshold"] == pytest.approx(0.18)
    assert recommended["firstFalseHitThreshold"] == pytest.approx(0.25)


def test_confirmed_row_is_the_grid_row() -> None:
    """확정값의 요약은 격자에서 **그대로 집어 온다** — 따로 세지 않는다."""
    rows = [_row(correct=True, top1=0.10, wrong=0.30)]
    grid = cache_threshold.sweep(rows)

    confirmed = cache_threshold.confirmed_at(grid, 0.15)

    assert confirmed is not None
    assert confirmed["threshold"] == pytest.approx(0.15)
    assert confirmed["hit"] == 1
    assert cache_threshold.confirmed_at(grid, None) is None


def test_threshold_matches_the_written_contract() -> None:
    """설정의 `T`가 `contracts/embedding.md`에 적힌 값과 같다.

    갈리면 계약서는 `0.15`를 말하는데 서비스는 다른 값으로 히트를 내주는 상태가 되고,
    그건 버전 가드가 잡지 못한다 — 가드가 보는 것이 계약서가 아니라 설정이기 때문이다.
    """
    settings = Settings(_env_file=None)
    contract = (_REPO_ROOT / "_docs" / "updatable" / "contracts" / "embedding.md").read_text(
        encoding="utf-8"
    )

    assert f"`{settings.semantic_cache_max_distance}`" in contract
