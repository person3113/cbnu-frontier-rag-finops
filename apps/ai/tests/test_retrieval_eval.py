"""
이 모듈은 검색 품질 평가 회차의 **질의 세트와 채점 규칙**을 테스트로 고정합니다 (#275).

대상: scripts/measure/retrieval_eval.py · scripts/measure/queries/retrieval-eval.json
워크플로우 단계: [질의 세트·채점 고정] -> 모델 3종 회차 -> 기본 모델 판정 -> #272 · #32

BUSINESS: **회차 셋의 입력이 같아야 모델 비교가 성립한다.** 질의가 조용히 늘거나 정답
          `contentId`가 바뀌면 `dragonkue`를 잰 표와 `intfloat`를 잰 표가 다른 것을 잰
          표가 되고, 그 위에서 "교체한다/안 한다"를 정하게 된다.

NOTE: **정답이 맞는지는 여기서 검증할 수 없다.** 코퍼스(`data/`)는 커밋하지 않으므로
      (contracts/refined-corpus.md 1절) `contentId`의 실재는 회차가 돌 때 확인된다 —
      순위를 못 찾은 질의가 요약에 그대로 찍힌다. 여기서 막는 것은 **모양**이다.

NOTE: 채점 함수는 실제 모델도 Chroma도 없이 돈다. 유사도를 재는 부분이 아니라 **라벨을
      대조하는 부분**이라서다 — 거리 계산만 순수 함수로 따로 확인한다.
"""

import json
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MEASURE_DIR = _REPO_ROOT / "scripts" / "measure"
if str(_MEASURE_DIR) not in sys.path:
    sys.path.insert(0, str(_MEASURE_DIR))

import retrieval_eval  # noqa: E402

_SPEC_PATH = _MEASURE_DIR / "queries" / "retrieval-eval.json"

# 회차의 입력 크기. `#275` 본문이 정한 값이고, 바꾸려면 Issue를 먼저 고친다.
EXPECTED_KNOWN_ITEM = 32
EXPECTED_CATEGORICAL = 20
EXPECTED_SYMMETRIC = 15

# 범주형 채점이 볼 수 있는 조건. 청크 메타데이터에 있거나(`contentType`) 정제본에서 읽어
# 오는(`sido`) 것만 쓴다 — 둘 다 아닌 키는 채점할 방법이 없다.
ALLOWED_EXPECT_KEYS = {"sido", "contentType"}


@pytest.fixture(scope="module")
def spec() -> dict:
    return json.loads(_SPEC_PATH.read_text(encoding="utf-8"))


def test_query_set_has_the_planned_size(spec: dict) -> None:
    """세 갈래의 질의 수가 계획대로다 — 회차 간 입력 동일성의 첫 조건이다."""
    assert len(spec["knownItem"]) == EXPECTED_KNOWN_ITEM
    assert len(spec["categorical"]) == EXPECTED_CATEGORICAL
    assert len(spec["symmetric"]) == EXPECTED_SYMMETRIC


def test_query_ids_are_unique(spec: dict) -> None:
    """식별자가 겹치면 상세 결과에서 어느 질의의 값인지 갈라낼 수 없다."""
    ids = [row["id"] for group in ("knownItem", "categorical", "symmetric") for row in spec[group]]

    assert len(ids) == len(set(ids))


def test_known_item_queries_do_not_contain_the_answer(spec: dict) -> None:
    """질의에 정답 `contentId`를 적어 두지 않는다 — 그러면 검색이 아니라 복사를 잰다."""
    offenders = [row["id"] for row in spec["knownItem"] if row["contentId"] in row["query"]]

    assert offenders == []


def test_categorical_expectations_are_scorable(spec: dict) -> None:
    """기대 조건이 채점 가능한 키로만 돼 있다."""
    for row in spec["categorical"]:
        assert row["expect"], f"{row['id']}: 기대 조건이 비어 있다"
        assert set(row["expect"]) <= ALLOWED_EXPECT_KEYS, row["id"]


def test_symmetric_pairs_have_both_kinds(spec: dict) -> None:
    """같은 의미와 다른 의미가 **둘 다** 있어야 오히트를 잴 수 있다."""
    kinds = {row["kind"] for row in spec["symmetric"]}

    assert kinds == {"same", "different"}


def test_sido_expectation_accepts_an_abbreviation() -> None:
    """기대값을 축약으로 적어도 표준 시도명 라벨과 맞는다 — 질의문에 쓰는 말 그대로 적는다."""
    label = {"sido": "충청북도", "contentType": "TOURIST_SPOT"}

    assert retrieval_eval._matches({"sido": "충북"}, label) is True


def test_unknown_sido_never_matches() -> None:
    """라벨이 미상(`None`)이면 만족으로 치지 않는다.

    NOTE: 미상을 통과시키면 주소가 없는 항목이 **모든 지역 질의에서 정답**이 된다.
          정제가 추측하지 않고 미상으로 두는 것(ADR-017)과 같은 이유다.
    """
    label = {"sido": None, "contentType": "TOURIST_SPOT"}

    assert retrieval_eval._matches({"sido": "대전"}, label) is False


def test_compound_expectation_requires_every_key() -> None:
    """지역과 종류를 같이 건 질의는 둘 다 맞아야 한다."""
    expect = {"sido": "서울", "contentType": "CULTURAL_EVENT"}
    event_in_seoul = {"sido": "서울특별시", "contentType": "CULTURAL_EVENT"}
    spot_in_seoul = {"sido": "서울특별시", "contentType": "TOURIST_SPOT"}

    assert retrieval_eval._matches(expect, event_in_seoul) is True
    assert retrieval_eval._matches(expect, spot_in_seoul) is False


def test_cosine_distance_matches_the_chroma_scale() -> None:
    """같은 벡터는 0, 직교하는 벡터는 1 — Chroma가 돌려주는 값과 같은 척도다."""
    assert retrieval_eval._cosine_distance([1.0, 0.0], [1.0, 0.0]) == pytest.approx(0.0)
    assert retrieval_eval._cosine_distance([1.0, 0.0], [0.0, 1.0]) == pytest.approx(1.0)


def test_baseline_backend_strips_the_e5_prefix() -> None:
    """기준선에는 E5 프리픽스를 보내지 않는다 — 그 규약은 E5 계열의 것이다."""
    strip = retrieval_eval.OpenAIBaselineBackend._strip_prefix

    assert strip("query: 청주 관광지") == "청주 관광지"
    assert strip("passage: 상당산성은") == "상당산성은"
    assert strip("프리픽스가 없는 문장") == "프리픽스가 없는 문장"


def test_presets_cover_the_three_compared_models() -> None:
    """#70이 정한 비교 대상 셋이 그대로 있다 — 기본값 · 폴백 · 오프라인 기준선."""
    assert set(retrieval_eval.PRESETS) == {"default", "fallback", "baseline"}
    assert retrieval_eval.PRESETS["fallback"].dimension == 384
    assert retrieval_eval.PRESETS["baseline"].backend == "openai"


def test_local_presets_pin_a_revision() -> None:
    """로컬 모델은 리비전을 고정한다 — 이름이 같아도 리비전이 다르면 거리 분포가 달라진다."""
    for label in ("default", "fallback"):
        revision = retrieval_eval.PRESETS[label].revision

        assert len(revision) == 40, label
