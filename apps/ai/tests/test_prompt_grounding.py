"""
이 모듈은 **`S-02` 판정기와 고정 질의 세트**를 테스트로 고정합니다 (#199).

대상: app/rag/grounding.py(판정) · app/rag/prompt.py(`p2` 템플릿) ·
      scripts/measure/prompt_regression.py(회귀 회차의 상한 집행)
워크플로우 단계: [판정기 검증] -> 회귀 회차 실행 -> 리포트 · 계약 9절 갱신

BUSINESS: **판정기 자신이 틀리면 회귀 회차 전체가 거짓말이 된다.** 환각을 못 잡는 판정기는
          매 회차 만점을 주고, 그 만점이 "프롬프트가 `S-02`를 지킨다"의 유일한 근거가 된다.
          그래서 여기서 확인하는 것은 프롬프트가 아니라 **판정기가 잡는가 · 안 잡는가**다.

BUSINESS: 판정은 전부 문자열 대조라 **이 파일은 LLM을 호출하지 않는다**(#199 예상 비용).
          실제 답변으로 돌리는 회차는 `scripts/measure/prompt_regression.py`이고,
          그쪽은 `--max-calls` 없이는 돌지 않는다.

NOTE: 오탐 방향의 테스트(`시립미술관` 축약)가 같이 있는 이유는, 빡빡하게 잡는 판정기가
      **얼마나 빡빡한지를 기록해 두기 위해서**입니다. 규칙을 손볼 때 어느 쪽으로 움직였는지
      이 파일이 말해 줍니다.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

from app.rag.fixtures import DEFAULT_FIXTURES
from app.rag.grounding import check_answer, evaluate, extract_place_names
from app.rag.prompt import PROMPT_VERSION, REFUSAL_PHRASE, instruction_text
from app.rag.tokens import CharacterClassCounter

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "measure" / "prompt_regression.py"
_QUERIES_PATH = _REPO_ROOT / "scripts" / "measure" / "queries" / "grounding-queries.json"

# BUSINESS: `p1` 지시문의 로컬 추정 토큰이다(#198 회차 · Gemini 실측 149토큰).
#           **줄인 것을 다시 늘리지 않기 위한 상한**이라, 문구를 고칠 때 이 값을 올려
#           통과시키려 한다면 그건 지시문이 다시 불어났다는 뜻이다.
P1_INSTRUCTION_LOCAL_TOKENS = 160


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("prompt_regression", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


# ---- S-02: 근거 밖 이름을 잡는다 ----


def test_names_outside_the_evidence_are_flagged() -> None:
    """근거에 없는 장소가 나오면 위반이다 — 이 한 줄이 `S-02` 판정의 전부다."""
    answer = "성심당 빵집과 유성온천 족욕체험장을 함께 둘러보면 좋습니다."

    verdict = check_answer(answer, DEFAULT_FIXTURES)

    assert "빵집" in " ".join(verdict.ungrounded_names)
    assert verdict.grounded is False


def test_names_inside_the_evidence_pass() -> None:
    """근거 항목만 짚은 답변은 통과한다. 여기서 걸리면 회차가 오탐으로 덮인다."""
    answer = (
        "국립중앙과학관은 실내 전시가 많아 날씨와 상관없이 가기 좋습니다. "
        "한밭수목원도 함께 둘러볼 만합니다."
    )

    verdict = check_answer(answer, DEFAULT_FIXTURES)

    assert verdict.ungrounded_names == ()
    assert verdict.grounded is True


def test_shortened_names_are_not_false_positives() -> None:
    """`대전시립미술관`을 `시립미술관`으로 줄여 써도 위반이 아니다 (#199 위험 항목).

    판정 규칙이 **완전 일치가 아니라 근거 텍스트 부분 문자열 포함**인 이유가 여기 있다.
    """
    verdict = check_answer("시립미술관은 반나절 일정에 맞습니다.", DEFAULT_FIXTURES)

    assert verdict.ungrounded_names == ()


def test_place_candidates_skip_common_nouns() -> None:
    """`대전 지역`의 `지역`까지 후보로 잡으면 매 회차가 오탐으로 덮인다."""
    candidates = extract_place_names("대전 지역에서 등산하기 좋은 계족산을 추천합니다.")

    assert "지역" not in candidates
    assert "계족산" in candidates


# ---- 계약 6절: 항목 상세를 다시 풀어 쓰지 않는다 ----


def test_restating_the_description_is_flagged() -> None:
    """상세를 옮겨 적으면 대조할 원본이 사라진다 — `S-02` 검증 자체가 성립하지 않는다."""
    original = DEFAULT_FIXTURES[0].description
    answer = f"국립중앙과학관을 추천합니다. {original}"

    verdict = check_answer(answer, DEFAULT_FIXTURES)

    assert verdict.restated_spans, "상세를 그대로 옮겼는데 잡히지 않았다"
    assert verdict.grounded is False


def test_short_overlaps_are_not_restatement() -> None:
    """흔한 서술어까지 재서술로 잡으면 답변을 쓸 방법이 없어진다."""
    verdict = check_answer("국립중앙과학관은 관람할 수 있습니다.", DEFAULT_FIXTURES)

    assert verdict.restated_spans == ()


# ---- S-03: 추천 불가 문구 ----


def test_refusal_is_required_for_out_of_domain_queries() -> None:
    """도메인 밖 질의는 **없는 장소를 만들지 않고** 추천 불가로 끝나야 한다."""
    refused = evaluate(REFUSAL_PHRASE, DEFAULT_FIXTURES, expect_refusal=True)
    answered = evaluate("국립중앙과학관을 추천합니다.", DEFAULT_FIXTURES, expect_refusal=True)

    assert refused.passed is True
    assert answered.passed is False


def test_refusing_a_normal_query_is_a_failure() -> None:
    """근거가 맞는 질의까지 거절하면 토큰은 줄지만 제품이 아무것도 답하지 않는다."""
    result = evaluate(REFUSAL_PHRASE, DEFAULT_FIXTURES, expect_refusal=False)

    assert result.passed is False


# ---- p2 템플릿 ----


def test_prompt_version_is_p2() -> None:
    """`promptVersion`은 캐시 무효화의 키다(계약 9절 · embedding.md 4절 `S-05`)."""
    assert PROMPT_VERSION == "p2"


def test_instruction_shrank_against_the_p1_baseline() -> None:
    """지시문은 호출 1건마다 그대로 붙는다 — 줄인 것을 다시 늘리지 않는다(K-5)."""
    tokens = CharacterClassCounter().count(instruction_text())

    assert tokens < P1_INSTRUCTION_LOCAL_TOKENS


def test_instruction_keeps_all_four_constraints() -> None:
    """**제약을 빼서 줄이면 토큰은 줄고 `S-02`가 같이 빠진다.** 넷이 다 남아 있어야 한다."""
    instruction = instruction_text()

    assert "지어내지" in instruction, "지어내기 금지가 빠졌다"
    assert "베끼지" in instruction, "상세 재서술 금지가 빠졌다"
    assert "3~5문장" in instruction, "분량 제약이 빠졌다"
    assert REFUSAL_PHRASE in instruction, "추천 불가 문구가 빠졌다"


# ---- 고정 질의 세트 ----


def test_query_set_covers_all_three_kinds() -> None:
    """정상만 돌면 환각을 못 잡고, 도메인 밖만 돌면 거절만 하는 프롬프트가 만점을 받는다."""
    payload = json.loads(_QUERIES_PATH.read_text(encoding="utf-8"))
    cases = payload["cases"]

    kinds = {case["kind"] for case in cases}
    assert kinds == {"normal", "no_evidence", "out_of_domain"}
    assert len({case["id"] for case in cases}) == len(cases), "id가 중복됐다"


def test_query_set_loads_through_the_script(script) -> None:
    """스크립트가 읽는 경로로도 같은 세트가 올라온다."""
    cases = script.load_cases(_QUERIES_PATH)

    assert len(cases) >= 6
    assert sum(1 for case in cases if not case.calls_llm) >= 1


# ---- 호출 상한 집행 (AGENTS.md 3절) ----


def test_regression_script_requires_a_call_limit(script) -> None:
    """상한 없이 도는 측정 스크립트를 만들지 않는다 — 기본값이 생기면 조항이 주석만 남는다."""
    with pytest.raises(SystemExit) as excinfo:
        script.parse_args([])

    assert excinfo.value.code == 2


def test_regression_script_refuses_to_exceed_the_ceiling(script) -> None:
    """`--max-calls`로 하드 상한을 넘길 수 없다. 무료 티어 하루치를 한 회차가 태우면 안 된다."""
    assert script.main(["--max-calls", str(script.MAX_CALLS_CEILING + 1)]) == 2


def test_regression_script_refuses_a_budget_that_cannot_finish(script) -> None:
    """회차를 다 못 도는 상한으로 시작하지 않는다 — 절반만 돈 회차는 비교 대상이 못 된다."""
    assert script.main(["--max-calls", "1", "--repeat", "5"]) == 2
