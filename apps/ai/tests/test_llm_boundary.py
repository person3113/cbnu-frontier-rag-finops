"""
이 모듈은 LLM 계층의 **경계**를 테스트로 고정합니다 — 리뷰가 아니라 CI가 지키게 합니다.

대상: apps/ai/app 전체의 import 관계와 모델 이름 리터럴
워크플로우 단계: [경계 검증] -> 어댑터 교체(ADR-004) -> 프로바이더 추가

NOTE: 이 두 조건이 깨지는 방식은 늘 조용합니다. 다른 계층에서 SDK를 한 번 import하거나
      모델 이름을 한 줄 하드코딩해도 테스트는 전부 통과하고, **어댑터를 교체하는 날**에야
      드러납니다. Groq가 2026-08-26에 주력 모델을 Enterprise 전용으로 옮긴 것처럼
      무료 티어 정책은 과제 도중에도 바뀌므로, 그때 구조를 뜯지 않으려면 지금 고정해야
      합니다 (ADR-004 결정 3번 · ARCHITECTURE.md 2절).
"""

import ast
import re
from pathlib import Path

_APP_ROOT = Path(__file__).resolve().parents[1] / "app"
_LLM_PACKAGE = _APP_ROOT / "llm"

# 프로바이더 SDK를 가리키는 import 형태. `app.llm` 안에서만 나와야 한다.
_SDK_IMPORT = re.compile(
    r"^\s*(?:from\s+(google(?:\.genai)?|openai)\b|import\s+(google(?:\.genai)?|openai)\b)",
    re.MULTILINE,
)

# 모델 이름은 config.py 한 곳에서만 읽는다. 한도 표(CONVENTIONS.md 1절)가 바뀌면 거기만 고친다.
_MODEL_LITERAL = re.compile(r"gemini-[\d.]+|gemma-\d|gpt-\d", re.IGNORECASE)


def _python_files(root: Path) -> list[Path]:
    return sorted(root.rglob("*.py"))


def test_provider_sdks_are_imported_only_inside_app_llm() -> None:
    """`app/llm/` 밖의 어떤 모듈도 프로바이더 SDK를 직접 import하지 않는다."""
    offenders = [
        path.relative_to(_APP_ROOT).as_posix()
        for path in _python_files(_APP_ROOT)
        if _LLM_PACKAGE not in path.parents and _SDK_IMPORT.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == [], f"프로바이더 SDK가 app/llm/ 밖에서 import됐다: {offenders}"


def test_model_names_live_only_in_config() -> None:
    """모델 이름은 `config.py`의 값으로만 존재한다. 다른 모듈은 설정에서 받아 쓴다."""
    config_path = _APP_ROOT / "config.py"
    offenders = [
        path.relative_to(_APP_ROOT).as_posix()
        for path in _python_files(_APP_ROOT)
        if path != config_path and any(_MODEL_LITERAL.search(text) for text in _string_values(path))
    ]

    assert offenders == [], f"모델 이름이 config.py 밖에 값으로 있다: {offenders}"


def _string_values(path: Path) -> list[str]:
    """문자열 **값**만 모은다 — 근거를 적은 주석과 docstring까지 막을 이유는 없다."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
        and isinstance(node.body[0].value.value, str)
    }
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in docstrings
    ]
