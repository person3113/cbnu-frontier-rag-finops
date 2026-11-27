"""
이 모듈은 "모델을 로드하는 코드는 한 곳뿐"이라는 조건을 테스트로 고정합니다.

대상: apps/ai의 app · batch 전체의 import 관계와 프리픽스 리터럴
워크플로우 단계: [경계 검증] -> 적재(#26) · 캐시 조회(#31)가 같은 provider를 지난다

NOTE: 이 경계가 깨지는 방식은 조용합니다. 적재 배치가 `sentence-transformers`를 직접 한 줄
      import하면 테스트는 전부 통과하고, 프리픽스나 풀링이 어긋난 벡터가 그대로 Chroma에
      들어갑니다. 증상은 **"검색이 잘 안 맞는다" 하나로만** 보입니다 (ADR-013 결정 3번).

NOTE: `app/llm/`의 SDK 경계(`test_llm_boundary.py`)와 같은 이유이고, 같은 방식으로 막습니다.
"""

import ast
import re
from pathlib import Path

_AI_ROOT = Path(__file__).resolve().parents[1]
_EMBEDDING_PACKAGE = _AI_ROOT / "app" / "embedding"

# 모델을 올리는 라이브러리를 가리키는 import 형태. `app/embedding/` 안에서만 나와야 한다.
_MODEL_IMPORT = re.compile(
    r"^\s*(?:from\s+(sentence_transformers|transformers|torch)\b"
    r"|import\s+(sentence_transformers|transformers|torch)\b)",
    re.MULTILINE,
)

# 프리픽스는 provider가 붙인다. 호출자가 문자열로 조립하면 계약 2절이 두 곳에서 갈린다.
_PREFIX_LITERAL = re.compile(r"^(?:passage|query): ")


def _python_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*.py") if ".venv" not in path.parts)


def _source_roots() -> list[Path]:
    return [_AI_ROOT / "app", _AI_ROOT / "batch"]


def test_the_model_is_loaded_only_inside_app_embedding() -> None:
    """`app/embedding/` 밖의 어떤 모듈도 모델 라이브러리를 직접 import하지 않는다."""
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for root in _source_roots()
        for path in _python_files(root)
        if _EMBEDDING_PACKAGE not in path.parents
        and _MODEL_IMPORT.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == [], f"모델 라이브러리가 app/embedding/ 밖에서 import됐다: {offenders}"


def test_prefixes_live_only_in_the_embedding_package() -> None:
    """프리픽스 문자열은 `app/embedding/` 안에만 값으로 존재한다."""
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for root in _source_roots()
        for path in _python_files(root)
        if _EMBEDDING_PACKAGE not in path.parents
        and any(_PREFIX_LITERAL.match(text) for text in _string_values(path))
    ]

    assert offenders == [], f"프리픽스가 app/embedding/ 밖에서 조립됐다: {offenders}"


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
