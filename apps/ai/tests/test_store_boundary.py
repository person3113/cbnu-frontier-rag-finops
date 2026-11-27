"""
이 모듈은 "Chroma를 여는 코드는 한 곳뿐"이라는 조건을 테스트로 고정합니다.

대상: apps/ai의 app · batch 전체의 import 관계와 컬렉션 이름 리터럴
워크플로우 단계: [경계 검증] -> 적재(#26) · 검색(#26) · 캐시(#31)가 같은 컬렉션 정의를 지난다

NOTE: 이 경계가 깨지는 방식은 조용합니다. 적재 배치가 `chromadb`를 직접 열어 컬렉션을 만들면
      테스트는 전부 통과하고, 거리 지표가 Chroma 기본값(L2)인 컬렉션이 하나 더 생깁니다.
      증상은 **"검색이 잘 안 맞는다" 하나로만** 보입니다 (contracts/embedding.md 4절).

NOTE: `app/embedding/`의 모델 경계(`test_embedding_boundary.py`)와 같은 이유이고,
      같은 방식으로 막습니다.
"""

import ast
import re
from pathlib import Path

_AI_ROOT = Path(__file__).resolve().parents[1]
_STORE_PACKAGE = _AI_ROOT / "app" / "store"

# 벡터 저장소 SDK를 가리키는 import 형태. `app/store/` 안에서만 나와야 한다.
_STORE_IMPORT = re.compile(
    r"^\s*(?:from\s+chromadb\b|import\s+chromadb\b)",
    re.MULTILINE,
)

# 컬렉션 이름은 `app/store/`가 상수로 갖는다. 호출자가 문자열로 적으면 오타 하나가
# "빈 컬렉션이 조용히 새로 생긴다"로 나타난다.
_COLLECTION_NAMES = frozenset({"rag_documents", "semantic_cache"})


def _python_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*.py") if ".venv" not in path.parts)


def _source_roots() -> list[Path]:
    return [_AI_ROOT / "app", _AI_ROOT / "batch"]


def test_chromadb_is_imported_only_inside_app_store() -> None:
    """`app/store/` 밖의 어떤 모듈도 Chroma SDK를 직접 import하지 않는다."""
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for root in _source_roots()
        for path in _python_files(root)
        if _STORE_PACKAGE not in path.parents
        and _STORE_IMPORT.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == [], f"chromadb가 app/store/ 밖에서 import됐다: {offenders}"


def test_collection_names_live_only_in_the_store_package() -> None:
    """컬렉션 이름은 `app/store/` 안에만 값으로 존재한다."""
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for root in _source_roots()
        for path in _python_files(root)
        if _STORE_PACKAGE not in path.parents and _COLLECTION_NAMES & set(_string_values(path))
    ]

    assert offenders == [], f"컬렉션 이름이 app/store/ 밖에서 조립됐다: {offenders}"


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
