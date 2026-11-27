"""
이 모듈은 "Redis를 여는 코드는 한 곳뿐"이라는 조건을 테스트로 고정합니다.

대상: apps/ai의 app · batch 전체의 import 관계와 L0 키 이름공간 리터럴
워크플로우 단계: [경계 검증] -> L0 조회(#71) · miss 경로 저장(#141)이 같은 키를 지난다

NOTE: 이 경계가 깨지는 방식은 조용합니다. 다른 계층이 Redis를 직접 열면 데드라인과
      fail-open이 경로마다 갈리고, **포화 시 캐시가 조용히 꺼지는 자리가 둘이 됩니다.**
      증상은 "히트율이 좀 낮다" 하나로만 보입니다(contracts/cache-lookup.md 5절).

NOTE: 키 접두사를 값으로 적는 자리도 막습니다. 저장(#141)과 조회가 문자열을 각자 조립하면
      가드 하나가 빠져도 오류가 나지 않고, 그 캐시는 **영영 안 맞습니다.**

NOTE: **조회 계층이 LLM을 부르지 않는 것도 여기서 막습니다.** "lookup은 국소 연산이다"는
      ADR-012의 문장이 코드에서 참이어야 합니다 — 큐 앞은 요청 100%가 지나는 자리라,
      여기 외부 호출이 하나 붙으면 이 과제가 막으려던 구조를 캐시 계층에 재현합니다.

NOTE: `app/store/`의 Chroma 경계(`test_store_boundary.py`)와 같은 이유이고, 같은 방식으로
      막습니다.
"""

import ast
import re
from pathlib import Path

_AI_ROOT = Path(__file__).resolve().parents[1]
_CACHE_PACKAGE = _AI_ROOT / "app" / "cache"
_REDIS_OWNER = _AI_ROOT / "app" / "cache" / "redis_store.py"
_KEY_OWNER = _AI_ROOT / "app" / "cache" / "keys.py"

# Redis SDK를 가리키는 import 형태. `app/cache/redis_store.py` 안에서만 나와야 한다.
_REDIS_IMPORT = re.compile(r"^\s*(?:from\s+redis\b|import\s+redis\b)", re.MULTILINE)

# 캐시 키 이름공간 둘. 응답 본문 키도 여기 있다 — 쓰는 쪽이 Python(#141)이 되었고,
# Spring(`ResponseBodyCache.KEY_PREFIX`)과 같아야 하는 문자열이 이 저장소에서 한 곳이어야 한다.
_KEY_PREFIXES = ("semantic-cache:exact:", "semantic-cache:response:")

# LLM 계층으로 들어가는 import 형태. 조회 경로에는 외부 호출이 한 건도 없어야 한다.
_LLM_IMPORT = re.compile(r"^\s*(?:from|import)\s+app\.llm\b", re.MULTILINE)


def _python_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*.py") if ".venv" not in path.parts)


def _source_roots() -> list[Path]:
    return [_AI_ROOT / "app", _AI_ROOT / "batch"]


def test_redis_is_imported_only_by_the_cache_store() -> None:
    """`app/cache/redis_store.py` 밖의 어떤 모듈도 Redis SDK를 직접 import하지 않는다."""
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for root in _source_roots()
        for path in _python_files(root)
        if path != _REDIS_OWNER and _REDIS_IMPORT.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == [], f"redis가 app/cache/redis_store.py 밖에서 import됐다: {offenders}"


def test_the_cache_key_namespaces_live_only_in_the_key_module() -> None:
    """L0 · 응답 본문 키 접두사는 `app/cache/keys.py` 안에만 값으로 존재한다."""
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for root in _source_roots()
        for path in _python_files(root)
        if path != _KEY_OWNER
        and any(prefix in value for value in _string_values(path) for prefix in _KEY_PREFIXES)
    ]

    assert offenders == [], f"캐시 키가 app/cache/keys.py 밖에서 조립됐다: {offenders}"


def test_the_cache_lookup_layer_never_calls_an_llm() -> None:
    """`app/cache/`의 어떤 모듈도 LLM 계층을 import하지 않는다 (ADR-012 결정 1번).

    조회는 국소 연산이다 — 임베딩은 로컬 모델이고 Chroma는 같은 스택 안이다.
    """
    offenders = [
        path.relative_to(_AI_ROOT).as_posix()
        for path in _python_files(_CACHE_PACKAGE)
        if _LLM_IMPORT.search(path.read_text(encoding="utf-8"))
    ]

    assert offenders == [], f"조회 경로가 LLM 계층을 불렀다: {offenders}"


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
