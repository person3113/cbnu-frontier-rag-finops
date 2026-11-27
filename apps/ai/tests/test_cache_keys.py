"""
이 모듈은 L0 키 계산이 contracts/embedding.md 3·5절과 일치하는지 확인합니다.

대상: app.cache.normalize(정규화 규칙 `v1`) · app.cache.keys(버전 가드 해시)
워크플로우 단계: [키 계약 검증] -> L0 조회(test_cache_lookup) -> HTTP 계약(test_cache_api)

NOTE: **가드가 빠지는 방식은 조용합니다.** 해시 입력에서 리비전 하나를 빼도 조회는 계속
      동작하고, 모델을 갈아 끼운 날 **옛 모델로 만든 응답이 그대로 히트합니다.**
      그래서 "가드 하나만 바뀌어도 키가 달라진다"를 가드마다 따로 확인합니다.

NOTE: 저장 경로(#141)도 `exact_cache_key` 하나를 씁니다. 여기서 고정하는 건 그 함수의
      계약이지 조회 경로의 구현이 아닙니다.
"""

import pytest

from app.cache import EXACT_KEY_PREFIX, exact_cache_key, keys, normalize_query, version_guards
from app.config import Settings

_QUERY = "청주 청년 월세 지원 알려줘"


def _settings(**overrides) -> Settings:
    base = {
        "embedding_model": "dragonkue/multilingual-e5-small-ko-v2",
        "embedding_revision": "fcfc26bf355882620c48df58be112275bd756f50",
    }
    base.update(overrides)
    return Settings(**base)


# ---- 정규화 규칙 v1 (계약 3절) ----


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("  청주 맛집 알려줘  ", "청주 맛집 알려줘"),
        ("청주   맛집\t알려줘", "청주 맛집 알려줘"),
        ("청주　맛집 알려줘", "청주 맛집 알려줘"),
        ("ＫＴＸ 타고 갈 곳", "ktx 타고 갈 곳"),
        ("KTX 타고 갈 곳", "ktx 타고 갈 곳"),
    ],
)
def test_v1_folds_only_notation_differences(raw: str, expected: str) -> None:
    """`v1`은 공백 · 전각 · 대소문자만 접는다."""
    assert normalize_query(raw) == expected


def test_v1_keeps_punctuation_and_particles() -> None:
    """문장부호와 조사는 남는다 — 뜻이 다른 질의가 같은 해시로 접히면 오히트가 된다."""
    assert normalize_query("청주 맛집 알려줘?") != normalize_query("청주 맛집 알려줘")
    assert normalize_query("청주 청년 월세 지원 정책") != normalize_query("청주 청년 월세 지원")


# ---- 키 계산 (계약 5절) ----


def test_key_has_the_contract_namespace() -> None:
    """키 이름공간은 응답 본문(`semantic-cache:response:`)과 갈려 있다."""
    key = exact_cache_key(_QUERY, _settings())

    assert key.startswith(EXACT_KEY_PREFIX)
    assert len(key) == len(EXACT_KEY_PREFIX) + 64


def test_same_query_after_normalization_gets_the_same_key() -> None:
    """정규화 결과가 같으면 임베딩 없이 같은 키가 나온다 — L0가 존재하는 이유다."""
    settings = _settings()

    assert exact_cache_key("  청주  맛집 알려줘 ", settings) == exact_cache_key(
        "청주 맛집 알려줘", settings
    )


def test_different_query_gets_a_different_key() -> None:
    assert exact_cache_key("청주 맛집", _settings()) != exact_cache_key("대전 맛집", _settings())


def test_version_guards_follow_the_contract_order() -> None:
    """가드 순서가 계약과 같다 — 바꾸면 규칙이 그대로여도 기존 엔트리가 전부 미스가 된다."""
    assert version_guards(_settings()) == (
        "dragonkue/multilingual-e5-small-ko-v2",
        "fcfc26bf355882620c48df58be112275bd756f50",
        "v1",
        "p2",
        "c1",
    )


@pytest.mark.parametrize(
    "override",
    [
        {"embedding_model": "intfloat/multilingual-e5-small"},
        {"embedding_revision": "0000000000000000000000000000000000000000"},
    ],
)
def test_changing_one_guard_invalidates_the_key(override: dict) -> None:
    """가드 하나만 달라도 이전 L0 엔트리는 히트하지 않는다 (#71 완료 조건)."""
    assert exact_cache_key(_QUERY, _settings()) != exact_cache_key(_QUERY, _settings(**override))


@pytest.mark.parametrize(
    "name", ["QUERY_NORMALIZER_VERSION", "PROMPT_VERSION", "CACHE_SCHEMA_VERSION"]
)
def test_changing_a_code_owned_guard_invalidates_the_key(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """설정이 아니라 코드가 소유한 가드 셋도 같은 조건을 만족한다."""
    before = exact_cache_key(_QUERY, _settings())
    monkeypatch.setattr(keys, name, "changed")

    assert exact_cache_key(_QUERY, _settings()) != before
