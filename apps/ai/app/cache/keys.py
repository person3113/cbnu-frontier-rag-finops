"""
이 모듈은 캐시 계층의 버전 가드를 소유합니다 — L0 해시와 L1 가드 판정이 같은 값을 여기서 받습니다.

상위(호출자): app.cache.lookup(L0 조회) · app.cache.semantic(L1 가드 판정) ·
             app.cache.writer(miss 경로의 응답 저장, #141)
하위(협력 모듈): app.cache.normalize(정규화 규칙), app.config(모델·리비전), app.rag.prompt
워크플로우 단계: cache/lookup 수신 -> 질의 정규화 -> [키 계산] -> Redis 조회

NOTE: **저장과 조회가 이 함수 하나를 같이 씁니다**(#141). 두 경로가 각자 해시를 만들면
      한쪽이 가드를 하나 빠뜨려도 아무 오류가 안 나고, 증상은 "캐시가 영영 안 맞는다"
      하나로만 보입니다.

NOTE: **버전 가드를 해시 입력에 넣습니다.** 키 밖에 두고 값에서 비교하면 무효화가
      `semantic_cache`(4절)와 L0에서 서로 다른 절차가 됩니다 — 가드 하나만 바뀌어도
      이전 엔트리가 히트하지 않아야 한다는 조건이 해시로 자동 성립합니다
      (contracts/embedding.md 5절).
"""

from __future__ import annotations

import hashlib

from app.cache.normalize import QUERY_NORMALIZER_VERSION, normalize_query
from app.config import Settings, get_settings
from app.rag.prompt import PROMPT_VERSION

# contracts/embedding.md 4절 `semantic_cache` 엔트리 메타데이터의 값. 캐시 값의 모양
# (응답 본문 스키마)이 바뀌면 올린다 — 모델도 프롬프트도 그대로인데 예전 모양의 본문이
# 히트하는 것을 막는 유일한 가드다.
CACHE_SCHEMA_VERSION = "c1"

# contracts/embedding.md 5절의 키 이름공간. 응답 본문(`semantic-cache:response:`)과 다른
# 접두사를 쓰는 이유는 수명이 같아도 **지우는 단위가 다르기** 때문이다 — 가드가 바뀌면
# L0만 통째로 무효가 되고 본문은 그대로 남아 있어야 한다.
EXACT_KEY_PREFIX = "semantic-cache:exact:"

# contracts/embedding.md 6절의 응답 본문 키 접두사. Spring(`ResponseBodyCache.KEY_PREFIX`)과
# **같은 문자열이어야 한다** — 쓰는 쪽(여기)과 읽는 쪽(Java)이 갈리면 모든 히트가
# `body-missing`으로 재분류되고, 증상은 "히트율은 있는데 큐 생략이 0"으로만 보인다.
RESPONSE_KEY_PREFIX = "semantic-cache:response:"

# 적재 완료 시 무효화(#144)가 노드마다 훑는 `SCAN MATCH` 패턴. 접두사를 여기서만 조립한다 —
# 무효화가 접두사를 따로 적으면 한쪽 이름공간이 바뀐 날 그쪽만 안 지워지고, 낡은 L0가
# 낡은 본문을 계속 가리킨다.
CACHE_KEY_PATTERNS = (f"{EXACT_KEY_PREFIX}*", f"{RESPONSE_KEY_PREFIX}*")

# `responseKey`의 접두사. 계약 4절 예시(`sc-9f3c1a...`)를 따른다 — 로그에서 무슨 키인지
# 보이게 하는 표지일 뿐이고, 호출자는 이 값을 해석하지 않는다.
_RESPONSE_KEY_MARK = "sc-"

# contracts/embedding.md 4절 `semantic_cache` 엔트리 메타데이터의 가드 이름. 순서는 아래
# `version_guards()`와 **같아야 한다** — 두 튜플을 짝지어 비교값을 만드는 자리가 있다.
GUARD_METADATA_KEYS = (
    "embeddingModel",
    "embeddingRevision",
    "queryNormalizerVersion",
    "promptVersion",
    "cacheSchemaVersion",
)

# 해시 입력의 구분자. 가드 다섯은 전부 고정 어휘(`v1` · `p2` · `c1` · 모델 이름 · 커밋 해시)라
# 이 문자를 포함하지 않는다 — 그래서 질의에 `|`가 들어와도 필드 경계가 흐려지지 않는다.
_SEPARATOR = "|"


def version_guards(settings: Settings | None = None) -> tuple[str, ...]:
    """해시 입력에 들어가는 버전 가드 다섯을 계약이 적은 순서대로 돌려줍니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        `embeddingModel` · `embeddingRevision` · `queryNormalizerVersion` ·
        `promptVersion` · `cacheSchemaVersion` (contracts/embedding.md 5절).

    NOTE: 순서가 계약이다. 바꾸면 같은 값 조합이 다른 해시를 내므로 **기존 L0 엔트리가
          전부 미스가 된다** — 규칙을 바꾼 것도 아닌데 캐시만 비는 사고가 된다.
    """
    resolved = settings or get_settings()
    return (
        resolved.embedding_model,
        resolved.embedding_revision,
        QUERY_NORMALIZER_VERSION,
        PROMPT_VERSION,
        CACHE_SCHEMA_VERSION,
    )


def guard_metadata(settings: Settings | None = None) -> dict[str, str]:
    """`semantic_cache` 엔트리가 가져야 할 버전 가드를 메타데이터 이름과 짝지어 돌려줍니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        contracts/embedding.md 4절 엔트리 메타데이터의 가드 다섯. `expiresAt`은 비교가 아니라
        시각 판정이라 여기 없다 — L1 판정자(`app.cache.semantic`)가 따로 본다.

    NOTE: L0 해시(5절)와 **같은 `version_guards()`에서 나온다.** 두 계층이 가드를 각자 적으면
          한쪽에서 하나가 빠져도 오류가 나지 않고, 증상은 "낡은 답변이 히트한다"로만 보인다.
          L1 조회(#140)와 저장(#141)이 이 함수 하나를 같이 쓴다.
    """
    return dict(zip(GUARD_METADATA_KEYS, version_guards(settings), strict=True))


def exact_cache_key(query: str, settings: Settings | None = None) -> str:
    """원문 질의로 L0 Redis 키를 만듭니다 — 조회와 저장이 같이 쓰는 유일한 경로입니다.

    Args:
        query: **정규화 이전의 원문.** 정규화를 호출자에게 맡기지 않는 이유는, 그 순간
            저장 경로와 조회 경로가 서로 다른 정규화를 지나갈 수 있기 때문이다.
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        `semantic-cache:exact:{sha256}` 형태의 Redis 키.
    """
    material = _SEPARATOR.join((normalize_query(query), *version_guards(settings)))
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()
    return f"{EXACT_KEY_PREFIX}{digest}"


def response_key_for(query: str, settings: Settings | None = None) -> str:
    """원문 질의로 `responseKey`를 만듭니다 — L0 해시의 digest를 그대로 씁니다.

    Args:
        query: 정규화 이전의 원문.
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        `sc-{sha256}` 형태의 **불투명 키**. 호출자(Spring)는 이 값을 해석하지 않고 Redis 키로만
        쓴다 — 그래야 다중 노드 일관된 해싱(#143)이 키 분포만 보고 성립한다(ADR-012 결정 2번).

    NOTE: **무작위가 아니라 결정적입니다.** 같은 질의가 동시에 두 번 미스해 두 워커가 같이
          저장해도 본문 · L0 · `semantic_cache` 엔트리가 **하나로 덮어써집니다.** 무작위 키면
          같은 답이 두 벌 쌓이고, Chroma에는 TTL이 없어 그 중복이 무효화 · 축출(#144)까지 남습니다.
          가드가 해시 입력에 있으므로 가드가 바뀌면 키도 바뀌어 낡은 엔트리를 덮지 않습니다.
    """
    digest = exact_cache_key(query, settings).removeprefix(EXACT_KEY_PREFIX)
    return f"{_RESPONSE_KEY_MARK}{digest}"


def response_cache_key(response_key: str) -> str:
    """`responseKey`로 응답 본문의 Redis 키를 만듭니다 (contracts/embedding.md 6절)."""
    return f"{RESPONSE_KEY_PREFIX}{response_key}"
