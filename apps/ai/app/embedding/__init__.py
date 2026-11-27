"""
이 패키지는 임베딩 계층입니다 — 모델을 로드하는 코드가 저장소에서 여기 하나뿐입니다.

상위(호출자): app.main(lifespan 1회 로드) · app.cache · app.rag · batch(적재)
하위(협력 모듈): sentence-transformers (app.embedding.local 안에서만)
워크플로우 단계: 적재/질의 -> [프리픽스 · 추론 · L2 정규화] -> Chroma 적재 · 검색 · 캐시 판정

NOTE: 바깥 계층은 이 `__init__`이 내보내는 이름만 씁니다. 특히 **프리픽스 상수를 가져다
      직접 붙이지 않습니다** — 붙이는 자리는 `EmbeddingProvider` 안이고, 상수를 내보내는 건
      계약(`contracts/embedding.md` 2절)을 테스트가 단언하기 위해서입니다.
"""

from app.embedding.base import (
    DOCUMENT_PREFIX,
    KIND_PASSAGE,
    KIND_QUERY,
    QUERY_PREFIX,
    EmbeddingBackend,
    EmbeddingProvider,
)
from app.embedding.errors import (
    EmbeddingConfigurationError,
    EmbeddingContractError,
    EmbeddingError,
    EmbeddingTimeoutError,
)
from app.embedding.factory import SUPPORTED_BACKENDS, build_provider, get_embedding_provider

__all__ = [
    "DOCUMENT_PREFIX",
    "KIND_PASSAGE",
    "KIND_QUERY",
    "QUERY_PREFIX",
    "SUPPORTED_BACKENDS",
    "EmbeddingBackend",
    "EmbeddingConfigurationError",
    "EmbeddingContractError",
    "EmbeddingError",
    "EmbeddingProvider",
    "EmbeddingTimeoutError",
    "build_provider",
    "get_embedding_provider",
]
