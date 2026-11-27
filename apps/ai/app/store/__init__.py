"""
이 패키지는 벡터 저장소 계층입니다 — Chroma 클라이언트와 두 컬렉션 정의가 여기 하나뿐입니다.

상위(호출자): app.rag(검색) · app.cache(시맨틱 캐시) · batch(적재)
하위(협력 모듈): chromadb (app.store.chroma 안에서만)
워크플로우 단계: 임베딩 -> [컬렉션 확보] -> 벡터 적재 · 최근접 이웃 검색 -> 히트 판정 · 근거 조립

NOTE: 바깥 계층은 이 `__init__`이 내보내는 이름만 씁니다. **컬렉션을 직접 만들지 않습니다** —
      만드는 자리가 둘이 되면 `hnsw:space=cosine` 명시가 한쪽에서 빠지고, 그건
      "검색이 잘 안 맞는다" 하나로만 보입니다 (contracts/embedding.md 4절).
      그 경계는 `tests/test_store_boundary.py`가 고정합니다.
"""

from app.store.chroma import (
    COLLECTION_NAMES,
    DISTANCE_METRIC,
    EVALUATION_PREFIX,
    RAG_DOCUMENTS,
    SEMANTIC_CACHE,
    CollectionHandle,
    build_client,
    collection_configuration,
    evaluation_collection_name,
    get_client,
    get_collection,
    get_rag_documents,
    get_semantic_cache,
    recreate_collection,
)
from app.store.errors import StoreConfigurationError, StoreError, StoreUnavailableError

__all__ = [
    "COLLECTION_NAMES",
    "DISTANCE_METRIC",
    "EVALUATION_PREFIX",
    "RAG_DOCUMENTS",
    "SEMANTIC_CACHE",
    "CollectionHandle",
    "StoreConfigurationError",
    "StoreError",
    "StoreUnavailableError",
    "build_client",
    "collection_configuration",
    "evaluation_collection_name",
    "get_client",
    "get_collection",
    "get_rag_documents",
    "get_semantic_cache",
    "recreate_collection",
]
