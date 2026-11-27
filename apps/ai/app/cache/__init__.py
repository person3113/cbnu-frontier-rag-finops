"""
이 패키지는 캐시 계층입니다 — L0 · L1 판정, 키 계산, miss 경로 저장이 여기 있습니다.

상위(호출자): app.api.cache(`POST /internal/cache/lookup`) · app.api.recommend(miss 경로 저장, #141)
하위(협력 모듈): app.config · app.rag.prompt(promptVersion) · app.embedding · app.store ·
               redis.asyncio
워크플로우 단계: 요청 수신 -> [L0 판정 -> L1 시맨틱 판정] -> hit면 responseKey · miss면 큐
                -> 추천 체인 -> [응답 저장] -> 다음 조회가 히트

NOTE: 공개 이름을 여기 모읍니다. 저장 경로(`writer`)는 조회와 같은 `exact_cache_key` ·
      `guard_metadata`를 **그대로** 씁니다 — 저장과 조회가 다른 코드로 해시를 만들면
      영원히 안 맞습니다.
"""

from app.cache.errors import CacheLookupError, CacheTimeoutError, CacheUnavailableError
from app.cache.keys import (
    CACHE_SCHEMA_VERSION,
    EXACT_KEY_PREFIX,
    GUARD_METADATA_KEYS,
    RESPONSE_KEY_PREFIX,
    exact_cache_key,
    guard_metadata,
    response_cache_key,
    response_key_for,
    version_guards,
)
from app.cache.lookup import CacheLookup, CacheResult, LookupOutcome, build_cache_lookup
from app.cache.normalize import QUERY_NORMALIZER_VERSION, normalize_query
from app.cache.redis_store import (
    CacheEntryStore,
    ExactCacheStore,
    RedisNodes,
    build_cache_entry_store,
    build_exact_cache_store,
)
from app.cache.semantic import (
    SemanticCacheLookup,
    SemanticOutcome,
    build_semantic_cache_lookup,
)
from app.cache.writer import CacheWriter, build_cache_writer

__all__ = [
    "CACHE_SCHEMA_VERSION",
    "EXACT_KEY_PREFIX",
    "GUARD_METADATA_KEYS",
    "QUERY_NORMALIZER_VERSION",
    "RESPONSE_KEY_PREFIX",
    "CacheEntryStore",
    "CacheLookup",
    "CacheLookupError",
    "CacheResult",
    "CacheTimeoutError",
    "CacheUnavailableError",
    "CacheWriter",
    "ExactCacheStore",
    "LookupOutcome",
    "RedisNodes",
    "SemanticCacheLookup",
    "SemanticOutcome",
    "build_cache_entry_store",
    "build_cache_lookup",
    "build_cache_writer",
    "build_exact_cache_store",
    "build_semantic_cache_lookup",
    "exact_cache_key",
    "guard_metadata",
    "normalize_query",
    "response_cache_key",
    "response_key_for",
    "version_guards",
]
