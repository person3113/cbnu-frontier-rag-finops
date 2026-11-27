"""
이 모듈은 설정값 하나로 임베딩 백엔드를 고르고, 프로세스당 하나뿐인 provider를 보관합니다.

상위(호출자): app.main(lifespan) · app.cache · app.rag · batch(적재)
하위(협력 모듈): app.config(모델·리비전·상한), app.embedding.local · stub
워크플로우 단계: 기동 -> [provider 조립 · 보관] -> 모든 계층이 같은 인스턴스를 받아 쓴다

NOTE: `lru_cache`가 "프로세스당 1개"를 강제합니다. 계층마다 `EmbeddingProvider()`를 새로
      만들면 모델이 여러 벌 상주해 7절의 메모리 산정이 무너지고, 무엇보다 **적재와 검색이
      다른 인스턴스를 지나게 됩니다** (ADR-013 결정 3번).

NOTE: 외부 임베딩 API는 이 표에 올라오지 않습니다 (ADR-013 결정 1번). `stub`이 있는 건
      대안 경로여서가 아니라 부하 테스트에서 임베딩 계층을 고정하기 위해서입니다.
"""

from __future__ import annotations

from functools import lru_cache

from app.config import Settings, get_settings
from app.embedding.base import EmbeddingProvider
from app.embedding.errors import EmbeddingConfigurationError
from app.embedding.local import LocalEmbeddingBackend
from app.embedding.stub import StubEmbeddingBackend

SUPPORTED_BACKENDS = ("local", "stub")


def build_provider(name: str | None = None, settings: Settings | None = None) -> EmbeddingProvider:
    """설정에 맞는 provider를 조립합니다 — 모델은 아직 로드하지 않습니다.

    Args:
        name: 백엔드 이름. 생략하면 설정의 `EMBEDDING_BACKEND`(기본 `local`)를 쓴다.
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        아직 로드되지 않은 `EmbeddingProvider`. 로드는 `startup()` 또는 `load()`가 한다.

    Raises:
        EmbeddingConfigurationError: 모르는 백엔드 이름이다.
    """
    resolved = settings or get_settings()
    backend_name = name or resolved.embedding_backend

    if backend_name == "local":
        backend = LocalEmbeddingBackend(
            model=resolved.embedding_model,
            revision=resolved.embedding_revision,
            batch_size=resolved.embedding_batch_size,
            cache_dir=resolved.embedding_cache_dir,
        )
    elif backend_name == "stub":
        backend = StubEmbeddingBackend(dimension=resolved.embedding_dimension)
    else:
        raise EmbeddingConfigurationError(
            f"unknown embedding backend {backend_name!r}; "
            f"supported: {', '.join(SUPPORTED_BACKENDS)}"
        )

    return EmbeddingProvider(
        backend,
        dimension=resolved.embedding_dimension,
        max_concurrency=resolved.embedding_max_concurrency,
        timeout_seconds=resolved.embedding_timeout_seconds,
        query_memo_size=resolved.embedding_query_memo_size,
        query_memo_ttl_seconds=resolved.embedding_query_memo_ttl_seconds,
    )


@lru_cache
def get_embedding_provider() -> EmbeddingProvider:
    """프로세스에 하나뿐인 provider를 반환합니다 — 적재·검색·캐시가 같은 인스턴스를 씁니다."""
    return build_provider()
