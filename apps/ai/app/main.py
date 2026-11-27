"""
이 모듈은 FastAPI 애플리케이션의 진입점으로, 라우터 등록과 기동 수명주기를 담당합니다.

상위(호출자): uvicorn (Dockerfile CMD)
하위(협력 모듈): app.api.health, app.api.cache, app.api.recommend, app.api.errors,
                app.api.fault_injection(장애 주입 스위치 · 회차 스냅샷),
                app.observability.router, app.embedding(모델 1회 로드,
                적용된 arm 설정 1회), app.llm.instrumentation(적용된 arm 설정 1회)
워크플로우 단계: [앱 조립·기동] -> 캐시 조회 -> RAG 검색 -> LLM 호출 -> 응답

NOTE: **적용된 LLM·임베딩 arm 설정을 기동 시점에 남깁니다**(#175 · #177). 부하 회차의 스냅샷은
      부하를 걸기 *전에* 뜨는데, 호출 카운터는 첫 호출 뒤에야 생기므로 그 시점엔 무슨
      프로바이더·백엔드로 떴는지가 어디에도 없습니다. 이 자리가 아니면 `_docs/reports/raw/`의
      원본만 보고 회차 조건을 되짚을 수 없습니다(ARCHITECTURE.md 8절).

NOTE: `EmbeddingProvider`를 lifespan에서 **1회** 로드합니다(ARCHITECTURE.md 2절·5절,
      ADR-013 결정 3번). 요청마다 로드하는 경로를 만들지 않으려면 로드 지점이 여기여야 합니다.
      측정 전용 AI 고정 지연 모드(#473)에서는 모델 수명주기 전체를 생략합니다.

NOTE: **모델 로드에 실패하면 기동이 실패합니다.** 임베딩 없이 뜬 서버는 캐시 조회도 RAG
      검색도 못 하는데, `/health`만 200을 내면 그 상태가 배포에서 정상으로 보입니다.
      첫 기동은 Hugging Face에서 내려받으므로 네트워크가 없으면 여기서 멈춥니다 —
      캐시 경로가 `EMBEDDING_CACHE_DIR`로 열려 있는 이유입니다.

NOTE: **장애 주입은 기본이 꺼짐이고, 켜졌을 때만 미들웨어가 붙습니다**(#204).
      `install_fault_injection`이 `none`에서 아무것도 달지 않으므로, 기본 구성의 요청 경로에는
      주입 코드가 한 줄도 없습니다. 설정 자체는 모드와 무관하게 스냅샷으로 남깁니다 —
      "그 회차는 꺼져 있었다"가 켜져 있었다는 사실과 같은 값어치입니다.

NOTE: 오류 핸들러를 앱 조립 시점에 답니다. FastAPI 기본값 `422`를 계약이 정한 `400` 본문으로
      바꾸는 자리가 한 곳이어야 "계약 위반 수"가 리포트에서 한 줄로 나옵니다(#85 10절).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.cache import router as cache_router
from app.api.errors import register_error_handlers
from app.api.fault_injection import install_fault_injection, record_fault_injection_config
from app.api.fixed_delay import record_fixed_delay_config
from app.api.health import router as health_router
from app.api.recommend import router as recommend_router
from app.cache.instrumentation import record_write_config
from app.config import get_settings
from app.embedding import get_embedding_provider
from app.embedding.instrumentation import record_embedding_config
from app.llm.instrumentation import record_provider_config
from app.observability.router import router as metrics_router
from app.rag.instrumentation import record_retrieval_config


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """기동 시 적용된 arm 설정을 남기고 임베딩 모델을 올린 뒤, 종료 시 워커와 모델을 놓습니다."""
    settings = get_settings()
    record_provider_config(settings.llm_provider, stub_latency_ms=settings.llm_stub_latency_ms)
    record_embedding_config(
        settings.embedding_backend, max_concurrency=settings.embedding_max_concurrency
    )
    record_fault_injection_config(settings)
    # 큐 회차(#35)가 움직이는 두 스위치다. compose가 넘기지 않아 `.env`가 조용히 무시된 적이
    # 있어(#119) 적용값을 부하 전 스냅샷에서 확인한다(#334).
    record_retrieval_config(settings.retrieval_max_distance)
    record_write_config(settings.cache_write_enabled and not settings.ai_fixed_delay_enabled)
    record_fixed_delay_config(
        enabled=settings.ai_fixed_delay_enabled, latency_ms=settings.ai_fixed_delay_ms
    )

    if settings.ai_fixed_delay_enabled:
        yield
        return

    provider = get_embedding_provider()
    await provider.startup()
    try:
        yield
    finally:
        await provider.shutdown()


app = FastAPI(
    title="frontier-ai",
    description="공공데이터 RAG 추천 — 캐시 조회 · RAG · LLM 프로바이더",
    version="0.1.0",
    lifespan=lifespan,
)

# 라우터보다 먼저 단다. 미들웨어는 등록 순서와 무관하게 라우팅 앞에 서지만, 모드가 어휘에
# 없으면 여기서 `ValueError`로 기동이 멈춰야 한다 — 오타 하나로 무주입 회차를 돌리지 않는다.
install_fault_injection(app, get_settings())

app.include_router(health_router)
app.include_router(cache_router)
app.include_router(recommend_router)
app.include_router(metrics_router)

register_error_handlers(app)
