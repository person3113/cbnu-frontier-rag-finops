"""측정 전용으로 AI 연산을 대신하는 고정 지연 응답을 제공합니다.

상위(호출자): app.api.recommend · app.main
하위(협력 모듈): asyncio · 추천 응답 타입 · 고정 근거 fixture · Prometheus
워크플로우 단계: 만료 확인 -> [이벤트 루프를 반납하는 대기] -> 정상 응답 · 계측
"""

import asyncio
from datetime import UTC, datetime
from time import perf_counter

from prometheus_client import Info

from app.observability.metrics import AI_FIXED_DELAY_CONFIG
from app.rag.chain import Recommendation, RecommendationMeta, RecommendationOutcome
from app.rag.fixtures import DEFAULT_FIXTURES
from app.rag.instrumentation import record_recommendation
from app.rag.prompt import PROMPT_VERSION

_CONFIG = Info(AI_FIXED_DELAY_CONFIG, "측정 전용 AI 고정 지연 적용값")


def record_fixed_delay_config(*, enabled: bool, latency_ms: int) -> None:
    """실제 적용된 모드와 대기 시간을 부하 전 스냅샷에 남깁니다."""
    _CONFIG.info({"enabled": str(enabled).lower(), "latency_ms": str(latency_ms)})


class FixedDelayChain:
    """검색 · 임베딩 · LLM 없이 고정 근거와 답변을 돌려주는 측정용 체인입니다."""

    def __init__(self, latency_ms: int) -> None:
        self._latency_ms = latency_ms

    async def run(self, query: str, *, expires_at: datetime) -> Recommendation | None:
        """만료된 요청은 버리고, 유효한 요청은 비차단 대기 후 정상 형태로 반환합니다."""
        if datetime.now(UTC) >= expires_at:
            return None
        started = perf_counter()
        await asyncio.sleep(self._latency_ms / 1000)
        result = Recommendation(
            outcome=RecommendationOutcome.ANSWERED,
            answer="스텁 응답입니다. 실제 AI 연산이 아닙니다.",
            items=DEFAULT_FIXTURES[:3],
            degraded_reason=None,
            meta=RecommendationMeta(
                provider="stub",
                model="ai-fixed-delay",
                input_tokens=None,
                output_tokens=None,
                prompt_version=PROMPT_VERSION,
                fallback_used=False,
                retrieved_count=0,
                search_latency_ms=0,
                llm_latency_ms=None,
            ),
        )
        record_recommendation(result.outcome, duration_seconds=perf_counter() - started)
        return result
