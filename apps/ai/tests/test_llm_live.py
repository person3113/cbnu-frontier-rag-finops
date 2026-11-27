"""
이 모듈은 **실제 프로바이더 1회 호출**이 성공하는지 확인합니다 — 기본 실행에서는 건너뜁니다.

대상: app.llm.factory로 조립한 실 어댑터(#86) · app.rag.chain 추천 체인(#88)
워크플로우 단계: [실호출 검증] -> 폴백·서킷(#87) -> Spring 연동(#27)

실행 방법 (`.env`에 키가 있어야 한다 — 키는 사람이 넣고 커밋하지 않는다):

    cd apps/ai
    RUN_LIVE_LLM=1 pytest -m live -s            # 무료 티어(Gemini) 2콜
    RUN_LIVE_LLM=1 LLM_PROVIDER=openai pytest -m live -s   # 크레딧 경로 2콜

BUSINESS: **테스트당 1콜, 파일 전체 2콜**로 못 박는다. 이 파일이 루프를 돌면 무료 티어
          500 RPD와 OpenAI 크레딧을 조용히 태운다 — 상한 없이 도는 코드를 만들지 않는다는
          조항이 가장 먼저 지켜져야 할 자리가 검증 코드 자신이다 (AGENTS.md 3절).
          테스트를 늘릴 때마다 CONVENTIONS.md 6절의 콜 수도 같이 고친다.

NOTE: `pytest` 기본 실행에서 이 테스트가 도는 순간 CI가 매 PR마다 유료 API를 때리게 됩니다.
      그래서 마커와 환경변수 **둘 다** 걸어 둡니다.
"""

import asyncio
import os

import pytest

from app.llm import CallBudget, build_provider

pytestmark = pytest.mark.live

# 무료 티어 한도를 갉아먹지 않도록 짧게 유지한다. 프롬프트 내용 자체는 #28의 범위다.
_PROBE_PROMPT = "한 문장으로 대답해줘: 대전의 대표적인 실내 여행지 한 곳은?"

# 체인 실호출용 질의. 계약 예시와 같은 문장이라 응답을 문서와 나란히 놓고 볼 수 있다.
_LIVE_QUERY = "가족이랑 주말에 갈 만한 대전 실내 여행지"


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_LLM") != "1",
    reason="실호출 검증은 RUN_LIVE_LLM=1 일 때만 돈다",
)
def test_configured_provider_answers_once() -> None:
    """설정된 프로바이더로 **딱 1회** 호출해 텍스트와 사용량이 돌아오는지 확인한다."""
    provider = build_provider()

    result = asyncio.run(provider.generate(_PROBE_PROMPT, budget=CallBudget.single()))

    print(
        f"\n[live] provider={provider.name} model={result.usage.model} "
        f"inputTokens={result.usage.input_tokens} outputTokens={result.usage.output_tokens} "
        f"llmLatencyMs={result.latency_ms}\n[live] answer={result.text.strip()}"
    )

    assert result.text.strip()
    # 사용량이 비면 contracts/recommend-api.md 8절의 `meta`를 채울 수 없고,
    # 그러면 FinOps 리포트가 추정치 위에 서게 된다.
    assert result.usage.input_tokens and result.usage.input_tokens > 0
    assert result.usage.output_tokens and result.usage.output_tokens > 0


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_LLM") != "1",
    reason="실호출 검증은 RUN_LIVE_LLM=1 일 때만 돈다",
)
def test_recommendation_chain_answers_once() -> None:
    """추천 체인 전체를 **딱 1회** 실호출로 돌린다 — 검색은 여기서만 고정 fixture다.

    **일부러 `FixtureRetriever`를 넣는다.** 체인의 기본 검색은 #137에서 Chroma가 됐지만,
    이 회차가 재는 것은 LLM 실호출 경로 하나다. Chroma를 물리면 서버와 실제 모델이
    둘 다 떠 있어야 돌고, 실패했을 때 LLM 탓인지 검색 탓인지 갈리지 않는다.

    여기서 **답변 품질을 판정하지 않는다.** 근거가 fixture라 판정하면 fixture의 품질을
    재게 된다. `S-02`의 실제 검증은 프롬프트 회귀 회차(#199)와 검색 품질 평가(#70)다.
    """
    from datetime import UTC, datetime, timedelta

    from app.config import get_settings
    from app.llm import build_router
    from app.rag import FixtureRetriever, RecommendationChain

    settings = get_settings()
    chain = RecommendationChain(
        FixtureRetriever(),
        build_router(settings),
        max_items=settings.recommend_max_items,
    )
    expires_at = datetime.now(UTC) + timedelta(seconds=30)

    result = asyncio.run(chain.run(_LIVE_QUERY, expires_at=expires_at))

    assert result is not None
    meta = result.meta
    print(
        f"\n[live] outcome={result.outcome} provider={meta.provider} model={meta.model} "
        f"inputTokens={meta.input_tokens} outputTokens={meta.output_tokens} "
        f"searchLatencyMs={meta.search_latency_ms} llmLatencyMs={meta.llm_latency_ms}"
        f"\n[live] answer={result.answer}"
    )

    assert result.outcome.value == "ANSWERED", f"저하로 끝났다: {result.degraded_reason}"
    assert result.answer and result.answer.strip()
    assert 1 <= len(result.items) <= 5
