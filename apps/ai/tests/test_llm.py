"""
이 모듈은 LLM 프로바이더 계층의 인터페이스·상한·계측이 실제로 동작하는지 확인합니다.

대상: app.llm.base(공통 골격) · app.llm.budget(호출 상한) · app.llm.stub · app.llm.factory
워크플로우 단계: [계층 검증] -> 폴백·서킷(#87) -> 응답 조립(#88)

NOTE: 실호출은 여기 없습니다. `tests/test_llm_live.py`가 `live` 마커로 분리돼 있고,
      기본 `pytest` 실행에서는 무료 티어 한도를 갉아먹지 않도록 건너뜁니다.
"""

import asyncio

import pytest
from prometheus_client import generate_latest

from app.config import Settings
from app.llm import (
    CallBudget,
    CallBudgetExceeded,
    CallOutcome,
    LLMCallError,
    LLMConfigurationError,
    LLMUsage,
    build_provider,
)
from app.llm.base import LLMProvider
from app.llm.stub import StubProvider


def _stub(latency_ms: int = 0) -> StubProvider:
    return StubProvider(latency_ms=latency_ms, timeout_seconds=5.0)


# ---- 인터페이스 ----


def test_stub_returns_text_and_usage_together() -> None:
    """호출 결과와 사용량이 한 반환값에 담긴다 — FinOps 리포트(K-5)의 원본이다."""
    result = asyncio.run(_stub().generate("질문", budget=CallBudget.single()))

    assert result.text
    assert result.usage.model == "stub"
    assert result.latency_ms >= 0
    # 스텁은 과금되지 않는다. 추정 토큰을 채우면 실호출 회차와 같은 표에서 집계된다.
    assert result.usage.input_tokens is None
    assert result.usage.output_tokens is None


def test_stub_reports_provider_name_used_by_the_contract() -> None:
    """`meta.provider` 어휘(contracts/recommend-api.md 8절)를 어댑터가 그대로 갖는다."""
    assert StubProvider.name == "stub"


def test_stub_delay_is_actually_applied() -> None:
    """고정 지연이 없으면 부하 테스트 arm이 LLM 없는 경로를 재게 된다."""
    result = asyncio.run(_stub(latency_ms=50).generate("질문", budget=CallBudget.single()))

    assert result.latency_ms >= 50


# ---- 호출 상한 ----


def test_budget_blocks_the_call_before_it_goes_out() -> None:
    """상한을 넘긴 호출은 **나가지 않는다.** 상한 없는 루프를 만들지 않기 위한 조항이다."""
    budget = CallBudget(max_calls=2)
    provider = _stub()

    asyncio.run(provider.generate("1", budget=budget))
    asyncio.run(provider.generate("2", budget=budget))

    with pytest.raises(CallBudgetExceeded):
        asyncio.run(provider.generate("3", budget=budget))

    assert budget.used == 2
    assert budget.remaining == 0


def test_budget_exceeded_is_not_counted_as_a_provider_failure() -> None:
    """나가지 않은 호출을 실패로 세면 프로바이더 가용성 지표가 왜곡된다."""
    before = _call_metric_value("stub", CallOutcome.ERROR)

    with pytest.raises(CallBudgetExceeded):
        asyncio.run(_stub().generate("질문", budget=CallBudget(max_calls=0)))

    assert _call_metric_value("stub", CallOutcome.ERROR) == before


def test_single_budget_allows_exactly_one_call() -> None:
    budget = CallBudget.single()

    asyncio.run(_stub().generate("질문", budget=budget))

    with pytest.raises(CallBudgetExceeded):
        asyncio.run(_stub().generate("질문", budget=budget))


# ---- 계측 ----


def _call_metric_value(provider: str, outcome: str) -> float:
    """`recommendation_llm_call_total`에서 라벨 조합 하나의 값을 읽는다."""
    from app.llm.instrumentation import _CALL_COUNTER

    return _CALL_COUNTER.labels(provider=provider, outcome=outcome)._value.get()


def test_successful_call_is_counted_per_provider_and_outcome() -> None:
    """ARCHITECTURE.md 8절 "프로바이더별 호출 수"의 실제 값이 여기서 나온다."""
    before = _call_metric_value("stub", CallOutcome.SUCCESS)

    asyncio.run(_stub().generate("질문", budget=CallBudget.single()))

    assert _call_metric_value("stub", CallOutcome.SUCCESS) == before + 1


def test_failed_call_is_counted_with_its_own_outcome() -> None:
    """실패 분류가 라벨로 남아야 #87의 서킷 판단과 리포트가 같은 값을 본다."""

    class _RateLimited(LLMProvider):
        name = "stub"

        async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
            raise LLMCallError("boom", outcome=CallOutcome.RATE_LIMITED)

    before = _call_metric_value("stub", CallOutcome.RATE_LIMITED)

    with pytest.raises(LLMCallError):
        asyncio.run(
            _RateLimited(model="stub", timeout_seconds=1.0).generate(
                "질문", budget=CallBudget.single()
            )
        )

    assert _call_metric_value("stub", CallOutcome.RATE_LIMITED) == before + 1


def test_unclassified_exception_still_reaches_the_metric() -> None:
    """어댑터가 분류하지 못한 예외도 호출 수에서 빠지면 실패율이 낙관적으로 왜곡된다."""

    class _Broken(LLMProvider):
        name = "stub"

        async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
            raise RuntimeError("sdk exploded")

    before = _call_metric_value("stub", CallOutcome.ERROR)

    with pytest.raises(LLMCallError):
        asyncio.run(
            _Broken(model="stub", timeout_seconds=1.0).generate("질문", budget=CallBudget.single())
        )

    assert _call_metric_value("stub", CallOutcome.ERROR) == before + 1


def test_timeout_is_classified_by_the_common_frame() -> None:
    """타임아웃 분류를 어댑터에 맡기면 SDK마다 다른 outcome으로 잡힌다."""

    class _Slow(LLMProvider):
        name = "stub"

        async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
            await asyncio.sleep(1.0)
            raise AssertionError("타임아웃보다 먼저 끝나면 안 된다")

    with pytest.raises(LLMCallError) as exc_info:
        asyncio.run(
            _Slow(model="stub", timeout_seconds=0.01).generate("질문", budget=CallBudget.single())
        )

    assert exc_info.value.outcome == CallOutcome.TIMEOUT


def test_token_usage_is_exposed_on_the_scrape_path() -> None:
    """토큰 카운터가 /internal/metrics와 같은 레지스트리에 올라와 있어야 한다."""

    class _Counted(LLMProvider):
        name = "stub"

        async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
            return "답변", LLMUsage(model="stub", input_tokens=11, output_tokens=7)

    asyncio.run(
        _Counted(model="stub", timeout_seconds=1.0).generate("질문", budget=CallBudget.single())
    )

    exposed = generate_latest().decode()

    assert "recommendation_llm_tokens_total" in exposed
    assert 'kind="input"' in exposed


# ---- 설정과 조립 ----


def test_default_provider_is_the_free_tier() -> None:
    """유료 API를 기본값으로 두는 코드는 작성하지 않는다 (SPEC.md "LLM 프로바이더")."""
    settings = Settings(_env_file=None)

    assert settings.llm_provider == "gemini"
    assert settings.llm_gemini_model == "gemini-3.5-flash-lite"


def test_factory_builds_the_stub_without_any_key() -> None:
    provider = build_provider("stub", settings=Settings(_env_file=None))

    assert provider.name == "stub"
    assert provider.model == "stub"


def test_factory_refuses_a_provider_without_its_key() -> None:
    """키가 없으면 조용히 다른 경로로 새지 않고 생성 시점에 막는다."""
    with pytest.raises(LLMConfigurationError):
        build_provider("gemini", settings=Settings(_env_file=None))


def test_factory_rejects_unknown_provider_names() -> None:
    with pytest.raises(LLMConfigurationError):
        build_provider("groq", settings=Settings(_env_file=None))
