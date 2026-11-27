"""
이 모듈은 프로바이더 라우터의 폴백 · 서킷 · 저하 경로를 **장애 주입으로** 확인합니다.

대상: app.llm.router(정적 우선순위) · app.llm.circuit(서킷) · app.llm.instrumentation(계측)
워크플로우 단계: [라우팅 검증] -> 응답 조립(#88) -> 장애 격리 리포트(#37)

NOTE: 장애는 전부 목으로 주입합니다. 서킷을 열려고 실제 rate limit을 때리지 않습니다 —
      무료 티어 한도(500 RPD)와 크레딧을 검증에 태우지 않는 것이 CONVENTIONS.md 6절의 규칙입니다.
"""

import asyncio

from app.config import Settings
from app.llm import (
    CallBudget,
    CallOutcome,
    CircuitState,
    DegradedReason,
    LLMCallError,
    LLMProvider,
    LLMUsage,
    ProviderRouter,
    build_router,
)
from app.llm.circuit import CircuitBreaker

# ---- 장애 주입용 프로바이더 ----


class _Answering(LLMProvider):
    """항상 성공하는 프로바이더. 호출 횟수를 세어 "호출되지 않았다"를 검증한다."""

    def __init__(self, name: str) -> None:
        super().__init__(model=name, timeout_seconds=1.0)
        self.name = name
        self.calls = 0

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        self.calls += 1
        return "답변", LLMUsage(model=self._model, input_tokens=10, output_tokens=5)


class _Failing(LLMProvider):
    def __init__(self, name: str, outcome: CallOutcome = CallOutcome.RATE_LIMITED) -> None:
        super().__init__(model=name, timeout_seconds=1.0)
        self.name = name
        self.calls = 0
        self._outcome = outcome

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        self.calls += 1
        raise LLMCallError(f"{self.name} is down", outcome=self._outcome)


class _Clock:
    """테스트가 손으로 미는 시계. 복구 시간을 실제로 기다리지 않는다."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _router(*providers: LLMProvider, threshold: int = 2, reset: float = 30.0, clock=None):
    return ProviderRouter(
        providers,
        failure_threshold=threshold,
        reset_seconds=reset,
        clock=clock or (lambda: 0.0),
    )


def _route(router: ProviderRouter, prompt: str = "질문"):
    return asyncio.run(router.route(prompt, budget=router.new_budget()))


# ---- 폴백 ----


def test_primary_failure_falls_through_to_the_fallback() -> None:
    """① 기본이 실패하면 폴백이 답변을 만든다 (ARCHITECTURE.md 6절 ②->③)."""
    primary, fallback = _Failing("gemini"), _Answering("openai")

    routed = _route(_router(primary, fallback))

    assert routed.provider == "openai"
    assert routed.fallback_used is True
    assert routed.degraded is False
    assert primary.calls == 1 and fallback.calls == 1


def test_healthy_primary_never_reaches_the_paid_fallback() -> None:
    """기본이 살아 있으면 크레딧 경로를 건드리지 않는다 — 정적 우선순위의 실제 효과다."""
    primary, fallback = _Answering("gemini"), _Answering("openai")

    routed = _route(_router(primary, fallback))

    assert routed.provider == "gemini"
    assert routed.fallback_used is False
    assert fallback.calls == 0


def test_budget_is_sized_for_the_whole_chain() -> None:
    """단건 예산이면 기본이 상한을 다 쓰고 폴백이 호출되지 못한다."""
    router = _router(_Failing("gemini"), _Answering("openai"))

    assert router.new_budget().max_calls == 2


# ---- 저하 ----


def test_every_provider_down_ends_in_a_degraded_result() -> None:
    """② 둘 다 실패하면 저하로 끝난다. 예외를 위로 던져 요청을 실패시키지 않는다(S-04)."""
    routed = _route(_router(_Failing("gemini"), _Failing("openai")))

    assert routed.degraded is True
    assert routed.degraded_reason is DegradedReason.AI_PATH_FAILED
    assert routed.provider is None
    assert routed.result is None


def test_degraded_result_is_marked_as_not_cacheable() -> None:
    """저장 주체(#31)가 이 값으로 판정한다 — 안 그러면 일시적 장애가 TTL 동안 굳는다(ADR-007)."""
    degraded = _route(_router(_Failing("gemini")))
    answered = _route(_router(_Answering("gemini")))

    assert degraded.cacheable is False
    assert answered.cacheable is True


def test_exhausted_budget_degrades_instead_of_raising() -> None:
    """상한 소진도 저하로 끝난다. 호출자가 두 갈래 실패 경로를 유지하지 않게 한다."""
    router = _router(_Answering("gemini"), _Answering("openai"))

    routed = asyncio.run(router.route("질문", budget=CallBudget(max_calls=0)))

    assert routed.degraded_reason is DegradedReason.AI_PATH_FAILED


def test_empty_chain_degrades() -> None:
    """키가 하나도 없는 서버의 정상 동작이다 — 기동은 되고 모든 요청이 저하로 끝난다."""
    routed = _route(_router())

    assert routed.degraded_reason is DegradedReason.AI_PATH_FAILED


# ---- 서킷 브레이커 ----


def test_open_circuit_stops_calling_the_failed_provider() -> None:
    """③ 서킷이 열린 뒤에는 기본을 호출하지 않는다."""
    primary, fallback = _Failing("gemini"), _Answering("openai")
    router = _router(primary, fallback, threshold=2)

    _route(router)
    _route(router)
    assert primary.calls == 2

    _route(router)

    assert primary.calls == 2, "서킷이 열렸는데도 호출이 나갔다"
    assert fallback.calls == 3


def test_circuit_probes_once_after_the_reset_window() -> None:
    """복구 시간이 지나면 프로브 1회를 허용하고, 성공하면 기본 경로로 돌아온다."""
    clock = _Clock()
    breaker = CircuitBreaker(
        provider="gemini", failure_threshold=2, reset_seconds=30.0, clock=clock
    )

    breaker.record_failure()
    breaker.record_failure()
    assert breaker.state is CircuitState.OPEN
    assert breaker.allows_call() is False

    clock.now = 30.0
    assert breaker.allows_call() is True
    assert breaker.state is CircuitState.HALF_OPEN

    breaker.record_success()
    assert breaker.state is CircuitState.CLOSED


def test_failed_probe_reopens_without_waiting_for_the_threshold() -> None:
    """프로브가 실패했다는 건 장애가 안 끝났다는 뜻이다. 임계값만큼 더 때리지 않는다."""
    clock = _Clock()
    breaker = CircuitBreaker(
        provider="gemini", failure_threshold=3, reset_seconds=10.0, clock=clock
    )

    for _ in range(3):
        breaker.record_failure()
    clock.now = 10.0
    breaker.allows_call()

    breaker.record_failure()

    assert breaker.state is CircuitState.OPEN


def test_budget_exhaustion_does_not_open_the_circuit() -> None:
    """나가지 않은 호출은 프로바이더 실패가 아니다 — 세면 가용성 지표가 왜곡된다."""
    primary = _Answering("gemini")
    router = _router(primary, threshold=1)

    asyncio.run(router.route("질문", budget=CallBudget(max_calls=0)))
    routed = _route(router)

    assert routed.provider == "gemini"


# ---- 계측 ----


def _counter_value(counter, **labels) -> float:
    return counter.labels(**labels)._value.get()


def test_fallback_and_circuit_transitions_are_measured() -> None:
    """ARCHITECTURE.md 8절 "폴백 발생 수 · 서킷 상태 전이"의 실제 값이 여기서 나온다."""
    from app.llm.instrumentation import _CIRCUIT_TRANSITION_COUNTER, _FALLBACK_COUNTER

    before_fallback = _counter_value(_FALLBACK_COUNTER, provider="openai")
    before_open = _counter_value(_CIRCUIT_TRANSITION_COUNTER, provider="gemini", state="open")

    router = _router(_Failing("gemini"), _Answering("openai"), threshold=1)
    _route(router)

    assert _counter_value(_FALLBACK_COUNTER, provider="openai") == before_fallback + 1
    assert (
        _counter_value(_CIRCUIT_TRANSITION_COUNTER, provider="gemini", state="open")
        == before_open + 1
    )


# ---- 체인 조립 ----


def test_load_test_chain_has_no_paid_fallback() -> None:
    """스텁도 라우터를 지나가되(#35), 그 회차에 유료 폴백이 붙으면 실호출이 새어 나간다."""
    # 지연 0으로 둔다 — 여기서 재는 건 체인 구성이지 스텁의 고정 지연이 아니다.
    router = build_router(Settings(_env_file=None, llm_provider="stub", llm_stub_latency_ms=0))

    routed = _route(router)

    assert routed.provider == "stub"
    assert router.new_budget().max_calls == 1


def test_providers_without_a_key_are_left_out_of_the_chain() -> None:
    """키가 없으면 체인이 비고 모든 요청이 저하로 끝난다 — 키 없이 뜬 서버의 정상 동작이다."""
    router = build_router(Settings(_env_file=None))

    assert _route(router).degraded_reason is DegradedReason.AI_PATH_FAILED
