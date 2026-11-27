"""
이 모듈은 LLM 프로바이더 계층에서 **기본 -> 폴백 -> 저하**의 정적 호출 경로를 담당합니다.

상위(호출자): 이후의 응답 조립(#88) · 추천 엔드포인트
하위(협력 모듈): app.llm.factory(어댑터 조립) · app.llm.circuit(프로바이더별 서킷) ·
                app.llm.instrumentation(폴백 · 서킷 전이 계측)
워크플로우 단계: 캐시 미스 -> RAG 검색 -> [프로바이더 라우팅] -> 응답 조립

BUSINESS: 우선순위는 **정적이다** — 무료 기본 -> 크레딧 폴백(ADR-004 결정 2번).
          쿼리 복잡도 기반 라우팅(#48)은 이 기준선을 측정한 뒤에 붙인다. 기준선 없이 넣으면
          개선 폭을 설명할 수 없다.

NOTE: **이 계층은 호출자에게 예외를 던지지 않습니다.** 전부 실패하면 `AI_PATH_FAILED` 저하로
      돌려줍니다(`S-04` · ADR-007). 벡터 검색 결과는 이미 호출자 손에 있으므로 버리지 않는
      것이 이 계층의 격리 경계입니다(ARCHITECTURE.md 6절 ④).

NOTE: 저하 응답 수(`recommendation_degraded`)는 여기서 세지 않습니다. 그 측정 지점은
      **응답 조립 지점**이고(ARCHITECTURE.md 8절), 사유 셋 중 둘은 애초에 이 계층에
      도달하지 못한 요청입니다. 여기서 같이 세면 #37의 표에서 한 사건이 두 번 잡힙니다.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from time import monotonic

from app.config import Settings, get_settings
from app.llm.base import LLMProvider, LLMResult
from app.llm.budget import CallBudget
from app.llm.circuit import CircuitBreaker
from app.llm.errors import CallBudgetExceeded, DegradedReason, LLMCallError, LLMConfigurationError
from app.llm.factory import build_provider
from app.llm.instrumentation import record_circuit_transition, record_fallback

logger = logging.getLogger(__name__)

# BUSINESS: 폴백은 크레딧 경로 하나뿐이다(ADR-004). 기본 프로바이더가 이미 이 값이거나
#           부하 테스트용 스텁이면 체인은 1개다 — 스텁 회차에 유료 폴백을 붙이면
#           실호출이 새어 나가고, 그 순간 K-5가 깨진다.
FALLBACK_PROVIDER = "openai"
LOAD_TEST_PROVIDER = "stub"


@dataclass(frozen=True)
class RoutedGeneration:
    """라우팅 1회의 결과. **캐시 저장 가능 여부가 이 값에서 갈린다.**

    Attributes:
        provider: 답변을 만든 프로바이더 이름. 전부 실패했으면 `None`
            (`contracts/recommend-api.md` 8절 `meta.provider`).
        result: 생성 결과(텍스트 · 사용량 · 지연). 저하면 `None`.
        fallback_used: 기본 프로바이더를 지나 다음 프로바이더까지 갔는가(8절 `meta.fallbackUsed`).
        degraded_reason: 저하 사유. 정상이면 `None`.
    """

    provider: str | None
    result: LLMResult | None
    fallback_used: bool
    degraded_reason: DegradedReason | None

    @property
    def degraded(self) -> bool:
        return self.degraded_reason is not None

    @property
    def cacheable(self) -> bool:
        """캐시에 저장해도 되는 결과인가 — 저장 주체(#31)가 이 값 하나로 판정한다.

        저하 응답을 저장하면 장애가 지나간 뒤에도 답변 없는 응답이 TTL 만료까지 히트로
        계속 나온다. 일시적 장애가 지속적 품질 저하로 굳는 지점이다(ADR-007 제약 1번).
        """
        return not self.degraded


class ProviderRouter:
    """프로바이더 체인을 정적 우선순위로 훑고, 전부 실패하면 저하로 끝낸다.

    프로바이더마다 서킷을 하나씩 갖는다. 한 프로바이더의 장애가 다른 프로바이더의 판정에
    섞이면 "무료가 죽어서 폴백을 썼다"를 리포트에서 재구성할 수 없다.
    """

    def __init__(
        self,
        providers: Sequence[LLMProvider],
        *,
        failure_threshold: int,
        reset_seconds: float,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._providers = tuple(providers)
        self._breakers = {
            provider.name: CircuitBreaker(
                provider=provider.name,
                failure_threshold=failure_threshold,
                reset_seconds=reset_seconds,
                clock=clock,
                on_transition=record_circuit_transition,
            )
            for provider in self._providers
        }

    def new_budget(self) -> CallBudget:
        """이 경로 1회가 쓸 수 있는 호출 상한을 만듭니다 — 체인 길이만큼입니다.

        `CallBudget.single()`을 그대로 쓰면 기본 프로바이더가 상한을 소진해 **폴백이
        호출조차 되지 않는다.** 폴백이 있다는 사실이 상한에 반영돼 있어야 한다.

        Returns:
            프로바이더 수만큼의 호출을 허용하는 예산.
        """
        return CallBudget(max_calls=len(self._providers))

    async def route(self, prompt: str, *, budget: CallBudget) -> RoutedGeneration:
        """생성 단계를 수행합니다 — 기본 -> 폴백 -> 저하 순으로 한 번만 훑습니다.

        같은 프로바이더를 재시도하지 않는다. 재시도는 큐 계층의 책임이고
        (`contracts/queue.md` 5절), 여기서 또 돌면 한 요청이 상한을 두 배로 태운다.

        Args:
            prompt: 프로바이더에 그대로 보낼 프롬프트. 내용 구성은 #28의 책임이다.
            budget: 이 요청의 호출 상한. `new_budget()`이 체인 길이에 맞춰 만들어 준다.

        Returns:
            생성에 성공했으면 결과가 담긴 `RoutedGeneration`, 전부 실패했으면
            `degraded_reason = AI_PATH_FAILED`인 저하 결과. **예외를 던지지 않는다.**
        """
        went_to_fallback = False

        for index, provider in enumerate(self._providers):
            if index > 0:
                went_to_fallback = True

            breaker = self._breakers[provider.name]
            if not breaker.allows_call():
                # 서킷이 열려 있으면 호출을 내보내지 않는다. 이 건너뛰기가 곧 폴백이다.
                continue

            try:
                result = await provider.generate(prompt, budget=budget)
            except CallBudgetExceeded:
                # 호출이 나가지 않았으므로 프로바이더 실패가 아니다 — 서킷을 건드리지 않는다.
                # 남은 상한이 없으니 다음 프로바이더도 호출할 수 없어 여기서 끝낸다.
                logger.warning("call budget exhausted before %s; degrading", provider.name)
                break
            except LLMCallError:
                # 분류(rate limit · 타임아웃 · 5xx)는 이미 `record_call`이 outcome 라벨로 셌다.
                breaker.record_failure()
                continue

            breaker.record_success()
            if went_to_fallback:
                record_fallback(provider.name)
            return RoutedGeneration(
                provider=provider.name,
                result=result,
                fallback_used=went_to_fallback,
                degraded_reason=None,
            )

        return RoutedGeneration(
            provider=None,
            result=None,
            fallback_used=went_to_fallback,
            degraded_reason=DegradedReason.AI_PATH_FAILED,
        )


def build_router(settings: Settings | None = None) -> ProviderRouter:
    """설정에 맞는 프로바이더 체인을 조립합니다 — 라우터의 유일한 생성 지점입니다.

    키가 없는 프로바이더는 **체인에서 빠진다.** 둘 다 없으면 체인이 비고 모든 요청이 저하로
    끝나는데, 그게 키 없이 뜬 서버의 정상 동작이다(`config.py` · ADR-007).

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        기본 -> 폴백 순으로 정렬된 `ProviderRouter`.
    """
    resolved = settings or get_settings()

    providers: list[LLMProvider] = []
    for name in _chain_names(resolved):
        try:
            providers.append(build_provider(name, settings=resolved))
        except LLMConfigurationError as exc:
            # 조용히 빠지면 "폴백이 왜 안 붙었나"를 장애 중에 알아내야 한다.
            logger.warning("provider %s is not available and left out of the chain: %s", name, exc)

    return ProviderRouter(
        providers,
        failure_threshold=resolved.llm_circuit_failure_threshold,
        reset_seconds=resolved.llm_circuit_reset_seconds,
    )


def _chain_names(settings: Settings) -> tuple[str, ...]:
    """호출 순서를 정합니다. 기본은 설정값, 그 뒤가 크레딧 폴백입니다."""
    primary = settings.llm_provider
    if primary in (FALLBACK_PROVIDER, LOAD_TEST_PROVIDER):
        return (primary,)
    return (primary, FALLBACK_PROVIDER)
