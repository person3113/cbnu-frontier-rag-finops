"""
이 모듈은 LLM 프로바이더 계층의 인터페이스와 공통 호출 골격을 정의합니다.

상위(호출자): app.llm.factory(생성) · app.llm.router(호출), 이후의 응답 조립(#88)
하위(협력 모듈): app.llm.budget(호출 상한) · app.llm.errors(실패 어휘) ·
                app.llm.instrumentation(계측)
워크플로우 단계: 캐시 미스 -> RAG 검색 -> [LLM 호출] -> 응답 조립

NOTE: 어댑터는 `_invoke` 하나만 구현합니다. 상한 검사 · 타임아웃 · 계측은 `generate`가
      전부 처리하므로, 어댑터를 추가해도 이 셋이 빠질 수 없습니다
      (ARCHITECTURE.md 6절 "어댑터 추가는 클래스 하나로 끝나야 한다").

NOTE: `name` 값(`gemini` · `openai` · `stub`)은 그대로 응답 `meta.provider`와 메트릭 라벨이
      됩니다. contracts/recommend-api.md 8절이 고정한 어휘라 임의로 바꾸지 않습니다.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from time import perf_counter
from typing import ClassVar

from app.llm.budget import CallBudget
from app.llm.errors import CallOutcome, LLMCallError
from app.llm.instrumentation import record_call, record_tokens


@dataclass(frozen=True)
class LLMUsage:
    """호출 1건의 사용량. FinOps 리포트(K-5)가 단가를 곱하는 원본이다.

    Attributes:
        model: 호출에 쓴 모델 ID. 단가 환산의 키라 프로바이더 이름만으로는 부족하다.
        input_tokens: 프로바이더가 보고한 입력 토큰. 보고하지 않으면 `None`.
        output_tokens: 프로바이더가 보고한 출력 토큰. 보고하지 않으면 `None`.
    """

    model: str
    input_tokens: int | None
    output_tokens: int | None


@dataclass(frozen=True)
class LLMResult:
    """호출 결과. 생성 텍스트와 사용량을 **한 값으로** 돌려준다.

    NOTE: 사용량을 반환값에서 빼고 로그로만 흘리면 응답 `meta`(contracts 8절)를 채울 수
          없다. 그 순간 FinOps 리포트의 원본이 사라지므로 두 값을 분리하지 않는다.
    """

    text: str
    usage: LLMUsage
    latency_ms: int


class LLMProvider(ABC):
    """LLM 프로바이더 어댑터의 공통 계약.

    구현체는 `_invoke` 하나만 채운다. 호출 상한 · 타임아웃 · 계측은 `generate`에 있다.
    부하 테스트용 스텁도 이 계약을 구현한다 — 스텁이 예외 경로면 #35의 arm 비교가
    다른 코드를 재게 된다(ARCHITECTURE.md 2절).
    """

    name: ClassVar[str]

    def __init__(self, *, model: str, timeout_seconds: float) -> None:
        self._model = model
        self._timeout_seconds = timeout_seconds

    @property
    def model(self) -> str:
        """이 어댑터가 호출할 모델 ID. 설정에서 주입된 값 그대로다."""
        return self._model

    async def generate(self, prompt: str, *, budget: CallBudget) -> LLMResult:
        """LLM 호출 1건을 수행합니다 — 생성 단계의 유일한 진입점입니다.

        `budget`이 선택 인자가 아닌 이유는 상한 없이 도는 코드를 만들지 않기 위해서다
        (`AGENTS.md` 3절 · `CONVENTIONS.md` 1절). 단건 호출은 `CallBudget.single()`을 쓴다.

        Args:
            prompt: 프로바이더에 그대로 보낼 프롬프트. 내용 구성은 #28의 책임이다.
            budget: 호출 상한. 소진됐으면 **네트워크 호출 없이** 실패한다.

        Returns:
            생성 텍스트와 사용량(`LLMUsage`), 그리고 호출 지연.

        Raises:
            CallBudgetExceeded: 상한이 이미 소진됐다. 호출은 나가지 않았다.
            LLMCallError: 프로바이더 호출이 실패했다. `outcome`에 분류가 담긴다.
        """
        budget.consume()

        started = perf_counter()
        try:
            text, usage = await asyncio.wait_for(
                self._invoke(prompt), timeout=self._timeout_seconds
            )
        except TimeoutError as exc:
            # 타임아웃을 어댑터별로 걸지 않고 여기서 한 번에 건다. SDK마다 타임아웃 예외가
            # 달라서, 어댑터에 맡기면 같은 상황이 프로바이더에 따라 다른 outcome으로 잡힌다.
            record_call(self.name, CallOutcome.TIMEOUT)
            raise LLMCallError(
                f"{self.name} call timed out after {self._timeout_seconds}s",
                outcome=CallOutcome.TIMEOUT,
            ) from exc
        except LLMCallError as exc:
            record_call(self.name, exc.outcome)
            raise
        except Exception as exc:
            # 어댑터가 분류하지 못한 예외도 계측에서 빠지면 안 된다 — 프로바이더별 호출 수가
            # 실제보다 작게 잡히면 FinOps 리포트의 실패율이 낙관적으로 왜곡된다.
            record_call(self.name, CallOutcome.ERROR)
            raise LLMCallError(f"{self.name} call failed: {exc}") from exc

        record_call(self.name, CallOutcome.SUCCESS)
        record_tokens(
            self.name,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
        )
        return LLMResult(
            text=text,
            usage=usage,
            latency_ms=int((perf_counter() - started) * 1000),
        )

    @abstractmethod
    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        """프로바이더 SDK를 실제로 호출합니다. 어댑터가 구현하는 유일한 지점입니다.

        Returns:
            생성 텍스트와 사용량.

        Raises:
            LLMCallError: SDK 예외를 `CallOutcome`으로 분류해 올린다.
        """
        raise NotImplementedError
