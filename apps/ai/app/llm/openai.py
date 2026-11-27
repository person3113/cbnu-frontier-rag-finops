"""
이 모듈은 LLM 프로바이더 계층에서 OpenAI 어댑터를 담당합니다 — **폴백 경로**입니다.

상위(호출자): app.llm.factory
하위(협력 모듈): openai SDK (이 파일과 app/llm/gemini.py 밖에서는 import하지 않는다)
워크플로우 단계: 기본 프로바이더(Gemini) 실패 -> [폴백 호출] -> 실패 시 저하 응답(#88)

BUSINESS: **기본값으로 두지 않는다.** 설정(`LLM_PROVIDER=openai`)으로만 켜지는 경로다
          (ADR-004 · SPEC.md "LLM 프로바이더"). 크레딧 $99.88은 2026-12-01에 만료되므로
          10~11월 품질 비교에 쓰고, 12월 측정은 크레딧 없음을 전제로 설계한다.

NOTE: 폴백 **판단**(서킷 브레이커)은 여기 없다. 이 파일은 어댑터까지고, 언제 이쪽으로
      넘길지는 #87이 정한다(ARCHITECTURE.md 6절).
"""

from __future__ import annotations

import openai
from openai import AsyncOpenAI

from app.llm.base import LLMProvider, LLMUsage
from app.llm.errors import CallOutcome, LLMCallError, LLMConfigurationError

# gpt-5 계열은 추론 토큰도 `max_output_tokens`에 포함된다. 답변 상한이 400토큰(S-01)이라
# 추론에 예산을 크게 내주면 본문이 잘려서 돌아온다. 그래서 추론 강도를 최소로 고정한다.
_REASONING_EFFORT = "minimal"


class OpenAIProvider(LLMProvider):
    """OpenAI Responses API 어댑터.

    모델 ID는 설정에서만 주입된다. 저비용 경로(`gpt-5-nano`)로 바꾸는 것도 설정 변경이다.
    """

    name = "openai"

    def __init__(
        self,
        *,
        api_key: str | None,
        model: str,
        timeout_seconds: float,
        max_output_tokens: int,
    ) -> None:
        if not api_key:
            raise LLMConfigurationError("OPENAI_API_KEY is not set")
        super().__init__(model=model, timeout_seconds=timeout_seconds)
        # max_retries=0: 재시도 정책은 이 계층이 소유하지 않는다. SDK가 조용히 3번 때리면
        # 프로바이더별 호출 수 메트릭과 실제 과금 건수가 어긋난다(ARCHITECTURE.md 8절).
        self._client = AsyncOpenAI(api_key=api_key, max_retries=0)
        self._max_output_tokens = max_output_tokens

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        try:
            response = await self._client.responses.create(
                model=self._model,
                input=prompt,
                max_output_tokens=self._max_output_tokens,
                reasoning={"effort": _REASONING_EFFORT},
            )
        except openai.RateLimitError as exc:
            raise LLMCallError(
                f"openai call rate limited: {exc}", outcome=CallOutcome.RATE_LIMITED
            ) from exc
        except openai.APITimeoutError as exc:
            raise LLMCallError(
                f"openai call timed out: {exc}", outcome=CallOutcome.TIMEOUT
            ) from exc
        except openai.OpenAIError as exc:
            raise LLMCallError(f"openai call failed: {exc}", outcome=CallOutcome.ERROR) from exc

        usage = response.usage
        return (
            response.output_text or "",
            LLMUsage(
                model=self._model,
                input_tokens=getattr(usage, "input_tokens", None),
                output_tokens=getattr(usage, "output_tokens", None),
            ),
        )
