"""
이 모듈은 LLM 프로바이더 계층에서 Google Gemini 어댑터를 담당합니다 — **기본 경로**입니다.

상위(호출자): app.llm.factory
하위(협력 모듈): google-genai SDK (이 파일과 app/llm/openai.py 밖에서는 import하지 않는다)
워크플로우 단계: 캐시 미스 -> RAG 검색 -> [기본 프로바이더 호출] -> 실패 시 폴백(#87)

BUSINESS: 무료 티어가 기본값이다(ADR-004 · SPEC.md "LLM 프로바이더"). 유료 경로를 기본값으로
          두는 코드는 작성하지 않는다 — K-5(3개월 30만 원)가 평가 지표라 개발 중 실수 한 번이
          성적에 직결된다.

NOTE: 같은 Google API 키로 `gemma-4-31b`(대량 배치용, 일 약 7,900콜)도 호출된다. 모델 이름만
      바꾸면 되므로 별도 어댑터를 만들지 않는다 — 한도 표는 CONVENTIONS.md 1절에 있다.

NOTE: 이 파일에는 어댑터 말고 **토큰 카운터(`GeminiTokenCounter`)도** 있습니다(#198).
      한 파일에 둔 이유는 SDK import가 `app/llm/` 안에만 있어야 하기 때문이고
      (tests/test_llm_boundary.py), 카운터는 생성을 하지 않아 `LLMProvider`가 아닙니다.
"""

from __future__ import annotations

from google import genai
from google.genai import errors as genai_errors
from google.genai import types as genai_types

from app.llm.base import LLMProvider, LLMUsage
from app.llm.budget import CallBudget
from app.llm.errors import CallOutcome, LLMCallError, LLMConfigurationError

# 레이트리밋만 따로 분류한다. 기다리면 풀리는 실패와 프로바이더 장애를 #87이 다르게 다룬다.
_RATE_LIMIT_STATUS = 429


class GeminiProvider(LLMProvider):
    """Google AI Studio(Gemini API) 어댑터.

    모델 ID는 설정에서만 주입된다. 무료 티어 한도 표가 바뀌면 `config.py` 한 곳만 고친다.
    """

    name = "gemini"

    def __init__(
        self,
        *,
        api_key: str | None,
        model: str,
        timeout_seconds: float,
        max_output_tokens: int,
    ) -> None:
        if not api_key:
            raise LLMConfigurationError("GEMINI_API_KEY is not set")
        super().__init__(model=model, timeout_seconds=timeout_seconds)
        self._client = genai.Client(api_key=api_key)
        self._max_output_tokens = max_output_tokens

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        try:
            response = await self._client.aio.models.generate_content(
                model=self._model,
                contents=prompt,
                config=genai_types.GenerateContentConfig(
                    max_output_tokens=self._max_output_tokens,
                ),
            )
        except genai_errors.APIError as exc:
            outcome = (
                CallOutcome.RATE_LIMITED
                if getattr(exc, "code", None) == _RATE_LIMIT_STATUS
                else CallOutcome.ERROR
            )
            raise LLMCallError(f"gemini call failed: {exc}", outcome=outcome) from exc

        usage = response.usage_metadata
        return (
            response.text or "",
            LLMUsage(
                # NOTE: 응답의 `model_version`이 아니라 **요청한 모델 ID**를 싣는다. 단가 표의
                #       키가 요청 모델이고, 프로바이더가 리비전 접미사를 붙여 돌려주면
                #       회차마다 다른 키가 생겨 비용 집계가 갈라진다.
                model=self._model,
                input_tokens=getattr(usage, "prompt_token_count", None),
                output_tokens=getattr(usage, "candidates_token_count", None),
            ),
        )


class GeminiTokenCounter:
    """Gemini `count_tokens`로 **실제 토크나이저의** 토큰 수를 받는다 (#198).

    `LLMProvider`를 구현하지 않는다 — 생성을 하지 않으므로 `_invoke` 계약에 맞지 않고,
    `record_tokens` 계측에 섞이면 FinOps 리포트의 "소비한 토큰"에 재기만 한 토큰이 들어간다.

    BUSINESS: **호출 상한을 인자로 강제한다.** `count_tokens`는 토큰 과금이 없지만 요청
              한도는 먹는다. 상한 없이 돌면 밀도 측정 한 번이 그날의 무료 티어를 다 태운다
              (`AGENTS.md` 3절).

    NOTE: 이 클래스는 **측정 스크립트 전용**이다. 온라인 경로(`app.rag.chain`)는 쓰지 않는다 —
          요청마다 토큰을 세려고 왕복을 한 번 더 하면 K-3(평균 2초)를 그 왕복이 먹는다.
    """

    name = "gemini-count-tokens"

    def __init__(self, *, api_key: str | None, model: str) -> None:
        if not api_key:
            raise LLMConfigurationError("GEMINI_API_KEY is not set")
        self._client = genai.Client(api_key=api_key)
        self._model = model

    @property
    def model(self) -> str:
        """토큰을 센 모델 ID. 토크나이저가 모델마다 다르므로 리포트에 같이 남긴다."""
        return self._model

    async def count(self, text: str, *, budget: CallBudget) -> int:
        """텍스트의 토큰 수를 프로바이더에게 물어봅니다.

        Args:
            text: 셀 텍스트.
            budget: 호출 상한. 소진됐으면 **네트워크 호출 없이** 실패한다.

        Returns:
            프로바이더가 보고한 토큰 수.

        Raises:
            CallBudgetExceeded: 상한이 이미 소진됐다.
            LLMCallError: 호출이 실패했거나 프로바이더가 개수를 돌려주지 않았다.
        """
        budget.consume()
        try:
            response = await self._client.aio.models.count_tokens(model=self._model, contents=text)
        except genai_errors.APIError as exc:
            outcome = (
                CallOutcome.RATE_LIMITED
                if getattr(exc, "code", None) == _RATE_LIMIT_STATUS
                else CallOutcome.ERROR
            )
            raise LLMCallError(f"gemini count_tokens failed: {exc}", outcome=outcome) from exc

        total = getattr(response, "total_tokens", None)
        if total is None:
            # 개수가 없는 응답을 0으로 넘기면 밀도가 조용히 0 쪽으로 끌려간다. 표본에서
            # 빼는 판단은 호출자(측정 스크립트)가 해야 하므로 실패로 올린다.
            raise LLMCallError("gemini count_tokens returned no total", outcome=CallOutcome.ERROR)
        return int(total)
