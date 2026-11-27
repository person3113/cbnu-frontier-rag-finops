"""
이 패키지는 LLM 프로바이더 계층입니다 — 프로바이더 SDK가 갇혀 있는 유일한 경계입니다.

상위(호출자): 이후의 응답 조립(#88) · 적재 배치(#26)
하위(협력 모듈): google-genai · openai SDK (각 어댑터 모듈 안에서만)
워크플로우 단계: 캐시 미스 -> RAG 검색 -> [LLM 호출] -> 응답 조립

NOTE: 바깥 계층은 이 `__init__`이 내보내는 이름만 씁니다. 어댑터 모듈을 직접 import하면
      SDK 의존이 계층 밖으로 새고, 그러면 ADR-004의 "어댑터 교체는 클래스 하나"가 깨집니다.
"""

from app.llm.base import LLMProvider, LLMResult, LLMUsage
from app.llm.budget import CallBudget
from app.llm.circuit import CircuitState
from app.llm.errors import (
    CallBudgetExceeded,
    CallOutcome,
    DegradedReason,
    LLMCallError,
    LLMConfigurationError,
    LLMError,
)
from app.llm.factory import SUPPORTED_PROVIDERS, build_provider
from app.llm.gemini import GeminiTokenCounter
from app.llm.router import ProviderRouter, RoutedGeneration, build_router

__all__ = [
    "SUPPORTED_PROVIDERS",
    "CallBudget",
    "CallBudgetExceeded",
    "CallOutcome",
    "CircuitState",
    "DegradedReason",
    "GeminiTokenCounter",
    "LLMCallError",
    "LLMConfigurationError",
    "LLMError",
    "LLMProvider",
    "LLMResult",
    "LLMUsage",
    "ProviderRouter",
    "RoutedGeneration",
    "build_provider",
    "build_router",
]
