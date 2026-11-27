"""
이 모듈은 설정값 하나로 LLM 어댑터를 고르는 조립 지점을 담당합니다.

상위(호출자): app.llm.router(체인 조립) · 실호출 검증 테스트
하위(협력 모듈): app.config(모델 이름·키), app.llm.gemini · openai · stub
워크플로우 단계: 기동/요청 -> [프로바이더 선택·생성] -> LLM 호출

NOTE: 어댑터를 추가하면 아래 표에 한 줄이 늘어납니다. 그 한 줄과 파일 하나가 어댑터 교체
      비용의 전부여야 한다는 것이 ADR-004의 결정 3번입니다.

NOTE: SDK import는 각 어댑터 모듈 안에만 있고 여기서 그 모듈을 import합니다. `app/llm/` 밖은
      이 함수만 보면 되므로 프로바이더 SDK가 다른 계층으로 새지 않습니다.
"""

from __future__ import annotations

from app.config import Settings, get_settings
from app.llm.base import LLMProvider
from app.llm.errors import LLMConfigurationError
from app.llm.gemini import GeminiProvider
from app.llm.openai import OpenAIProvider
from app.llm.stub import StubProvider

# 기본값은 무료 티어다. 이 표에 유료 프로바이더를 기본값으로 올리지 않는다(SPEC.md 기술 정책).
SUPPORTED_PROVIDERS = ("gemini", "openai", "stub")


def build_provider(name: str | None = None, settings: Settings | None = None) -> LLMProvider:
    """설정에 맞는 프로바이더 어댑터를 만듭니다 — 생성 단계의 조립 지점입니다.

    Args:
        name: 프로바이더 이름. 생략하면 설정의 `LLM_PROVIDER`(기본 `gemini`)를 쓴다.
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        `LLMProvider` 구현체.

    Raises:
        LLMConfigurationError: 모르는 이름이거나, 해당 프로바이더의 API 키가 없다.
    """
    resolved = settings or get_settings()
    provider_name = name or resolved.llm_provider

    if provider_name == "gemini":
        return GeminiProvider(
            api_key=resolved.gemini_api_key.get_secret_value() if resolved.gemini_api_key else None,
            model=resolved.llm_gemini_model,
            timeout_seconds=resolved.llm_timeout_seconds,
            max_output_tokens=resolved.llm_max_output_tokens,
        )
    if provider_name == "openai":
        return OpenAIProvider(
            api_key=resolved.openai_api_key.get_secret_value() if resolved.openai_api_key else None,
            model=resolved.llm_openai_model,
            timeout_seconds=resolved.llm_timeout_seconds,
            max_output_tokens=resolved.llm_max_output_tokens,
        )
    if provider_name == "stub":
        return StubProvider(
            latency_ms=resolved.llm_stub_latency_ms,
            timeout_seconds=resolved.llm_timeout_seconds,
        )

    raise LLMConfigurationError(
        f"unknown provider {provider_name!r}; supported: {', '.join(SUPPORTED_PROVIDERS)}"
    )
