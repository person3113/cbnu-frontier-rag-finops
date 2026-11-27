"""
이 모듈은 LLM 프로바이더 계층에서 부하 테스트용 고정 지연 스텁을 담당합니다.

상위(호출자): app.llm.factory (`LLM_PROVIDER=stub`)
하위(협력 모듈): 없음 — 외부 호출이 없습니다
워크플로우 단계: 캐시 미스 -> RAG 검색 -> [스텁 호출(고정 지연)] -> 응답 조립

BUSINESS: 부하 테스트의 LLM 경로는 스텁으로 고정한다(ADR-004 · CONVENTIONS.md 1절).
          VUser 1,000 · 10분을 실호출로 돌리면 `gpt-5-mini` 기준 1회 약 399,000원이라
          K-5(30만 원)가 한 번에 깨진다.

NOTE: 스텁이 **같은 인터페이스를 구현하는 것**이 핵심입니다. 예외 경로(if문 분기)로 만들면
      #35의 arm 비교가 서로 다른 코드를 재게 됩니다(ARCHITECTURE.md 2절).

NOTE: `asyncio.sleep`을 쓰는 이유는 지연 중 이벤트 루프를 붙잡지 않기 위해서입니다.
      블로킹 sleep이면 부하 테스트에서 스텁 자신이 병목이 되어 큐를 재지 못합니다.
"""

from __future__ import annotations

import asyncio

from app.llm.base import LLMProvider, LLMUsage

# BUSINESS: 실측 확정값이다(#207). Gemini 무료 티어 `gemini-3.5-flash-lite` 117건의 평균
#           1,092 ms를 반올림했다. 정본은 `app.config`의 `llm_stub_latency_ms`이고 여기는
#           설정 없이 이 클래스를 직접 만들 때의 기본값이다 — 두 값은 같이 움직인다.
#           원본: `_docs/reports/raw/260911-llm-latency-calibration.md`
DEFAULT_LATENCY_MS = 1100

# contracts/recommend-api.md 8절이 `model` 값으로 요구하는 것은 단가 환산의 키다.
# 스텁은 과금되지 않으므로 모델 이름이 아니라 스텁이라는 사실 자체를 싣는다.
STUB_MODEL = "stub"

_DEFAULT_ANSWER = "스텁 응답입니다. 실제 LLM 호출이 아닙니다."


class StubProvider(LLMProvider):
    """고정 지연으로 응답하는 스텁 프로바이더.

    토큰 사용량을 `None`으로 돌려준다 — 스텁 회차에 추정치를 채워 넣으면 FinOps 리포트가
    실호출 회차와 같은 표에서 집계되어 비용이 실제와 달라진다(contracts 8절
    "추정치를 넣지 않는다").
    """

    name = "stub"

    def __init__(
        self,
        *,
        latency_ms: int = DEFAULT_LATENCY_MS,
        timeout_seconds: float,
        answer: str = _DEFAULT_ANSWER,
    ) -> None:
        super().__init__(model=STUB_MODEL, timeout_seconds=timeout_seconds)
        self._latency_ms = latency_ms
        self._answer = answer

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        await asyncio.sleep(self._latency_ms / 1000)
        return (
            self._answer,
            LLMUsage(model=STUB_MODEL, input_tokens=None, output_tokens=None),
        )
