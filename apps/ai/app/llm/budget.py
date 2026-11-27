"""
이 모듈은 LLM 프로바이더 계층에서 호출 상한(max calls)을 강제합니다.

상위(호출자): app.llm.base(모든 호출이 여기를 지난다), 적재·프리워밍 배치(#26 · #17)
하위(협력 모듈): app.llm.errors(CallBudgetExceeded)
워크플로우 단계: 호출자가 상한을 만든다 -> [호출 직전 소진 검사] -> 프로바이더 호출

BUSINESS: 무료 티어는 `gemini-3.5-flash-lite` 기준 하루 500콜이고 유료 경로는 크레딧을
          직접 태운다(CONVENTIONS.md 1절). 상한 없이 도는 루프 하나가 K-5(3개월 30만 원)를
          깨므로, 상한은 옵션이 아니라 `generate`의 필수 인자다.
"""

from __future__ import annotations

from dataclasses import dataclass

from app.llm.errors import CallBudgetExceeded


@dataclass
class CallBudget:
    """호출 상한 하나. 배치 한 번 또는 요청 하나의 수명을 갖는다.

    NOTE: 동시성 보호를 두지 않는다. 하나의 배치 루프 또는 하나의 요청이 소유하는 값이고,
          여러 태스크가 공유해야 하는 상황이 생기면 그건 상한을 나눠 만들 자리다.

    Attributes:
        max_calls: 이 예산으로 허용하는 최대 호출 수.
        used: 지금까지 소진한 호출 수.
    """

    max_calls: int
    used: int = 0

    def __post_init__(self) -> None:
        if self.max_calls < 0:
            raise ValueError("max_calls must be >= 0")

    @classmethod
    def single(cls) -> CallBudget:
        """호출 1회짜리 예산을 만듭니다 — 온라인 요청 경로의 기본형입니다."""
        return cls(max_calls=1)

    @property
    def remaining(self) -> int:
        return max(self.max_calls - self.used, 0)

    def consume(self) -> None:
        """호출 직전에 상한을 1 소진합니다.

        Raises:
            CallBudgetExceeded: 남은 상한이 없다. 호출자는 호출을 포기해야 한다.
        """
        if self.remaining == 0:
            raise CallBudgetExceeded(
                f"call budget exhausted: {self.used}/{self.max_calls} calls used"
            )
        self.used += 1
