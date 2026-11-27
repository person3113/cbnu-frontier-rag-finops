"""
이 모듈은 LLM 프로바이더 계층에서 **프로바이더 1개짜리 서킷 브레이커**를 담당합니다.

상위(호출자): app.llm.router (프로바이더마다 하나씩 갖는다)
하위(협력 모듈): 없음 — 시계(clock) 하나만 주입받습니다
워크플로우 단계: 프로바이더 호출 실패 -> [서킷 판정] -> 폴백으로 넘김 -> 전부 열리면 저하 응답

BUSINESS: 서킷을 여는 실패는 rate limit · 5xx · 타임아웃이다(`ARCHITECTURE.md` 6절).
          `CallOutcome`으로 이미 분류돼 있으므로 여기서는 성공/실패 두 신호만 받는다.

NOTE: 계측을 이 모듈이 직접 하지 않고 `on_transition` 콜백으로 올립니다. 상태 전이는
      ARCHITECTURE.md 8절의 측정 대상이지만, 여기서 Prometheus를 import하면 시간 축을
      가짜로 넣는 테스트가 계측기까지 끌고 와야 합니다.

NOTE: 동시성 보호가 없습니다. HALF_OPEN에서 동시 요청이 여러 개면 프로브도 여러 개 나갑니다.
      개발·시연 트래픽은 하루 100~300콜이고 부하 테스트의 LLM 경로는 스텁이라(ADR-004)
      지금은 문제가 되지 않습니다. 프로브 1개 제한은 실측(#33 · #37) 뒤에 필요하면 붙입니다.
"""

from __future__ import annotations

from collections.abc import Callable
from enum import StrEnum
from time import monotonic


class CircuitState(StrEnum):
    """서킷의 상태. 그대로 메트릭 `state` 라벨의 값이 된다."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """프로바이더 하나의 호출 가능 여부를 판정한다.

    임계값과 복구 조건에 기본값을 두지 않는다 — 두 값은 `config.py`가 소유하고
    실측으로 조정되는 대상이라(#33 · #37), 코드 안에 두 번째 초기값이 생기면
    설정을 바꿔도 안 바뀌는 경로가 남는다.
    """

    def __init__(
        self,
        *,
        provider: str,
        failure_threshold: int,
        reset_seconds: float,
        clock: Callable[[], float] = monotonic,
        on_transition: Callable[[str, CircuitState], None] | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if reset_seconds < 0:
            raise ValueError("reset_seconds must be >= 0")

        self._provider = provider
        self._failure_threshold = failure_threshold
        self._reset_seconds = reset_seconds
        self._clock = clock
        self._on_transition = on_transition

        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = 0.0

    @property
    def state(self) -> CircuitState:
        return self._state

    def allows_call(self) -> bool:
        """이번 호출을 프로바이더로 내보내도 되는지 판정합니다 — 폴백 판단의 유일한 입력입니다.

        열린 뒤 복구 시간이 지났으면 여기서 HALF_OPEN으로 전이하고 프로브 1회를 허용한다.
        별도 타이머를 두지 않는 이유는, 요청이 없는 동안 상태를 바꿔 봐야 아무도 안 보기
        때문이다.

        Returns:
            호출해도 되면 `True`. 서킷이 열려 있으면 `False`.
        """
        if (
            self._state is CircuitState.OPEN
            and self._clock() - self._opened_at >= self._reset_seconds
        ):
            self._transition(CircuitState.HALF_OPEN)
        return self._state is not CircuitState.OPEN

    def record_success(self) -> None:
        """호출이 성공했음을 알립니다. 연속 실패 카운터가 초기화되고 서킷이 닫힙니다."""
        self._failures = 0
        if self._state is not CircuitState.CLOSED:
            self._transition(CircuitState.CLOSED)

    def record_failure(self) -> None:
        """호출이 실패했음을 알립니다.

        HALF_OPEN에서의 실패는 임계값을 기다리지 않고 즉시 다시 연다 — 프로브가 실패했다는 건
        장애가 안 끝났다는 뜻이고, 여기서 임계값만큼 더 때리면 그게 곧 유료 호출이다.
        """
        self._failures += 1
        if self._state is CircuitState.HALF_OPEN or self._failures >= self._failure_threshold:
            self._open()

    def _open(self) -> None:
        self._opened_at = self._clock()
        self._failures = 0
        if self._state is not CircuitState.OPEN:
            self._transition(CircuitState.OPEN)

    def _transition(self, state: CircuitState) -> None:
        self._state = state
        if self._on_transition is not None:
            self._on_transition(self._provider, state)
