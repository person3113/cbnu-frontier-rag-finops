"""
이 모듈은 LLM 프로바이더 계층의 실패 어휘(예외와 결과 분류)를 한 곳에 고정합니다.

상위(호출자): app.llm.base · app.llm.budget · 각 어댑터, 이후의 router(#87)
하위(협력 모듈): 없음 — 타입만 둡니다
워크플로우 단계: 프로바이더 호출 실패 -> [분류] -> 메트릭 라벨 · 폴백 판단(#87) · 저하 응답(#88)

NOTE: 저하 사유(`DegradedReason`)도 여기 둡니다. 응답 조립(#88)은 이 enum을 import해 쓰고
      **자기 이름을 새로 만들지 않습니다** — 세 계층이 같은 어휘를 봐야 하는 이유는 아래
      docstring에 있습니다.

NOTE: 어휘를 별도 모듈에 두는 이유는 `budget`과 `base`가 서로를 참조하지 않게 하려는
      것이기도 하지만, 더 중요한 건 **분류가 메트릭 라벨과 같은 값**이라는 점입니다.
      어댑터마다 문자열을 새로 만들면 ARCHITECTURE.md 8절의 "프로바이더별 호출 수"가
      한 표에 들어가지 않습니다.
"""

from __future__ import annotations

from enum import StrEnum


class CallOutcome(StrEnum):
    """프로바이더 호출 1건의 결과. 메트릭 `outcome` 라벨의 값이다.

    실패를 한 값으로 뭉치지 않는 이유는 #87의 서킷 브레이커가 여기서 갈리기 때문이다 —
    레이트리밋은 기다리면 풀리고, 5xx와 타임아웃은 프로바이더 장애다.
    """

    SUCCESS = "success"
    RATE_LIMITED = "rate_limited"
    TIMEOUT = "timeout"
    ERROR = "error"


class DegradedReason(StrEnum):
    """저하 응답의 사유. **이름은 `contracts/queue.md` 4절의 값을 그대로 쓴다.**

    AI 서버가 낼 수 있는 값은 `AI_PATH_FAILED` 하나뿐이다 — 나머지 둘은 요청이 여기까지
    오지 못한 경우라 Spring이 만든다(`contracts/recommend-api.md` 7절). 그래도 셋을 한 타입에
    두는 이유는 **메트릭 태그 · HTTP 응답 표기 · #37 리포트 표가 같은 어휘를 봐야** 하기
    때문이다. 새 이름을 만들면 ARCHITECTURE.md 8절의 "사유별 저하 응답 수"가 한 표에 안 들어간다.
    """

    QUEUE_SATURATED = "QUEUE_SATURATED"
    WAIT_TIMEOUT = "WAIT_TIMEOUT"
    AI_PATH_FAILED = "AI_PATH_FAILED"


class LLMError(Exception):
    """LLM 계층이 호출자에게 올리는 예외의 최상위."""


class LLMConfigurationError(LLMError):
    """어댑터를 만들 수 없다 — API 키 누락, 알 수 없는 프로바이더 이름 등."""


class LLMCallError(LLMError):
    """프로바이더 호출이 실패했다.

    Attributes:
        outcome: 실패 분류. 그대로 메트릭 라벨이 되고 #87의 서킷 판단 입력이 된다.
    """

    def __init__(self, message: str, *, outcome: CallOutcome = CallOutcome.ERROR) -> None:
        super().__init__(message)
        self.outcome = outcome


class CallBudgetExceeded(LLMError):
    """호출 상한이 소진됐다. **프로바이더 호출은 나가지 않았다.**

    프로바이더 실패가 아니므로 `CallOutcome`을 갖지 않고 호출 메트릭에도 잡히지 않는다.
    나가지 않은 호출을 실패로 세면 프로바이더 가용성 지표가 왜곡된다.
    """
