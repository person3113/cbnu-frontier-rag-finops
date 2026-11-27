"""
이 모듈은 API 레이어에서 `POST /internal/recommend`에 장애를 **의도적으로** 주입합니다.

상위(호출자): app.main(기동 시 설치 여부 판정 · 회차 스냅샷 1회)
하위(협력 모듈): app.api.errors(오류 본문), app.observability.metrics(이름 상수),
                prometheus_client 기본 레지스트리
워크플로우 단계: 앱 조립 -> [주입 미들웨어(켜졌을 때만)] -> 추천 엔드포인트 -> 추천 체인

NOTE: **운영 경로에 일부러 넣은 시험 장치입니다**(#204). #37이 요구하는 "지연 · 에러 ·
      타임아웃 · 벤더 전면 장애 넷에서 메인 서버가 살아 있다"를 보이려면 그 넷을 재현할
      수단이 있어야 하는데, 실제 벤더 장애를 기다릴 수도 rate limit을 때려서 만들 수도
      없습니다(때리면 `K-5`가 깨집니다). 주입 지점이 Spring과 AI 서버의 경계라,
      Spring 서킷(#203)이 보는 신호와 정확히 같습니다.

NOTE: 대가를 줄이는 수단이 셋입니다 — 기본 `none`, **`none`이면 미들웨어가 아예 붙지 않음**
      (`install_fault_injection`이 `False`를 돌려주고 끝난다), 켜졌을 때 기동 경고와
      회차 스냅샷 노출. 그래도 남는 위험이라 contracts/recommend-api.md 12절이
      "계약 밖의 시험 장치"라고 명시합니다.

NOTE: **`/internal/cache/lookup`에는 걸지 않습니다.** 그쪽은 fail-open이라 서킷을 열 대상이
      아니고(contracts/cache-lookup.md 5절), 넣으면 캐시 히트율 측정(#145)에 주입이 섞입니다.
      경로 판정을 미들웨어 안에 두는 이유가 이것입니다 — 앱 전역에 걸면 그 분리가 사라집니다.
"""

from __future__ import annotations

import asyncio
import logging
import random
from enum import StrEnum

from fastapi import FastAPI, Request, Response
from prometheus_client import Info
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from app.api.errors import internal_error_response, read_correlation_id
from app.config import Settings
from app.observability import metrics as metric_names

logger = logging.getLogger(__name__)

# 주입 대상은 이 경로 하나다. 위 NOTE의 이유로 넓히지 않는다.
TARGET_PATH = "/internal/recommend"

_CONFIG_INFO = Info(
    metric_names.FAULT_INJECTION_CONFIG,
    "이 프로세스가 적용한 장애 주입 설정 (회차 스냅샷의 입력)",
)


class FaultMode(StrEnum):
    """주입 모드. #204 완료 조건의 표가 고정한 어휘다."""

    NONE = "none"
    DELAY = "delay"
    ERROR = "error"
    TIMEOUT = "timeout"


class FaultInjectionMiddleware(BaseHTTPMiddleware):
    """대상 경로의 요청에 설정된 모드대로 지연 · 오류를 끼워 넣습니다.

    NOTE: 설정을 생성자에서 받고 요청마다 다시 읽지 않는다. 회차 도중에 값이 바뀌면
          `recommendation_fault_injection_config_info`가 가리키는 조건과 실제로 돈 조건이
          갈리고, 그러면 스냅샷이 회차를 설명하지 못한다.
    """

    def __init__(
        self,
        app,
        *,
        mode: FaultMode,
        rate: float,
        delay_ms: int,
        timeout_delay_ms: int,
    ) -> None:
        super().__init__(app)
        self._mode = mode
        self._rate = rate
        self._delay_ms = delay_ms
        self._timeout_delay_ms = timeout_delay_ms

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        """주입 대상이면 모드대로 처리하고, 아니면 요청을 그대로 흘려보냅니다."""
        if not self._should_inject(request):
            return await call_next(request)

        if self._mode is FaultMode.ERROR:
            # 계약 10절의 `500` 본문 그대로 낸다. 주입 전용 형태를 만들면 워커가 진짜 실패와
            # 다르게 다루게 되고, 그러면 재현한 게 재현하려던 상황이 아니게 된다.
            return internal_error_response(await read_correlation_id(request))

        delay_ms = self._timeout_delay_ms if self._mode is FaultMode.TIMEOUT else self._delay_ms
        await asyncio.sleep(delay_ms / 1000)
        # `timeout` 모드도 응답을 만든다. 호출자는 이미 타임아웃으로 끊었고, 여기서 끊으면
        # "느린 서버"가 아니라 "연결을 닫는 서버"라 재현 대상이 달라진다.
        return await call_next(request)

    def _should_inject(self, request: Request) -> bool:
        if request.url.path != TARGET_PATH:
            return False
        # 전량 실패와 부분 실패는 다른 시나리오다 — "부분 실패가 임계값을 넘는가"가 #203
        # 서킷 설정값의 검증 항목이라 비율을 모드와 분리해 뒀다.
        return random.random() < self._rate  # noqa: S311 — 시험 장치. 암호 용도가 아니다


def parse_mode(configured: str) -> FaultMode:
    """설정 문자열을 모드로 바꿉니다.

    Args:
        configured: `FAULT_INJECTION_MODE` 값.

    Returns:
        해당하는 `FaultMode`.

    Raises:
        ValueError: 어휘에 없는 값일 때. **오타를 `none`으로 흡수하지 않는다** — 켠 줄 알고
            돌린 회차가 조용히 무주입이 되면 그 회차를 통째로 다시 돌려야 한다.
    """
    try:
        return FaultMode(configured.strip().lower())
    except ValueError:
        valid = " · ".join(mode.value for mode in FaultMode)
        raise ValueError(
            f"FAULT_INJECTION_MODE must be one of: {valid} (got {configured!r})"
        ) from None


def record_fault_injection_config(settings: Settings) -> None:
    """기동 시 적용된 주입 설정을 한 번 기록합니다 — 측정 회차 스냅샷의 입력입니다.

    Args:
        settings: 기동에 적용된 설정.

    NOTE: 모드가 `none`이어도 남긴다. "그 회차는 주입이 꺼져 있었다"가 켜져 있었다는 사실과
          같은 값어치이고, 값이 없으면 스크레이프만 보고 둘을 구분할 수 없다.

    NOTE: 값 자체는 항상 1이고 정보는 라벨에 있다. 그래서 여러 번 불러도 마지막 설정으로
          덮일 뿐 누적되지 않는다.
    """
    _CONFIG_INFO.info(
        {
            "mode": settings.fault_injection_mode,
            "rate": str(settings.fault_injection_rate),
            "delay_ms": str(settings.fault_injection_delay_ms),
            "timeout_delay_ms": str(settings.fault_injection_timeout_delay_ms),
        }
    )


def install_fault_injection(app: FastAPI, settings: Settings) -> bool:
    """주입이 켜져 있을 때만 미들웨어를 앱에 답니다.

    Args:
        app: 조립 중인 FastAPI 앱.
        settings: 기동에 적용된 설정.

    Returns:
        미들웨어를 달았으면 `True`, 모드가 `none`이라 달지 않았으면 `False`.

    Raises:
        ValueError: 모드 값이 어휘에 없을 때 (`parse_mode`).
    """
    mode = parse_mode(settings.fault_injection_mode)
    if mode is FaultMode.NONE:
        return False

    app.add_middleware(
        FaultInjectionMiddleware,
        mode=mode,
        rate=settings.fault_injection_rate,
        delay_ms=settings.fault_injection_delay_ms,
        timeout_delay_ms=settings.fault_injection_timeout_delay_ms,
    )
    # 켜진 채로 돌아간 회차를 로그에서도 찾을 수 있어야 한다. 스냅샷은 스크레이프를 떠 둔
    # 회차만 남기지만, 로그는 재기동 시점마다 남는다.
    logger.warning(
        "FAULT INJECTION IS ON - mode=%s rate=%s delay_ms=%s timeout_delay_ms=%s path=%s. "
        "이 회차의 지연·에러는 실제 장애가 아니다.",
        mode.value,
        settings.fault_injection_rate,
        settings.fault_injection_delay_ms,
        settings.fault_injection_timeout_delay_ms,
        TARGET_PATH,
    )
    return True
