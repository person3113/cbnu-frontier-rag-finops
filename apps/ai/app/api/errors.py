"""
이 모듈은 API 레이어에서 계약 위반(4xx)과 서버 실패(5xx)를 하나의 오류 본문으로 맞춥니다.

상위(호출자): app.main(핸들러 등록) · app.api.fault_injection(주입한 `500`의 본문, #204)
하위(협력 모듈): fastapi 예외 타입, app.api.schemas(길이 상한 상수)
워크플로우 단계: HTTP 수신 -> [검증 실패 · 예상 못 한 예외] -> 오류 응답

NOTE: **FastAPI 기본값 `422`를 `400`으로 매핑합니다**(contracts/recommend-api.md 10절).
      계약 위반이 두 코드로 나뉘면 리포트의 "계약 위반 수"가 한 줄로 나오지 않습니다.

NOTE: **저하(degraded)는 여기 오지 않습니다.** 저하는 `200`이고 정상 응답 경로입니다.
      4xx로 내보내면 장애 격리가 동작한 것이 `K-1` 에러율에 실패로 잡힙니다(ADR-007).
"""

from __future__ import annotations

import logging
from enum import StrEnum
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.api.schemas import MAX_QUERY_LENGTH, MIN_QUERY_LENGTH

logger = logging.getLogger(__name__)

# 500 핸들러는 **본문을 다시 읽을 수 없다.** Starlette가 서버 오류 처리 시 요청 객체를 새로
# 만들어 넘기고, 그 시점엔 스트림이 이미 소진돼 있다. 그래서 요청을 받을 때 스코프에 남긴다 —
# 스코프는 같은 요청에서 공유되는 유일한 값이다.
_CORRELATION_ID_KEY = "frontier.correlation_id"


class ErrorCode(StrEnum):
    """오류 코드. contracts/recommend-api.md 10절이 고정한 어휘다."""

    INVALID_REQUEST = "INVALID_REQUEST"
    QUERY_TOO_LONG = "QUERY_TOO_LONG"
    INTERNAL_ERROR = "INTERNAL_ERROR"


def register_error_handlers(app: FastAPI) -> None:
    """계약이 정한 오류 본문으로 응답하도록 앱에 핸들러를 답니다."""
    app.add_exception_handler(RequestValidationError, _handle_validation_error)
    app.add_exception_handler(Exception, _handle_unexpected_error)


async def remember_correlation_id(request: Request) -> None:
    """요청의 `correlationId`를 스코프에 남깁니다 — `500` 응답에도 싣기 위해서입니다.

    엔드포인트에 `dependencies=[Depends(...)]`로 답니다. 검증 실패는 이 의존성보다 먼저
    끝나지만, 그쪽은 `RequestValidationError`가 본문을 들고 있어 따로 필요하지 않다.

    NOTE: 본문이 JSON이 아니거나 값이 문자열이 아니면 **조용히 지나갑니다.** 여기서
          검증하면 같은 계약 위반이 두 곳에서 판정된다.
    """
    correlation_id = await read_correlation_id(request)
    if correlation_id is not None:
        request.scope[_CORRELATION_ID_KEY] = correlation_id


async def read_correlation_id(request: Request) -> str | None:
    """요청 본문에서 `correlationId`를 읽습니다.

    Args:
        request: 아직 본문을 읽지 않은 요청.

    Returns:
        읽어낸 값. 본문이 JSON이 아니거나 값이 문자열이 아니면 `None`.

    NOTE: **본문 스트림을 소진한다.** 엔드포인트 의존성으로 돌 때는 Starlette가 읽은 본문을
          캐시해 두므로 문제가 없지만, 미들웨어에서 부를 때는 그 뒤로 `call_next`를 하지
          않는 경로에서만 쓴다 (`app/api/fault_injection.py`의 `error` 모드).
    """
    try:
        body = await request.json()
    except ValueError:
        return None
    return _correlation_id_of(body)


async def _handle_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    """계약 위반을 `400`으로 돌려줍니다. 길이 초과만 별도 코드로 나눕니다."""
    code = (
        ErrorCode.QUERY_TOO_LONG
        if any(_is_query_too_long(error) for error in exc.errors())
        else ErrorCode.INVALID_REQUEST
    )
    message = (
        f"query must be {MIN_QUERY_LENGTH}..{MAX_QUERY_LENGTH} characters"
        if code is ErrorCode.QUERY_TOO_LONG
        else "request does not satisfy the recommend contract"
    )
    return _error_response(400, code, message, _correlation_id_of(exc.body))


async def _handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
    """AI 서버 자체 실패를 `500`으로 돌려줍니다 — 워커가 이걸 저하로 번역합니다.

    같은 `AI_PATH_FAILED`라도 **200으로 온 저하는 근거가 채워져 있고 500 뒤의 저하는
    비어 있다**(계약 10절). 검색 결과가 AI 서버 안에 있었기 때문이다.
    """
    logger.exception("unhandled error while serving %s", request.url.path)
    return internal_error_response(request.scope.get(_CORRELATION_ID_KEY))


def internal_error_response(correlation_id: str | None) -> JSONResponse:
    """계약 10절의 `500` 본문을 만듭니다.

    Args:
        correlation_id: 요청의 상관 ID. 못 읽었으면 `None`.

    Returns:
        `INTERNAL_ERROR` 오류 본문을 담은 `500` 응답.

    NOTE: 장애 주입(#204)의 `error` 모드도 이 함수를 씁니다. 주입 전용 본문을 따로 만들면
          워커가 진짜 실패와 다르게 다루게 되고, 그러면 재현한 게 재현하려던 상황이 아니다.
    """
    return _error_response(
        500,
        ErrorCode.INTERNAL_ERROR,
        "the AI server failed to serve the request",
        correlation_id,
    )


def _is_query_too_long(error: dict[str, Any]) -> bool:
    return error.get("type") == "string_too_long" and "query" in error.get("loc", ())


def _correlation_id_of(body: Any) -> str | None:
    """오류 본문에도 `correlationId`를 싣습니다 — 없으면 실패한 요청만 로그 상관에서 빠집니다.

    Returns:
        본문에서 읽어낸 값. 본문 자체가 깨졌거나 값이 문자열이 아니면 `None`.
    """
    if isinstance(body, dict):
        value = body.get("correlationId")
        if isinstance(value, str):
            return value
    return None


def _error_response(
    status: int, code: ErrorCode, message: str, correlation_id: str | None
) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={
            "error": {
                "code": code.value,
                "message": message,
                "correlationId": correlation_id,
            }
        },
    )
