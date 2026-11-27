"""
이 모듈은 장애 주입 스위치가 #204의 모드 표대로 동작하는지 확인합니다.

대상: app.api.fault_injection(미들웨어 · 모드 파싱 · 회차 스냅샷) · app.main(설치 지점)
워크플로우 단계: 추천 계약 검증(test_recommend_api) -> [주입 스위치 검증] -> #37 시나리오 실행

NOTE: **전체 앱이 아니라 미들웨어를 최소 앱에 직접 답니다.** `app.main.app`은 임포트 시점의
      설정으로 이미 조립돼 있어 모드를 바꿔 가며 검증할 수 없고, 실제 지연값(초 단위)으로
      돌리면 검증이 그만큼 느려집니다. 여기서 보는 건 모드별 분기이지 값 자체가 아닙니다.

NOTE: 기본이 `none`이라는 사실은 **`app.main.app`에 미들웨어가 없다**로 확인합니다 —
      설정 기본값만 보면 "그 값으로 실제로 미들웨어가 안 붙는가"가 빠집니다. #175 · #177이
      compose에서 두 번 샌 자리가 정확히 "정의는 했는데 전달이 안 됐다"였다.
"""

import time

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import generate_latest

from app.api.fault_injection import (
    FaultInjectionMiddleware,
    FaultMode,
    install_fault_injection,
    parse_mode,
    record_fault_injection_config,
)
from app.config import Settings
from app.main import app as main_app

_CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31"

# 실제 기본값(2초 · 6초)으로 돌리면 이 파일 하나가 검증 시간을 지배한다. 보려는 건
# "모드마다 어느 값을 쓰는가"라 두 값이 서로 구분되기만 하면 된다.
_DELAY_MS = 120
_TIMEOUT_DELAY_MS = 400


def _client(*, mode: FaultMode, rate: float = 1.0) -> TestClient:
    """주입 미들웨어만 얹은 최소 앱의 클라이언트를 만듭니다."""
    app = FastAPI()

    @app.post("/internal/recommend")
    def _recommend() -> dict:
        return {"ok": True}

    @app.post("/internal/cache/lookup")
    def _lookup() -> dict:
        return {"ok": True}

    app.add_middleware(
        FaultInjectionMiddleware,
        mode=mode,
        rate=rate,
        delay_ms=_DELAY_MS,
        timeout_delay_ms=_TIMEOUT_DELAY_MS,
    )
    return TestClient(app)


def _post(client: TestClient, path: str = "/internal/recommend"):
    """요청 1건을 보내고 응답과 소요 시간(초)을 돌려줍니다."""
    started = time.monotonic()
    response = client.post(path, json={"correlationId": _CORRELATION_ID})
    return response, time.monotonic() - started


def test_none_mode_does_not_install_middleware():
    """`none`이면 미들웨어가 앱에 붙지 않는다 — 요청 경로에 주입 코드가 없다."""
    app = FastAPI()
    installed = install_fault_injection(app, Settings(fault_injection_mode="none"))

    assert installed is False
    assert not any(middleware.cls is FaultInjectionMiddleware for middleware in app.user_middleware)


def test_default_app_has_no_fault_injection():
    """기본 구성으로 조립된 실제 앱에는 주입 미들웨어가 없다."""
    assert not any(
        middleware.cls is FaultInjectionMiddleware for middleware in main_app.user_middleware
    )


@pytest.mark.parametrize("mode", [FaultMode.DELAY, FaultMode.ERROR, FaultMode.TIMEOUT])
def test_enabled_modes_install_middleware(mode: FaultMode):
    """`none`이 아닌 모드는 미들웨어를 단다."""
    app = FastAPI()
    installed = install_fault_injection(app, Settings(fault_injection_mode=mode.value))

    assert installed is True
    assert any(middleware.cls is FaultInjectionMiddleware for middleware in app.user_middleware)


def test_delay_mode_returns_normal_response_after_the_delay():
    """`delay`는 지정 시간을 기다린 뒤 정상 응답을 낸다."""
    response, elapsed = _post(_client(mode=FaultMode.DELAY))

    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert elapsed >= _DELAY_MS / 1000
    # 타임아웃 모드의 값을 쓰지 않았다는 확인. 두 값이 뒤바뀌면 "느리지만 성공"이 아니라
    # 호출자 타임아웃 시나리오가 되어 재현 대상이 바뀐다.
    assert elapsed < _TIMEOUT_DELAY_MS / 1000


def test_timeout_mode_delays_longer_than_delay_mode():
    """`timeout`은 호출자 타임아웃을 넘기려는 값이라 `delay`보다 오래 기다린다."""
    _, elapsed = _post(_client(mode=FaultMode.TIMEOUT))

    assert elapsed >= _TIMEOUT_DELAY_MS / 1000


def test_error_mode_returns_contract_500_body():
    """`error`는 계약 10절의 `500` 본문을 낸다 — 주입 전용 형태를 따로 만들지 않는다."""
    response, elapsed = _post(_client(mode=FaultMode.ERROR))

    assert response.status_code == 500
    error = response.json()["error"]
    assert error["code"] == "INTERNAL_ERROR"
    assert error["correlationId"] == _CORRELATION_ID
    # 오류 모드는 즉시 실패다. 지연이 섞이면 #203 서킷이 보는 신호가 둘로 겹친다.
    assert elapsed < _DELAY_MS / 1000


def test_rate_zero_never_injects():
    """`rate=0`이면 켜져 있어도 주입되지 않는다 — 부분 실패 시나리오의 한쪽 끝이다."""
    client = _client(mode=FaultMode.ERROR, rate=0.0)

    for _ in range(20):
        response, elapsed = _post(client)
        assert response.status_code == 200
        assert elapsed < _DELAY_MS / 1000


def test_cache_lookup_is_never_injected():
    """`/internal/cache/lookup`에는 걸지 않는다 — fail-open이고 히트율 측정(#145)에 섞인다."""
    response, elapsed = _post(_client(mode=FaultMode.ERROR), path="/internal/cache/lookup")

    assert response.status_code == 200
    assert elapsed < _DELAY_MS / 1000


def test_parse_mode_rejects_unknown_value():
    """어휘에 없는 값은 `none`으로 흡수하지 않고 거부한다 — 오타가 무주입 회차를 만든다."""
    with pytest.raises(ValueError, match="FAULT_INJECTION_MODE"):
        parse_mode("erorr")


def test_config_snapshot_is_exposed_even_when_off():
    """회차 스냅샷은 모드와 무관하게 노출된다 — 꺼져 있었다는 사실도 회차 조건이다."""
    record_fault_injection_config(
        Settings(
            fault_injection_mode="none",
            fault_injection_rate=0.5,
            fault_injection_delay_ms=2000,
            fault_injection_timeout_delay_ms=6000,
        )
    )
    exposed = generate_latest().decode("utf-8")

    assert "recommendation_fault_injection_config_info" in exposed
    assert 'mode="none"' in exposed
    assert 'rate="0.5"' in exposed
    assert 'timeout_delay_ms="6000"' in exposed
