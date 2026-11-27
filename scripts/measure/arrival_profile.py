"""사용자 대기0초 진단의 프로파일·유한 요청 경계·사전 선정 규칙입니다 (#485).

상위: manifest/실행기. 하위: 공식 발생기 식별자. 외부 호출은 없습니다.
기존 KPI용 고정VU 프로파일과 이 규칙을 섞지 않습니다.
"""

from __future__ import annotations

import math

from arrival_assets import LINUX_BINARY_SHA, VERSION

ENGINE = "vegeta-fixed-arrival-v1"
PILOT_STAGES = ((50, 10), (150, 10), (300, 9))
# BUSINESS: #502가 유입을 300에서 1600건/초로 올렸다(ADR-050). 상한도 그 값까지만 연다.
MAX_RATE = 1600
ROUND_MAX_REQUESTS = 1_500_000


def request_bound(rate: int, seconds: int) -> int:
    if (
        type(rate) is not int
        or type(seconds) is not int
        or not 1 <= rate <= MAX_RATE
        or not 1 <= seconds <= 1200
    ):
        raise ValueError(f"고정 유입률1~{MAX_RATE}·기간1~1200초만 허용한다")
    bound = math.ceil(rate * seconds) + 1
    if bound > ROUND_MAX_REQUESTS:
        raise ValueError(f"회차 요청 경계 {ROUND_MAX_REQUESTS:,}건을 넘는다")
    return bound


def profile(rate: int | None = None, *, pilot=False, stages=PILOT_STAGES) -> dict:
    result = {
        "engine": ENGINE,
        "thinkMs": 0,
        "thinkJitterMs": 0,
        "requestTimeoutSec": 30,
        "durationSec": 870,
        "windowSec": [390, 870],
        "arrivalRate": rate,
        "purpose": "rate-selection" if pilot else "method-comparison",
    }
    if pilot:
        result.update(
            stages=[
                {"rate": r, "durationSec": s, "maxRequests": request_bound(r, s)} for r, s in stages
            ],
            maxRequests=sum(request_bound(r, s) for r, s in stages),
        )
    elif rate is not None:
        result["maxRequests"] = request_bound(rate, 870)
    else:
        raise ValueError("본회차 요청률이 정해지지 않았다")
    return result


def generator(code_hashes: dict, ready: dict | None = None) -> dict:
    if ready and (
        ready.get("binarySha256") != LINUX_BINARY_SHA
        or ready.get("version") != VERSION
        or ready.get("codeSha256") != code_hashes
    ):
        raise ValueError("실제 발생기 버전/실행 코드가 고정 입력과 다르다")
    return {
        "version": VERSION,
        "binarySha256": LINUX_BINARY_SHA,
        "codeSha256": code_hashes,
        "python": ready.get("python") if ready else None,
        "targetErrorsAreMetrics": True,
    }


def select_rate(results: list[dict]) -> int | None:
    passed = [
        r["rate"]
        for r in results
        if r.get("rate", 0) >= 150
        and r.get("sourceValid")
        and r.get("allAnsweredRate", 0) >= 0.99
        and r.get("allP95Ms", float("inf")) <= 2000
        and r.get("sourceCpuMaxRatio") is not None
        and r["sourceCpuMaxRatio"] < 0.85
        and r.get("sourceAvailableRatio", 0) >= 0.10
    ]
    return max(passed) if passed else None
