"""
이 모듈은 API 레이어에서 `POST /internal/cache/lookup` 엔드포인트 하나를 담당합니다.

상위(호출자): Spring의 비동기 경로 — 요청 스레드를 반납한 뒤에 부른다(#142, ADR-011)
하위(협력 모듈): app.cache(조회 판정), app.api.schemas(계약 스키마),
               app.cache.instrumentation(계측)
워크플로우 단계: 요청 수신 -> [L0 · L1 판정 · 계측] -> hit면 responseKey · miss면 호출자가 큐 발행

NOTE: **큐 앞입니다.** 히트가 큐 뒤에 있으면 LLM 비용(`K-5`)만 아끼고 대기와 지연(`K-3`)은
      못 아낍니다(ADR-012). 그래서 이 경로에는 외부 호출이 한 건도 없습니다 — LLM도,
      외부 임베딩 API도 없습니다(ADR-013 결정 1번).

NOTE: **부수효과가 없습니다.** 저장 · TTL 연장을 하지 않습니다. 같은 요청을 두 번 보내면
      같은 판정이 두 번 나옵니다(contracts/cache-lookup.md 2절). 저장 주체는 miss 경로의
      AI 워커입니다(#141).

NOTE: **판정 실패는 `200` + `miss`입니다**(계약 6절). `5xx`로 내보내면 정상적으로 동작한
      fail-open이 `K-1`(에러율 <1%)에 섞입니다. `4xx`는 계약 위반일 때만 나갑니다.

NOTE: `lookupLatencyMs`를 여기서 잽니다. 계약이 "요청 수신부터 응답 직전까지"로 정의한
      구간이라(계약 4절) 판정자(`app.cache.lookup`) 안에서는 잴 수 없습니다.
"""

from __future__ import annotations

from functools import lru_cache
from time import perf_counter
from typing import Annotated

from fastapi import APIRouter, Depends, status

from app.api.errors import remember_correlation_id
from app.api.schemas import CacheLookupRequest, CacheLookupResponse
from app.cache import CacheLookup, build_cache_lookup
from app.cache.instrumentation import record_lookup
from app.cache.lookup import CacheResult, LookupOutcome
from app.config import get_settings

router = APIRouter(tags=["cache"])


@lru_cache
def get_cache_lookup() -> CacheLookup | None:
    """판정자를 프로세스당 1개만 만듭니다 — Redis 커넥션 풀이 그 안에 있습니다.

    요청마다 새로 만들면 조회 1건마다 커넥션을 새로 열게 되고, 큐 앞에서 그 비용은
    요청 100%에 붙는다.

    Returns:
        프로세스 설정으로 조립된 판정자. AI 고정 지연 모드에서는 `None`으로 조회를 생략한다.
        테스트는 이 의존성을 override한다.
    """
    if get_settings().ai_fixed_delay_enabled:
        return None
    return build_cache_lookup()


@router.post(
    "/internal/cache/lookup",
    response_model=CacheLookupResponse,
    status_code=status.HTTP_200_OK,
    # 500 응답에도 상관 ID가 실려야 실패한 요청이 로그 상관에서 빠지지 않는다(계약 6절).
    dependencies=[Depends(remember_correlation_id)],
    responses={400: {"description": "계약 위반 — INVALID_REQUEST · QUERY_TOO_LONG"}},
)
async def lookup(
    payload: CacheLookupRequest,
    service: Annotated[CacheLookup | None, Depends(get_cache_lookup)],
) -> CacheLookupResponse:
    """캐시 조회 1건을 판정하고 계약 4절의 응답을 돌려줍니다.

    Args:
        payload: Spring이 보낸 요청. `correlationId`는 미스로 떨어져 큐로 갈 때 그대로 쓰인다.
        service: 조회 판정자.

    Returns:
        `l0-hit` · `l1-hit` · `miss` 중 하나. 조회가 실패해도 예외가 아니라 `miss`다.
    """
    started = perf_counter()
    if service is None:
        outcome = LookupOutcome(CacheResult.MISS)
    else:
        outcome = await service.find(payload.query)
    elapsed = perf_counter() - started

    record_lookup(
        outcome.result.value,
        duration_seconds=elapsed,
        timed_out=outcome.timed_out,
        cosine_distance=outcome.cosine_distance,
    )
    return CacheLookupResponse.of(
        payload.correlation_id, outcome, lookup_latency_ms=round(elapsed * 1000)
    )
