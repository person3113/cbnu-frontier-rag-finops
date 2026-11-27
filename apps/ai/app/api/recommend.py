"""
이 모듈은 API 레이어에서 `POST /internal/recommend` 엔드포인트 하나를 담당합니다.

상위(호출자): 큐 컨슈머(워커, #27 · #29). 사용자 요청이 직접 오지 않습니다
하위(협력 모듈): app.rag(추천 체인), app.api.schemas(계약 스키마), app.cache(miss 경로 저장)
                app.api.fixed_delay(측정 모드에서는 AI 연산과 캐시 저장을 생략)
워크플로우 단계: 캐시 미스 -> 큐 -> [HTTP 수신 · 응답] -> 추천 체인 -> 워커 · [캐시 저장]

NOTE: **얇게 둡니다**(ARCHITECTURE.md 2절). 만료 판정 · 검색 · `S-03` 분기 · 생성은 전부
      `app.rag.chain`에 있습니다. 여기에 두면 다른 호출자가 붙을 때 판정이 갈립니다.

NOTE: 인증이 없습니다. Private Subnet 안이고 추천 경로는 인증 밖입니다(`S-06`, ADR-008).
      **그렇다고 방어를 생략하지 않습니다** — 질문 길이 상한은 스키마가 겁니다.

NOTE: **캐시 저장은 응답이 나간 뒤에 합니다**(백그라운드, #141). 저장에는 질의 임베딩과
      Chroma 쓰기가 들어가는데, 그 시간을 응답 앞에 두면 miss 경로의 지연(K-3)에 캐시 비용이
      그대로 더해집니다. 저장 실패도 응답을 바꾸지 않습니다.
      넘기는 값은 **사용자에게 나간 응답 본문 그대로**입니다 — 따로 조립하면 캐시 히트와 미스의
      `items[]` 모양이 갈려 `S-06`이 깨집니다.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Annotated, Any

from fastapi import APIRouter, BackgroundTasks, Depends, Response, status

from app.api.errors import remember_correlation_id
from app.api.fixed_delay import FixedDelayChain
from app.api.schemas import RecommendRequest, RecommendResponse, to_utc
from app.cache import CacheWriter, build_cache_writer
from app.config import get_settings
from app.rag import RecommendationChain, build_chain
from app.rag.instrumentation import track_inflight

router = APIRouter(tags=["recommend"])


@lru_cache
def get_chain() -> RecommendationChain | FixedDelayChain:
    """추천 체인을 프로세스당 1개만 만듭니다.

    프로바이더 서킷이 이 인스턴스 안에 있어, 요청마다 새로 만들면 **서킷이 매번 닫힌
    상태로 시작해** 장애 중인 프로바이더를 계속 때린다(app/llm/router.py).

    Returns:
        프로세스 설정으로 조립된 체인. 측정 모드면 고정 지연 체인이다.
        테스트는 이 의존성을 override한다.
    """
    settings = get_settings()
    if settings.ai_fixed_delay_enabled:
        return FixedDelayChain(settings.ai_fixed_delay_ms)
    return build_chain()


@lru_cache
def get_cache_writer() -> CacheWriter | None:
    """miss 경로 저장자를 프로세스당 1개만 만듭니다. 꺼져 있으면 `None`입니다.

    Returns:
        `CACHE_WRITE_ENABLED=false`면 `None` — 응답은 그대로 나가고 캐시만 채워지지 않는다.
        테스트는 이 의존성을 override한다.
    """
    if get_settings().ai_fixed_delay_enabled or not get_settings().cache_write_enabled:
        return None
    return build_cache_writer()


@router.post(
    "/internal/recommend",
    response_model=RecommendResponse,
    status_code=status.HTTP_200_OK,
    # 500 응답에도 상관 ID가 실려야 실패한 요청이 로그 상관에서 빠지지 않는다(계약 10절).
    dependencies=[Depends(remember_correlation_id)],
    responses={
        204: {"description": "만료된 요청 — 검색도 LLM 호출도 하지 않고 버렸다"},
        400: {"description": "계약 위반 — INVALID_REQUEST · QUERY_TOO_LONG"},
    },
)
async def recommend(
    payload: RecommendRequest,
    chain: Annotated[RecommendationChain | FixedDelayChain, Depends(get_chain)],
    writer: Annotated[CacheWriter | None, Depends(get_cache_writer)],
    background: BackgroundTasks,
) -> Any:
    """추천 1건을 수행하고 계약 5절의 응답을 돌려줍니다.

    Args:
        payload: 워커가 보낸 요청. `correlationId`는 큐 메시지와 같은 값이다.
        chain: 추천 체인.
        writer: miss 경로 저장자. `None`이면 저장하지 않는다.
        background: 응답 뒤에 돌 저장 작업을 싣는 자리.

    Returns:
        `ANSWERED` · `NO_EVIDENCE` · `DEGRADED` 응답(전부 `200`). 요청이 이미
        만료됐으면 본문 없는 `204`다 — 아무도 받지 않을 응답에 유료 호출을 쓰지 않는다.
    """
    # 처리 중 요청 수(#415)는 체인 실행만 센다 — 아래 캐시 저장은 응답 뒤라 넣지 않는다.
    with track_inflight():
        recommendation = await chain.run(payload.query, expires_at=to_utc(payload.expires_at))
    if recommendation is None:
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    response = RecommendResponse.of(payload.correlation_id, recommendation)
    if writer is not None:
        # 저장 대상 판정(`DEGRADED` · `NO_EVIDENCE` 제외)은 저장자가 **직전에** 한다 — 여기서
        # 거르면 판정이 호출자마다 갈린다.
        background.add_task(
            writer.store, payload.query, response.model_dump(mode="json", by_alias=True)
        )
    return response
