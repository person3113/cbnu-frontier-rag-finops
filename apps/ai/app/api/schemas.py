"""
이 모듈은 API 레이어에서 내부 두 엔드포인트의 요청·응답 스키마를 정의합니다.

상위(호출자): app.api.recommend · app.api.cache(엔드포인트) · app.api.errors(검증 실패 매핑)
하위(협력 모듈): pydantic, app.rag(체인 결과 타입), app.cache(조회 판정 타입)
워크플로우 단계: HTTP 수신 -> [계약 검증 · 직렬화] -> 캐시 조회 · 추천 체인 -> HTTP 응답

NOTE: 필드 이름은 `contracts/recommend-api.md` 3·5·6절과 `contracts/cache-lookup.md`
      3·4절이 소유합니다. 여기서 이름을 바꾸면 Spring(#27 · #142)과 계약이 갈립니다 —
      **계약을 먼저 고치고 구현을 맞춥니다.**

NOTE: **두 요청이 질문 필드를 같은 골격(`_QueryRequest`)에서 받습니다.** 길이 상한이
      두 계약에서 같은 값이어야 하는데(cache-lookup.md 3절), 따로 적으면 갈렸을 때
      증상이 "캐시 미스인 질문만 실패한다"로만 보입니다.

NOTE: **없는 값은 필드를 빼지 않고 `null`을 싣습니다**(계약 5절). 존재 여부로 분기하면
      Java와 Python의 역직렬화 기본값이 갈려 같은 응답이 두 언어에서 다르게 읽힙니다.
      그래서 응답 모델에 `exclude_none`을 쓰지 않습니다.
"""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator
from pydantic.alias_generators import to_camel

from app.cache import CacheResult, LookupOutcome
from app.rag import Recommendation, RecommendationOutcome, RetrievedDocument

# contracts/recommend-api.md 4절의 방어값. **명세가 아니라 계약이 소유한 값**이고,
# Spring 경계와 여기 두 곳에서 같은 값으로 건다. 근거(입력 2,500토큰 분해)는 계약 4절에 있다.
MAX_QUERY_LENGTH = 150
MIN_QUERY_LENGTH = 1


class _CamelModel(BaseModel):
    """계약이 camelCase라 별칭 생성만 공통으로 둔다."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class _QueryRequest(_CamelModel):
    """질문 한 문장을 받는 내부 요청의 공통 골격.

    사용자 식별자 · 대화 이력 · `topK` 같은 검색 노브는 **받지 않는다**
    (recommend-api.md 3절 · cache-lookup.md 3절). 받으면 캐시 키가 갈라져 `S-06`이
    깨지고 `K-5`·`K-7`이 같이 무너진다.
    """

    correlation_id: UUID
    query: str = Field(max_length=MAX_QUERY_LENGTH)

    @field_validator("query")
    @classmethod
    def _reject_blank(cls, value: str) -> str:
        """공백뿐인 질문을 거른다. 길이는 앞뒤 공백을 제거한 뒤에 잰다(계약 4절).

        원문을 그대로 돌려주는 이유는 정규화가 AI 서버의 검색 계층 책임이기 때문이다
        (contracts/embedding.md 3절). 여기서 잘라 두면 그 계층이 원문을 못 본다.
        """
        if len(value.strip()) < MIN_QUERY_LENGTH:
            raise ValueError("query must not be blank")
        return value


class RecommendRequest(_QueryRequest):
    """큐 컨슈머(워커)가 보내는 추천 요청 — 큐 **뒤**의 유료 경로 입구다."""

    expires_at: AwareDatetime


class CacheLookupRequest(_QueryRequest):
    """Spring 비동기 경로가 보내는 캐시 조회 요청 — 큐 **앞**이다(cache-lookup.md 3절).

    `expiresAt`을 받지 않는다. 만료 판정은 큐 뒤의 일이고, 조회는 짧고 유료 호출이 없어서
    "아무도 받지 않을 응답에 유료 호출을 쓰지 않는다"가 여기서는 걸리지 않는다.
    """


class EventPeriodPayload(_CamelModel):
    start_date: str
    end_date: str


class ItemPayload(_CamelModel):
    """근거 항목 하나. `description`은 **검색된 청크 원문 그대로**다(계약 6절).

    LLM이 만드는 것은 `answer` 하나뿐이다. 항목 상세까지 생성물이면 `S-02`의 검증
    ("답변에 나온 이름이 items 안에 있는가")에 대조할 원본이 사라진다.
    """

    content_id: str
    content_type: str
    title: str
    description: str
    address: str | None = None
    event_period: EventPeriodPayload | None = None

    @classmethod
    def of(cls, document: RetrievedDocument) -> ItemPayload:
        period = document.event_period
        return cls(
            content_id=document.content_id,
            content_type=document.content_type.value,
            title=document.title,
            description=document.description,
            address=document.address,
            event_period=(
                EventPeriodPayload(start_date=period.start_date, end_date=period.end_date)
                if period
                else None
            ),
        )


class MetaPayload(_CamelModel):
    """측정 필드. FinOps 리포트가 단가를 곱하는 원본이다(계약 8절).

    NOTE: 워커는 이 값을 메트릭과 로그로만 흘리고 사용자 응답 조립에 쓰지 않는다
          (contracts/queue.md 3절). 그래도 본문에 있는 이유는 이 값을 아는 유일한 자리가
          AI 서버이고, 계약에 고정해 두지 않으면 #28과 #35가 각자 다른 이름으로 남기기
          때문이다.
    """

    provider: str | None
    model: str | None
    input_tokens: int | None
    output_tokens: int | None
    prompt_version: str
    fallback_used: bool
    retrieved_count: int
    search_latency_ms: int | None
    llm_latency_ms: int | None


class RecommendResponse(_CamelModel):
    """추천 응답 본문. `ANSWERED` · `NO_EVIDENCE` · `DEGRADED` 전부 `200`으로 나간다.

    저하를 4xx로 내보내면 그 요청이 `K-1`(에러율 <1%)에 섞이고, **장애 격리가 동작한
    것이 지표상 실패로 집계된다**(계약 10절).
    """

    correlation_id: UUID
    outcome: RecommendationOutcome
    answer: str | None
    items: list[ItemPayload]
    degraded_reason: str | None
    meta: MetaPayload

    @classmethod
    def of(cls, correlation_id: UUID, recommendation: Recommendation) -> RecommendResponse:
        meta = recommendation.meta
        return cls(
            correlation_id=correlation_id,
            outcome=recommendation.outcome,
            answer=recommendation.answer,
            items=[ItemPayload.of(document) for document in recommendation.items],
            degraded_reason=(
                recommendation.degraded_reason.value if recommendation.degraded_reason else None
            ),
            meta=MetaPayload(
                provider=meta.provider,
                model=meta.model,
                input_tokens=meta.input_tokens,
                output_tokens=meta.output_tokens,
                prompt_version=meta.prompt_version,
                fallback_used=meta.fallback_used,
                retrieved_count=meta.retrieved_count,
                search_latency_ms=meta.search_latency_ms,
                llm_latency_ms=meta.llm_latency_ms,
            ),
        )


class CacheLookupResponse(_CamelModel):
    """캐시 조회 판정 — 히트도 미스도 전부 `200`이다(cache-lookup.md 4·6절).

    **응답 본문을 싣지 않는다.** `responseKey`까지이고 본문은 Spring이 Redis에서 일관된
    해싱으로 가져온다(ADR-012 결정 2번). 여기서 본문을 실어 보내면 이수계획서 산출물인
    클라이언트 사이드 해싱이 경로에서 사라진다.
    """

    correlation_id: UUID
    cache_result: CacheResult
    response_key: str | None
    embedding_latency_ms: int | None
    lookup_latency_ms: int
    cosine_distance: float | None
    lookup_timed_out: bool

    @classmethod
    def of(
        cls, correlation_id: UUID, outcome: LookupOutcome, *, lookup_latency_ms: int
    ) -> CacheLookupResponse:
        return cls(
            correlation_id=correlation_id,
            cache_result=outcome.result,
            response_key=outcome.response_key,
            embedding_latency_ms=outcome.embedding_latency_ms,
            lookup_latency_ms=lookup_latency_ms,
            cosine_distance=outcome.cosine_distance,
            lookup_timed_out=outcome.timed_out,
        )


def to_utc(moment: datetime) -> datetime:
    """만료 판정에 쓸 수 있도록 UTC로 맞춥니다. 계약은 UTC를 요구하지만 오프셋도 받습니다."""
    return moment.astimezone(UTC)
