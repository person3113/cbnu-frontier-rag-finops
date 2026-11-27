"""
이 모듈은 RAG 계층에서 추천 1건의 오케스트레이션(만료 판정 -> 검색 -> 생성 -> 조립)을 담당합니다.

상위(호출자): app.api.recommend (`POST /internal/recommend`)
하위(협력 모듈): app.rag.documents(검색 포트) · app.rag.search(Chroma 구현) ·
                app.rag.prompt(템플릿) · app.llm.router(프로바이더 라우팅) ·
                app.rag.instrumentation(계측)
워크플로우 단계: 캐시 미스 -> [만료 판정 -> 검색 -> 프롬프트 -> LLM -> 응답 조립] -> 워커

BUSINESS: **유료 호출을 내보내지 않는 관문이 두 개**다. 만료된 요청(`S-04` · K-5)과 근거가
          없는 요청(`S-03` · `S-02`)은 LLM을 호출하지 않는다. 둘 다 "아무 가치 없는 유료
          호출"이라는 같은 이유이고, 이 클래스가 그 조항이 실제로 집행되는 자리다.

NOTE: LangChain 체인(`RECOMMENDATION_PROMPT | RunnableLambda`)은 **생성 구간만** 덮습니다.
      `S-03` 분기를 체인 안의 브랜치로 넣지 않은 이유는, 근거가 없을 때 하는 일이
      "다른 경로로 간다"가 아니라 **체인을 시작조차 하지 않는다**이기 때문입니다.

NOTE: 저하 응답 수를 세는 자리가 여기입니다(ARCHITECTURE.md 8절 "응답 조립 지점").
      라우터에서 같이 세면 한 사건이 두 번 잡힙니다(app/llm/router.py).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from time import perf_counter

from langchain_core.prompts.string import StringPromptValue
from langchain_core.runnables import Runnable, RunnableLambda

from app.config import Settings, get_settings
from app.embedding import get_embedding_provider
from app.llm import DegradedReason, ProviderRouter, RoutedGeneration, build_router
from app.rag.documents import DocumentRetriever, RetrievedDocument
from app.rag.instrumentation import record_degraded, record_recommendation
from app.rag.prompt import PROMPT_VERSION, RECOMMENDATION_PROMPT, format_evidence
from app.rag.search import ChromaDocumentRetriever


class RecommendationOutcome(StrEnum):
    """추천 1건의 결과. **contracts/recommend-api.md 7절의 어휘를 그대로 쓴다.**

    메트릭 라벨 · HTTP 응답 · #37 리포트 표가 같은 값을 봐야 "사유별 저하 응답 수"가
    한 표에 들어간다. 만료 폐기는 여기 없다 — 응답 자체가 나가지 않으므로(`204`)
    `outcome`을 가질 수 없다.
    """

    ANSWERED = "ANSWERED"
    NO_EVIDENCE = "NO_EVIDENCE"
    DEGRADED = "DEGRADED"


@dataclass(frozen=True)
class RecommendationMeta:
    """측정 필드. contracts/recommend-api.md 8절의 `meta`와 1:1이다.

    NOTE: 토큰은 **프로바이더가 보고한 값만** 담는다. 추정치를 넣으면 계약 4절의
          토큰 환산을 검증할 대상이 사라진다.
    """

    provider: str | None
    model: str | None
    input_tokens: int | None
    output_tokens: int | None
    prompt_version: str
    fallback_used: bool
    retrieved_count: int
    search_latency_ms: int
    llm_latency_ms: int | None


@dataclass(frozen=True)
class Recommendation:
    """추천 응답 1건. `answer`와 `items`는 한 단위다(ADR-006).

    둘을 나눠 다루면 임계값 근처에서 다른 질문의 답변과 이 질문의 근거가 조합된다.
    """

    outcome: RecommendationOutcome
    answer: str | None
    items: tuple[RetrievedDocument, ...]
    degraded_reason: DegradedReason | None
    meta: RecommendationMeta

    @property
    def cacheable(self) -> bool:
        """캐시에 저장해도 되는 응답인가 — 저장 주체(#31)가 이 값으로 판정한다.

        저하 응답을 저장하면 장애가 지나간 뒤에도 답변 없는 응답이 TTL 만료까지 히트로
        계속 나온다(ADR-007).
        """
        return self.outcome is not RecommendationOutcome.DEGRADED


class RecommendationChain:
    """추천 1건을 처음부터 끝까지 수행한다 — 엔드포인트는 이 클래스만 호출한다.

    `api/`를 얇게 두기 위한 경계다(ARCHITECTURE.md 2절). 판정 · 검색 · 생성이 전부
    여기 있어야 큐 컨슈머든 다른 호출자든 같은 동작을 얻는다.
    """

    def __init__(
        self,
        retriever: DocumentRetriever,
        router: ProviderRouter,
        *,
        max_items: int,
    ) -> None:
        self._retriever = retriever
        self._router = router
        self._max_items = max_items
        self._generation: Runnable = RECOMMENDATION_PROMPT | RunnableLambda(self._generate)

    async def run(self, query: str, *, expires_at: datetime) -> Recommendation | None:
        """추천 1건을 수행합니다 — 이 계층의 유일한 진입점입니다.

        Args:
            query: 사용자 질문 원문. 길이 검증은 HTTP 경계가 이미 끝냈다
                (contracts/recommend-api.md 4절).
            expires_at: 요청 만료 시각(UTC). 이미 지났으면 검색도 LLM 호출도 하지 않는다.

        Returns:
            조립된 `Recommendation`. **만료된 요청이면 `None`** — 아무도 받지 않을
            응답이므로 만들지 않는다(`S-04` · K-5). 호출자는 `204`로 끝낸다.
        """
        if _has_expired(expires_at):
            # 워커가 발행 직전에 검사해도 HTTP 홉이 그 뒤에 있어, 검사 시점과 호출 시점이
            # 같지 않다. 만료 판정을 여기서 다시 하는 이유다(계약 3절).
            return None

        started = perf_counter()

        search_started = perf_counter()
        retrieved = await self._retriever.search(query, limit=self._max_items)
        search_latency_ms = _elapsed_ms(search_started)

        if not retrieved:
            return self._finish(_no_evidence(search_latency_ms), started=started)

        # 검색 구현이 상한을 넘겨 돌려줘도 항목 수는 `S-01`의 5건을 넘지 않는다.
        items = tuple(retrieved[: self._max_items])

        routed = await self._generation.ainvoke(
            {"query": query, "evidence": format_evidence(items)}
        )

        return self._finish(
            _assemble(
                routed,
                items=items,
                retrieved_count=len(retrieved),
                search_latency_ms=search_latency_ms,
            ),
            started=started,
        )

    async def _generate(self, prompt_value: StringPromptValue) -> RoutedGeneration:
        """LCEL 체인의 생성 단계. 라우터에 프롬프트 문자열 하나를 넘긴다.

        호출 상한을 요청마다 새로 만드는 이유는 그 수명이 요청 하나이기 때문이다.
        체인 길이에 맞춘 값은 라우터가 안다(`ProviderRouter.new_budget`).
        """
        return await self._router.route(prompt_value.to_string(), budget=self._router.new_budget())

    def _finish(self, recommendation: Recommendation, *, started: float) -> Recommendation:
        """응답 조립을 마치고 측정값을 남깁니다 — 8절이 말한 "응답 조립 지점"입니다."""
        record_recommendation(
            recommendation.outcome,
            duration_seconds=perf_counter() - started,
        )
        if recommendation.degraded_reason is not None:
            record_degraded(recommendation.degraded_reason)
        return recommendation


def build_chain(settings: Settings | None = None) -> RecommendationChain:
    """설정에 맞는 추천 체인을 조립합니다 — 체인의 유일한 생성 지점입니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        Chroma 검색과 프로바이더 라우터가 물려 있는 `RecommendationChain`.

    NOTE: 검색은 **프로세스에 하나뿐인 `EmbeddingProvider`**를 받는다(ADR-013 결정 3번).
          여기서 새로 만들면 적재와 검색이 다른 인스턴스를 지나고, 모델이 두 벌 상주한다.
          컬렉션은 첫 검색에서 연다 — 조립 시점에 열면 Chroma가 늦게 뜬 날 기동이 막힌다.
    """
    resolved = settings or get_settings()
    return RecommendationChain(
        ChromaDocumentRetriever(
            get_embedding_provider(),
            max_distance=resolved.retrieval_max_distance,
            candidate_multiplier=resolved.retrieval_candidate_multiplier,
        ),
        build_router(resolved),
        max_items=resolved.recommend_max_items,
    )


# ---- 결과 조립 ----


def _assemble(
    routed: RoutedGeneration,
    *,
    items: tuple[RetrievedDocument, ...],
    retrieved_count: int,
    search_latency_ms: int,
) -> Recommendation:
    """라우팅 결과를 응답 1건으로 조립합니다.

    저하여도 `items`를 버리지 않는다 — 검색은 성공했고 그 근거는 이미 손에 있다.
    답변만 포기하는 것이 `S-04`의 부분 응답이다.
    """
    usage = routed.result.usage if routed.result else None
    meta = RecommendationMeta(
        provider=routed.provider,
        model=usage.model if usage else None,
        input_tokens=usage.input_tokens if usage else None,
        output_tokens=usage.output_tokens if usage else None,
        prompt_version=PROMPT_VERSION,
        fallback_used=routed.fallback_used,
        retrieved_count=retrieved_count,
        search_latency_ms=search_latency_ms,
        llm_latency_ms=routed.result.latency_ms if routed.result else None,
    )

    if routed.degraded or routed.result is None:
        return Recommendation(
            outcome=RecommendationOutcome.DEGRADED,
            answer=None,
            items=items,
            degraded_reason=routed.degraded_reason or DegradedReason.AI_PATH_FAILED,
            meta=meta,
        )

    return Recommendation(
        outcome=RecommendationOutcome.ANSWERED,
        answer=routed.result.text,
        items=items,
        degraded_reason=None,
        meta=meta,
    )


def _no_evidence(search_latency_ms: int) -> Recommendation:
    """근거를 못 찾은 결과를 만듭니다. **저하가 아니다** — 검색은 정상이었다.

    `degradedReason`이 없는 것이 `S-03`과 `S-04`를 가르는 지점이고, 이 구분이 없으면
    #37이 "큐에서 막힌 것"과 "추천할 데이터가 없는 것"을 같은 줄에 세운다.
    """
    return Recommendation(
        outcome=RecommendationOutcome.NO_EVIDENCE,
        answer=None,
        items=(),
        degraded_reason=None,
        meta=RecommendationMeta(
            provider=None,
            model=None,
            input_tokens=None,
            output_tokens=None,
            prompt_version=PROMPT_VERSION,
            fallback_used=False,
            retrieved_count=0,
            search_latency_ms=search_latency_ms,
            llm_latency_ms=None,
        ),
    )


def _has_expired(expires_at: datetime) -> bool:
    return expires_at <= datetime.now(UTC)


def _elapsed_ms(started: float) -> int:
    return int((perf_counter() - started) * 1000)
