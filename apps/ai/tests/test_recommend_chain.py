"""
이 모듈은 추천 체인의 **유료 호출 관문 두 개**와 결과 조립을 확인합니다.

대상: app.rag.chain(만료 판정 · `S-03` 분기 · 저하 조립) · app.rag.prompt(근거 제약)
워크플로우 단계: [체인 검증] -> HTTP 계약 검증(test_recommend_api) -> Spring 연동(#27)

NOTE: 프로바이더는 전부 목입니다. "호출되지 않았다"를 호출 횟수로 세는 것이 이 파일의
      핵심이라, 실호출로는 애초에 검증할 수 없습니다.

NOTE: **답변 품질을 판정하지 않습니다.** 검색이 고정 fixture라 여기서 재면 fixture의
      품질을 재게 됩니다. `S-02`의 실제 검증("답변에 나온 이름이 items 안에 있는가")은
      Chroma 검색이 붙는 #26 이후입니다.
"""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from app.llm import CallOutcome, DegradedReason, LLMCallError, LLMProvider, LLMUsage, ProviderRouter
from app.rag import (
    ContentType,
    DocumentRetriever,
    RecommendationChain,
    RecommendationOutcome,
    RetrievedDocument,
)
from app.rag.fixtures import DEFAULT_FIXTURES, FixtureRetriever
from app.rag.prompt import PROMPT_VERSION, format_evidence

# ---- 목 ----


class _CountingRetriever(DocumentRetriever):
    """검색 호출 여부를 세는 포트 구현. 만료 요청이 검색조차 하지 않음을 확인한다."""

    def __init__(self, documents: Sequence[RetrievedDocument] = DEFAULT_FIXTURES) -> None:
        self._documents = tuple(documents)
        self.calls = 0
        self.last_limit: int | None = None

    async def search(self, query: str, *, limit: int) -> Sequence[RetrievedDocument]:
        self.calls += 1
        self.last_limit = limit
        # 상한을 무시하고 전부 돌려준다 — 체인 쪽 절단이 실제로 도는지 보기 위해서다.
        return self._documents


class _Answering(LLMProvider):
    def __init__(self, text: str = "국립중앙과학관을 추천합니다.") -> None:
        super().__init__(model="mock-answering", timeout_seconds=1.0)
        self.name = "gemini"
        self.calls = 0
        self.prompts: list[str] = []
        self._text = text

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        self.calls += 1
        self.prompts.append(prompt)
        return self._text, LLMUsage(model=self._model, input_tokens=2431, output_tokens=218)


class _Failing(LLMProvider):
    def __init__(self) -> None:
        super().__init__(model="mock-failing", timeout_seconds=1.0)
        self.name = "gemini"
        self.calls = 0

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        self.calls += 1
        raise LLMCallError("provider is down", outcome=CallOutcome.ERROR)


def _chain(
    provider: LLMProvider | None = None,
    retriever: DocumentRetriever | None = None,
    *,
    max_items: int = 5,
) -> RecommendationChain:
    providers = [provider] if provider else []
    return RecommendationChain(
        retriever or _CountingRetriever(),
        ProviderRouter(providers, failure_threshold=3, reset_seconds=30.0),
        max_items=max_items,
    )


def _run(
    chain: RecommendationChain,
    query: str = "가족이랑 주말에 갈 만한 대전 실내 여행지",
    *,
    ttl_seconds: float = 30.0,
):
    expires_at = datetime.now(UTC) + timedelta(seconds=ttl_seconds)
    return asyncio.run(chain.run(query, expires_at=expires_at))


# ---- S-03: 근거가 없으면 LLM을 호출하지 않는다 ----


def test_empty_search_never_calls_the_llm() -> None:
    """근거 없이 추천을 시키면 정의상 환각이고(S-02 위반) 동시에 무가치한 유료 호출이다."""
    provider = _Answering()
    result = _run(_chain(provider, FixtureRetriever(documents=())))

    assert provider.calls == 0, "근거가 없는데 LLM 호출이 나갔다"
    assert result is not None
    assert result.outcome is RecommendationOutcome.NO_EVIDENCE
    assert result.answer is None
    assert result.items == ()


def test_no_evidence_is_not_a_degraded_response() -> None:
    """검색은 정상이었으므로 저하가 아니다 — 이 구분이 없으면 #37이 둘을 같은 줄에 세운다."""
    result = _run(_chain(_Answering(), FixtureRetriever(documents=())))

    assert result is not None
    assert result.degraded_reason is None
    assert result.meta.provider is None
    assert result.meta.retrieved_count == 0
    assert result.meta.llm_latency_ms is None


# ---- S-04 · K-5: 만료된 요청은 LLM을 호출하지 않는다 ----


def test_expired_request_skips_both_search_and_generation() -> None:
    """아무도 받지 않을 응답에 유료 호출을 쓰지 않는다(계약 3절 · queue.md 2절)."""
    provider, retriever = _Answering(), _CountingRetriever()

    result = _run(_chain(provider, retriever), ttl_seconds=-1)

    assert result is None, "만료된 요청인데 응답을 만들었다"
    assert retriever.calls == 0
    assert provider.calls == 0


# ---- S-02: 프롬프트가 검색 항목만을 근거 범위로 제약한다 ----


def test_prompt_carries_only_the_retrieved_items() -> None:
    """프롬프트의 근거 블록과 응답 items의 원문이 같은 값이어야 S-02 검증이 성립한다."""
    provider = _Answering()
    result = _run(_chain(provider, max_items=5))

    assert result is not None
    prompt = provider.prompts[0]
    for item in result.items:
        assert item.description in prompt, "응답 근거가 프롬프트에 실리지 않았다"
    assert format_evidence(result.items) in prompt


def test_answer_is_the_only_generated_field() -> None:
    """항목 상세는 LLM이 다시 서술하지 않는다 — 검색 원문이 그대로 나간다(계약 6절)."""
    result = _run(_chain(_Answering()))

    assert result is not None
    originals = {document.content_id: document.description for document in DEFAULT_FIXTURES}
    for item in result.items:
        assert item.description == originals[item.content_id]


# ---- S-01: 기준값 ----


def test_items_are_capped_at_the_configured_count() -> None:
    """근거 항목 5건은 S-01의 기준값이고, 검색이 더 돌려줘도 넘지 않는다."""
    retriever = _CountingRetriever()

    result = _run(_chain(_Answering(), retriever, max_items=2))

    assert result is not None
    assert retriever.last_limit == 2
    assert len(result.items) == 2
    assert result.meta.retrieved_count == len(DEFAULT_FIXTURES), "절단 전 건수여야 한다"


# ---- S-04: 저하 ----


def test_generation_failure_keeps_the_evidence() -> None:
    """답변만 포기하고 손에 있는 근거는 그대로 내보낸다 — 요청은 실패로 끝나지 않는다."""
    result = _run(_chain(_Failing()))

    assert result is not None
    assert result.outcome is RecommendationOutcome.DEGRADED
    assert result.answer is None
    assert result.degraded_reason is DegradedReason.AI_PATH_FAILED
    assert len(result.items) == 5
    assert result.cacheable is False, "저하 응답을 저장하면 장애가 TTL 동안 굳는다(ADR-007)"


def test_answered_result_is_cacheable() -> None:
    result = _run(_chain(_Answering()))

    assert result is not None and result.cacheable is True


# ---- 측정 지점 (ARCHITECTURE.md 8절) ----


def test_meta_carries_the_finops_breakdown() -> None:
    """FinOps 리포트가 단가를 곱하는 원본이다. 추정치가 아니라 프로바이더 보고값이다."""
    result = _run(_chain(_Answering()))

    assert result is not None
    meta = result.meta
    assert meta.provider == "gemini"
    assert meta.model == "mock-answering"
    assert (meta.input_tokens, meta.output_tokens) == (2431, 218)
    assert meta.prompt_version == PROMPT_VERSION
    assert meta.fallback_used is False
    assert meta.llm_latency_ms is not None and meta.search_latency_ms >= 0


def test_outcome_distribution_is_counted() -> None:
    """outcome 분포가 없으면 "추천 못 함"과 "생성 실패"를 회차 단위로 못 나눈다."""
    from app.rag.instrumentation import _DEGRADED_COUNTER, _OUTCOME_COUNTER

    before = _OUTCOME_COUNTER.labels(outcome="DEGRADED")._value.get()
    before_reason = _DEGRADED_COUNTER.labels(reason="AI_PATH_FAILED")._value.get()

    _run(_chain(_Failing()))

    assert _OUTCOME_COUNTER.labels(outcome="DEGRADED")._value.get() == before + 1
    assert _DEGRADED_COUNTER.labels(reason="AI_PATH_FAILED")._value.get() == before_reason + 1


# ---- 검색 포트 ----


def test_fixture_retriever_honours_the_limit() -> None:
    """#26이 이 자리에 Chroma 검색을 넣는다. 포트 계약은 상한을 지키는 것이다."""
    documents = asyncio.run(FixtureRetriever().search("질문", limit=3))

    assert len(documents) == 3
    assert documents[0].content_type is ContentType.TOURIST_SPOT
