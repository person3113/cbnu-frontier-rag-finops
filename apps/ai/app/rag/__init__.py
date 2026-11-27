"""
이 패키지는 RAG 계층입니다 — 검색 포트 · 프롬프트 템플릿 · 추천 체인이 여기 있습니다.

상위(호출자): app.api.recommend
하위(협력 모듈): app.llm(프로바이더 라우팅) · langchain-core(템플릿 · LCEL)
워크플로우 단계: 캐시 미스 -> [만료 판정 -> 검색 -> 프롬프트 -> LLM -> 응답 조립] -> 워커

NOTE: 바깥 계층은 이 `__init__`이 내보내는 이름만 씁니다. 검색 구현이 fixture에서 Chroma로
      바뀔 때(#137) 실제로 바뀐 건 `build_chain` 안쪽뿐이고, 그 사실이 이 경계로 보장됩니다.
      **`FixtureRetriever`는 지우지 않고 남깁니다** — 유사도를 보지 않는 구현이 하나 있어야
      체인 테스트가 검색 품질과 무관하게 `S-03` 분기를 고정할 수 있습니다.
"""

from app.rag.chain import (
    Recommendation,
    RecommendationChain,
    RecommendationMeta,
    RecommendationOutcome,
    build_chain,
)
from app.rag.documents import (
    ContentType,
    DocumentRetriever,
    EventPeriod,
    RetrievedDocument,
)
from app.rag.fixtures import FixtureRetriever
from app.rag.prompt import PROMPT_VERSION
from app.rag.search import ChromaDocumentRetriever

__all__ = [
    "PROMPT_VERSION",
    "ChromaDocumentRetriever",
    "ContentType",
    "DocumentRetriever",
    "EventPeriod",
    "FixtureRetriever",
    "Recommendation",
    "RecommendationChain",
    "RecommendationMeta",
    "RecommendationOutcome",
    "RetrievedDocument",
    "build_chain",
]
