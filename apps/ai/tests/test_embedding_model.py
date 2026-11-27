"""
이 모듈은 **실제 로컬 모델**이 계약대로 도는지 확인합니다 — 기본 실행에서는 건너뜁니다.

대상: app.embedding.local(리비전 고정 로드) · app.embedding.base(차원 · 정규화)
워크플로우 단계: [실모델 검증] -> Chroma 적재(#26) -> 처리량·메모리 실측(#70)

실행 방법 (첫 실행은 약 470 MB를 내려받는다):

    cd apps/ai
    RUN_LOCAL_EMBEDDING=1 pytest -m model -s

NOTE: 마커와 환경변수를 **둘 다** 겁니다. 매 PR 검증에 넣으면 네트워크가 없는 환경에서
      `pytest`가 통째로 실패하고, CI(#34)가 회차마다 모델을 내려받게 됩니다.

NOTE: 여기서 재는 건 "도는가"까지입니다. **처리량·상주 메모리 실측은 #70**이고, 그 수치가
      산정치(수십 QPS · 0.9~1.4 GiB)를 벗어나면 ADR-013 결정 4번의 완화책 순서로 갑니다.
"""

from __future__ import annotations

import asyncio
import math
import os

import pytest

from app.config import get_settings
from app.embedding import build_provider

pytestmark = pytest.mark.model

_QUERY = "충북에서 아이랑 갈 만한 곳 알려줘"
_RELEVANT = "상당산성은 청주에 있는 조선 시대 산성으로 가족 나들이 코스로 알려져 있다"
_UNRELATED = "국제 유가가 배럴당 3달러 내리며 정유주 주가가 하락했다"


@pytest.mark.skipif(
    os.getenv("RUN_LOCAL_EMBEDDING") != "1",
    reason="실모델 검증은 RUN_LOCAL_EMBEDDING=1 일 때만 돈다",
)
def test_pinned_revision_produces_384_dim_unit_vectors() -> None:
    """계약 1절의 모델·리비전으로 실제 로드해 384차원 단위벡터가 나오는지 본다."""
    provider = build_provider("local", settings=get_settings())

    async def embed() -> tuple[list[float], list[list[float]]]:
        await provider.startup()
        try:
            return await provider.embed_query(_QUERY), await provider.embed_documents(
                [_RELEVANT, _UNRELATED]
            )
        finally:
            await provider.shutdown()

    query_vector, document_vectors = asyncio.run(embed())

    for vector in [query_vector, *document_vectors]:
        assert len(vector) == 384
        assert math.isclose(_norm(vector), 1.0, rel_tol=1e-6)

    # 프리픽스가 제대로 붙었는지를 값으로 확인하는 유일한 방법이다 — 안 붙거나 섞이면
    # 성능이 조용히 떨어지고(계약 2절), 그 증상이 바로 이 순서가 뒤집히는 것이다.
    assert _cosine(query_vector, document_vectors[0]) > _cosine(query_vector, document_vectors[1])


def _norm(vector: list[float]) -> float:
    return math.sqrt(sum(value * value for value in vector))


def _cosine(left: list[float], right: list[float]) -> float:
    """둘 다 L2 정규화돼 있으므로 내적이 곧 코사인 유사도다."""
    return sum(a * b for a, b in zip(left, right, strict=True))
