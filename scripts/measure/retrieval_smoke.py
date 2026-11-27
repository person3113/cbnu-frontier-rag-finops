"""
이 스크립트는 측정 계층에서 **Chroma 검색이 관련 문서를 올리는지 눈으로 보게** 합니다 (#137).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.rag.search(검색 구현) · app.embedding(질의 벡터) · app.store(컬렉션)
워크플로우 단계: 적재(#136) -> [스모크 확인 · 거리 분포] -> 하한 초기값 결정 -> 정량 평가(#70)

BUSINESS: **`NO_EVIDENCE` 하한을 숫자만 보고 정하지 않기 위한 회차다.** 낮으면 무관한 항목이
          근거로 들어가 `S-02` 검증이 무너지고, 높으면 `NO_EVIDENCE`가 남발된다. 그래서
          적재 범위 안팎의 질의를 나란히 돌려 **두 무리의 거리가 갈리는 자리**를 본다.

NOTE: **정량 평가가 아니다.** Top-1/Top-3 정답률과 모델 3종 비교는 #70이고, 여기서 나오는
      값은 그 회차가 조정할 초기값의 근거다. 질의도 12개뿐이라 통계로 쓸 수 없다.

NOTE: LLM을 호출하지 않는다 — 비용 0원이다. 실제 임베딩 모델(약 470 MB)과 떠 있는 Chroma가
      필요하고, 둘 다 이미 적재에 쓴 것이다.

실행 방법 (저장소 루트에서. 호스트 포트는 8001이다 — CONVENTIONS.md 6절):

    CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe scripts/measure/retrieval_smoke.py
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

_AI_ROOT = Path(__file__).resolve().parents[2] / "apps" / "ai"
if str(_AI_ROOT) not in sys.path:
    sys.path.insert(0, str(_AI_ROOT))

from app.config import get_settings  # noqa: E402
from app.embedding.factory import build_provider  # noqa: E402
from app.store import get_rag_documents  # noqa: E402

DEFAULT_QUERY_FILE = Path(__file__).resolve().parent / "queries" / "retrieval-smoke-queries.txt"

# 한 질의에서 눈으로 볼 청크 수. 되묶기 전의 **청크** 단위라 항목 5건보다 넉넉해야
# "같은 콘텐츠가 몇 개씩 올라오는가"가 보인다.
TOP_K = 10


def load_queries(path: Path) -> list[tuple[str, str]]:
    """질의 파일을 `(그룹, 질의)` 목록으로 읽습니다 — `#` 줄이 그룹 이름입니다."""
    group = "(미분류)"
    queries: list[tuple[str, str]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            group = stripped.lstrip("# ").strip()
            continue
        queries.append((group, stripped))
    return queries


async def run(queries: list[tuple[str, str]], *, top_k: int) -> None:
    """질의마다 근접 청크를 뽑아 거리와 함께 찍습니다 — 사람이 읽는 것이 산출물입니다."""
    settings = get_settings()
    provider = build_provider(settings=settings)
    await provider.startup()
    collection = get_rag_documents()

    print(f"collection={collection.name} count={collection.count()}")
    print(f"model={settings.embedding_model} revision={settings.embedding_revision[:8]}")
    print(f"현재 설정 하한: RETRIEVAL_MAX_DISTANCE={settings.retrieval_max_distance}\n")

    try:
        current_group = None
        for group, query in queries:
            if group != current_group:
                current_group = group
                print(f"\n===== {group} =====")

            vector = await provider.embed_query(query)
            result = collection.query(
                query_embeddings=[vector],
                n_results=top_k,
                include=["documents", "metadatas", "distances"],
            )
            _print_query(query, result, max_distance=settings.retrieval_max_distance)
    finally:
        await provider.shutdown()


def _print_query(query: str, result: dict, *, max_distance: float) -> None:
    distances = result["distances"][0]
    metadatas = result["metadatas"][0]
    documents = result["documents"][0]

    hits = [distance for distance in distances if distance <= max_distance]
    contents = {metadata["contentId"] for metadata in metadatas}
    print(
        f"\n[{query}]\n  최근접={distances[0]:.4f} 최원거리={distances[-1]:.4f} "
        f"고유콘텐츠={len(contents)}/{len(distances)} 현재하한통과={len(hits)}"
    )
    for distance, metadata, document in zip(distances, metadatas, documents, strict=True):
        mark = "O" if distance <= max_distance else "."
        print(
            f"  {mark} {distance:.4f}  {metadata['contentId']:<12} "
            f"{metadata['title'][:24]:<24} {document[:44].replace(chr(10), ' ')}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python scripts/measure/retrieval_smoke.py",
        description="Chroma 검색의 거리 분포를 눈으로 본다. LLM을 호출하지 않는다.",
    )
    parser.add_argument("--queries", type=Path, default=DEFAULT_QUERY_FILE)
    parser.add_argument("--top-k", type=int, default=TOP_K)
    args = parser.parse_args(argv)

    asyncio.run(run(load_queries(args.queries), top_k=args.top_k))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
