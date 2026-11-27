"""
이 스크립트는 측정 계층에서 **검색 품질을 숫자로** 재고 모델 3종을 같은 코퍼스로 비교합니다 (#275).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.embedding(벡터) · app.store(평가 컬렉션) · batch.ingest(적재 본체) ·
                batch.normalize(시도 표기 정규화) · app.rag.search(지역 필터 조건, #272)
워크플로우 단계: 청킹(#135) -> [평가 컬렉션 적재 · 세 갈래 채점] -> 모델 판정 -> #272 · #32

BUSINESS: **`#137`의 스모크 회차는 눈으로 본 것이다.** 거리 분포가 갈리는 것은 봤지만
          "맞는 문서가 올라오는가"를 재지 않아 기본 모델도 `RETRIEVAL_MAX_DISTANCE`도
          `Q-5`도 확정되지 않은 채로 남았다. 이 스크립트가 그 셋의 입력을 만든다.

NOTE: **정답을 사람이 라벨링하지 않는다.** 라벨링한 정답 세트는 만드는 비용이 크고 재현도
      안 된다. 대신 정답이 데이터에서 나오는 세 갈래로 나눈다 —
      known-item은 정답이 `contentId` 하나, 범주형은 정답이 메타데이터 조건, 대칭쌍은
      쌍의 설계 자체가 정답이다.

NOTE: **운영 `rag_documents`를 건드리지 않는다.** 모델을 바꿔 가며 같은 컬렉션에 넣으면
      회차마다 기본 모델을 20분 걸려 되돌려 놓아야 하고, 되돌리기 전에 검색을 한 번 돌리면
      그게 무슨 모델의 결과인지 아무도 모른다. `eval_*` 컬렉션을 따로 쓴다.

NOTE: **채점 라벨의 `sido`는 정제본에서 읽는다** — `contentId -> sido` 표로 사후 대조한다.
      #272부터 청크 메타데이터에도 `sido`가 실리지만, 라벨을 메타데이터에서 읽으면 필터와
      채점이 같은 값을 보게 되어 "필터가 맞게 걸렀나"를 잴 수 없다.

NOTE: **`--region-filter`가 온라인 경로와 같은 지역 필터를 건다** (#272). 끄고 켠 두 회차를
      같은 컬렉션에서 돌리면 필터만의 효과가 나온다. 켜려면 컬렉션이 `sido` 메타데이터와 함께
      적재돼 있어야 한다(#272 이후 청킹 산출물로 `--ingest`).

실행 방법 (저장소 루트에서. 호스트 포트는 8001이다 — CONVENTIONS.md 6절):

    # 1) 평가 컬렉션에 적재한다 (모델당 한 번. 수십 분)
    CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe scripts/measure/retrieval_eval.py \
        --preset default --ingest

    # 2) 채점만 다시 돌린다 (--region-filter: 온라인 경로와 같은 지역 필터를 건다)
    CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe scripts/measure/retrieval_eval.py \
        --preset default [--region-filter]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter

_REPO_ROOT = Path(__file__).resolve().parents[2]
_AI_ROOT = _REPO_ROOT / "apps" / "ai"
if str(_AI_ROOT) not in sys.path:
    sys.path.insert(0, str(_AI_ROOT))

from app.config import Settings, get_settings  # noqa: E402
from app.embedding import EmbeddingProvider  # noqa: E402
from app.embedding.base import DOCUMENT_PREFIX, QUERY_PREFIX, EmbeddingBackend  # noqa: E402
from app.embedding.factory import build_provider  # noqa: E402
from app.rag.search import region_filter  # noqa: E402
from app.store import evaluation_collection_name, get_collection  # noqa: E402
from batch.ingest import fingerprint, ingest_chunks, load_chunks  # noqa: E402
from batch.normalize import normalize_sido  # noqa: E402
from batch.state import IngestCheckpoint  # noqa: E402

DEFAULT_SPEC = Path(__file__).resolve().parent / "queries" / "retrieval-eval.json"
DEFAULT_CHUNK_DIR = _REPO_ROOT / "data" / "chunks"
DEFAULT_REFINED_DIR = _REPO_ROOT / "data" / "refined"
DEFAULT_STATE_DIR = _REPO_ROOT / "data" / "eval"

# 되묶은 뒤 채점에 쓰는 콘텐츠 수. `S-01`의 근거 5건과 같은 값이다 — 응답에 실리는 범위
# 밖에서 맞히는 건 사용자가 못 보는 정확도라 세지 않는다.
SCORING_LIMIT = 5

# 되묶기 전에 받아 올 청크 배수. `RETRIEVAL_CANDIDATE_MULTIPLIER`와 같은 이유다 —
# 콘텐츠 1건이 여러 청크로 갈려 있어 청크 5개로는 콘텐츠 5건이 안 된다.
CANDIDATE_MULTIPLIER = 5

# known-item에서 정답 순위를 어디까지 찾아볼지. Top-1/Top-3만 보고할 것이라도 넉넉히 받아
# **몇 등으로 밀렸는지**를 남긴다 — "못 맞혔다"와 "7등이었다"는 다른 신호다.
RANK_DEPTH = 20

# 기준선(OpenAI)의 적재 배치 크기. `EMBEDDING_BATCH_SIZE`(32)를 쓰지 않는다 —
# 그 값은 **로컬 모델이 한 번에 올릴 수 있는 양**에서 나왔고(contracts/embedding.md 1.1절),
# API 경로에서는 배치 하나가 HTTP 왕복 하나라 32로는 1만 6천 청크에 531번을 왕복한다.
# 벡터는 배치 크기와 무관하므로 **회차의 결과는 달라지지 않고 걸리는 시간만 줄어든다.**
BASELINE_BATCH_SIZE = 256


@dataclass(frozen=True)
class ModelPreset:
    """비교 대상 모델 하나. 컬렉션과 상태 디렉터리가 이 `label`로 갈린다.

    Attributes:
        label: 회차 안의 별명. `eval_<label>` 컬렉션 이름이 된다.
        model: 모델 이름. 로컬은 Hugging Face 저장소, 기준선은 OpenAI 모델 이름이다.
        revision: 고정할 리비전. **이름이 같아도 리비전이 다르면 거리 분포가 달라진다**
            (contracts/embedding.md 1절). OpenAI는 리비전 개념이 없어 `api`로 적는다.
        dimension: 벡터 차원. `EmbeddingProvider`가 계약으로 검사한다.
        backend: `local`이면 `app/embedding/`의 어댑터, `openai`면 아래 기준선 어댑터.
    """

    label: str
    model: str
    revision: str
    dimension: int
    backend: str


# 비교 대상 셋 (#70 본문 · ADR-013 결정 2번 · 6번).
# **`default`의 값은 `app/config.py`에서 받지 않고 여기 적는다** — 설정이 바뀌어도 지난
# 회차의 표가 무엇을 잰 것인지 남아야 한다.
PRESETS: dict[str, ModelPreset] = {
    "default": ModelPreset(
        label="default",
        model="dragonkue/multilingual-e5-small-ko-v2",
        revision="fcfc26bf355882620c48df58be112275bd756f50",
        dimension=384,
        backend="local",
    ),
    "fallback": ModelPreset(
        label="fallback",
        model="intfloat/multilingual-e5-small",
        revision="614241f622f53c4eeff9890bdc4f31cfecc418b3",
        dimension=384,
        backend="local",
    ),
    # ADR-013 결정 6번: 외부 임베딩 API는 **오프라인 품질 기준선으로만** 남는다.
    # 런타임 경로에 없으므로 어댑터도 `app/embedding/`이 아니라 이 스크립트 안에 있다.
    "baseline": ModelPreset(
        label="baseline",
        model="text-embedding-3-small",
        revision="api",
        dimension=1536,
        backend="openai",
    ),
}


# ---- 기준선 어댑터 (측정 전용) ----


class OpenAIBaselineBackend(EmbeddingBackend):
    """OpenAI 임베딩 API를 **오프라인 기준선 비교에만** 쓰는 어댑터입니다.

    NOTE: **이 클래스는 `app/`에 두지 않는다.** 큐 앞은 요청 100%가 지나는 자리라 거기에
          외부 호출을 두면 이 과제가 막으려던 구조를 캐시 계층에 재현한다(ADR-013 결정 1번).
          `app/embedding/`에 두면 설정 한 줄로 런타임 경로에 올라갈 수 있게 되므로,
          올라갈 수 없는 자리인 `scripts/measure/`에 둔다.

    NOTE: **E5 프리픽스를 떼고 보낸다.** `passage: `·`query: `는 E5 계열의 학습 규약이지
          임베딩 일반의 규약이 아니다(contracts/embedding.md 2절). 붙인 채로 보내면
          기준선에만 없는 토큰이 붙어 비교가 기준선에 불리해진다. 프리픽스를 붙이는 자리는
          `EmbeddingProvider` 하나라는 계약은 그대로 두고, 여기서 벗긴다.
    """

    name = "openai"

    #: 벗겨 낼 E5 프리픽스. **여기서 문자열로 적지 않는다** — 계약의 값은 `base`에 있다.
    _PREFIXES = (DOCUMENT_PREFIX, QUERY_PREFIX)

    def __init__(self, *, model: str, batch_size: int) -> None:
        self._model = model
        self._batch_size = batch_size
        self._client = None

    def load(self) -> None:
        """SDK 클라이언트를 만듭니다. 키는 `app/config.py`가 `.env`에서 읽습니다."""
        from openai import OpenAI

        settings = get_settings()
        if settings.openai_api_key is None:
            raise RuntimeError(
                "OPENAI_API_KEY가 없다. 기준선 회차는 키가 있어야 돈다 — "
                "로컬 2종만 재려면 --preset default / fallback으로 돌린다."
            )
        self._client = OpenAI(api_key=settings.openai_api_key.get_secret_value())

    def encode(self, texts: list[str]) -> list[list[float]]:
        """프리픽스를 벗겨 API로 보냅니다. L2 정규화는 `base`가 합니다."""
        if self._client is None:
            raise RuntimeError("client is not loaded; call load() first")

        stripped = [self._strip_prefix(text) for text in texts]
        vectors: list[list[float]] = []
        for start in range(0, len(stripped), self._batch_size):
            batch = stripped[start : start + self._batch_size]
            response = self._client.embeddings.create(model=self._model, input=batch)
            vectors.extend([item.embedding for item in response.data])
        return vectors

    def close(self) -> None:
        self._client = None

    @classmethod
    def _strip_prefix(cls, text: str) -> str:
        for prefix in cls._PREFIXES:
            if text.startswith(prefix):
                return text[len(prefix) :]
        return text


# ---- 조립 ----


def preset_settings(preset: ModelPreset, settings: Settings) -> Settings:
    """프리셋의 모델·차원을 얹은 설정 사본을 만듭니다 — 프로세스 설정은 건드리지 않습니다."""
    update = {
        "embedding_model": preset.model,
        "embedding_revision": preset.revision,
        "embedding_dimension": preset.dimension,
    }
    if preset.backend == "openai":
        update["embedding_batch_size"] = BASELINE_BATCH_SIZE
    return settings.model_copy(update=update)


def build_preset_provider(preset: ModelPreset, settings: Settings) -> EmbeddingProvider:
    """프리셋에 맞는 provider를 조립합니다 — 프리픽스·정규화는 어느 쪽이든 `base`가 겁니다."""
    resolved = preset_settings(preset, settings)
    if preset.backend != "openai":
        return build_provider("local", settings=resolved)

    return EmbeddingProvider(
        OpenAIBaselineBackend(model=preset.model, batch_size=resolved.embedding_batch_size),
        dimension=resolved.embedding_dimension,
        max_concurrency=resolved.embedding_max_concurrency,
        timeout_seconds=resolved.embedding_timeout_seconds,
    )


def ingest_for_preset(
    preset: ModelPreset,
    *,
    chunk_dir: Path,
    state_dir: Path,
    settings: Settings,
    provider: EmbeddingProvider,
    reset: bool,
) -> dict:
    """평가 컬렉션에 코퍼스를 적재합니다 — **적재 본체는 `batch.ingest`를 그대로 씁니다.**

    Args:
        preset: 비교 대상 모델.
        chunk_dir: 청크 산출물 디렉터리.
        state_dir: 체크포인트가 사는 곳. 프리셋마다 갈린다.
        settings: 프리셋이 얹힌 설정.
        provider: 로드가 끝난 provider.
        reset: 체크포인트를 버리고 처음부터 넣을지.

    Returns:
        적재 회차 요약.

    NOTE: 적재 루프를 여기서 다시 쓰지 않는다. 배치 크기·체크포인트·upsert가 운영 경로와
          조금이라도 다르면 "평가에서는 맞는데 운영에서는 아닌" 숫자가 나온다.
    """
    chunks = load_chunks(chunk_dir)
    collection = get_collection(evaluation_collection_name(preset.label))
    state_path = state_dir / preset.label / "checkpoint.json"
    if reset and state_path.exists():
        state_path.unlink()

    checkpoint = IngestCheckpoint.load_or_create(
        state_path,
        job=preset.label,
        fingerprint=fingerprint(chunks, settings),
        total_chunks=len(chunks),
    )

    started = perf_counter()
    result = ingest_chunks(
        chunks,
        collection=collection,
        provider=provider,
        checkpoint=checkpoint,
        state_path=state_path,
        settings=settings,
    )
    return {
        "chunks": result.total_chunks,
        "collectionCount": result.collection_count,
        "completed": result.completed,
        "elapsedSeconds": round(perf_counter() - started, 1),
    }


# ---- 라벨 ----


def load_sido_labels(refined_dir: Path) -> dict[str, str | None]:
    """정제본에서 `contentId -> sido` 표를 읽습니다 — **채점 라벨이지 필터가 아닙니다.**

    Args:
        refined_dir: 정제본 JSONL이 있는 디렉터리.

    Returns:
        콘텐츠 식별자에서 표준 시도명으로의 표. 미상은 `None`이다.

    NOTE: 청크 메타데이터에 `sido`가 없어서(contracts/embedding.md 1.1절) 여기서 읽는다.
          메타데이터로 옮겨 검색 조건으로 쓰는 것은 #272이고, 이 회차는 **그게 필요한지를
          숫자로 보여 주는 쪽**이다.
    """
    labels: dict[str, str | None] = {}
    for name in ("tourist-spots.jsonl", "cultural-events.jsonl"):
        path = refined_dir / name
        if not path.exists():
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            record = json.loads(line)
            labels[record["contentId"]] = record.get("sido")
    return labels


# ---- 검색 ----


async def search_contents(
    provider: EmbeddingProvider, collection, query: str, *, limit: int, use_region: bool = False
) -> list[dict]:
    """질의를 임베딩해 근접 청크를 받고 `contentId`로 되묶습니다.

    Args:
        provider: 로드가 끝난 provider. `query: ` 프리픽스는 그 안에서 붙는다.
        collection: 평가 컬렉션.
        query: 사용자 질문 원문.
        limit: 돌려받을 최대 **콘텐츠** 수.
        use_region: 질문의 시도로 `where` 필터를 건다 — `app.rag.search`와 같은 조건이다.

    Returns:
        거리 오름차순의 콘텐츠 목록. 콘텐츠마다 가장 가까운 청크 하나가 대표다.

    NOTE: `app.rag.search`의 되묶기와 **같은 규칙**이다 — 대표는 최근접 청크 하나이고
          합치지 않는다(계약 4.2절). 여기서 하한을 걸지 않는 것만 다르다. 정확도는 순위의
          문제이고, 하한은 그 순위를 잘라 내는 별개의 판정이라 나눠서 본다.
    """
    vector = await provider.embed_query(query)
    result = collection.query(
        query_embeddings=[vector],
        n_results=limit * CANDIDATE_MULTIPLIER,
        where=region_filter(query) if use_region else None,
        include=["documents", "metadatas", "distances"],
    )

    picked: dict[str, dict] = {}
    for chunk_id, metadata, distance in zip(
        result["ids"][0], result["metadatas"][0], result["distances"][0], strict=True
    ):
        content_id = (metadata or {}).get("contentId")
        if content_id is None or content_id in picked:
            continue
        picked[content_id] = {
            "contentId": content_id,
            "chunkId": chunk_id,
            "title": (metadata or {}).get("title"),
            "contentType": (metadata or {}).get("contentType"),
            "distance": distance,
        }
    return list(picked.values())


# ---- 채점 ----


async def score_known_item(
    provider: EmbeddingProvider,
    collection,
    items: list[dict],
    *,
    max_distance: float,
    use_region: bool = False,
) -> dict:
    """정답 `contentId`가 몇 등으로 올라오는지 셉니다 — Top-1 / Top-3가 여기서 나옵니다.

    NOTE: **하한 통과 여부를 따로 센다.** 1등으로 맞혔는데 거리가 하한 밖이면 사용자는
          `NO_EVIDENCE`를 본다 — 순위는 맞고 응답은 틀린 경우라, 정확도 한 줄로 합치면
          `RETRIEVAL_MAX_DISTANCE`를 조정할 근거가 사라진다.
    """
    rows = []
    for item in items:
        contents = await search_contents(
            provider, collection, item["query"], limit=RANK_DEPTH, use_region=use_region
        )
        ids = [content["contentId"] for content in contents]
        rank = ids.index(item["contentId"]) + 1 if item["contentId"] in ids else None
        target = contents[rank - 1] if rank else None
        rows.append(
            {
                "id": item["id"],
                "query": item["query"],
                "expected": item["contentId"],
                "rank": rank,
                "distance": target["distance"] if target else None,
                "withinThreshold": bool(target and target["distance"] <= max_distance),
                "top1Title": contents[0]["title"] if contents else None,
            }
        )

    total = len(rows)
    ranked = [row["rank"] for row in rows if row["rank"]]
    return {
        "total": total,
        "top1": sum(1 for row in rows if row["rank"] == 1),
        "top3": sum(1 for row in rows if row["rank"] and row["rank"] <= 3),
        "top5": sum(1 for row in rows if row["rank"] and row["rank"] <= 5),
        "found": len(ranked),
        "top1WithinThreshold": sum(
            1 for row in rows if row["rank"] == 1 and row["withinThreshold"]
        ),
        "mrr": round(sum(1 / rank for rank in ranked) / total, 4) if total else 0.0,
        "rows": rows,
    }


async def score_categorical(
    provider: EmbeddingProvider,
    collection,
    items: list[dict],
    *,
    sido_labels: dict[str, str | None],
    use_region: bool = False,
) -> dict:
    """상위 5건이 질의의 **메타데이터 조건**을 지키는 비율을 셉니다.

    NOTE: **이 표의 `sido` 일치율이 #272의 착수 판단 숫자다.** "대전을 물었는데 양주가
          나온다"가 상위 5건 중 몇 건인지가 여기 있고, 그 값이 낮으면 지역 필터는 취향이
          아니라 결함 수정이 된다.
    """
    rows = []
    for item in items:
        contents = await search_contents(
            provider, collection, item["query"], limit=SCORING_LIMIT, use_region=use_region
        )
        matched = 0
        observed = []
        for content in contents[:SCORING_LIMIT]:
            label = _labels_of(content, sido_labels)
            observed.append(label)
            if _matches(item["expect"], label):
                matched += 1

        rows.append(
            {
                "id": item["id"],
                "query": item["query"],
                "expect": item["expect"],
                "note": item.get("note"),
                "returned": len(contents[:SCORING_LIMIT]),
                "matched": matched,
                "observed": observed,
            }
        )

    returned = sum(row["returned"] for row in rows)
    matched = sum(row["matched"] for row in rows)
    sido_rows = [row for row in rows if "sido" in row["expect"]]
    type_rows = [row for row in rows if "contentType" in row["expect"]]
    return {
        "total": len(rows),
        "returned": returned,
        "matched": matched,
        "matchRate": round(matched / returned, 4) if returned else 0.0,
        "sidoMatchRate": _rate(sido_rows),
        "contentTypeMatchRate": _rate(type_rows),
        "rows": rows,
    }


def _labels_of(content: dict, sido_labels: dict[str, str | None]) -> dict:
    """검색 결과 1건의 채점 라벨. `sido`만 정제본에서 오고 나머지는 메타데이터다."""
    return {
        "contentId": content["contentId"],
        "title": content["title"],
        "contentType": content["contentType"],
        "sido": sido_labels.get(content["contentId"]),
        "distance": round(content["distance"], 4),
    }


def _matches(expect: dict, label: dict) -> bool:
    """기대 조건을 전부 만족하는가. **미상(`None`)은 만족으로 치지 않는다.**"""
    for key, value in expect.items():
        observed = label.get(key)
        if key == "sido":
            value = normalize_sido(name=value)
        if observed is None or observed != value:
            return False
    return True


def _rate(rows: list[dict]) -> float:
    returned = sum(row["returned"] for row in rows)
    matched = sum(row["matched"] for row in rows)
    return round(matched / returned, 4) if returned else 0.0


async def score_symmetric(provider: EmbeddingProvider, pairs: list[dict]) -> dict:
    """질의 두 개의 거리를 재서 **같은 질문인가**의 판정 여지를 봅니다 (`semantic_cache`).

    NOTE: **오히트가 히트보다 중요하다.** 의미가 다른 쌍이 같은 쌍보다 가까우면 임계값을
          어디에 두든 캐시가 남의 답을 돌려준다. 그래서 두 무리의 분포가 **겹치는지**를
          한 줄로 뽑는다 — `Q-5`(#32)가 임계값을 고를 때 보는 값이 이것이다.
    """
    rows = []
    for pair in pairs:
        left = await provider.embed_query(pair["a"])
        right = await provider.embed_query(pair["b"])
        rows.append(
            {
                "id": pair["id"],
                "kind": pair["kind"],
                "a": pair["a"],
                "b": pair["b"],
                "note": pair.get("note"),
                "distance": round(_cosine_distance(left, right), 4),
            }
        )

    same = sorted(row["distance"] for row in rows if row["kind"] == "same")
    different = sorted(row["distance"] for row in rows if row["kind"] == "different")
    return {
        "same": {"count": len(same), "min": _first(same), "max": _last(same), "mean": _mean(same)},
        "different": {
            "count": len(different),
            "min": _first(different),
            "max": _last(different),
            "mean": _mean(different),
        },
        # 같은 쌍의 최대 거리가 다른 쌍의 최소 거리보다 작아야 **깨끗하게 갈리는 임계값**이 있다.
        "separated": bool(same and different and max(same) < min(different)),
        "gap": round(min(different) - max(same), 4) if same and different else None,
        "rows": rows,
    }


def _cosine_distance(left: list[float], right: list[float]) -> float:
    """L2 정규화된 두 벡터의 코사인 **거리**. Chroma가 돌려주는 값과 같은 척도다."""
    return 1.0 - sum(a * b for a, b in zip(left, right, strict=True))


def _first(values: list[float]) -> float | None:
    return values[0] if values else None


def _last(values: list[float]) -> float | None:
    return values[-1] if values else None


def _mean(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 4) if values else None


# ---- 실행 ----


async def run(args: argparse.Namespace) -> dict:
    """프리셋 하나를 적재(선택)하고 세 갈래를 채점해 결과 묶음을 돌려줍니다."""
    preset = PRESETS[args.preset]
    settings = preset_settings(preset, get_settings())
    spec = json.loads(args.queries.read_text(encoding="utf-8"))

    provider = build_preset_provider(preset, get_settings())
    await provider.startup()

    try:
        ingest = None
        if args.ingest:
            ingest = ingest_for_preset(
                preset,
                chunk_dir=args.chunk_dir,
                state_dir=args.state_dir,
                settings=settings,
                provider=provider,
                reset=args.reset,
            )

        collection = get_collection(evaluation_collection_name(preset.label))
        if collection.count() == 0:
            raise SystemExit(
                f"평가 컬렉션이 비어 있다 (eval_{preset.label}). --ingest로 먼저 적재한다."
            )

        sido_labels = load_sido_labels(args.refined_dir)
        known = await score_known_item(
            provider,
            collection,
            spec["knownItem"],
            max_distance=settings.retrieval_max_distance,
            use_region=args.region_filter,
        )
        categorical = await score_categorical(
            provider,
            collection,
            spec["categorical"],
            sido_labels=sido_labels,
            use_region=args.region_filter,
        )
        symmetric = await score_symmetric(provider, spec["symmetric"])
    finally:
        await provider.shutdown()

    return {
        "preset": {
            "label": preset.label,
            "model": preset.model,
            "revision": preset.revision,
            "dimension": preset.dimension,
            "backend": preset.backend,
        },
        "collection": evaluation_collection_name(preset.label),
        "collectionCount": collection.count(),
        "querySetVersion": spec.get("version"),
        "maxDistance": settings.retrieval_max_distance,
        "regionFilter": args.region_filter,
        "ingest": ingest,
        "knownItem": known,
        "categorical": categorical,
        "symmetric": symmetric,
    }


def print_summary(report: dict) -> None:
    """사람이 읽는 요약. 상세는 `--output` JSON에 있습니다."""
    known = report["knownItem"]
    categorical = report["categorical"]
    symmetric = report["symmetric"]
    total = known["total"]

    print(f"\n===== {report['preset']['label']} · {report['preset']['model']} =====")
    print(
        f"collection={report['collection']} count={report['collectionCount']} "
        f"regionFilter={report['regionFilter']}"
    )
    if report["ingest"]:
        print(f"ingest: {report['ingest']}")

    print("\n[known-item] 정답 contentId의 순위")
    print(
        f"  Top-1 {known['top1']}/{total} ({known['top1'] / total:.1%})  "
        f"Top-3 {known['top3']}/{total} ({known['top3'] / total:.1%})  "
        f"Top-5 {known['top5']}/{total}  MRR {known['mrr']}"
    )
    print(
        f"  하한({report['maxDistance']}) 안에서 Top-1: "
        f"{known['top1WithinThreshold']}/{total}  ({RANK_DEPTH}위 안에서 찾은 것 {known['found']})"
    )
    for row in known["rows"]:
        if row["rank"] != 1:
            rank = row["rank"] or f">{RANK_DEPTH}"
            print(f"    x {row['id']} rank={rank} 1위였던 것={row['top1Title']}  ({row['query']})")

    print("\n[범주형] 상위 5건이 조건을 지키는 비율")
    print(
        f"  전체 {categorical['matched']}/{categorical['returned']} "
        f"({categorical['matchRate']:.1%})  "
        f"sido {categorical['sidoMatchRate']:.1%}  "
        f"contentType {categorical['contentTypeMatchRate']:.1%}"
    )
    for row in categorical["rows"]:
        if row["matched"] < row["returned"]:
            print(
                f"    x {row['id']} {row['matched']}/{row['returned']} "
                f"기대={row['expect']} ({row['query']})"
            )

    print("\n[대칭쌍] 같은 질문인가")
    print(f"  같은 의미  {symmetric['same']}")
    print(f"  다른 의미  {symmetric['different']}")
    print(f"  깨끗하게 갈리는가={symmetric['separated']} 간격={symmetric['gap']}")
    for row in symmetric["rows"]:
        print(f"    {row['kind'][:4]:<4} {row['distance']:.4f}  {row['a']} | {row['b']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python scripts/measure/retrieval_eval.py",
        description="검색 품질을 known-item · 범주형 · 대칭쌍 세 갈래로 채점한다 (#275).",
    )
    parser.add_argument("--preset", choices=sorted(PRESETS), default="default")
    parser.add_argument("--queries", type=Path, default=DEFAULT_SPEC)
    parser.add_argument("--chunk-dir", type=Path, default=DEFAULT_CHUNK_DIR)
    parser.add_argument("--refined-dir", type=Path, default=DEFAULT_REFINED_DIR)
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    parser.add_argument("--ingest", action="store_true", help="채점 전에 평가 컬렉션에 적재한다")
    parser.add_argument("--reset", action="store_true", help="체크포인트를 버리고 처음부터")
    parser.add_argument(
        "--region-filter",
        action="store_true",
        help="질문의 시도로 where 필터를 건다 (온라인 경로와 같은 조건, #272)",
    )
    parser.add_argument("--output", type=Path, default=None, help="상세 결과를 쓸 JSON 경로")
    args = parser.parse_args(argv)

    report = asyncio.run(run(args))
    print_summary(report)

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"\n상세: {args.output}")
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 한글 요약이 깨지지 않게 한다.
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    raise SystemExit(main())
