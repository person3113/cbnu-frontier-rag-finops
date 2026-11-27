"""
이 스크립트는 측정 계층에서 **캐시 효과 회차(#145)의 질의 세트 두 벌**을 만들어 고정합니다.

상위(호출자): 사람이 직접 실행한다. 회차 입력이 바뀔 때만 다시 돌린다
하위(협력 모듈): app.cache.normalize(질의 정규화 `v1`) · app.embedding(질의 벡터)
워크플로우 단계: `T` 확정(#32) -> [유사 세트 · 고유 풀 생성] -> nGrinder 캐시 회차 ->
                 `cache_effect.py report` -> FinOps 리포트(#40)

BUSINESS: **유사 질의 비율 0%가 성립하려면 "한 번도 캐시에 없던 질의"가 회차 내내 필요하다.**
          부하 회차의 고정 100개를 순환하면 두 바퀴째부터 전부 L0 히트가 돼서, 비율을 0으로
          둬도 측정 히트율이 거의 100%로 나온다. 그래서 미스 몫은 **한 번씩만 쓰는 고유 풀**에서
          꺼낸다(2026-09-23 결정, #145).

BUSINESS: **고유 풀끼리도, 유사 세트와도 L1 거리 안에 들면 안 된다.** 풀 질의는 미스로 떨어져
          `semantic_cache`에 심기므로, 뒤에 오는 풀 질의가 앞의 것을 L1 히트하면 그게 곧
          **설계에 없는 히트 = 오히트**다. 그래서 실제 모델로 임베딩해 서로 `--min-distance`
          밖인 것만 남긴다. 이 필터가 회차의 오히트 판정 근거다 — 회차에서 예상보다 많이 나온
          `l1-hit`은 전부 이 전제를 깬 것이다.

NOTE: **유사 세트는 `queries/cache-threshold.json`(#32)에서만 뽑는다.** 눈으로 고른 "유사
      질의"를 넣으면 `T = 0.15`에서 실제로는 미스인 것이 섞여 측정 히트율이 설계보다 높게
      나온다(`SPEC.md` "측정 회차"). 그래서 변형 질의는 **top-1이 자기 의도이고 거리가 `T`
      이하인 것만** 쓴다.

NOTE: **난수를 쓰지 않는다.** 후보 순서(코퍼스 파일 순서)와 필터 순서가 결정적이라, 같은 코퍼스와
      같은 모델 리비전이면 같은 파일이 나온다(계약 5절과 같은 이유). 코퍼스는 매일 바뀌므로
      회차 사이의 동일성은 **커밋된 파일의 SHA-256**으로 본다.

실행 방법 (저장소 루트에서. LLM·외부 API 호출이 없어 0원이다):

    apps/ai/.venv/Scripts/python.exe scripts/measure/cache_query_pool.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

import numpy as np

_REPO_ROOT = Path(__file__).resolve().parents[2]
_AI_ROOT = _REPO_ROOT / "apps" / "ai"
if str(_AI_ROOT) not in sys.path:
    sys.path.insert(0, str(_AI_ROOT))

from app.cache.normalize import QUERY_NORMALIZER_VERSION, normalize_query  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.embedding.base import KIND_QUERY, QUERY_PREFIX  # noqa: E402
from app.embedding.factory import build_provider  # noqa: E402

_QUERIES_DIR = Path(__file__).resolve().parent / "queries"
DEFAULT_SPEC = _QUERIES_DIR / "cache-threshold.json"
DEFAULT_SIMILAR_OUT = _QUERIES_DIR / "cache-similar.tsv"
DEFAULT_POOL_OUT = _QUERIES_DIR / "cache-unique-pool.txt"
DEFAULT_MANIFEST_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"

# 시맨틱 캐시 임계값. #32가 확정했고 `contracts/embedding.md` 4절이 소유한다.
CACHE_THRESHOLD = 0.15

# 고유 풀이 서로 · 유사 세트와 떨어져 있어야 하는 최소 거리. `T`에 0.05를 얹은 이유는 회차의
# L1이 완전 탐색이 아니라 HNSW 근사이고, 부동소수 차이로 경계값이 흔들려도 오히트로 넘어가지
# 않게 하려는 것이다.
DEFAULT_MIN_DISTANCE = 0.20

# 한 번에 인코딩하는 질의 수. 로컬 CPU에서 메모리를 크게 쓰지 않는 선이다.
ENCODE_BATCH = 128

# ---- 후보 생성 ----------------------------------------------------------------------------------
#
# NOTE: **후보는 정제 코퍼스의 장소·행사 이름으로 만든다.** 처음에는 지역 × 주제 × 수식어
#       조합(11,520건)으로 만들었는데, 거리 0.20 밖에 남은 것이 **411건뿐**이었다 — "청주 박물관
#       추천"과 "충주 박물관 추천"처럼 한 단어만 다른 조합은 이 모델에서 서로 가깝다(#32의
#       근접쌍과 같은 현상). 이름은 고유명사라 서로 멀고, 같은 방식으로 **16,351건 중
#       11,812건**이 남았다(2026-09-23 실측). 회차 하나의 미스 몫을 덮으려면 수천 건이 필요하다.
#
# NOTE: **코퍼스에 있는 이름만 쓴다.** 데이터에 없는 대상을 물으면 `NO_EVIDENCE`가 늘고,
#       `NO_EVIDENCE`는 캐시에 저장되지 않아(#141) 미스 몫의 성격이 회차마다 달라진다.
#
# NOTE: `data/refined/`는 커밋하지 않는 파일이라(매일 파이프라인이 다시 쓴다) 이 생성기는
#       **그 날의 코퍼스**에 의존한다. 회차의 입력은 생성된 풀 파일과 그 SHA-256이다 —
#       생성기를 다시 돌려 같은 파일이 나온다고 가정하지 않는다.

DEFAULT_REFINED_DIR = _REPO_ROOT / "data" / "refined"
REFINED_FILES = ("tourist-spots.jsonl", "cultural-events.jsonl")

# 이름 뒤에 붙이는 문형. 하나로 고정한다 — 문형을 섞으면 같은 이름의 두 질의가 서로 가까워
# 필터에서 한쪽이 떨어질 뿐 풀이 늘지 않는다.
QUERY_TEMPLATE = "{title} 정보 알려줘"

# `apps/ai/app/api/schemas.py`의 `MAX_QUERY_LENGTH`. 넘으면 캐시 조회가 `400`이다.
MAX_QUERY_LENGTH = 150

# 시나리오 스크립트가 문자열을 그대로 이어 붙여 JSON 본문을 만들어서 이 글자들은 뺀다.
_UNSAFE = str.maketrans("", "", '"\\\t\r\n')


def build_candidates(refined_dir: Path) -> list[str]:
    """정제 코퍼스의 이름으로 질의 후보를 **파일 순서 그대로** 만듭니다.

    Args:
        refined_dir: `tourist-spots.jsonl` · `cultural-events.jsonl`이 있는 디렉터리.

    Raises:
        FileNotFoundError: 정제본이 없을 때. 수집·정제 파이프라인(#267)을 먼저 돌린다.
    """
    seen: set[str] = set()
    candidates: list[str] = []
    for name in REFINED_FILES:
        with (refined_dir / name).open(encoding="utf-8") as handle:
            for line in handle:
                title = " ".join(json.loads(line)["title"].translate(_UNSAFE).split())
                if not title:
                    continue
                query = QUERY_TEMPLATE.format(title=title)
                key = normalize_query(query)
                if len(query) <= MAX_QUERY_LENGTH and key not in seen:
                    seen.add(key)
                    candidates.append(query)
    return candidates


# ---- 거리 ----------------------------------------------------------------------------------------


def select_similar(
    seeds: list[tuple[str, str]],
    seed_vectors: np.ndarray,
    variants: list[tuple[str, str]],
    variant_vectors: np.ndarray,
    threshold: float,
) -> tuple[list[dict], list[dict]]:
    """유사 세트를 고릅니다 — 심을 원문(L0 대상)과 **실제로 L1 히트하는** 변형 질의입니다.

    Args:
        seeds: (의도 id, 원문). 워밍업에서 캐시에 심는 질의다.
        seed_vectors: `seeds`와 같은 순서의 L2 정규화 벡터.
        variants: (의도 id, 변형 질의).
        variant_vectors: `variants`와 같은 순서의 벡터.
        threshold: 히트 조건 `distance <= T`의 `T`.

    Returns:
        (채택한 행, 버린 행). 버린 행에 이유가 붙는다 — 리포트가 "왜 34개 중 이만큼인가"를 설명한다.
    """
    distances = 1.0 - variant_vectors @ seed_vectors.T
    kept = [{"kind": "l0", "intent": intent, "query": query} for intent, query in seeds]
    dropped: list[dict] = []
    for index, (intent, query) in enumerate(variants):
        row = distances[index]
        top = int(np.argmin(row))
        top_intent = seeds[top][0]
        top_distance = float(row[top])
        if top_intent != intent:
            dropped.append({"intent": intent, "query": query, "reason": f"top-1이 {top_intent}"})
        elif top_distance > threshold:
            dropped.append(
                {"intent": intent, "query": query, "reason": f"거리 {top_distance:.4f} > T"}
            )
        else:
            kept.append(
                {"kind": "l1", "intent": intent, "query": query, "distance": round(top_distance, 4)}
            )
    return kept, dropped


def filter_unique(
    candidate_vectors: np.ndarray, reserved_vectors: np.ndarray, min_distance: float
) -> list[int]:
    """앞에서부터 **이미 받아들인 것 · 예약 벡터 모두와 `min_distance` 밖인** 후보만 남깁니다.

    Args:
        candidate_vectors: 후보 벡터 (n, d). 순서가 곧 우선순위다.
        reserved_vectors: 유사 세트 전체(원문 + 변형 전부). 풀이 이것과 가까우면 안 된다.
        min_distance: 최소 코사인 거리.

    Returns:
        받아들인 후보의 인덱스(원래 순서 유지).

    NOTE: 받아들인 벡터를 미리 잡은 배열에 쌓아 두고 행렬곱 한 번으로 최소 거리를 본다.
          후보 수만 개 × 채택 수천 개라 파이썬 루프로 쌍을 돌면 몇 시간이 걸린다.
    """
    dimension = candidate_vectors.shape[1]
    accepted = np.empty((len(candidate_vectors), dimension), dtype=candidate_vectors.dtype)
    count = 0
    kept: list[int] = []
    max_similarity = 1.0 - min_distance
    for index, vector in enumerate(candidate_vectors):
        if reserved_vectors.size and float(np.max(reserved_vectors @ vector)) >= max_similarity:
            continue
        if count and float(np.max(accepted[:count] @ vector)) >= max_similarity:
            continue
        accepted[count] = vector
        count += 1
        kept.append(index)
    return kept


def nearest_distances(vectors: np.ndarray, others: np.ndarray | None = None) -> np.ndarray:
    """각 벡터의 최근접 이웃까지 거리. `others`가 없으면 자기 집합 안에서(자기 자신 제외) 봅니다.

    NOTE: 풀이 1만 건을 넘으면 전체 유사도 행렬이 수백 MB라 1,000행씩 끊어 계산한다.
    """
    targets = vectors if others is None else others
    nearest = np.empty(len(vectors), dtype=np.float32)
    for start in range(0, len(vectors), 1_000):
        similarity = vectors[start : start + 1_000] @ targets.T
        if others is None:
            rows = np.arange(similarity.shape[0])
            similarity[rows, rows + start] = -1.0
        nearest[start : start + 1_000] = 1.0 - similarity.max(axis=1)
    return nearest


def _summary(values: np.ndarray) -> dict:
    return {
        "count": int(values.size),
        "min": round(float(values.min()), 4) if values.size else None,
        "mean": round(float(values.mean()), 4) if values.size else None,
    }


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---- 실행 ----------------------------------------------------------------------------------------


def encode(provider, texts: list[str]) -> np.ndarray:
    """정규화한 질의를 **캐시 조회(L1)와 같은 전처리로** 임베딩합니다.

    NOTE: 공개 메서드 `embed_query`는 한 건씩 워커로 넘겨 수만 건에 수십 분이 걸린다.
          오프라인 스크립트라 동시성 상한이 필요 없으므로 배치 인코딩(`_encode`)을 직접 부른다.
          정규화(`v1`)는 여기서, 프리픽스(`query: `)는 그 메서드가 붙인다 — L1 조회 경로와 같다.
    """
    rows: list[list[float]] = []
    for start in range(0, len(texts), ENCODE_BATCH):
        batch = [normalize_query(text) for text in texts[start : start + ENCODE_BATCH]]
        rows.extend(provider._encode(batch, QUERY_PREFIX, KIND_QUERY))  # noqa: SLF001
    return np.asarray(rows, dtype=np.float32)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="캐시 효과 회차 질의 세트 생성 (#145)")
    parser.add_argument("--spec", type=Path, default=DEFAULT_SPEC, help="의도 묶음 (#32)")
    parser.add_argument("--similar-out", type=Path, default=DEFAULT_SIMILAR_OUT)
    parser.add_argument("--pool-out", type=Path, default=DEFAULT_POOL_OUT)
    parser.add_argument("--manifest-dir", type=Path, default=DEFAULT_MANIFEST_DIR)
    parser.add_argument(
        "--refined-dir", type=Path, default=DEFAULT_REFINED_DIR, help="정제 코퍼스 (#55)"
    )
    parser.add_argument("--min-distance", type=float, default=DEFAULT_MIN_DISTANCE)
    parser.add_argument(
        "--max-candidates",
        type=int,
        default=None,
        help="후보 수 상한. 빠르게 수율만 볼 때 쓴다",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spec = json.loads(args.spec.read_text(encoding="utf-8"))
    seeds = [(intent["id"], intent["cached"]) for intent in spec["intents"]]
    variants = [
        (intent["id"], variant["query"])
        for intent in spec["intents"]
        for variant in intent["variants"]
    ]

    reserved_keys = {normalize_query(query) for _, query in seeds + variants}
    candidates = [
        query
        for query in build_candidates(args.refined_dir)
        if normalize_query(query) not in reserved_keys
    ]
    if args.max_candidates is not None:
        candidates = candidates[: args.max_candidates]

    settings = get_settings()
    provider = build_provider("local", settings=settings)
    # 프로세스가 끝나면 모델도 같이 내려가므로 따로 닫지 않는다 — 워커 풀을 띄우는
    # `startup()`을 부르지 않았으니 `shutdown()`으로 정리할 것도 없다.
    provider.load()
    seed_vectors = encode(provider, [query for _, query in seeds])
    variant_vectors = encode(provider, [query for _, query in variants])
    print(f"후보 {len(candidates)}건 임베딩 중...")
    candidate_vectors = encode(provider, candidates)

    similar, dropped = select_similar(
        seeds, seed_vectors, variants, variant_vectors, CACHE_THRESHOLD
    )
    reserved = np.vstack([seed_vectors, variant_vectors])
    kept_indexes = filter_unique(candidate_vectors, reserved, args.min_distance)
    pool = [candidates[index] for index in kept_indexes]
    pool_vectors = candidate_vectors[kept_indexes]

    lines = ["kind\tintent\tquery"] + [
        f"{row['kind']}\t{row['intent']}\t{row['query']}" for row in similar
    ]
    # NOTE: 줄 끝을 LF로 고정한다. 윈도우 기본값(CRLF)으로 쓰면 git이 LF로 바꿔 커밋해서 아래
    #       매니페스트의 SHA-256이 저장소의 파일과 어긋난다(`.gitattributes`도 LF로 고정했다).
    args.similar_out.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    args.pool_out.write_text("\n".join(pool) + "\n", encoding="utf-8", newline="\n")

    manifest = {
        "generatedBy": "scripts/measure/cache_query_pool.py",
        "model": {
            "name": settings.embedding_model,
            "revision": settings.embedding_revision,
            "queryNormalizerVersion": QUERY_NORMALIZER_VERSION,
        },
        "threshold": CACHE_THRESHOLD,
        "minDistance": args.min_distance,
        "similar": {
            "file": args.similar_out.name,
            "sha256": sha256_of(args.similar_out),
            "l0": sum(1 for row in similar if row["kind"] == "l0"),
            "l1": sum(1 for row in similar if row["kind"] == "l1"),
            "dropped": dropped,
        },
        "pool": {
            "file": args.pool_out.name,
            "sha256": sha256_of(args.pool_out),
            "candidates": len(candidates),
            "kept": len(pool),
            "nearestWithinPool": _summary(nearest_distances(pool_vectors)),
            "nearestToSimilar": _summary(nearest_distances(pool_vectors, reserved)),
        },
    }
    today = datetime.now().strftime("%y%m%d")
    manifest_path = args.manifest_dir / f"{today}-cache-query-pool.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    print(
        f"유사 세트: l0 {manifest['similar']['l0']} · l1 {manifest['similar']['l1']} "
        f"(버림 {len(dropped)})"
    )
    print(f"고유 풀: 후보 {len(candidates)} -> 채택 {len(pool)} (최소 거리 {args.min_distance})")
    print(f"풀 내부 최근접: {manifest['pool']['nearestWithinPool']}")
    print(f"유사 세트까지 최근접: {manifest['pool']['nearestToSimilar']}")
    print(f"저장: {args.similar_out} · {args.pool_out} · {manifest_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
