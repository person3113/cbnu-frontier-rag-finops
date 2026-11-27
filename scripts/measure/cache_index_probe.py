"""
이 스크립트는 측정 계층에서 **`semantic_cache`의 HNSW 인덱스가 원문을 놓치는 순간이 있는지**를
로컬 Chroma로 재현합니다(#360).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.cache.normalize · app.cache.keys(운영과 같은 벡터 · id) ·
                 app.embedding(로컬 모델) · app.store(`eval_` 측정 컬렉션 · 재생성) ·
                 cache_timeline(회차 조회 로그 파싱)
워크플로우 단계: #357 회차 조회 로그 -> [삽입 순서 복원 -> 한 건씩 넣으며 변형 15종 조회] ->
                 회차 기록(`_docs/reports/raw/*.md`)

BUSINESS: #357 `s50-vu75`에서 `l1` 변형 4종이 **9.2초 같은 순간에** 거리 0.41 ~ 0.48로 미스가 됐다.
          자기 원문까지의 거리는 0.10 ~ 0.14라 원문이 컬렉션에 있었다면 top-1은 그 이하여야 한다.
          그 순간 인덱스가 원문을 못 돌려줬는지를 두 가설로 가른다.
          (a) `fresh` — 빈 컬렉션에 한 건씩 넣다가 인덱스 전환(`batch_size` 100 부근) 순간에 놓친다
          (b) `tombstone` — 앞 회차 5천여 개를 넣고 `invalidate_all()`과 같은 방식으로 지운
              컬렉션에서 **같은 id를 다시 넣을 때** 놓친다
              (s0 · s50은 풀을 같은 순서로 보내 id가 겹친다)
          (c) `recreate` — (b)와 같이 채운 뒤 **컬렉션을 새로 만드는** 지금의 `invalidate_all()`
              방식(`recreate_collection`, #363)으로 비운 컬렉션. 유실이 0이어야 한다

NOTE: **판정 기준은 "원문보다 먼 top-1"이다.** 원문 24개는 맨 처음 넣고 지우지 않으므로, 변형의
      top-1 거리가 자기 원문까지의 거리보다 크면 **인덱스가 더 가까운 엔트리를 놓친 것**이다.
      정확한 최근접을 따로 계산해 비교하지 않는 이유는, 동시 조회 모드에서 "그 순간 무엇이
      들어 있었나"를 조회 쪽이 알 수 없기 때문이다 — 원문은 그 질문과 무관하게 늘 들어 있다.

NOTE: **삽입 순서는 회차 로그에서 복원한다.** 비히트(미스 · 타임아웃 · 격벽 생략)는 전부 큐로 가서
      저장되므로, 비히트 digest를 처음 나온 순서로 모으면 그 회차의 `semantic_cache` 삽입 순서에
      가깝다. LLM 스텁 지연만큼 실제 저장이 늦고 워커 간 순서가 섞이는 차이는 남는다.

NOTE: **비용 0원이다.** 로컬 compose Chroma(`localhost:8001`)와 로컬 임베딩 모델만 쓴다.
      컬렉션은 `eval_probe360_*`로 만들고 끝나면 지운다 — 운영 `semantic_cache`는 건드리지 않는다.

실행 방법 (저장소 루트에서. 로컬 compose Chroma가 떠 있어야 한다):

    PY=apps/ai/.venv/Scripts/python.exe
    CHROMA_PORT=8001 $PY scripts/measure/cache_index_probe.py \
        --output _docs/reports/raw/260925-c360-index-probe/probe.json

    # #363 — 재생성 방식에서 유실이 0인지 (대조군으로 tombstone 1회)
    CHROMA_PORT=8001 $PY scripts/measure/cache_index_probe.py --scenarios recreate \
        --output _docs/reports/raw/260926-c363-recreate-probe/probe-recreate.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import threading
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_AI_ROOT = _REPO_ROOT / "apps" / "ai"
for _path in (_AI_ROOT, Path(__file__).resolve().parent):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from app.cache.keys import response_key_for  # noqa: E402
from app.cache.normalize import normalize_query  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.embedding.factory import build_provider  # noqa: E402
from app.store.chroma import (  # noqa: E402
    build_client,
    evaluation_collection_name,  # noqa: E402
    get_collection,
    recreate_collection,
)
from cache_timeline import query_digest, read_events  # noqa: E402

_QUERIES = Path(__file__).resolve().parent / "queries"
_ROUND_DIR = _REPO_ROOT / "_docs" / "reports" / "raw" / "260925-c357-round"
DEFAULT_S0_LOG = _ROUND_DIR / "260925-lookup-log-cache-s0-vu75.log.gz"
DEFAULT_S50_LOG = _ROUND_DIR / "260925-lookup-log-cache-s50-vu75.log.gz"

# 조회 로그의 판정 중 저장이 일어나지 않는 것. 나머지 비히트는 전부 큐 → 저장 경로다.
_HIT_KINDS = {"l0-hit", "l1-hit"}

# "원문보다 먼 top-1"의 여유. 같은 벡터를 두 번 재도 float32 반올림으로 1e-7 단위가 흔들린다.
_EPSILON = 1e-4

# #363 이전 `invalidate_all()`의 `_DELETE_BATCH`와 같은 값. 삭제 흔적의 모양을 그때 운영과 맞춘다.
_DELETE_BATCH = 1_000

# 임베딩을 한 번에 몇 건씩 보낼지. provider 안의 동시성 상한이 실제 병렬도를 정한다.
_EMBED_CHUNK = 64


def read_similar(path: Path) -> tuple[dict[str, str], list[tuple[str, str]]]:
    """유사 세트를 읽어 `의도 → 원문`과 `(의도, 변형)` 목록을 돌려줍니다."""
    originals: dict[str, str] = {}
    variants: list[tuple[str, str]] = []
    for line in path.read_text(encoding="utf-8").splitlines()[1:]:
        kind, intent, query = line.split("\t")
        if kind == "l0":
            originals[intent] = query
        else:
            variants.append((intent, query))
    return originals, variants


def insertion_order(log: Path, catalog: dict[str, str]) -> tuple[list[tuple[float, str]], int]:
    """회차 로그에서 `semantic_cache` 삽입 순서를 복원합니다.

    Returns:
        `(회차 시작 기준 초, 질의)` 목록과, 카탈로그에 없어 버린 digest 수.
    """
    events = read_events(log)
    start = events[0].at
    seen: set[str] = set()
    order: list[tuple[float, str]] = []
    unknown = 0
    for event in events:
        if event.kind in _HIT_KINDS or event.digest in seen:
            continue
        seen.add(event.digest)
        query = catalog.get(event.digest)
        if query is None:
            unknown += 1
            continue
        order.append(((event.at - start).total_seconds(), query))
    return order, unknown


async def embed_all(texts: list[str], settings) -> dict[str, list[float]]:
    """질의를 운영 저장 경로와 같은 식(`embed_query(normalize_query(q))`)으로 벡터로 바꿉니다."""
    provider = build_provider("local", settings=settings)
    await provider.startup()
    try:
        vectors: dict[str, list[float]] = {}
        unique = list(dict.fromkeys(texts))
        for start in range(0, len(unique), _EMBED_CHUNK):
            chunk = unique[start : start + _EMBED_CHUNK]
            results = await asyncio.gather(
                *(provider.embed_query(normalize_query(text)) for text in chunk)
            )
            vectors.update(zip(chunk, results, strict=True))
        return vectors
    finally:
        await provider.shutdown()


def _cosine(left: list[float], right: list[float]) -> float:
    """정규화된 벡터의 코사인 거리. Chroma `cosine` 공간과 같은 식이다."""
    return 1.0 - sum(a * b for a, b in zip(left, right, strict=True))


class Probe:
    """한 컬렉션에 한 건씩 넣으면서 변형 15종의 top-1을 묻는 실험 1회."""

    def __init__(self, collection, vectors, keys, originals, variants, settings) -> None:
        self._collection = collection
        self._vectors = vectors
        self._keys = keys
        self._variants = [
            {
                "intent": intent,
                "query": query,
                "vector": vectors[query],
                "own": keys[query],
                "original": keys[originals[intent]],
                "originalDistance": _cosine(vectors[query], vectors[originals[intent]]),
            }
            for intent, query in variants
        ]
        self._lock = threading.Lock()
        self.anomalies: list[dict[str, object]] = []
        self.queries = 0

    def upsert(self, query: str) -> None:
        self._collection.upsert(ids=[self._keys[query]], embeddings=[self._vectors[query]])

    def check(self, variant: dict, *, step: int, mode: str) -> None:
        """변형 하나의 top-1이 원문보다 먼지 봅니다. 멀면 이상으로 남깁니다."""
        result = self._collection.query(
            query_embeddings=[variant["vector"]], n_results=1, include=["distances"]
        )
        top_id = result["ids"][0][0]
        distance = float(result["distances"][0][0])
        with self._lock:
            self.queries += 1
            if distance > variant["originalDistance"] + _EPSILON:
                self.anomalies.append(
                    {
                        "step": step,
                        "mode": mode,
                        "variant": variant["query"],
                        "originalDistance": round(variant["originalDistance"], 4),
                        "top1Distance": round(distance, 4),
                        "top1IsOwnOrOriginal": top_id in (variant["own"], variant["original"]),
                    }
                )

    def run(self, warmup: list[str], order: list[str], *, query_threads: int) -> None:
        """원문을 넣고, 순서대로 한 건씩 넣으며 매번 변형 15종을 조회합니다.

        NOTE: `query_threads`가 1 이상이면 삽입과 **동시에** 변형을 계속 조회한다. 회차에서는
              조회와 저장이 서로 다른 워커에서 겹쳐 돌았다 — 순차 조회만으로는 인덱스가 바뀌는
              도중의 조회를 재현하지 못한다.
        """
        for query in warmup:
            self.upsert(query)

        step_box = [0]
        stop = threading.Event()

        def hammer(seed: int) -> None:
            rng = random.Random(seed)
            while not stop.is_set():
                self.check(rng.choice(self._variants), step=step_box[0], mode="concurrent")

        threads = [
            threading.Thread(target=hammer, args=(seed,), daemon=True)
            for seed in range(query_threads)
        ]
        for thread in threads:
            thread.start()
        try:
            for variant in self._variants:
                self.check(variant, step=0, mode="sequential")
            for step, query in enumerate(order, start=1):
                self.upsert(query)
                step_box[0] = step
                for variant in self._variants:
                    self.check(variant, step=step, mode="sequential")
        finally:
            stop.set()
            for thread in threads:
                thread.join()


def fresh_collection(client, label: str):
    """같은 이름의 측정 컬렉션이 남아 있으면 지우고 운영과 같은 설정(`cosine`)으로 새로 만듭니다."""
    name = evaluation_collection_name(label)
    try:
        client.delete_collection(name)
    except Exception:  # noqa: BLE001 - 없으면 SDK가 여러 타입으로 낸다
        pass
    return name, get_collection(name, client)


def fill(collection, keys, vectors, queries: list[str]) -> None:
    """앞 회차처럼 한 건씩 넣습니다 — 운영 `CacheWriter._upsert`와 같은 단위입니다."""
    for query in queries:
        collection.upsert(ids=[keys[query]], embeddings=[vectors[query]])


def fill_and_invalidate(collection, keys, vectors, queries: list[str]) -> int:
    """앞 회차처럼 넣은 뒤, #363 이전 `invalidate_all()` 방식(id 삭제)으로 전부 지웁니다."""
    fill(collection, keys, vectors, queries)
    ids = collection.get(include=[])["ids"]
    for start in range(0, len(ids), _DELETE_BATCH):
        collection.delete(ids=ids[start : start + _DELETE_BATCH])
    return len(ids)


def round_context(s50: list[tuple[float, str]], variants, warmup_count: int) -> list[dict]:
    """회차에서 거리 미스가 난 순간(9.2 ~ 9.42초)에 들어가 있던 엔트리 수를 추정합니다."""
    variant_queries = {query for _, query in variants}
    rows = []
    for index, (offset, query) in enumerate(s50):
        if query in variant_queries and 9.0 <= offset <= 9.5:
            rows.append(
                {
                    "variant": query,
                    "offsetSeconds": round(offset, 2),
                    "entriesBefore": warmup_count + index,
                }
            )
    return rows


def summarize(anomalies: list[dict]) -> dict[str, object]:
    by_step = Counter(row["step"] for row in anomalies)
    return {
        "anomalies": len(anomalies),
        "steps": sorted(by_step),
        "variants": sorted({row["variant"] for row in anomalies}),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("--s0-log", type=Path, default=DEFAULT_S0_LOG)
    parser.add_argument("--s50-log", type=Path, default=DEFAULT_S50_LOG)
    parser.add_argument("--similar-file", type=Path, default=_QUERIES / "cache-similar.tsv")
    parser.add_argument("--pool-file", type=Path, default=_QUERIES / "cache-unique-pool.txt")
    parser.add_argument("--steps", type=int, default=300, help="s50 순서에서 몇 건까지 넣을지")
    parser.add_argument(
        "--repeats", type=int, default=3, help="시나리오당 반복 횟수(HNSW는 결정적이지 않다)"
    )
    parser.add_argument(
        "--query-threads",
        type=int,
        default=4,
        help="삽입과 동시에 도는 조회 스레드 수. 0이면 순차만",
    )
    parser.add_argument("--scenarios", default="fresh,tombstone,recreate")
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    originals, variants = read_similar(args.similar_file)
    pool = [line for line in args.pool_file.read_text(encoding="utf-8").splitlines() if line]
    catalog = {
        query_digest(query): query
        for query in [*originals.values(), *(q for _, q in variants), *pool]
    }

    warmup = list(originals.values())
    s0, s0_unknown = insertion_order(args.s0_log, catalog)
    s50, s50_unknown = insertion_order(args.s50_log, catalog)
    s0_queries = [query for _, query in s0]
    s50_queries = [query for _, query in s50][: args.steps]
    print(
        f"s0 insertions {len(s0_queries)} (unknown {s0_unknown}) · "
        f"s50 first {len(s50_queries)} (unknown {s50_unknown})"
    )

    started = time.perf_counter()
    texts = [*warmup, *(q for _, q in variants), *s0_queries, *s50_queries]
    vectors = asyncio.run(embed_all(texts, settings))
    keys = {text: response_key_for(text, settings) for text in vectors}
    print(f"embedded {len(vectors)} texts in {time.perf_counter() - started:.1f}s")

    client = build_client(settings)
    runs: list[dict[str, object]] = []
    for scenario in args.scenarios.split(","):
        for repeat in range(1, args.repeats + 1):
            name, collection = fresh_collection(client, f"probe360_{scenario}")
            deleted = 0
            if scenario == "tombstone":
                # 앞 회차(s0)가 넣은 원문 24 + 미스 전부를 넣고 지운다 — 회차 사이 초기화 상태.
                deleted = fill_and_invalidate(collection, keys, vectors, [*warmup, *s0_queries])
            elif scenario == "recreate":
                # 같은 양을 넣고, 지금의 `invalidate_all()`과 같은 함수로 컬렉션을 새로 만든다.
                fill(collection, keys, vectors, [*warmup, *s0_queries])
                collection, deleted = recreate_collection(name, client)
            probe = Probe(collection, vectors, keys, originals, variants, settings)
            run_started = time.perf_counter()
            probe.run(warmup, s50_queries, query_threads=args.query_threads)
            summary = summarize(probe.anomalies)
            print(
                f"[{scenario} #{repeat}] deleted {deleted} · queries {probe.queries} · "
                f"anomalies {summary['anomalies']} at steps {summary['steps'][:20]}"
            )
            runs.append(
                {
                    "scenario": scenario,
                    "repeat": repeat,
                    "deletedBefore": deleted,
                    "finalCount": collection.count(),
                    "queries": probe.queries,
                    "seconds": round(time.perf_counter() - run_started, 1),
                    **summary,
                    "anomalyRows": probe.anomalies[:200],
                }
            )
            client.delete_collection(name)

    result = {
        "issue": 363 if "recreate" in args.scenarios else 360,
        "generatedAt": datetime.now().astimezone().isoformat(timespec="seconds"),
        "chroma": {
            "host": settings.chroma_host,
            "port": settings.chroma_port,
            "server": client.get_version(),
        },
        "embeddingModel": settings.embedding_model,
        "parameters": {
            "steps": args.steps,
            "repeats": args.repeats,
            "queryThreads": args.query_threads,
            "warmup": len(warmup),
            "variants": len(variants),
            "s0Insertions": len(s0_queries),
        },
        "roundContext": round_context(s50, variants, len(warmup)),
        "runs": runs,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
