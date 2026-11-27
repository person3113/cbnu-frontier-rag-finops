"""
이 스크립트는 측정 계층에서 **#360 `tombstone` 재현의 조건을 좁힙니다** —
`cache_index_probe.py`의 후속입니다.

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): cache_index_probe(질의 · 벡터 · 컬렉션 준비를 그대로 쓴다)
워크플로우 단계: `cache_index_probe.py`로 재현 확인 -> [조건 좁히기] -> 회차 기록

BUSINESS: 본 실험에서 삭제 흔적이 있는 컬렉션만, **엔트리 수가 100이 되는 순간** 원문 하나가
          top-1에서 사라지고 돌아오지 않았다. 세 가지를 가른다.
          (1) 삽입 순서를 섞어도 100에서 깨지는가 — 특정 질의가 아니라 개수 경계인가
          (2) 사라진 원문이 `get(ids=...)`로는 보이는가, `n_results`를 늘리면 나오는가
              — 데이터가 없어진 것인가, 인덱스에서만 못 찾는 것인가
          (3) 앞 회차 삭제 규모를 줄여도 나는가
          (4) 지우고 바로 넣지 않고 기다렸다 넣어도 나는가 — 회차에서는 무효화와 워밍업 사이에
              준비 시간이 있었고, 9.2초 사건 뒤에도 원문이 다시 조회됐다(일시적이었다)
          (5) 원문 id를 앞 회차에서 지우지 않아도 나는가 — "지운 id를 다시 넣는 것"이 조건인가

NOTE: **순차 조회만 한다.** 본 실험에서 순차 · 동시 조회의 결과가 같았다(이상이 난 순간부터 둘 다
      계속 났다) — 경합이 아니라 인덱스 상태의 문제라 동시 조회는 조건을 가르는 데 필요 없다.

NOTE: **비용 0원이다.** 로컬 compose Chroma와 로컬 임베딩 모델만 쓴다.

실행 방법 (저장소 루트에서. 로컬 compose Chroma가 떠 있어야 한다):

    PY=apps/ai/.venv/Scripts/python.exe
    OUT=_docs/reports/raw/260925-c360-index-probe
    CHROMA_PORT=8001 $PY scripts/measure/cache_index_probe_diag.py \
        --experiments shuffle,size --output $OUT/diag.json
    CHROMA_PORT=8001 $PY scripts/measure/cache_index_probe_diag.py \
        --experiments pause,keep-originals --output $OUT/diag-pause.json

    # 로컬 서버의 누적 상태 탓인지 가를 때 — 같은 이미지를 새로 띄워 (3)만 돌린다
    docker run -d --rm --name chroma-probe360 -p 8011:8000 \\
        -e IS_PERSISTENT=TRUE chromadb/chroma:1.5.9
    CHROMA_PORT=8011 $PY scripts/measure/cache_index_probe_diag.py \
        --experiments size --output $OUT/diag-clean-server.json
    docker stop chroma-probe360
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from datetime import datetime
from pathlib import Path

_HERE = Path(__file__).resolve().parent
for _path in (_HERE.parents[1] / "apps" / "ai", _HERE):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from app.cache.keys import response_key_for  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.store.chroma import build_client  # noqa: E402
from cache_index_probe import (  # noqa: E402
    _EPSILON,
    _QUERIES,
    DEFAULT_S0_LOG,
    DEFAULT_S50_LOG,
    _cosine,
    embed_all,
    fill_and_invalidate,
    fresh_collection,
    insertion_order,
    query_digest,
    read_similar,
)

# 섞은 순서 실험의 씨앗. 회차가 재현돼야 근거가 된다.
_SHUFFLE_SEEDS = (1, 2, 3)

# (3)에서 앞 회차 삭제 규모. 0은 `fresh`와 같다.
_DELETE_SIZES = (0, 50, 100, 500, 1_000, 5_258)

# (4)에서 삭제와 재삽입 사이에 기다리는 초.
_PAUSES = (60, 300)

# 경계 뒤 몇 건까지 볼지. 본 실험에서 경계는 76번째 삽입(엔트리 100)이었다.
_STEPS = 150


def first_break(collection, keys, vectors, originals, variants, warmup, order):
    """원문을 넣고 순서대로 넣으며, 원문보다 먼 top-1이 처음 나온 순간을 돌려줍니다."""
    for query in warmup:
        collection.upsert(ids=[keys[query]], embeddings=[vectors[query]])
    for step, query in enumerate(order, start=1):
        collection.upsert(ids=[keys[query]], embeddings=[vectors[query]])
        broken = []
        for intent, variant in variants:
            original = originals[intent]
            result = collection.query(
                query_embeddings=[vectors[variant]], n_results=1, include=["distances"]
            )
            if result["distances"][0][0] > _cosine(vectors[variant], vectors[original]) + _EPSILON:
                broken.append({"variant": variant, "original": original})
        if broken:
            return {"step": step, "count": collection.count(), "broken": broken}
    return None


def inspect_lost(collection, keys, vectors, original: str) -> dict[str, object]:
    """사라진 원문이 저장소에는 있는지, 인덱스가 몇 번째에 돌려주는지 봅니다."""
    key = keys[original]
    stored = collection.get(ids=[key], include=[])["ids"]
    rank = None
    for n in (1, 5, 20, 100, collection.count()):
        ids = collection.query(query_embeddings=[vectors[original]], n_results=n, include=[])[
            "ids"
        ][0]
        if key in ids:
            rank = {"nResults": n, "position": ids.index(key) + 1}
            break
    return {"original": original, "storedByGet": bool(stored), "selfQuery": rank}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--experiments", default="shuffle,size,pause,keep-originals")
    args = parser.parse_args(argv)

    settings = get_settings()
    originals, variants = read_similar(_QUERIES / "cache-similar.tsv")
    pool_path = _QUERIES / "cache-unique-pool.txt"
    pool = [line for line in pool_path.read_text(encoding="utf-8").splitlines() if line]
    catalog = {
        query_digest(query): query
        for query in [*originals.values(), *(q for _, q in variants), *pool]
    }
    warmup = list(originals.values())
    s0 = [query for _, query in insertion_order(DEFAULT_S0_LOG, catalog)[0]]
    s50 = [query for _, query in insertion_order(DEFAULT_S50_LOG, catalog)[0]][:_STEPS]

    vectors = asyncio.run(embed_all([*warmup, *(q for _, q in variants), *s0, *s50], settings))
    keys = {text: response_key_for(text, settings) for text in vectors}
    client = build_client(settings)
    history = [*warmup, *s0]

    experiments = set(args.experiments.split(","))
    shuffled = []
    for seed in _SHUFFLE_SEEDS if "shuffle" in experiments else ():
        order = list(s50)
        random.Random(seed).shuffle(order)
        name, collection = fresh_collection(client, "probe360_diag")
        fill_and_invalidate(collection, keys, vectors, history)
        found = first_break(collection, keys, vectors, originals, variants, warmup, order)
        if found:
            lost = {row["original"] for row in found["broken"]}
            found["lost"] = [inspect_lost(collection, keys, vectors, query) for query in lost]
        shuffled.append({"seed": seed, "firstBreak": found})
        print(f"shuffle {seed}: {found and (found['step'], found['count'])}")
        client.delete_collection(name)

    by_size = []
    for size in _DELETE_SIZES if "size" in experiments else ():
        name, collection = fresh_collection(client, "probe360_diag")
        if size:
            fill_and_invalidate(collection, keys, vectors, history[:size])
        found = first_break(collection, keys, vectors, originals, variants, warmup, s50)
        by_size.append({"deletedBefore": size, "firstBreak": found})
        print(f"deleted {size}: {found and (found['step'], found['count'])}")
        client.delete_collection(name)

    paused = []
    for pause in _PAUSES if "pause" in experiments else ():
        name, collection = fresh_collection(client, "probe360_diag")
        fill_and_invalidate(collection, keys, vectors, history)
        time.sleep(pause)
        found = first_break(collection, keys, vectors, originals, variants, warmup, s50)
        paused.append({"pauseSeconds": pause, "firstBreak": found})
        print(f"pause {pause}s: {found and (found['step'], found['count'])}")
        client.delete_collection(name)

    kept = []
    if "keep-originals" in experiments:
        # 앞 회차가 원문을 넣지 않은 것처럼 풀 질의만 넣고 지운다. 원문 id는 이 컬렉션에서 처음이다.
        name, collection = fresh_collection(client, "probe360_diag")
        fill_and_invalidate(collection, keys, vectors, s0)
        found = first_break(collection, keys, vectors, originals, variants, warmup, s50)
        if found:
            lost = {row["original"] for row in found["broken"]}
            found["lost"] = [inspect_lost(collection, keys, vectors, query) for query in lost]
        kept.append(
            {"deletedBefore": len(s0), "originalsDeletedBefore": False, "firstBreak": found}
        )
        print(f"keep-originals: {found and (found['step'], found['count'])}")
        client.delete_collection(name)

    result = {
        "issue": 360,
        "generatedAt": datetime.now().astimezone().isoformat(timespec="seconds"),
        "steps": _STEPS,
        "shuffledOrder": shuffled,
        "byDeleteSize": by_size,
        "pauseAfterDelete": paused,
        "originalsNotDeletedBefore": kept,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
