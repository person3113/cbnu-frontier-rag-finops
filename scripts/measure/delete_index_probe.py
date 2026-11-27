"""
이 스크립트는 측정 계층에서 **id 삭제 뒤 HNSW 유실(#360)이 큰 컬렉션에서도 나는지**를 로컬
Chroma로 잽니다(#364).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): batch.refine · batch.chunk(스냅샷별 청크 id 재생) ·
                 app.cache.lifecycle(운영 축출 함수 그대로) · app.store(`eval_` 측정 컬렉션) ·
                 cache_index_probe(측정 컬렉션 준비)
워크플로우 단계: #360 재현(작은 컬렉션) -> [큰 컬렉션의 두 삭제 경로] -> 회차 기록

BUSINESS: #360은 chromadb 1.5.9가 **대량 id 삭제 뒤 엔트리 100개째에** 일부 레코드를 `query()`에서
          영구히 잃는 것을 재현했다(업스트림 chroma-core/chroma#7758).
          같은 id 삭제를 쓰는 두 경로를 잰다.
          (1) `prune-days` — 문화 행사 스냅샷을 날짜별로 다시 정제 · 청킹해 `prune_stale`이 하루에
              지울 청크 수를 센다. 적재가 실제로 prune까지 간 날이 없어(로그상 09-18부터 적재 실패)
              운영 `stats.json`으로는 분포를 볼 수 없다
          (2) `rag` — 실제 청크 벡터 수만 개를 적재 배치와 같은 모양(32개씩 upsert)으로 넣고,
              하루 단위로 "전량 재-upsert → 새 청크 추가 → 한 번에 id 삭제"를 되풀이한 뒤
              살아 있는 레코드를 **자기 벡터로** 조회해 검색 후보(`n_results` 25) 밖으로
              빠진 것을 센다
          (3) `evict` — 운영 `evict_over_capacity`를 그대로 불러 10,000 → 9,000 축출을 되풀이하고,
              한 건씩 채우는 동안 같은 판정을 한다

NOTE: **판정은 "자기 벡터로 조회했는데 자기 id가 후보에 없다"이다.** 자기 벡터와의 거리는 0이라
      정상 인덱스라면 top-1이다. 같은 벡터가 25개 넘게 겹치지 않는 한 후보 밖으로 밀릴 수 없다.
      `n_results` 25는 RAG 검색이 실제로 묻는 수(`limit` 5 × `retrieval_candidate_multiplier` 5)다.

NOTE: **벡터는 로컬 compose Chroma의 `eval_default`에서 읽는다.** 적재 회차가 남긴 실제 청크 벡터
      16,985개(09-20 청크)라 임베딩을 다시 돌리지 않는다. `evict`는 캐시 질의 벡터 대신 이
      청크 벡터를 쓴다 — 분포가 조금 다르다는 한계가 있다(질의 `query:` · 청크 `passage:`).

NOTE: **비용 0원이다.** 로컬 Chroma만 쓰고, 컬렉션은 `eval_probe364_*`로 만들고 끝나면 지운다.

실행 방법 (저장소 루트에서. 로컬 compose Chroma가 떠 있어야 한다):

    PY=apps/ai/.venv/Scripts/python.exe
    OUT=_docs/reports/raw/260925-c364-delete-probe
    $PY scripts/measure/delete_index_probe.py prune-days --output $OUT/prune-days.json
    CHROMA_PORT=8001 $PY scripts/measure/delete_index_probe.py rag \
        --prune-sizes 0,140,500,2000,5000 --output $OUT/rag.json
    CHROMA_PORT=8001 $PY scripts/measure/delete_index_probe.py rag \
        --prune-sizes 140,401,900 --prune-prefix culture: --output $OUT/rag-culture.json
    CHROMA_PORT=8001 $PY scripts/measure/delete_index_probe.py evict --output $OUT/evict.json
    CHROMA_PORT=8001 $PY scripts/measure/delete_index_probe.py isolated \
        --rag-result $OUT/rag.json --output $OUT/isolated.json
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
for _path in (_REPO_ROOT / "apps" / "ai", Path(__file__).resolve().parent):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from app.cache.lifecycle import evict_over_capacity  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.store.chroma import build_client  # noqa: E402
from batch.chunk import chunk_records  # noqa: E402
from batch.refine import refine_culture_items  # noqa: E402
from cache_index_probe import fresh_collection  # noqa: E402

_SNAPSHOT_DIR = _REPO_ROOT / "data" / "raw" / "culture" / "culture-event-list"
_TOUR_CHUNKS = _REPO_ROOT / "data" / "chunks" / "tourist-spots.jsonl"

# 벡터를 빌려 올 컬렉션. 적재 회차가 남긴 실제 청크 벡터다.
_SOURCE_COLLECTION = "eval_default"

# RAG 검색이 한 번에 묻는 후보 수 — `limit` 5 × `retrieval_candidate_multiplier` 5.
_CANDIDATES = 25

# 적재 배치의 upsert 단위(`EMBEDDING_BATCH_SIZE` 기본값). 삭제 흔적의 모양을 운영과 맞춘다.
_INGEST_BATCH = 32

# 자기 벡터 조회를 한 요청에 몇 개씩 묶을지. 판정에는 영향이 없고 시간만 줄인다.
_QUERY_BATCH = 100

# 자기 벡터와의 거리가 이보다 크면 top-1에서도 놓친 것이다(float32 반올림 여유).
_EPSILON = 1e-4

# 빠진 레코드를 깊이 다시 물을 최대 수. 전체 개수까지 묻는 조회라 무겁다.
_DEEP_LIMIT = 50

# 축출 상한. 운영 `SEMANTIC_CACHE_MAX_ENTRIES` 기본값과 같다.
_MAX_ENTRIES = 10_000


def culture_chunk_ids(snapshot: Path, today: str) -> set[str]:
    """스냅샷 하나를 그날 기준일로 정제 · 청킹해 문화 행사 청크 id를 돌려줍니다."""
    items = json.loads(snapshot.read_text(encoding="utf-8")).get("items", [])
    records, _ = refine_culture_items(items, today=today)
    chunks, _ = chunk_records(records)
    return {chunk["chunkId"] for chunk in chunks}


def prune_days(args: argparse.Namespace) -> dict:
    """연속한 날짜의 스냅샷끼리 비교해 `prune_stale`이 하루에 지울 청크 수를 셉니다.

    NOTE: **관광지 청크는 비교하지 않는다.** 관광지 상세는 수집이 쌓아 가기만 하고 정제가
          전부 읽으므로 전날 id가 오늘 빠지지 않는다 — 삭제는 문화 행사(만료 · 목록에서 빠짐)
          에서만 난다. 현재 관광지 청크 수는 컬렉션 크기를 가늠하는 데만 싣는다.
    """
    snapshots = sorted(_SNAPSHOT_DIR.glob("snapshot-*.json"))
    days = {path.stem.removeprefix("snapshot-"): path for path in snapshots}
    ids = {day: culture_chunk_ids(path, day) for day, path in days.items()}
    ordered = sorted(ids)
    rows = []
    for previous, current in zip(ordered, ordered[1:], strict=False):
        gap = (datetime.fromisoformat(current) - datetime.fromisoformat(previous)).days
        rows.append(
            {
                "from": previous,
                "to": current,
                "gapDays": gap,
                "previous": len(ids[previous]),
                "current": len(ids[current]),
                "pruned": len(ids[previous] - ids[current]),
                "added": len(ids[current] - ids[previous]),
            }
        )
    # 적재가 마지막으로 끝까지 간 날(09-17)의 컬렉션에 오늘 적재가 prune하면 지울 수.
    last_ok, today = args.last_ingested, ordered[-1]
    catch_up = len(ids[last_ok] - ids[today]) if last_ok in ids else None
    tour = sum(1 for line in _TOUR_CHUNKS.read_text(encoding="utf-8").splitlines() if line)
    for row in rows:
        print(f"{row['from']} -> {row['to']}: pruned {row['pruned']} · added {row['added']}")
    print(f"catch-up {last_ok} -> {today}: pruned {catch_up}")
    return {
        "days": rows,
        "catchUp": {"from": last_ok, "to": today, "pruned": catch_up},
        "tourChunksNow": tour,
        "cultureChunksNow": len(ids[today]),
    }


def load_source(client) -> tuple[list[str], dict[str, list[float]]]:
    """빌려 올 컬렉션의 id와 벡터를 전부 읽습니다. 순서를 고정해 회차가 재현되게 합니다."""
    collection = client.get_collection(_SOURCE_COLLECTION)
    vectors: dict[str, list[float]] = {}
    total = collection.count()
    for offset in range(0, total, 2_000):
        rows = collection.get(limit=2_000, offset=offset, include=["embeddings"])
        for entry_id, vector in zip(rows["ids"], rows["embeddings"], strict=True):
            vectors[entry_id] = [float(value) for value in vector]
    ids = sorted(vectors)
    return ids, vectors


def self_check(collection, vectors: dict[str, list[float]], ids: list[str]) -> dict:
    """살아 있는 레코드를 자기 벡터로 조회해 후보 밖으로 빠진 것과 top-1에서 놓친 것을 셉니다."""
    missing: list[str] = []
    not_top1 = 0
    for start in range(0, len(ids), _QUERY_BATCH):
        chunk = ids[start : start + _QUERY_BATCH]
        result = collection.query(
            query_embeddings=[vectors[entry_id] for entry_id in chunk],
            n_results=_CANDIDATES,
            include=["distances"],
        )
        for entry_id, found, distances in zip(
            chunk, result["ids"], result["distances"], strict=True
        ):
            if entry_id not in found:
                missing.append(entry_id)
            if distances[0] > _EPSILON:
                not_top1 += 1
    return {
        "checked": len(ids),
        "missing": len(missing),
        "notTop1": not_top1,
        "lost": missing,
        "deep": inspect_missing(collection, vectors, missing[:_DEEP_LIMIT]),
    }


def inspect_missing(collection, vectors: dict[str, list[float]], ids: list[str]) -> list[dict]:
    """후보 밖으로 빠진 레코드가 저장소에는 있는지, 더 깊이 물으면 나오는지 봅니다.

    NOTE: 이 구분이 판정의 핵심이다. HNSW는 근사라 **깊이 물으면 나오는 누락**은 삭제가 없어도
          생긴다. #360의 유실은 `n_results`를 전체 개수까지 늘려도 안 나오는 쪽이었다.
    """
    total = collection.count()
    rows = []
    for entry_id in ids:
        stored = bool(collection.get(ids=[entry_id], include=[])["ids"])
        rank = None
        for n in (100, 1_000, total):
            found = collection.query(
                query_embeddings=[vectors[entry_id]], n_results=min(n, total), include=[]
            )["ids"][0]
            if entry_id in found:
                rank = {"nResults": min(n, total), "position": found.index(entry_id) + 1}
                break
        rows.append({"id": entry_id, "storedByGet": stored, "deepQuery": rank})
    return rows


def upsert_batched(collection, vectors: dict[str, list[float]], ids: list[str]) -> None:
    """적재 배치처럼 32개씩 upsert합니다."""
    for start in range(0, len(ids), _INGEST_BATCH):
        chunk = ids[start : start + _INGEST_BATCH]
        collection.upsert(ids=chunk, embeddings=[vectors[entry_id] for entry_id in chunk])


def summarize_check(check: dict, groups: dict[str, set[str]]) -> dict:
    """빠진 id가 어느 무리(첫 적재 · 삭제 뒤 추가)에서 나왔는지 나눠 적습니다."""
    lost = set(check["lost"])
    deep = check.get("deep", [])
    return {
        "checked": check["checked"],
        "missing": check["missing"],
        "notTop1": check["notTop1"],
        "unreachable": sum(1 for row in deep if row["deepQuery"] is None),
        "missingBy": {name: len(lost & members) for name, members in groups.items()},
        "missingDetail": deep,
    }


def rag(args: argparse.Namespace) -> dict:
    """`rag_documents`의 하루 주기(재-upsert → 추가 → prune)를 되풀이하며 유실을 셉니다.

    NOTE: **삭제는 한 번의 `delete` 호출이다** — `prune_stale`과 같다. 삭제 수가 서버의
          `max_batch_size`(1.5.9 기준 5,461)를 넘으면 그 호출 자체가 실패하므로 그 위는 재지 않는다.

    NOTE: `--prune-prefix culture:`면 **문화 행사 청크만** 지운다 — 실제 `prune_stale`이 지우는 것이
          이것뿐이다(관광지는 빠지지 않는다). 벡터 공간의 한 구역에 몰린 삭제라, 업스트림 #7758이
          지목한 "이웃 대부분이 지워진 노드"가 무작위 삭제보다 생기기 쉽다. 남은 같은 구역 청크를
          `prefixSurvivors`로 따로 센다.
    """
    settings = get_settings()
    client = build_client(settings)
    source_ids, vectors = load_source(client)
    print(f"source {len(source_ids)} vectors from {_SOURCE_COLLECTION}")
    initial_size = len(source_ids) - args.days * args.added_per_day
    runs = []
    for prune in [int(value) for value in args.prune_sizes.split(",")]:
        rng = random.Random(prune)
        order = list(source_ids)
        rng.shuffle(order)
        initial, reserve = order[:initial_size], order[initial_size:]
        name, collection = fresh_collection(client, "probe364_rag")
        started = time.perf_counter()
        upsert_batched(collection, vectors, initial)
        live = list(initial)
        groups: dict[str, set[str]] = {"initial": set(initial)}
        days = [
            {
                "day": 0,
                "count": collection.count(),
                **summarize_check(self_check(collection, vectors, live), groups),
            }
        ]
        for day in range(1, args.days + 1):
            added = reserve[(day - 1) * args.added_per_day : day * args.added_per_day]
            # 적재 순서 그대로 — 오늘 청크 전량(살아 있는 것 + 새 것)을 upsert하고 나서 prune한다.
            if args.reupsert:
                upsert_batched(collection, vectors, live)
            upsert_batched(collection, vectors, added)
            live.extend(added)
            # 둘째 날부터 추가분은 전날 삭제 흔적 위에 들어간다 — #360의 유실은 이 무리에서 났다.
            groups[f"addedDay{day}"] = set(added)
            pool = [entry_id for entry_id in live if entry_id.startswith(args.prune_prefix)]
            stale = set(rng.sample(pool, min(prune, len(pool)))) if prune else set()
            if stale:
                collection.delete(ids=sorted(stale))
            live = [entry_id for entry_id in live if entry_id not in stale]
            if args.prune_prefix:
                groups["prefixSurvivors"] = {
                    entry_id for entry_id in live if entry_id.startswith(args.prune_prefix)
                }
            check = self_check(collection, vectors, live)
            row = {"day": day, "pruned": len(stale), "count": collection.count()}
            days.append({**row, **summarize_check(check, groups)})
            print(f"[prune {prune}] day {day}: count {row['count']} · missing {check['missing']}")
        runs.append(
            {
                "prunePerDay": prune,
                "seconds": round(time.perf_counter() - started, 1),
                "days": days,
            }
        )
        client.delete_collection(name)
    return {
        "sourceCollection": _SOURCE_COLLECTION,
        "sourceSize": len(source_ids),
        "parameters": {
            "initialSize": initial_size,
            "days": args.days,
            "prunePrefix": args.prune_prefix or None,
            "addedPerDay": args.added_per_day,
            "reupsert": args.reupsert,
            "ingestBatch": _INGEST_BATCH,
            "candidates": _CANDIDATES,
        },
        "runs": runs,
    }


def evict(args: argparse.Namespace) -> dict:
    """운영 축출 함수로 10,000 → 9,000을 되풀이하며, 한 건씩 채우는 동안 유실을 셉니다.

    NOTE: 한 건씩 넣는 이유는 운영 `CacheWriter._upsert`가 그렇게 넣기 때문이다. `createdAt`을
          넣은 순서대로 1초씩 늘려 "오래 전에 심은 순" 축출이 결정적으로 같은 것을 지우게 한다.
    """
    settings = get_settings()
    client = build_client(settings)
    source_ids, vectors = load_source(client)
    needed = _MAX_ENTRIES + 1 + args.cycles * (_MAX_ENTRIES - int(_MAX_ENTRIES * 0.9))
    if needed > len(source_ids):
        raise SystemExit(f"벡터가 모자란다: 필요 {needed} · 있음 {len(source_ids)}")
    order = list(source_ids)
    random.Random(0).shuffle(order)
    base = datetime(2026, 9, 25, tzinfo=UTC)
    expires = (base + timedelta(days=30)).isoformat()
    name, collection = fresh_collection(client, "probe364_evict")
    started = time.perf_counter()
    cursor = 0

    def insert_until(target: int, *, checkpoints: int) -> list[dict]:
        """`target`개가 될 때까지 한 건씩 넣고, 중간 `checkpoints`번 새로 넣은 것만 판정합니다."""
        nonlocal cursor
        inserted: list[str] = []
        rows = []
        remaining = target - collection.count()
        every = max(1, remaining // checkpoints) if checkpoints else 0
        while collection.count() < target:
            entry_id = order[cursor]
            created = (base + timedelta(seconds=cursor)).isoformat()
            collection.upsert(
                ids=[entry_id],
                embeddings=[vectors[entry_id]],
                metadatas=[{"createdAt": created, "expiresAt": expires}],
            )
            cursor += 1
            inserted.append(entry_id)
            if every and len(inserted) % every == 0:
                check = self_check(collection, vectors, inserted)
                rows.append(
                    {
                        "inserted": len(inserted),
                        "count": collection.count(),
                        **{key: check[key] for key in ("checked", "missing", "notTop1")},
                    }
                )
        return rows

    fill = insert_until(_MAX_ENTRIES + 1, checkpoints=0)
    live = collection.get(include=[])["ids"]
    cycles = [
        {
            "cycle": 0,
            "count": collection.count(),
            "fillChecks": fill,
            **summarize_check(self_check(collection, vectors, live), {"all": set(live)}),
        }
    ]
    print(f"[evict] filled {collection.count()} · missing {cycles[0]['missing']}")
    for cycle in range(1, args.cycles + 1):
        before = set(collection.get(include=[])["ids"])
        result = evict_over_capacity(collection, max_entries=_MAX_ENTRIES, now=base)
        after_evict = set(collection.get(include=[])["ids"])
        fill = insert_until(_MAX_ENTRIES + 1, checkpoints=args.checkpoints)
        live = collection.get(include=[])["ids"]
        added = set(live) - after_evict
        check = self_check(collection, vectors, live)
        cycles.append(
            {
                "cycle": cycle,
                "evicted": {"capacity": result.capacity, "expired": result.expired},
                "deleted": len(before - after_evict),
                "count": collection.count(),
                "fillChecks": fill,
                **summarize_check(check, {"survivors": after_evict, "addedAfterEvict": added}),
            }
        )
        print(
            f"[evict] cycle {cycle}: evicted {result.capacity} · count {collection.count()} · "
            f"missing {check['missing']}"
        )
    client.delete_collection(name)
    return {
        "sourceCollection": _SOURCE_COLLECTION,
        "vectorNote": "캐시 질의 벡터가 아니라 청크 벡터를 대신 쓴다",
        "parameters": {
            "maxEntries": _MAX_ENTRIES,
            "cycles": args.cycles,
            "candidates": _CANDIDATES,
            "fillCheckpoints": args.checkpoints,
        },
        "seconds": round(time.perf_counter() - started, 1),
        "cycles": cycles,
    }


def isolated(args: argparse.Namespace) -> dict:
    """`rag` 결과에서 전체를 조회해도 안 나온 레코드가 **외톨이 벡터인지** 봅니다.

    NOTE: 삭제가 없는 대조군에서도 도달 불가 레코드가 나왔다. 실행마다 같은 id가 되풀이되면
          삭제 흔적이 아니라 벡터 자체의 성질이다 — 최근접 이웃과의 거리를 전체 분포에 놓아 본다.
          거리는 정규화 벡터의 내적으로 전수 계산한다(HNSW를 거치지 않는다).
    """
    import numpy as np

    probe = json.loads(args.rag_result.read_text(encoding="utf-8"))
    runs_by_id: dict[str, list[int]] = {}
    for run in probe["runs"]:
        seen = {
            row["id"]
            for day in run["days"]
            for row in day["missingDetail"]
            if row["deepQuery"] is None
        }
        for entry_id in seen:
            runs_by_id.setdefault(entry_id, []).append(run["prunePerDay"])

    ids, vectors = load_source(build_client(get_settings()))
    matrix = np.array([vectors[entry_id] for entry_id in ids], dtype=np.float32)
    nearest = np.empty(len(ids), dtype=np.float32)
    for start in range(0, len(ids), 2_000):
        block = matrix[start : start + 2_000] @ matrix.T
        block[np.arange(block.shape[0]), np.arange(start, start + block.shape[0])] = -1.0
        nearest[start : start + 2_000] = 1.0 - block.max(axis=1)
    position = {entry_id: index for index, entry_id in enumerate(ids)}
    rows = []
    for entry_id, runs in sorted(runs_by_id.items(), key=lambda item: -len(item[1])):
        distance = float(nearest[position[entry_id]])
        rows.append(
            {
                "id": entry_id,
                "unreachableInRuns": runs,
                "nearestDistance": round(distance, 4),
                "percentile": round(float((nearest < distance).mean() * 100), 2),
            }
        )
        print(f"{entry_id}: runs {runs} · nearest {distance:.4f}")
    percentiles = np.percentile(nearest, [50, 90, 99, 99.9])
    return {
        "ragResult": str(args.rag_result),
        "nearestDistancePercentiles": dict(
            zip(
                ("p50", "p90", "p99", "p99.9"),
                (round(float(v), 4) for v in percentiles),
                strict=True,
            )
        ),
        "unreachable": rows,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    sub = parser.add_subparsers(dest="command", required=True)

    days = sub.add_parser("prune-days", help="스냅샷을 날짜별로 재생해 하루 prune 수를 센다")
    days.add_argument("--last-ingested", default="2026-09-17", help="적재가 끝까지 간 마지막 날")

    rag_parser = sub.add_parser("rag", help="rag_documents 하루 주기 재현")
    rag_parser.add_argument("--prune-sizes", default="0,50,500,2000,5000")
    rag_parser.add_argument("--days", type=int, default=3)
    rag_parser.add_argument("--prune-prefix", default="", help="이 접두어의 id만 지운다")
    rag_parser.add_argument("--added-per-day", type=int, default=1_000)
    rag_parser.add_argument(
        "--no-reupsert",
        dest="reupsert",
        action="store_false",
        help="살아 있는 청크를 다시 넣지 않는다",
    )

    evict_parser = sub.add_parser("evict", help="semantic_cache 상한 축출 재현")
    evict_parser.add_argument("--cycles", type=int, default=3)
    evict_parser.add_argument("--checkpoints", type=int, default=10)

    isolated_parser = sub.add_parser("isolated", help="도달 불가 레코드가 외톨이 벡터인지 본다")
    isolated_parser.add_argument("--rag-result", type=Path, required=True)

    for sub_parser in (days, rag_parser, evict_parser, isolated_parser):
        sub_parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    handlers = {"prune-days": prune_days, "rag": rag, "evict": evict, "isolated": isolated}
    body = handlers[args.command](args)
    result = {
        "issue": 364,
        "command": args.command,
        "generatedAt": datetime.now().astimezone().isoformat(timespec="seconds"),
        **body,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
