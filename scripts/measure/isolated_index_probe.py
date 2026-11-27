"""
이 스크립트는 측정 계층에서 **삭제 없이도 HNSW로 닿지 않는 외톨이 청크(#364 4절)의 원인**을
로컬 Chroma로 잽니다(#367).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): delete_index_probe(벡터 읽기 · 자기 벡터 판정 그대로) ·
                 app.store(`eval_` 측정 컬렉션)
워크플로우 단계: #364 삭제 경로 재현 -> [도달 불가의 원인 분리] -> 회차 기록

BUSINESS: #364의 삭제 없는 대조군에서도 1.5만 청크 중 약 5건이 `n_results`를 전체 개수까지 늘려도
          자기 벡터로 조회되지 않았다. 원인 후보 셋을 **한 번에 하나씩** 바꿔 가며 같은 벡터로 잰다.
          (1) 삽입 단위 — 적재 배치의 32개 vs 캐시 저장의 1건
          (2) 전량 재-`upsert` — 적재가 체크포인트 지문이 바뀔 때마다 하는 것.
              같은 벡터를 다시 넣는다
          (3) HNSW 설정 — `max_neighbors`(M) · `ef_construction`
          `live`는 로컬 `rag_documents`를 읽기만 해서 같은 판정을 한다 — 실험 컬렉션이 아니라
          실제로 적재된 컬렉션에서도 나는지 본다.

NOTE: **판정은 #364와 같다** — 자기 벡터로 `n_results` 25 안에 자기 id가 없으면 누락, `n_results`를
      전체 개수까지 늘려도 없으면 도달 불가. 함수도 `delete_index_probe.self_check`를 그대로 쓴다.

NOTE: **비용 0원이다.** 로컬 Chroma만 쓰고 임베딩을 다시 돌리지 않는다(`eval_default` 벡터 재사용).
      측정 컬렉션은 `eval_probe367_*`로 만들고 끝나면 지운다.

실행 방법 (저장소 루트에서. 로컬 compose Chroma가 떠 있어야 한다):

    PY=apps/ai/.venv/Scripts/python.exe
    OUT=_docs/reports/raw/260925-c367-isolated-probe
    CHROMA_PORT=8001 $PY scripts/measure/isolated_index_probe.py arm \
        --batch 32 --reupsert-rounds 3 --seed 0 --output $OUT/b32-m16-ef100-s0.json
    CHROMA_PORT=8001 $PY scripts/measure/isolated_index_probe.py arm \
        --batch 32 --reupsert-rounds 3 --max-neighbors 32 --seed 0 \
        --output $OUT/b32-m32-ef100-s0.json
    CHROMA_PORT=8001 $PY scripts/measure/isolated_index_probe.py live --output $OUT/live.json
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
for _path in (_REPO_ROOT / "apps" / "ai", Path(__file__).resolve().parent):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import numpy as np  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.store.chroma import build_client, evaluation_collection_name  # noqa: E402
from delete_index_probe import load_source, self_check  # noqa: E402

# 운영 컬렉션과 같은 거리 지표. 나머지 HNSW 값만 인자로 바꾼다.
_SPACE = "cosine"

# 세그먼트 크기를 재려고 `du`를 부를 로컬 compose 컨테이너와 저장 경로.
_CHROMA_CONTAINER = "compose-chroma-1"
_CHROMA_DATA = "/data"


def nearest_distances(ids: list[str], vectors: dict[str, list[float]]) -> dict[str, float]:
    """모든 벡터의 최근접 이웃 cosine 거리를 전수 계산합니다 — HNSW를 거치지 않는 기준값입니다.

    NOTE: 임베딩이 L2 정규화돼 있어 cosine 거리 = 1 - 내적이다(`contracts/embedding.md`).
    """
    matrix = np.array([vectors[entry_id] for entry_id in ids], dtype=np.float32)
    nearest = np.empty(len(ids), dtype=np.float32)
    for start in range(0, len(ids), 2_000):
        block = matrix[start : start + 2_000] @ matrix.T
        block[np.arange(block.shape[0]), np.arange(start, start + block.shape[0])] = -1.0
        nearest[start : start + 2_000] = 1.0 - block.max(axis=1)
    return {entry_id: float(nearest[index]) for index, entry_id in enumerate(ids)}


def segment_dirs() -> dict[str, int]:
    """Chroma 저장 경로의 세그먼트 디렉터리별 크기(KiB)를 돌려줍니다 — 컨테이너가 없으면 빈 값."""
    try:
        output = subprocess.run(
            ["docker", "exec", _CHROMA_CONTAINER, "sh", "-c", f"du -sk {_CHROMA_DATA}/*/"],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    sizes = {}
    for line in output.splitlines():
        size, path = line.split(maxsplit=1)
        sizes[path.rstrip("/")] = int(size)
    return sizes


def chroma_memory() -> str | None:
    """로컬 Chroma 컨테이너의 현재 메모리 사용량 문자열을 돌려줍니다(정황용)."""
    try:
        return subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", _CHROMA_CONTAINER],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def upsert_in(collection, vectors: dict[str, list[float]], ids: list[str], batch: int) -> float:
    """`batch`개씩 upsert하고 걸린 초를 돌려줍니다."""
    started = time.perf_counter()
    for start in range(0, len(ids), batch):
        chunk = ids[start : start + batch]
        collection.upsert(ids=chunk, embeddings=[vectors[entry_id] for entry_id in chunk])
    return round(time.perf_counter() - started, 1)


def describe(check: dict, nearest: dict[str, float]) -> dict:
    """판정 결과에 도달 불가 id별 최근접 거리를 붙여 적습니다."""
    unreachable = [row["id"] for row in check["deep"] if row["deepQuery"] is None]
    return {
        "checked": check["checked"],
        "missing": check["missing"],
        "notTop1": check["notTop1"],
        "unreachable": len(unreachable),
        "unreachableIds": [
            {"id": entry_id, "nearestDistance": round(nearest[entry_id], 4)}
            for entry_id in unreachable
        ],
        "missingDeep": check["deep"],
    }


def arm(args: argparse.Namespace) -> dict:
    """한 조건(삽입 단위 · HNSW 설정)으로 전량을 넣고, 재-upsert를 되풀이하며 도달 불가를 셉니다.

    NOTE: 판정은 **넣은 직후(0회)와 재-upsert 매회 뒤**에 한다. 같은 회에서 재-upsert 전후를
          비교하므로 삽입 순서 · 벡터가 같고 "갱신 경로"만 다르다. 재-upsert도 삽입과 같은
          단위로 넣는다.

    NOTE: 삽입 순서는 `--seed`로 섞는다. #364에서 같은 id가 순서가 다른 여러 회에 되풀이됐으므로,
          seed를 바꿔도 같은 id가 나오면 순서가 아니라 벡터의 성질이다.
    """
    client = build_client(get_settings())
    source_ids, vectors = load_source(client)
    nearest = nearest_distances(source_ids, vectors)
    order = list(source_ids)
    random.Random(args.seed).shuffle(order)
    hnsw = {
        "space": _SPACE,
        "max_neighbors": args.max_neighbors,
        "ef_construction": args.ef_construction,
    }
    name = evaluation_collection_name("probe367_arm")
    try:
        client.delete_collection(name)
    except Exception:  # noqa: BLE001 - 없으면 SDK가 여러 타입으로 낸다
        pass
    before_dirs = segment_dirs()
    memory_before = chroma_memory()
    collection = client.create_collection(
        name=name, configuration={"hnsw": hnsw}, embedding_function=None
    )
    insert_seconds = upsert_in(collection, vectors, order, args.batch)
    rounds = [
        {
            "round": 0,
            "seconds": insert_seconds,
            **describe(self_check(collection, vectors, order), nearest),
        }
    ]
    print(
        f"[{args.batch}/{hnsw}] insert {insert_seconds}s · unreachable {rounds[0]['unreachable']}"
    )
    for index in range(1, args.reupsert_rounds + 1):
        seconds = upsert_in(collection, vectors, order, args.batch)
        rounds.append(
            {
                "round": index,
                "seconds": seconds,
                **describe(self_check(collection, vectors, order), nearest),
            }
        )
        print(f"  reupsert {index}: {seconds}s · unreachable {rounds[-1]['unreachable']}")
    # 새로 생긴 세그먼트 디렉터리가 이 컬렉션의 것이다. 파일은 `resize_factor`로 늘린 용량 기준이다.
    after_dirs = segment_dirs()
    new_dirs = {path: size for path, size in after_dirs.items() if path not in before_dirs}
    stored = collection.configuration_json.get("hnsw")
    memory_after = chroma_memory()
    client.delete_collection(name)
    return {
        "sourceCollection": "eval_default",
        "sourceSize": len(source_ids),
        "parameters": {
            "batch": args.batch,
            "reupsertRounds": args.reupsert_rounds,
            "seed": args.seed,
            "hnswRequested": hnsw,
            "hnswStored": stored,
        },
        "segmentKiB": new_dirs,
        "chromaMemory": {"before": memory_before, "after": memory_after},
        "rounds": rounds,
    }


def live(args: argparse.Namespace) -> dict:
    """로컬 `rag_documents`를 읽기만 해서, 저장된 벡터로 자기 조회가 되는지 봅니다.

    NOTE: 쓰기가 없다. 실험 컬렉션이 아니라 적재 배치가 실제로 만든 인덱스(09-17 첫 적재와 이후
          실패한 적재들의 재-upsert 흔적)에서도 도달 불가가 나는지가 목적이다.
    """
    client = build_client(get_settings())
    collection = client.get_collection(args.collection)
    total = collection.count()
    vectors: dict[str, list[float]] = {}
    for offset in range(0, total, 2_000):
        rows = collection.get(limit=2_000, offset=offset, include=["embeddings"])
        for entry_id, vector in zip(rows["ids"], rows["embeddings"], strict=True):
            vectors[entry_id] = [float(value) for value in vector]
    ids = sorted(vectors)
    nearest = nearest_distances(ids, vectors)
    check = self_check(collection, vectors, ids)
    result = describe(check, nearest)
    print(
        f"[live {args.collection}] {total} · missing {result['missing']} · "
        f"unreachable {result['unreachable']}"
    )
    values = np.array(list(nearest.values()))
    return {
        "collection": args.collection,
        "count": total,
        "hnswStored": collection.configuration_json.get("hnsw"),
        "nearestDistancePercentiles": {
            key: round(float(np.percentile(values, q)), 4)
            for key, q in (("p50", 50), ("p90", 90), ("p99", 99), ("p99.9", 99.9))
        },
        **result,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    sub = parser.add_subparsers(dest="command", required=True)

    arm_parser = sub.add_parser("arm", help="한 조건으로 넣고 재-upsert를 되풀이하며 판정한다")
    arm_parser.add_argument("--batch", type=int, default=32, help="upsert 한 번에 넣는 개수")
    arm_parser.add_argument("--reupsert-rounds", type=int, default=3)
    arm_parser.add_argument("--max-neighbors", type=int, default=16)
    arm_parser.add_argument("--ef-construction", type=int, default=100)
    arm_parser.add_argument("--seed", type=int, default=0)

    live_parser = sub.add_parser("live", help="적재된 컬렉션을 읽기만 해서 판정한다")
    live_parser.add_argument("--collection", default="rag_documents")

    for sub_parser in (arm_parser, live_parser):
        sub_parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)

    handlers = {"arm": arm, "live": live}
    body = handlers[args.command](args)
    result = {
        "issue": 367,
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
