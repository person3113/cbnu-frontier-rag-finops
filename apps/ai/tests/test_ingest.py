"""
이 모듈은 적재 배치의 **재개 · 멱등 · 메타데이터 계약 · 바뀐 청크만 넣기(#371)**를 확인합니다.

대상: apps/ai/batch/ingest.py (+ batch/state.py의 `IngestCheckpoint`)
워크플로우 단계: 청킹(#135) -> [적재 = 임베딩 · upsert · 체크포인트] -> 검색(#70)

NOTE: 실제 Chroma도 실제 모델도 쓰지 않습니다. 컬렉션은 upsert를 받아 적는 대역이고 벡터는
      스텁이 냅니다 — 여기서 확인하려는 건 **"중단하면 이어받고, 다시 넣어도 중복이 없다"**
      이지 유사도가 아닙니다. 서버 계약은 `-m chroma`, 모델 계약은 `-m model`이 봅니다
      (CONVENTIONS.md 6절).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from app.cache.lifecycle import InvalidationResult
from app.config import Settings
from app.embedding.factory import build_provider
from batch.ingest import (
    CHUNK_HASH_KEY,
    INGEST_JOB,
    INGEST_STATS_NAME,
    INVALIDATION_PENDING_NAME,
    K4_THRESHOLD,
    fingerprint,
    ingest_corpus,
    load_chunks,
    to_metadata,
)
from batch.state import IngestCheckpoint


class FakeCollection:
    """upsert를 받아 ID -> 레코드로 적는 대역. 같은 ID가 다시 오면 덮어씁니다 — 실제와 같다."""

    def __init__(self) -> None:
        self.records: dict[str, dict] = {}
        self.upsert_calls = 0

    def upsert(self, *, ids, embeddings, documents, metadatas) -> None:
        self.upsert_calls += 1
        for chunk_id, vector, document, metadata in zip(
            ids, embeddings, documents, metadatas, strict=True
        ):
            self.records[chunk_id] = {
                "embedding": vector,
                "document": document,
                "metadata": metadata,
            }

    def get(self, *, include=None) -> dict:
        rows = {"ids": list(self.records)}
        if include and "metadatas" in include:
            rows["metadatas"] = [record["metadata"] for record in self.records.values()]
        return rows

    def delete(self, *, ids) -> None:
        for chunk_id in ids:
            self.records.pop(chunk_id, None)

    def count(self) -> int:
        return len(self.records)


class StoppingCollection(FakeCollection):
    """`stop_after`번째 upsert에서 멈춥니다 — Ctrl+C·Spot 회수를 대신하는 중단입니다."""

    def __init__(self, stop_after: int) -> None:
        super().__init__()
        self._stop_after = stop_after

    def upsert(self, **kwargs) -> None:
        if self.upsert_calls >= self._stop_after:
            raise KeyboardInterrupt
        super().upsert(**kwargs)


@pytest.fixture
def settings() -> Settings:
    """스텁 백엔드로 고정한 설정. 배치 크기를 작게 잡아 재개 지점을 만들기 쉽게 한다."""
    return Settings(embedding_backend="stub", embedding_batch_size=2)


@pytest.fixture
def provider(settings: Settings):
    """로드가 끝난 스텁 provider. `passage: ` 프리픽스와 정규화는 그대로 걸린다."""
    built = build_provider(settings=settings)
    built.load()
    return built


def make_chunks(count: int, *, with_event_period: bool = False) -> list[dict]:
    """계약(contracts/embedding.md 1.1절)과 같은 모양의 청크 레코드를 만든다."""
    return [
        {
            "chunkId": f"{index}#0",
            "contentId": str(index),
            "chunkIndex": 0,
            "chunkCount": 1,
            "contentType": "TOURIST_SPOT",
            "title": f"장소 {index}",
            "text": f"장소 {index}의 설명이다.",
            "address": "충청북도 청주시",
            "eventPeriod": (
                {"startDate": "2026-10-01", "endDate": "2026-10-05"} if with_event_period else None
            ),
        }
        for index in range(count)
    ]


def write_chunks(chunk_dir: Path, chunks: list[dict]) -> None:
    """관광지 파일에 전부 쓰고 행사 파일은 비워 둔다 — 행사 스냅샷이 없는 경우와 같은 모양이다."""
    chunk_dir.mkdir(parents=True, exist_ok=True)
    (chunk_dir / "tourist-spots.jsonl").write_text(
        "".join(json.dumps(chunk, ensure_ascii=False) + "\n" for chunk in chunks),
        encoding="utf-8",
    )
    (chunk_dir / "cultural-events.jsonl").write_text("", encoding="utf-8")


def test_metadata_drops_null_fields() -> None:
    """`None`은 Chroma 메타데이터가 못 받는다 — 키째로 빠져야 배치 전체가 거부되지 않는다."""
    metadata = to_metadata(make_chunks(1)[0])

    assert "eventStartDate" not in metadata
    assert metadata["contentId"] == "0"
    assert metadata["title"] == "장소 0"


def test_event_period_is_flattened_into_two_scalar_keys() -> None:
    """행사 기간은 객체라 그대로 못 싣는다 — Chroma 메타데이터는 스칼라만 받는다."""
    metadata = to_metadata(make_chunks(1, with_event_period=True)[0])

    assert metadata["eventStartDate"] == "2026-10-01"
    assert metadata["eventEndDate"] == "2026-10-05"
    # dict가 남아 있으면 그 배치 전체가 거부된다 (첫 회차 실측).
    assert "eventPeriod" not in metadata
    assert all(isinstance(value, str | int | float | bool) for value in metadata.values())


def test_ingest_puts_every_chunk_in_the_collection(tmp_path, settings, provider) -> None:
    """청크 하나가 문서 하나다 — ID는 `chunkId`를 그대로 쓴다(계약 1.1절)."""
    chunks = make_chunks(5)
    write_chunks(tmp_path / "chunks", chunks)

    result = ingest_corpus(
        chunk_dir=tmp_path / "chunks",
        state_dir=tmp_path / "ingest",
        settings=settings,
        collection=(collection := FakeCollection()),
        provider=provider,
        progress=False,
    )

    assert result.completed
    assert result.upserted == 5
    assert sorted(collection.records) == sorted(chunk["chunkId"] for chunk in chunks)
    assert len(collection.records["0#0"]["embedding"]) == settings.embedding_dimension


def test_k4_counts_documents_not_chunks(tmp_path, settings, provider) -> None:
    """K-4는 콘텐츠 건수로 센다 — 한 콘텐츠를 여러 청크로 갈라도 부풀지 않는다."""
    chunks = make_chunks(3)
    for index, chunk in enumerate(chunks):
        chunk["contentId"] = "same"
        chunk["chunkId"] = f"same#{index}"
    write_chunks(tmp_path / "chunks", chunks)

    result = ingest_corpus(
        chunk_dir=tmp_path / "chunks",
        state_dir=tmp_path / "ingest",
        settings=settings,
        collection=FakeCollection(),
        provider=provider,
        progress=False,
    )

    assert result.total_chunks == 3
    assert result.documents == 1
    assert result.k4_satisfied is False


def test_a_resumed_run_starts_after_the_last_saved_batch(tmp_path, settings, provider) -> None:
    """중단은 정상 경로다 — 다시 부르면 마지막으로 저장된 배치 다음부터 넣는다."""
    write_chunks(tmp_path / "chunks", make_chunks(6))
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }

    with pytest.raises(KeyboardInterrupt):
        ingest_corpus(collection=StoppingCollection(stop_after=2), **common)

    resumed = FakeCollection()
    result = ingest_corpus(collection=resumed, **common)

    # 앞의 두 배치(4건)는 저 컬렉션에 들어갔고, 이번 회차는 남은 2건만 넣었다.
    assert resumed.upsert_calls == 1
    assert sorted(resumed.records) == ["4#0", "5#0"]
    assert result.completed
    assert result.upserted == 6


def test_an_interrupted_run_writes_no_stats(tmp_path, settings, provider) -> None:
    """부분 적재로 K-4 증빙을 만들지 않는다 — 중간 건수는 실제보다 작다."""
    write_chunks(tmp_path / "chunks", make_chunks(6))

    with pytest.raises(KeyboardInterrupt):
        ingest_corpus(
            chunk_dir=tmp_path / "chunks",
            state_dir=tmp_path / "ingest",
            settings=settings,
            collection=StoppingCollection(stop_after=1),
            provider=provider,
            progress=False,
        )

    assert not (tmp_path / "ingest" / INGEST_JOB / INGEST_STATS_NAME).exists()
    assert (tmp_path / "ingest" / INGEST_JOB / "checkpoint.json").exists()


def test_a_finished_run_writes_stats_with_cost_and_measurement(
    tmp_path, settings, provider
) -> None:
    """회차 통계에 소요 시간·RSS·비용이 같이 남는다 — 회차 문서가 이 값을 옮겨 적는다."""
    write_chunks(tmp_path / "chunks", make_chunks(4))

    ingest_corpus(
        chunk_dir=tmp_path / "chunks",
        state_dir=tmp_path / "ingest",
        settings=settings,
        collection=FakeCollection(),
        provider=provider,
        progress=False,
    )

    stats = json.loads(
        (tmp_path / "ingest" / INGEST_JOB / INGEST_STATS_NAME).read_text(encoding="utf-8")
    )
    assert stats["k4"]["threshold"] == K4_THRESHOLD
    assert stats["k4"]["countedBy"] == "documents(contentId)"
    assert stats["measurement"]["elapsedSeconds"] >= 0
    # 비용을 "0원"이라고만 적지 않는다 — 인스턴스 시간이 같이 있어야 K-5 논지가 성립한다.
    assert stats["cost"]["apiCostKrw"] == 0
    assert stats["cost"]["computeSeconds"] >= 0


def test_rerunning_a_finished_ingest_does_not_duplicate(tmp_path, settings, provider) -> None:
    """재실행이 중복 적재를 만들지 않는다 — 같은 `chunkId`는 upsert다."""
    write_chunks(tmp_path / "chunks", make_chunks(4))
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }
    collection = FakeCollection()

    ingest_corpus(collection=collection, **common)
    result = ingest_corpus(collection=collection, reset=True, **common)

    assert collection.count() == 4
    assert result.collection_count == 4


def test_the_checkpoint_itself_refuses_a_mismatched_resume(tmp_path, settings) -> None:
    """체크포인트는 지문이 다르면 거절한다 — 이어받으면 두 공간의 벡터가 한 컬렉션에 섞인다."""
    write_chunks(tmp_path / "chunks", make_chunks(6))
    chunks = load_chunks(tmp_path / "chunks")
    state_path = tmp_path / "ingest" / INGEST_JOB / "checkpoint.json"
    IngestCheckpoint(
        job=INGEST_JOB, fingerprint=fingerprint(chunks, settings), total_chunks=6, next_index=2
    ).save(state_path)

    other = settings.model_copy(update={"embedding_model": "another/model"})
    with pytest.raises(ValueError, match="fingerprint"):
        IngestCheckpoint.load_or_create(
            state_path,
            job=INGEST_JOB,
            fingerprint=fingerprint(chunks, other),
            total_chunks=6,
        )


def test_changed_chunks_restart_from_zero_instead_of_failing(tmp_path, settings, provider) -> None:
    """청크가 바뀌면 이어받기만 포기하고 전량을 다시 넣는다 — 일일 파이프라인이 매일 그렇다."""
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }
    write_chunks(tmp_path / "chunks", make_chunks(6))
    with pytest.raises(KeyboardInterrupt):
        ingest_corpus(collection=StoppingCollection(stop_after=1), **common)

    # 다음 날치 청크 — 건수가 달라 지문이 바뀐다.
    write_chunks(tmp_path / "chunks", make_chunks(8))
    collection = FakeCollection()
    result = ingest_corpus(collection=collection, **common)

    assert result.completed
    assert result.upserted == 8
    assert collection.count() == 8


# 지문이 다른 체크포인트를 두고 폴백을 한 번 태우는 자식 프로세스. 표준출력 설정만 바꿔 가며 부른다.
_RESTART_UNDER_CONSOLE = """
import sys
from pathlib import Path
from batch.ingest import INGEST_JOB, _load_checkpoint
from batch.state import IngestCheckpoint

path = Path(sys.argv[1])
IngestCheckpoint(job=INGEST_JOB, fingerprint="yesterday", total_chunks=6, next_index=2).save(path)
checkpoint = _load_checkpoint(path, fingerprint_value="today", total_chunks=8)
print(f"next_index={checkpoint.next_index}")
"""


@pytest.mark.parametrize(
    ("io_encoding", "survives"),
    [
        ("cp949", False),  # 09-18 ~ 09-25 스케줄러 회차 그대로 — 파이프라인이 인코딩을 거는 근거
        ("utf-8", True),  # 파이프라인 기본값
        ("cp949:backslashreplace", True),  # 콘솔 인코딩을 못 바꿨을 때의 대안
    ],
)
def test_restart_fallback_under_the_pipeline_console(tmp_path, io_encoding, survives) -> None:
    """cp949 표준출력에서 지문 불일치 -> 처음부터 적재 경로가 죽지 않는지 본다 (#366).

    NOTE: 같은 경로를 태우는 위 테스트는 이 버그를 못 잡았다 — pytest가 표준출력을 UTF-8
          버퍼로 바꿔 끼운다. 그래서 자식 프로세스에 일일 파이프라인이 거는
          `PYTHONIOENCODING` 값을 그대로 주고 파이프로 받는다(스케줄러 회차와 같은 조건).
    """
    env = {key: value for key, value in os.environ.items() if key != "PYTHONUTF8"}
    env["PYTHONIOENCODING"] = io_encoding
    completed = subprocess.run(
        [sys.executable, "-c", _RESTART_UNDER_CONSOLE, str(tmp_path / "checkpoint.json")],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        capture_output=True,
        check=False,
    )

    stderr = completed.stderr.decode("utf-8", errors="replace")
    if survives:
        assert completed.returncode == 0, stderr
        assert "next_index=0" in completed.stdout.decode(io_encoding.split(":")[0])
    else:
        assert completed.returncode != 0
        assert "UnicodeEncodeError" in stderr


def test_chunks_that_disappeared_are_removed_from_the_collection(
    tmp_path, settings, provider
) -> None:
    """끝난 행사가 계속 검색되면 안 된다 — 입력에 없어진 문서는 지운다."""
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }
    collection = FakeCollection()
    write_chunks(tmp_path / "chunks", make_chunks(6))
    ingest_corpus(collection=collection, **common)

    # 다음 회차에는 4건만 남았다 — 뒤의 2건이 만료로 빠진 모양이다.
    write_chunks(tmp_path / "chunks", make_chunks(4))
    result = ingest_corpus(collection=collection, **common)

    assert result.pruned == 2
    assert sorted(collection.records) == ["0#0", "1#0", "2#0", "3#0"]
    # 남은 4건은 어제와 같다 — 지우기는 돌아도 다시 넣지는 않는다 (#371).
    assert result.upserted_now == 0


def test_an_interrupted_run_removes_nothing(tmp_path, settings, provider) -> None:
    """부분 적재에서 지우면 아직 안 넣은 청크가 통째로 날아간다 — 완주한 회차에서만 지운다."""
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }
    collection = FakeCollection()
    write_chunks(tmp_path / "chunks", make_chunks(6))
    ingest_corpus(collection=collection, **common)

    write_chunks(tmp_path / "chunks", make_chunks(8))
    with pytest.raises(KeyboardInterrupt):
        ingest_corpus(collection=StoppingCollection(stop_after=1), **common)

    assert collection.count() == 6


def test_no_chunks_stops_before_loading_the_model(tmp_path, settings) -> None:
    """넣을 것이 없으면 시작하지 않는다 — 470 MB 모델을 올리고 나서 알 일이 아니다."""
    (tmp_path / "chunks").mkdir()

    with pytest.raises(FileNotFoundError, match="batch.chunk"):
        ingest_corpus(
            chunk_dir=tmp_path / "chunks",
            state_dir=tmp_path / "ingest",
            settings=settings,
            collection=FakeCollection(),
            provider=None,
            progress=False,
        )


def test_an_idle_rerun_does_not_overwrite_the_measurement(tmp_path, settings, provider) -> None:
    """아무것도 안 넣은 회차가 실측치를 덮으면 안 된다 — 재지 않은 값이 증빙으로 남는다."""
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }
    collection = FakeCollection()
    write_chunks(tmp_path / "chunks", make_chunks(4))
    ingest_corpus(collection=collection, **common)

    stats_path = tmp_path / "ingest" / INGEST_JOB / INGEST_STATS_NAME
    before = stats_path.read_text(encoding="utf-8")

    # 같은 입력으로 다시 부른다 — 넣을 것이 없으므로 통계가 그대로여야 한다.
    result = ingest_corpus(collection=collection, **common)

    assert result.upserted_now == 0
    assert stats_path.read_text(encoding="utf-8") == before


# ---- 바뀐 청크만 넣기 (#371) ----


def _common(tmp_path, settings, provider) -> dict:
    return {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": settings,
        "provider": provider,
        "progress": False,
    }


def test_every_upserted_chunk_carries_its_hash(tmp_path, settings, provider) -> None:
    """다음 회차가 "바뀌었나"를 판정할 근거가 메타데이터에 있어야 한다."""
    write_chunks(tmp_path / "chunks", make_chunks(3))
    collection = FakeCollection()

    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    hashes = [record["metadata"][CHUNK_HASH_KEY] for record in collection.records.values()]
    assert len(set(hashes)) == 3


def test_the_same_chunks_again_embed_and_upsert_nothing(tmp_path, settings, provider) -> None:
    """전날과 같은 청크 집합이면 임베딩·upsert가 0건이다 — 재-upsert가 HNSW 간선을 끊는다(#367)."""
    write_chunks(tmp_path / "chunks", make_chunks(5))
    collection = FakeCollection()
    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))
    calls_before = collection.upsert_calls

    # 체크포인트를 버려 처음부터 훑게 한다 — 매일 지문이 바뀌는 일일 적재와 같은 경로다.
    common = _common(tmp_path, settings, provider)
    result = ingest_corpus(collection=collection, reset=True, **common)

    assert collection.upsert_calls == calls_before
    assert result.upserted_now == 0
    assert result.skipped == 5
    assert result.completed
    stats = json.loads((tmp_path / "ingest" / INGEST_JOB / INGEST_STATS_NAME).read_text("utf-8"))
    assert stats["totals"]["skipped"] == 5
    assert stats["totals"]["upserted"] == 0


def _counting_unloaded_provider(settings: Settings):
    """로드 전 스텁 provider. `load()`가 몇 번 불렸는지 `load_calls`에 센다."""
    built = build_provider(settings=settings)
    original = built.load
    built.load_calls = 0

    def counting_load() -> None:
        built.load_calls += 1
        original()

    built.load = counting_load
    return built


def test_the_same_chunks_again_never_load_the_model(tmp_path, settings, provider) -> None:
    """바뀐 청크가 0건이면 모델을 올리지 않는다 — 무변경 날 38초 중 30초가 로드였다(#373)."""
    write_chunks(tmp_path / "chunks", make_chunks(5))
    collection = FakeCollection()
    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    unloaded = _counting_unloaded_provider(settings)
    result = ingest_corpus(
        collection=collection, reset=True, **_common(tmp_path, settings, unloaded)
    )

    assert unloaded.load_calls == 0
    assert result.skipped == 5
    assert result.completed


def test_a_changed_chunk_loads_the_model_before_embedding(tmp_path, settings, provider) -> None:
    """바뀐 청크가 있으면 로드 전 provider로도 지금처럼 넣는다 — 첫 임베딩 직전에 올린다."""
    chunks = make_chunks(5)
    write_chunks(tmp_path / "chunks", chunks)
    collection = FakeCollection()
    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    chunks[2]["text"] = "장소 2의 새 설명이다."
    write_chunks(tmp_path / "chunks", chunks)
    unloaded = _counting_unloaded_provider(settings)
    result = ingest_corpus(collection=collection, **_common(tmp_path, settings, unloaded))

    assert unloaded.load_calls >= 1
    assert result.upserted_now == 1
    assert collection.records["2#0"]["document"] == "장소 2의 새 설명이다."


def test_only_the_changed_chunk_goes_in_again(tmp_path, settings, provider) -> None:
    """가운데 청크 하나의 본문만 바뀌어도 들어가야 한다 — 건수·양 끝 ID는 그대로다."""
    chunks = make_chunks(5)
    write_chunks(tmp_path / "chunks", chunks)
    collection = FakeCollection()
    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    chunks[2]["text"] = "장소 2의 새 설명이다."
    write_chunks(tmp_path / "chunks", chunks)
    result = ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    assert result.upserted_now == 1
    assert result.skipped == 4
    assert collection.records["2#0"]["document"] == "장소 2의 새 설명이다."


def test_a_metadata_only_change_is_not_skipped(tmp_path, settings, provider) -> None:
    """행사 기간만 바뀐 날 건너뛰면 어제 기간이 응답에 나간다 — 해시에 메타데이터가 들어간다."""
    chunks = make_chunks(2, with_event_period=True)
    write_chunks(tmp_path / "chunks", chunks)
    collection = FakeCollection()
    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    chunks[0]["eventPeriod"] = {"startDate": "2026-10-01", "endDate": "2026-10-12"}
    write_chunks(tmp_path / "chunks", chunks)
    result = ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    assert result.upserted_now == 1
    assert collection.records["0#0"]["metadata"]["eventEndDate"] == "2026-10-12"


def test_a_new_embedding_contract_puts_everything_in_again(tmp_path, settings, provider) -> None:
    """모델이 바뀌면 해시가 전부 달라져 전량이 다시 들어간다 — 두 공간의 벡터가 섞이지 않는다."""
    write_chunks(tmp_path / "chunks", make_chunks(4))
    collection = FakeCollection()
    ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    other = settings.model_copy(update={"embedding_revision": "another-revision"})
    result = ingest_corpus(collection=collection, **_common(tmp_path, other, provider))

    assert result.upserted_now == 4
    assert result.skipped == 0


def test_chunks_ingested_before_hashes_existed_go_in_once(tmp_path, settings, provider) -> None:
    """#371 이전에 넣은 문서는 해시가 없다 — 한 번 다시 들어가며 해시를 얻는다."""
    write_chunks(tmp_path / "chunks", make_chunks(3))
    collection = FakeCollection()
    for index in range(3):
        collection.records[f"{index}#0"] = {"embedding": [], "document": "", "metadata": {}}

    result = ingest_corpus(collection=collection, **_common(tmp_path, settings, provider))

    assert result.upserted_now == 3
    assert all(CHUNK_HASH_KEY in record["metadata"] for record in collection.records.values())


def test_a_skip_only_run_leaves_the_cache_alone(tmp_path, settings, provider) -> None:
    """바뀐 게 없는 날은 캐시를 비우지 않는다 — 전량 재-upsert하던 때는 매일 비웠다."""
    enabled = settings.model_copy(update={"cache_invalidation_enabled": True})
    calls: list[int] = []
    common = {
        **_common(tmp_path, enabled, provider),
        "invalidate": lambda: calls.append(1) or _invalidation(),
    }
    write_chunks(tmp_path / "chunks", make_chunks(3))
    collection = FakeCollection()
    ingest_corpus(collection=collection, **common)

    result = ingest_corpus(collection=collection, reset=True, **common)

    assert calls == [1]
    assert result.cache_invalidation is None


# ---- 적재 완료 시 캐시 무효화 (#144) ----


def _invalidation(*, succeeded: bool = True) -> InvalidationResult:
    return InvalidationResult(
        invalidated_at="2026-09-23T15:05:00Z",
        redis_deleted=3,
        redis_failed_nodes=() if succeeded else ("redis-1",),
        semantic_deleted=2,
        semantic_failed=False,
    )


def test_a_changed_ingest_invalidates_the_cache_after_pruning(tmp_path, settings, provider) -> None:
    """무효화는 prune까지 끝난 뒤다 — 앞에서 비우면 그 사이에 옛 근거로 만든 답이 다시 심긴다."""
    enabled = settings.model_copy(update={"cache_invalidation_enabled": True})
    collection = FakeCollection()
    collection.records["gone#0"] = {"embedding": [], "document": "", "metadata": {}}
    seen: list[set[str]] = []

    def invalidate() -> InvalidationResult:
        seen.append(set(collection.records))
        return _invalidation()

    write_chunks(tmp_path / "chunks", make_chunks(2))
    result = ingest_corpus(
        chunk_dir=tmp_path / "chunks",
        state_dir=tmp_path / "ingest",
        settings=enabled,
        collection=collection,
        provider=provider,
        progress=False,
        invalidate=invalidate,
    )

    assert seen == [{"0#0", "1#0"}]
    assert result.cache_invalidation == _invalidation()
    stats = json.loads((tmp_path / "ingest" / INGEST_JOB / INGEST_STATS_NAME).read_text("utf-8"))
    assert stats["cacheInvalidation"]["invalidatedAt"] == "2026-09-23T15:05:00Z"
    assert stats["cacheInvalidation"]["succeeded"] is True


def test_an_idle_rerun_leaves_the_cache_alone(tmp_path, settings, provider) -> None:
    """근거가 그대로인데 비우면 히트율만 0이 되고, 그 하락은 무효화 탓과 구분되지 않는다."""
    enabled = settings.model_copy(update={"cache_invalidation_enabled": True})
    calls: list[int] = []
    common = {
        "chunk_dir": tmp_path / "chunks",
        "state_dir": tmp_path / "ingest",
        "settings": enabled,
        "provider": provider,
        "progress": False,
        "invalidate": lambda: calls.append(1) or _invalidation(),
    }
    collection = FakeCollection()
    write_chunks(tmp_path / "chunks", make_chunks(2))
    ingest_corpus(collection=collection, **common)

    result = ingest_corpus(collection=collection, **common)

    assert calls == [1]
    assert result.cache_invalidation is None


def test_an_interrupted_ingest_does_not_invalidate(tmp_path, settings, provider) -> None:
    enabled = settings.model_copy(update={"cache_invalidation_enabled": True})
    calls: list[int] = []
    write_chunks(tmp_path / "chunks", make_chunks(6))

    with pytest.raises(KeyboardInterrupt):
        ingest_corpus(
            chunk_dir=tmp_path / "chunks",
            state_dir=tmp_path / "ingest",
            settings=enabled,
            collection=StoppingCollection(stop_after=1),
            provider=provider,
            progress=False,
            invalidate=lambda: calls.append(1) or _invalidation(),
        )

    assert calls == []


def test_a_failed_invalidation_fails_the_run(tmp_path, settings, provider) -> None:
    """적재는 됐어도 낡은 답이 TTL까지 나가므로 성공으로 보이면 안 된다 — 종료 코드가 본다."""
    enabled = settings.model_copy(update={"cache_invalidation_enabled": True})
    write_chunks(tmp_path / "chunks", make_chunks(2))

    result = ingest_corpus(
        chunk_dir=tmp_path / "chunks",
        state_dir=tmp_path / "ingest",
        settings=enabled,
        collection=FakeCollection(),
        provider=provider,
        progress=False,
        invalidate=lambda: _invalidation(succeeded=False),
    )

    assert result.cache_invalidation_failed is True


def test_a_failed_invalidation_is_retried_by_an_idle_rerun(tmp_path, settings, provider) -> None:
    """못 비운 무효화는 다음 회차가 이어받는다 — 바뀐 청크가 0건이어도 다시 비운다(#433)."""
    enabled = settings.model_copy(update={"cache_invalidation_enabled": True})
    outcomes = [_invalidation(succeeded=False), _invalidation(), _invalidation()]
    calls: list[int] = []

    def invalidate() -> InvalidationResult:
        calls.append(1)
        return outcomes[len(calls) - 1]

    common = {**_common(tmp_path, enabled, provider), "invalidate": invalidate}
    collection = FakeCollection()
    write_chunks(tmp_path / "chunks", make_chunks(2))
    pending = tmp_path / "ingest" / INGEST_JOB / INVALIDATION_PENDING_NAME

    ingest_corpus(collection=collection, **common)
    assert pending.exists()

    retried = ingest_corpus(collection=collection, **common)
    assert retried.upserted_now == 0
    assert calls == [1, 1]
    assert retried.cache_invalidation == _invalidation()
    assert not pending.exists()

    # 다시 비운 뒤로는 평소대로 — 바뀐 게 없으면 건너뛴다.
    idle = ingest_corpus(collection=collection, **common)
    assert calls == [1, 1]
    assert idle.cache_invalidation is None
