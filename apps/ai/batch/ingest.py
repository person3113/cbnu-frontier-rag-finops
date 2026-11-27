"""
이 모듈은 청크를 임베딩해 Chroma `rag_documents`에 적재합니다 — K-4 증빙이 나오는 자리입니다.

상위(호출자): 사람 또는 스케줄러 — `python -m batch.ingest`
하위(협력 모듈): batch.chunk(청크 생산) · app.embedding(벡터) · app.store(컬렉션) ·
                batch.state(체크포인트) · app.cache.lifecycle(적재 완료 시 캐시 무효화, #144)
워크플로우 단계: 수집(#53·#54·#56) -> 정제(#55) -> 청킹(#135) -> [임베딩 · upsert · prune
                -> 캐시 무효화] -> 검색(#70)

BUSINESS: **이 배치가 돌아야 검색 대상이 생긴다.** `R-01`이 전제로 둔 "검색 대상 확보"의
          마지막 단계이고, 여기서 나온 건수가 이수계획서 5~8주차 정량 항목 `K-4`의 증빙이다.
          동시에 ADR-013이 산정만 해 둔 "1만 건 적재 30분~1.5시간 · RSS 0.9~1.4 GiB"를
          실측으로 대조하는 첫 회차다 — 그래서 소요 시간과 RSS를 회차 통계에 같이 남긴다.

NOTE: **온라인 FastAPI 경로와 분리된 오프라인 배치다.** 이벤트 루프가 없으므로
      `EmbeddingProvider.embed_documents_blocking()`을 쓴다. 온라인 경로의 동시성 상한과
      타임아웃은 여기에 걸지 않는다 — 밀어낼 요청도, 흡수할 fail-open도 없다.

NOTE: **중단·재개가 정상 경로다.** 1만 건이 수십 분이라 Ctrl+C도 Spot 회수도 실행 중에
      일어난다(ADR-003). 배치 하나를 넣은 직후 체크포인트를 저장하므로 되돌아가는 최대 폭이
      그 배치 하나이고, 문서 ID가 `chunkId`로 고정이라 **다시 넣어도 upsert라 중복이 없다.**

NOTE: **내용이 같은 청크는 임베딩도 upsert도 하지 않는다** (#371). 청크마다 내용 해시를
      메타데이터에 싣고, 컬렉션의 해시와 같으면 건너뛴다. 매일 전량을 다시 넣던 때는 적재가
      33분이었고, 같은 벡터의 재-upsert만으로 HNSW 도달 불가 청크가 늘었다(#367).

NOTE: **부분 적재 상태에서 K-4 통계를 내지 않는다.** 끝까지 넣은 회차에서만 `stats.json`을
      쓴다 — 중간 건수로 증빙을 만들면 실제보다 작게 잡히고, 그 숫자가 보고서로 넘어간다.
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from time import perf_counter

from app.cache.lifecycle import InvalidationResult, invalidate_all
from app.config import Settings, get_settings
from app.embedding import EmbeddingProvider
from app.embedding.factory import build_provider
from app.store import RAG_DOCUMENTS, get_rag_documents
from batch.chunk import CULTURE_CHUNK_NAME, TOUR_CHUNK_NAME, read_jsonl
from batch.state import KST, IngestCheckpoint, write_json

# 적재 상태가 사는 하위 디렉터리 이름. 수집 배치가 `<출력>/<job>/checkpoint.json`을 쓰는 것과
# 같은 모양이고, 컬렉션 이름을 그대로 job으로 쓴다 — 나중에 컬렉션이 늘면 상태도 같이 갈린다.
INGEST_JOB = RAG_DOCUMENTS

# 회차 통계 파일 이름. 사람이 읽는 회차 문서(`_docs/reports/raw/`)가 이 값을 옮겨 적는다.
INGEST_STATS_NAME = "stats.json"

# 못 비운 무효화가 남는 표시 파일(#433). 있으면 다음 완주 회차가 바뀐 게 없어도 다시 비운다.
# NOTE: 체크포인트에 싣지 않는다 — 체크포인트는 지문이 바뀌거나 `--reset`이면 버려지는데,
#       그때도 "아직 못 비웠다"는 사실은 남아야 한다.
INVALIDATION_PENDING_NAME = "invalidation-pending.json"

# K-4 정량 채점 기준. **청크 수가 아니라 콘텐츠 건수로 센다** — 한 콘텐츠가 여러 청크로
# 갈려도 검색 결과는 `contentId`로 되묶은 콘텐츠 1건이다(contracts/embedding.md 1.1절).
K4_THRESHOLD = 10_000

# 진행률을 찍는 간격(청크). **수십 분짜리 작업이 멈춘 것과 도는 중인 것이 구분돼야 한다**는
# 완료 조건이 이 상수의 이유다. 배치마다 찍으면 13,464건에 421줄이라 로그 파일이 이것만 남는다.
PROGRESS_EVERY_CHUNKS = 500

# Chroma 메타데이터로 그대로 옮기는 스칼라 필드. `text`는 문서 본문으로 따로 들어가고,
# `chunkId`는 문서 ID다. `eventPeriod`는 객체라 여기 없다 — 아래 `to_metadata`가 펴서 싣는다.
# NOTE: 값이 `None`인 키는 빼고 넣는다. Chroma 메타데이터는 스칼라만 받고, `None`을 그대로
#       주면 배치 전체가 거부된다 — 주소가 없는 항목이 그렇다.
METADATA_FIELDS = (
    "contentId",
    "chunkIndex",
    "chunkCount",
    "contentType",
    "title",
    "address",
    # 응답 `Item`에는 없다. 검색의 지역 필터(`where`)만 읽는다(#272). 미상(`None`)인 항목은
    # 키 자체가 빠지므로 시도를 거는 질의에서는 걸리지 않는다 — 그게 의도다(ADR-041).
    "sido",
)

# 행사 기간을 펴서 싣는 두 키. 되돌려 `Item.eventPeriod`로 조립하는 건 검색 계층(#70)이다.
EVENT_START_KEY = "eventStartDate"
EVENT_END_KEY = "eventEndDate"

# 청크 내용 해시를 싣는 메타데이터 키 (#371). 다음 회차가 이 값으로 "바뀌었나"를 판정한다.
# NOTE: 검색 계층은 이 키를 읽지 않는다 — 응답 `Item`으로 옮기는 키는 `app.rag.search`가
#       이름으로 골라 읽으므로, 여기 하나 더 실어도 응답 계약(recommend-api.md 6절)은 그대로다.
CHUNK_HASH_KEY = "chunkHash"


@dataclass(frozen=True)
class IngestResult:
    """적재 1회 실행의 요약. 표준출력에 찍히고 완주했을 때만 `stats.json`으로도 남는다.

    Attributes:
        ingested_at: 실행 종료 시각(KST ISO-8601).
        total_chunks: 입력 청크 수.
        upserted: 컬렉션에 넣은 청크 수(누계 — 재개분 포함). **내용이 같아 건너뛴 청크는 빠진다.**
        documents: 입력의 고유 `contentId` 수. **K-4로 세는 값이다.**
        collection_count: 적재 후 컬렉션이 보고한 문서 수.
        pruned: 이번 입력에 없어 컬렉션에서 지운 문서 수.
        elapsed_seconds: 실제로 돈 시간의 누계.
        peak_rss_bytes: **이번 프로세스의** 최대 상주 메모리. 재개한 회차면 그 조각만 잰 값이다.
        completed: 마지막 청크까지 넣었다.
        upserted_now: **이번 호출이** 넣은 청크 수. 위 `upserted`는 재개분을 포함한 누계다.
        cache_invalidation: 적재 완료 시 캐시 무효화 결과(#144). 바뀐 게 없었거나 꺼져 있으면
            `None`.
        skipped: 컬렉션에 같은 내용이 있어 건너뛴 청크 수(누계, #371).
        scanned_now: **이번 호출이** 훑은 청크 수(넣은 것 + 건너뛴 것). 0이면 이미 끝난
            회차를 다시 부른 것이라 이번 프로세스가 잰 값이 없다.
    """

    ingested_at: str
    total_chunks: int
    upserted: int
    documents: int
    collection_count: int
    pruned: int
    elapsed_seconds: float
    peak_rss_bytes: int
    completed: bool
    upserted_now: int = 0
    cache_invalidation: InvalidationResult | None = None
    skipped: int = 0
    scanned_now: int = 0

    @property
    def k4_satisfied(self) -> bool:
        """K-4(10,000건 이상)를 채웠는가. **완주한 회차에서만 의미가 있다.**"""
        return self.completed and self.documents >= K4_THRESHOLD

    @property
    def cache_invalidation_failed(self) -> bool:
        """무효화를 시도했는데 한 저장소라도 못 비웠는가 — 낡은 캐시가 TTL까지 남는다."""
        return self.cache_invalidation is not None and not self.cache_invalidation.succeeded

    @property
    def chunks_per_second(self) -> float:
        return self.upserted / self.elapsed_seconds if self.elapsed_seconds > 0 else 0.0


# ---- 입력 ----


def load_chunks(chunk_dir: Path) -> list[dict]:
    """청크 JSONL 두 파일을 읽어 하나의 목록으로 잇습니다.

    Args:
        chunk_dir: 청크 산출물 디렉터리 (`data/chunks`).

    Returns:
        관광지 -> 문화행사 순으로 이어붙인 청크 레코드 목록.

    Raises:
        FileNotFoundError: 청크가 한 줄도 없다. 넣을 것이 없으면 시작하지 않는다.

    NOTE: **순서를 고정한다.** 체크포인트가 이 목록의 인덱스로 이어받으므로, 순서가 실행마다
          달라지면 재개가 다른 청크를 가리킨다. 지문(`fingerprint`)이 그 전제를 지킨다.
    """
    chunks = read_jsonl(chunk_dir / TOUR_CHUNK_NAME) + read_jsonl(chunk_dir / CULTURE_CHUNK_NAME)
    if not chunks:
        raise FileNotFoundError(
            f"청크가 없다 ({chunk_dir}). `python -m batch.chunk`를 먼저 돌린다 (#135)."
        )
    return chunks


def fingerprint(chunks: Sequence[dict], settings: Settings) -> str:
    """입력 청크 집합과 임베딩 계약의 지문입니다 — 재개해도 되는지를 이 값이 판정합니다.

    Args:
        chunks: 이번 실행이 넣을 청크 목록.
        settings: 모델·리비전·차원이 있는 설정.

    Returns:
        체크포인트에 저장되는 지문 문자열.

    NOTE: 모델과 리비전이 들어간다. 이름이 같아도 리비전이 다르면 거리 분포가 달라지므로
          (contracts/embedding.md 1절) 이어받으면 한 컬렉션에 두 공간의 벡터가 섞인다.

    NOTE: **청크 해시 전체의 요약(`digest`)이 들어간다** (#371). 건수와 양 끝 ID만 보면
          가운데 청크 하나의 본문이 바뀐 날에도 지문이 같아, 완주한 체크포인트가 그 회차를
          통째로 건너뛴다. 처음부터 다시 훑는 대가가 해시 비교뿐이라 정확한 쪽을 택했다.
    """
    digest = hashlib.sha256(
        "\n".join(chunk_hash(chunk, settings) for chunk in chunks).encode("ascii")
    ).hexdigest()[:16]
    return "|".join(
        (
            f"count={len(chunks)}",
            f"first={chunks[0]['chunkId'] if chunks else ''}",
            f"last={chunks[-1]['chunkId'] if chunks else ''}",
            f"model={settings.embedding_model}",
            f"revision={settings.embedding_revision}",
            f"dimension={settings.embedding_dimension}",
            f"digest={digest}",
        )
    )


def chunk_hash(chunk: dict, settings: Settings) -> str:
    """청크가 컬렉션에 남기는 모든 것과 임베딩 계약의 해시입니다 — 같으면 다시 넣지 않습니다.

    Args:
        chunk: 청크 레코드 한 건.
        settings: 백엔드·모델·리비전·차원이 있는 설정.

    Returns:
        SHA-256 16진 문자열. `chunkHash` 메타데이터로 실린다.

    NOTE: **본문만이 아니라 메타데이터까지 넣는다.** 행사 기간이나 주소만 바뀐 날 본문
          해시로 건너뛰면 벡터는 맞아도 메타데이터가 어제 값으로 남는다 — 바뀌기 전 기간이
          응답에 그대로 나간다. 그래서 `to_metadata`가 싣는 값 전부를 넣는다.

    NOTE: **임베딩 계약(백엔드·모델·리비전·차원)을 넣는다.** 모델이 바뀌면 해시가 전부
          달라져 전량이 자동으로 다시 들어간다. 백엔드까지 넣는 이유는 스텁으로 넣은 벡터가
          같은 모델 이름 아래 남아 실제 모델 적재에서 건너뛰어지는 것을 막기 위해서다.
    """
    payload = {
        "text": chunk["text"],
        "metadata": to_metadata(chunk),
        "embedding": [
            settings.embedding_backend,
            settings.embedding_model,
            settings.embedding_revision,
            settings.embedding_dimension,
        ],
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def to_metadata(chunk: dict) -> dict:
    """청크 레코드를 Chroma 메타데이터로 옮깁니다. 값이 `None`인 키는 뺍니다.

    Args:
        chunk: 청크 레코드 한 건.

    Returns:
        스칼라만 담긴 메타데이터. 행사 기간은 두 키로 펴져 있다.

    NOTE: **`eventPeriod`는 객체라 그대로 못 싣는다** — `{startDate, endDate}`이고
          (`contracts/recommend-api.md` 6절), Chroma 메타데이터는 스칼라만 받아 dict를 주면
          **그 배치 전체가 거부된다**(첫 회차에서 1,174건 행사에 전부 걸렸다). 그래서
          `eventStartDate`·`eventEndDate` 두 키로 펴서 싣고, 응답 형태로 되돌리는 것은
          검색 계층(#70)이 한다. **JSON 문자열로 말아 넣지 않는다** — 그러면 기간으로
          거르는 질의가 문자열 파싱을 거쳐야 하고, 그건 메타데이터 필터가 있는 이유를 없앤다.
    """
    metadata = {field: chunk[field] for field in METADATA_FIELDS if chunk.get(field) is not None}

    period = chunk.get("eventPeriod")
    if period:
        metadata[EVENT_START_KEY] = period["startDate"]
        metadata[EVENT_END_KEY] = period["endDate"]
    return metadata


def stored_hashes(collection) -> dict[str, str]:
    """컬렉션에 이미 있는 문서의 `chunkId -> chunkHash` 표입니다.

    Returns:
        해시가 실린 문서만 담긴 표. #371 이전에 넣은 문서는 해시가 없어 빠진다 —
        그 문서들은 한 번 다시 들어가며 해시를 얻는다.

    NOTE: 본문과 벡터는 읽지 않는다(`include=["metadatas"]`). 2.1만 건의 벡터까지 받으면
          응답이 수십 MB가 된다 — 필요한 건 해시 한 줄이다.
    """
    rows = collection.get(include=["metadatas"])
    return {
        chunk_id: metadata[CHUNK_HASH_KEY]
        for chunk_id, metadata in zip(rows["ids"], rows["metadatas"] or [], strict=False)
        if metadata and metadata.get(CHUNK_HASH_KEY)
    }


# ---- 상주 메모리 ----


def peak_rss_bytes() -> int:
    """이 프로세스의 최대 상주 메모리를 바이트로 돌려줍니다. 못 재면 0입니다.

    Returns:
        최대 RSS(바이트). 측정 수단이 없는 플랫폼에서는 0.

    NOTE: `psutil`을 넣지 않는다. **회차 통계 한 줄 때문에 런타임 의존성을 늘리는 건**
          이 값이 사는 자리(오프라인 배치 1회)에 비해 비싸다. Windows는 psapi,
          POSIX는 `resource`로 표준 라이브러리 안에서 끝난다.

    NOTE: 0이면 "메모리를 안 썼다"가 아니라 "못 쟀다"다. 회차 문서가 그 차이를 알 수 있게
          `stats.json`에도 0을 그대로 남기고, 아래 `_format_rss`가 `n/a`로 찍는다.
    """
    if sys.platform == "win32":

        class _Counters(ctypes.Structure):
            _fields_ = [
                ("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        # NOTE: **`restype`과 `argtypes`를 반드시 준다.** ctypes 기본 반환형이 `c_int`라
        #       64비트에서 `GetCurrentProcess()`의 의사 핸들(0xFFFF...FFFF)이 -1로 잘리고,
        #       psapi가 그 핸들을 거부해 호출이 0을 돌려준다. 증상은 예외가 아니라
        #       **"RSS가 조용히 n/a"**라, 안 주면 회차 통계에서만 값이 빈다 (첫 회차 실측).
        kernel32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi
        kernel32.GetCurrentProcess.restype = ctypes.c_void_p
        psapi.GetProcessMemoryInfo.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(_Counters),
            ctypes.c_ulong,
        ]

        counters = _Counters()
        counters.cb = ctypes.sizeof(_Counters)
        if not psapi.GetProcessMemoryInfo(
            kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb
        ):
            return 0
        return int(counters.PeakWorkingSetSize)

    import resource

    # ru_maxrss의 단위가 리눅스는 KiB, macOS는 바이트다. 배치가 도는 곳은 리눅스와
    # Windows뿐이라 리눅스 기준으로 환산한다.
    maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(maxrss) * (1 if sys.platform == "darwin" else 1024)


def _format_rss(value: int) -> str:
    """RSS 바이트를 사람이 읽는 MiB로. 못 잰 값(0)은 `n/a`다."""
    return f"{value / 1024 / 1024:.0f}MiB" if value else "n/a"


# ---- 적재 ----


def ingest_chunks(
    chunks: Sequence[dict],
    *,
    collection,
    provider: EmbeddingProvider,
    checkpoint: IngestCheckpoint,
    state_path: Path,
    settings: Settings,
    progress: bool = True,
) -> IngestResult:
    """청크를 배치 단위로 임베딩해 컬렉션에 upsert합니다 — 이 배치의 본체입니다.

    Args:
        chunks: 입력 청크 목록. 체크포인트의 인덱스가 이 순서를 가리킨다.
        collection: `rag_documents` 컬렉션. `get`·`upsert`·`count`를 쓴다.
        provider: `EmbeddingProvider`. 로드 전이어도 된다 — 첫 임베딩 직전에 올린다.
            프리픽스는 이쪽이 붙인다.
        checkpoint: 이어받을 지점. 배치 하나마다 갱신·저장된다.
        state_path: 체크포인트 파일 경로.
        settings: 배치 크기(`EMBEDDING_BATCH_SIZE`)와 해시에 들어갈 임베딩 계약.
        progress: 진행률을 표준출력에 찍을지.

    Returns:
        이번 실행이 끝난 시점의 요약.

    NOTE: **벡터는 `EmbeddingProvider`로만 만든다.** Chroma에 임베딩 함수를 붙이지 않았으므로
          (`embedding_function=None`, contracts/embedding.md 4절) 여기서 안 만들면 아무도
          안 만든다. `passage: ` 프리픽스와 L2 정규화가 그 안에서 한 번에 걸린다.

    NOTE: **건너뛰기는 배치 안에서 거른다** (#371). 바뀐 청크만 모아 따로 배치를 짜면
          체크포인트 인덱스가 "입력 목록의 몇 번째"라는 뜻을 잃어 재개가 다른 청크를
          가리킨다. 그래서 입력 순서대로 `batch_size`개씩 보되, 그중 해시가 다른 것만
          임베딩·upsert하고 인덱스는 배치 전체만큼 민다. 다 같으면 호출 자체가 없다.

    NOTE: **모델은 바뀐 청크를 처음 만났을 때 올린다** (#373). 무변경 날은 해시 대조가
          5.6초인데 로드가 30초라, 먼저 올리면 넣을 것도 없이 프로세스 시간의 대부분을
          로드에 쓴다. `load()`는 두 번째부터 아무 일도 안 해서 배치마다 불러도 된다.
    """
    started = perf_counter()
    batch_size = settings.embedding_batch_size
    # 읽는 시간도 이 회차의 소요에 넣는다 — 건너뛰기의 대가가 여기서 나온다.
    stored = stored_hashes(collection)
    since_progress = 0
    upserted_now = 0
    scanned_now = 0

    for start in range(checkpoint.next_index, len(chunks), batch_size):
        batch = chunks[start : start + batch_size]
        changed = _changed(batch, stored=stored, settings=settings)
        if changed:
            provider.load()
            vectors = provider.embed_documents_blocking([chunk["text"] for chunk, _ in changed])
            collection.upsert(
                ids=[chunk["chunkId"] for chunk, _ in changed],
                embeddings=vectors,
                documents=[chunk["text"] for chunk, _ in changed],
                metadatas=[
                    {**to_metadata(chunk), CHUNK_HASH_KEY: digest} for chunk, digest in changed
                ],
            )

        upserted_now += len(changed)
        scanned_now += len(batch)
        checkpoint.next_index += len(batch)
        checkpoint.upserted += len(changed)
        checkpoint.skipped += len(batch) - len(changed)
        checkpoint.elapsed_seconds = round(
            checkpoint.elapsed_seconds + (perf_counter() - started), 1
        )
        checkpoint.completed = checkpoint.next_index >= len(chunks)
        checkpoint.save(state_path)
        started = perf_counter()

        since_progress += len(batch)
        if progress and (since_progress >= PROGRESS_EVERY_CHUNKS or checkpoint.completed):
            since_progress = 0
            print(_progress_line(checkpoint), flush=True)

    return _result(
        chunks,
        collection=collection,
        checkpoint=checkpoint,
        upserted_now=upserted_now,
        scanned_now=scanned_now,
    )


def _changed(
    batch: Sequence[dict], *, stored: Mapping[str, str], settings: Settings
) -> list[tuple[dict, str]]:
    """배치에서 컬렉션과 해시가 다른 청크만 `(청크, 해시)`로 돌려줍니다."""
    pairs = [(chunk, chunk_hash(chunk, settings)) for chunk in batch]
    return [(chunk, digest) for chunk, digest in pairs if stored.get(chunk["chunkId"]) != digest]


def _progress_line(checkpoint: IngestCheckpoint) -> str:
    """진행률 한 줄. **남은 시간까지 찍는다** — 수십 분짜리 작업은 비율만으로는 못 기다린다."""
    done = checkpoint.next_index
    total = checkpoint.total_chunks
    rate = done / checkpoint.elapsed_seconds if checkpoint.elapsed_seconds > 0 else 0.0
    eta = (total - done) / rate if rate > 0 else 0.0
    return (
        f"[{done}/{total} {done / total * 100:.1f}%] "
        f"upserted={checkpoint.upserted} skipped={checkpoint.skipped} "
        f"elapsed={checkpoint.elapsed_seconds:.0f}s eta={eta:.0f}s "
        f"rate={rate:.1f}chunk/s rss={_format_rss(peak_rss_bytes())}"
    )


def _result(
    chunks: Sequence[dict],
    *,
    collection,
    checkpoint: IngestCheckpoint,
    pruned: int = 0,
    upserted_now: int = 0,
    scanned_now: int = 0,
) -> IngestResult:
    """회차 요약을 조립합니다. 컬렉션 건수는 **적재 후 서버가 보고한 값**입니다."""
    return IngestResult(
        ingested_at=datetime.now(KST).isoformat(timespec="seconds"),
        total_chunks=len(chunks),
        upserted=checkpoint.upserted,
        documents=len({chunk["contentId"] for chunk in chunks}),
        collection_count=collection.count(),
        pruned=pruned,
        elapsed_seconds=checkpoint.elapsed_seconds,
        peak_rss_bytes=peak_rss_bytes(),
        completed=checkpoint.completed,
        upserted_now=upserted_now,
        skipped=checkpoint.skipped,
        scanned_now=scanned_now,
    )


def prune_stale(collection, chunks: Sequence[dict]) -> int:
    """이번 입력에 없는 문서를 컬렉션에서 지웁니다 — **완주한 회차에서만 부릅니다.**

    Args:
        collection: `rag_documents` 컬렉션.
        chunks: 이번 회차가 넣은 청크 목록.

    Returns:
        지운 문서 수.

    BUSINESS: upsert만으로는 **없어진 것이 안 없어진다.** 끝난 행사는 정제가 만료로 빼고
              (contracts/refined-corpus.md 4절) 청크에서도 사라지지만, 어제 넣은 벡터는
              컬렉션에 그대로 남아 계속 검색된다 — 끝난 행사가 추천에 나오는 경로가 이것이다.
              매일 도는 파이프라인에 붙는 배치라 이 자리가 필요하다.

    NOTE: 부분 적재에서 부르면 **아직 안 넣은 청크를 전부 지운다.** 그래서 호출자가
          완주 여부를 먼저 본다.
    """
    current = {chunk["chunkId"] for chunk in chunks}
    stale = sorted(set(collection.get(include=[])["ids"]) - current)
    if stale:
        collection.delete(ids=stale)
    return len(stale)


def stats_payload(result: IngestResult, settings: Settings) -> dict:
    """`stats.json`의 내용. 회차 증빙 문서가 이 값을 그대로 옮겨 적는다.

    NOTE: 비용을 **"0원"이라고만 적지 않는다.** API 과금이 없는 것과 지출이 없는 것은 다른
          말이고, 로컬 모델의 실제 대가는 적재가 도는 동안의 CPU 시간이다(ADR-013 결정 1번).
          그래서 `apiCostKrw`와 `computeSeconds`를 따로 남긴다 — FinOps 리포트(K-5)가
          "임베딩 비용 0원"을 주장하려면 그 옆에 인스턴스 시간이 같이 있어야 한다.
    """
    return {
        "ingestedAt": result.ingested_at,
        "collection": RAG_DOCUMENTS,
        "embedding": {
            "backend": settings.embedding_backend,
            "model": settings.embedding_model,
            "revision": settings.embedding_revision,
            "dimension": settings.embedding_dimension,
            "batchSize": settings.embedding_batch_size,
        },
        "totals": {
            "chunks": result.total_chunks,
            "upserted": result.upserted,
            "skipped": result.skipped,
            "documents": result.documents,
            "collectionCount": result.collection_count,
            "pruned": result.pruned,
        },
        "k4": {
            "threshold": K4_THRESHOLD,
            "counted": result.documents,
            "satisfied": result.k4_satisfied,
            "countedBy": "documents(contentId)",
        },
        "measurement": {
            "elapsedSeconds": result.elapsed_seconds,
            "chunksPerSecond": round(result.chunks_per_second, 1),
            "peakRssBytes": result.peak_rss_bytes,
            "platform": sys.platform,
        },
        "cost": {
            "apiCostKrw": 0,
            "apiCostNote": "로컬 모델이라 임베딩 API 과금이 없다 (ADR-013 결정 1번)",
            "computeSeconds": result.elapsed_seconds,
            "computeNote": "실제 지출은 적재가 도는 동안의 인스턴스 시간이다",
        },
        "cacheInvalidation": _invalidation_payload(result.cache_invalidation),
    }


def _invalidation_payload(invalidation: InvalidationResult | None) -> dict | None:
    """무효화 결과를 `stats.json` 모양으로. **히트율이 떨어진 시각과 맞춰 보는 원본이다**(#144)."""
    if invalidation is None:
        return None
    return {
        "invalidatedAt": invalidation.invalidated_at,
        "succeeded": invalidation.succeeded,
        "redisDeleted": invalidation.redis_deleted,
        "redisFailedNodes": list(invalidation.redis_failed_nodes),
        "semanticDeleted": invalidation.semantic_deleted,
        "semanticFailed": invalidation.semantic_failed,
    }


def ingest_corpus(
    *,
    chunk_dir: Path,
    state_dir: Path,
    settings: Settings,
    collection=None,
    provider: EmbeddingProvider | None = None,
    reset: bool = False,
    progress: bool = True,
    invalidate: Callable[[], InvalidationResult] | None = None,
) -> IngestResult:
    """청크를 읽어 `rag_documents`에 적재하고, 완주했으면 캐시를 비우고 회차 통계를 씁니다.

    Args:
        chunk_dir: 청크 산출물 디렉터리 (`data/chunks`).
        state_dir: 체크포인트·통계가 나갈 디렉터리 (`data/ingest`).
        settings: 모델·배치 크기·접속 정보가 있는 설정.
        collection: 주입할 컬렉션. 생략하면 `rag_documents`를 연다.
        provider: 주입할 provider. 생략하면 설정대로 조립한다. 로드는 바뀐 청크가 있을 때만 한다.
        reset: 저장된 진행 지점을 버리고 처음부터 넣는다.
        progress: 진행률을 표준출력에 찍을지.
        invalidate: 주입할 캐시 무효화. 생략하면 `app.cache.lifecycle.invalidate_all`이다.

    Returns:
        이번 회차의 요약.

    Raises:
        FileNotFoundError: 청크가 없다.

    BUSINESS: **적재가 무언가를 바꿨을 때만 캐시를 비운다**(#144). 넣은 것도 지운 것도 없는
              재실행에서 비우면 근거가 그대로인데 히트율만 0으로 떨어진다 — 그 하락은 측정에서
              "무효화 탓"과 구분되지 않는다.
              단 지난 회차가 못 비운 게 남아 있으면 바뀐 게 없어도 다시 비운다(#433).
    """
    chunks = load_chunks(chunk_dir)
    state_path = state_dir / INGEST_JOB / "checkpoint.json"
    if reset and state_path.exists():
        state_path.unlink()

    checkpoint = _load_checkpoint(
        state_path, fingerprint_value=fingerprint(chunks, settings), total_chunks=len(chunks)
    )

    resolved_collection = collection if collection is not None else get_rag_documents()
    # 여기서 올리지 않는다 — 바뀐 청크가 0건인 날은 끝까지 안 올린다 (#373, `ingest_chunks`).
    resolved_provider = provider if provider is not None else build_provider(settings=settings)

    result = ingest_chunks(
        chunks,
        collection=resolved_collection,
        provider=resolved_provider,
        checkpoint=checkpoint,
        state_path=state_path,
        settings=settings,
        progress=progress,
    )

    # 부분 적재 상태에서는 지우지도, K-4 통계를 내지도 않는다 — 지우면 아직 안 넣은 청크가
    # 통째로 날아가고, 중간 건수로 만든 증빙은 실제보다 작다.
    if not result.completed:
        return result

    result = _result(
        chunks,
        collection=resolved_collection,
        checkpoint=checkpoint,
        pruned=prune_stale(resolved_collection, chunks),
        upserted_now=result.upserted_now,
        scanned_now=result.scanned_now,
    )

    # 이 자리가 "적재 배치가 끝나는 자리"다 — prune까지 끝나 `rag_documents`가 새 상태가 된 직후.
    # 앞에서 비우면 그 사이에 옛 근거로 만든 답이 다시 심긴다.
    # 지난 회차가 못 비웠으면 이번에 바뀐 게 없어도 비운다(#433). 그 사이 캐시에 남은 답은
    # 지난 회차가 바꾸기 전의 근거로 만든 것이다.
    pending_path = state_dir / INGEST_JOB / INVALIDATION_PENDING_NAME
    changed = result.upserted_now > 0 or result.pruned > 0
    if (changed or pending_path.exists()) and settings.cache_invalidation_enabled:
        run = invalidate if invalidate is not None else (lambda: invalidate_all(settings))
        result = replace(result, cache_invalidation=run())
        if result.cache_invalidation.succeeded:
            pending_path.unlink(missing_ok=True)
        else:
            write_json(pending_path, _invalidation_payload(result.cache_invalidation))

    # 아무것도 훑지 않은 회차는 통계를 덮지 않는다. 덮으면 **이번 프로세스의** RSS와 시각이
    # 지난 회차의 건수·소요 옆에 나란히 실려, 재지 않은 값이 실측치로 남는다 —
    # 통째로 틀린 것보다 나쁜, 절반만 맞는 증빙이다 (재실행 확인에서 실제로 걸렸다).
    # NOTE: 기준은 "넣었나"가 아니라 "훑었나"다 (#371). 전부 건너뛴 회차도 해시를 대조한
    #       시간은 이번 프로세스가 잰 것이고, 그 시간이 바뀐 청크만 넣는 적재의 실측치다.
    stats_path = state_dir / INGEST_JOB / INGEST_STATS_NAME
    if result.scanned_now > 0 or result.pruned > 0 or not stats_path.exists():
        write_json(stats_path, stats_payload(result, settings))
    return result


def _load_checkpoint(
    state_path: Path, *, fingerprint_value: str, total_chunks: int
) -> IngestCheckpoint:
    """이어받을 지점을 읽고, 이어받을 수 없으면 **처음부터 시작하는 값**을 돌려줍니다.

    NOTE: 형제 체크포인트(`Checkpoint`·`DetailCheckpoint`)는 지문이 다르면 멈춰 세우는데,
          **적재는 멈추지 않고 처음부터 다시 넣는다.** 수집은 이미 쓴 API 콜이 안 돌아와
          사람이 판단할 자리가 있지만, 재적재의 대가는 CPU 시간뿐이다. 무엇보다 청크는
          일일 파이프라인이 매일 다시 쓰므로(#267), 멈춰 세우면 **적재가 매일 실패한다.**
          이어받기만 포기하고 전량을 다시 넣으면 모델이 바뀌어도 공간이 섞이지 않는다.
    """
    try:
        return IngestCheckpoint.load_or_create(
            state_path,
            job=INGEST_JOB,
            fingerprint=fingerprint_value,
            total_chunks=total_chunks,
        )
    except ValueError as exc:
        print(f"이어받지 않고 처음부터 넣는다 — {exc}", flush=True)
        state_path.unlink()
        return IngestCheckpoint.load_or_create(
            state_path,
            job=INGEST_JOB,
            fingerprint=fingerprint_value,
            total_chunks=total_chunks,
        )


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m batch.ingest",
        description="청크를 임베딩해 Chroma rag_documents에 적재한다. 중단하면 이어받는다.",
    )
    parser.add_argument("--chunk-dir", type=Path, default=settings.chunk_output_path)
    parser.add_argument("--state-dir", type=Path, default=settings.ingest_state_path)
    parser.add_argument(
        "--reset",
        action="store_true",
        help="저장된 진행 지점을 버리고 처음부터 넣는다. 같은 ID는 upsert라 중복은 안 생긴다",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI 진입점. **K-4 미달이거나 완주하지 못하거나 캐시를 못 비웠으면 종료 코드가 1입니다.**

    Returns:
        종료 코드. 미달은 오류가 아니라 "수집(#54)으로 되돌아가라"는 신호이고,
        중단은 "다시 부르면 이어받는다"는 신호다 — 둘 다 성공으로 보이면 안 된다.
        무효화 실패도 같다(#144) — 적재는 됐지만 낡은 답이 TTL(24시간)까지 나간다.
    """
    settings = get_settings()
    args = _parse_args(argv, settings)

    try:
        result = ingest_corpus(
            chunk_dir=args.chunk_dir,
            state_dir=args.state_dir,
            settings=settings,
            reset=args.reset,
        )
    except KeyboardInterrupt:
        # 체크포인트는 배치마다 이미 저장돼 있다. 여기서는 되돌아갈 자리만 알려 준다.
        print("중단됐다. 같은 명령을 다시 부르면 마지막 배치 다음부터 이어받는다.", flush=True)
        return 130

    print(
        f"chunks={result.total_chunks} upserted={result.upserted} skipped={result.skipped} "
        f"documents={result.documents} collection_count={result.collection_count} "
        f"pruned={result.pruned} "
        f"k4_threshold={K4_THRESHOLD} k4_satisfied={result.k4_satisfied}"
    )
    print(
        f"elapsed={result.elapsed_seconds:.0f}s rate={result.chunks_per_second:.1f}chunk/s "
        f"peak_rss={_format_rss(result.peak_rss_bytes)} "
        f"backend={settings.embedding_backend} completed={result.completed}"
    )
    print(_invalidation_line(result.cache_invalidation))
    return 0 if result.k4_satisfied and not result.cache_invalidation_failed else 1


def _invalidation_line(invalidation: InvalidationResult | None) -> str:
    """캐시 무효화 요약 한 줄. 일일 파이프라인 로그가 이 줄로 무효화 시각을 남긴다."""
    if invalidation is None:
        return "cache_invalidation=skipped"
    status = "ok" if invalidation.succeeded else "failed"
    failed_nodes = ",".join(invalidation.redis_failed_nodes) or "-"
    return (
        f"cache_invalidation={status} at={invalidation.invalidated_at} "
        f"redis_deleted={invalidation.redis_deleted} redis_failed_nodes={failed_nodes} "
        f"semantic_deleted={invalidation.semantic_deleted} "
        f"semantic_failed={invalidation.semantic_failed}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
