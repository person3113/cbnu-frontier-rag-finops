"""
이 스크립트는 측정 계층에서 **임베딩 계층 단독의 지연·처리량·상주 메모리**를 잽니다 (#276).

상위(호출자): `scripts/measure/embedding-bench-agent.sh`(앱 인스턴스 위의 일회성 컨테이너) ·
             사람이 직접(로컬 기준선 재현)
하위(협력 모듈): `app.embedding.factory`(provider 조립) · `app.embedding.base`(프리픽스·상한) ·
                 `/proc`(RSS · 호스트 CPU) — 외부 의존성을 새로 들이지 않는다
워크플로우 단계: 스택 기동(#150) -> [마이크로 벤치마크] -> 결과 JSON -> S3 -> 판정 리포트(#276)

BUSINESS: **ADR-013은 처리량·메모리를 전부 산정치로 적었다.** #136이 로컬 PC에서 기준선을
          한 번 냈지만 개발 PC가 8코어이고 앱 인스턴스는 2 vCPU라, 그 값을 인스턴스 소요로
          읽으면 안 된다(`260917-rag-documents-ingest.md`). 여기서 나오는 **지속 처리량 `C`가
          `#35` 부하 회차의 미스 비율 상한**(`h₀ ≥ 1 − C / λ`)이 된다.

BUSINESS: **`EMBEDDING_MAX_CONCURRENCY`의 확정값을 고르는 것이 이 스크립트의 목적이다.**
          계약(`contracts/embedding.md` 1.1절)에 `2`가 "초기값이고 확정은 #70"으로 적혀 있고,
          확정하려면 상한을 바꿔 가며 같은 부하를 줘 본 표가 있어야 한다. 그래서 동시성 회차가
          **제시 동시성 × 상한의 교차 표**다 — 한쪽만 재면 "상한이 병목인지 CPU가 병목인지"를
          가릴 수 없다.

NOTE: **배포된 `ai` 컨테이너 안에서 돌리지 않는다.** 그쪽은 `mem_limit`이 1,536 MiB이고
      (`infra/compose/docker-compose.yml`) 모델이 이미 1.2 GiB를 쓰고 있어, 같은 컨테이너에
      두 번째 모델을 올리면 cgroup 상한에 걸려 서버가 같이 죽는다. **같은 이미지로 일회성
      컨테이너를 따로 띄운다** — 호스트 CPU는 배포 스택과 그대로 나눠 쓰므로 "같이 뜬 상태"
      조건은 유지된다.

NOTE: **구간이 끝날 때마다 결과 파일을 다시 쓴다.** 인스턴스가 Spot이라 회차 도중 회수되면
      (관측 경로는 #167이고 아직 없다) 남은 것이 파일뿐이다.

실행 방법:

    # 인스턴스 위(에이전트가 이렇게 부른다). 배포 이미지에 이 파일을 bind mount 한다
    python /bench/embedding_bench.py --out /out/embedding-bench.json --label costack

    # 로컬에서 짧게 동작만 확인
    apps/ai/.venv/Scripts/python.exe scripts/measure/embedding_bench.py \
        --out bench.json --samples 20 --batch-rounds 3 \
        --concurrency-seconds 5 --sustained-seconds 10
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter

_SCRIPT_DIR = Path(__file__).resolve().parent

# 컨테이너에서는 `app`이 이미 설치돼 있고(`pip install .`), 이 파일은 `/bench`에 마운트돼
# 저장소 트리가 위에 없다. 저장소에서 직접 돌릴 때만 `apps/ai`를 붙인다 —
# **양쪽에서 같은 파일이 돌아야 로컬 기준선과 인스턴스 회차를 나란히 놓을 수 있다.**
_APPS_AI = _SCRIPT_DIR.parent.parent / "apps" / "ai"
if _APPS_AI.is_dir() and str(_APPS_AI) not in sys.path:
    sys.path.insert(0, str(_APPS_AI))

from app.config import get_settings  # noqa: E402
from app.embedding.base import EmbeddingBackend, EmbeddingProvider  # noqa: E402
from app.embedding.errors import EmbeddingTimeoutError  # noqa: E402
from app.embedding.factory import build_provider  # noqa: E402

DEFAULT_QUERY_FILE = _SCRIPT_DIR / "queries" / "load-queries.txt"

# 질의 파일이 없는 자리(배포 이미지에는 저장소가 없다)에서도 회차가 성립해야 한다. 길이가
# 분포의 입력이므로 짧은 질의만 넣지 않는다.
FALLBACK_QUERIES = (
    "대전 국립중앙과학관에서 아이와 볼 만한 전시 알려줘",
    "한밭수목원 근처에서 같이 둘러보기 좋은 대전 명소",
    "청주 상당산성 주변에 주차하기 편한 곳이 있을까",
    "충북에서 비 오는 날 실내로 갈 만한 가족 나들이 장소",
    "단양 도담삼봉 가는 길에 들르기 좋은 카페나 전망대 추천해줘",
)


# ---- 프로세스·호스트 관측 ----


def read_rss_mib() -> float | None:
    """지금 이 프로세스의 상주 메모리를 MiB로 돌려줍니다. 못 재면 `None`입니다.

    Returns:
        현재 RSS(MiB). 리눅스가 아니고 Windows도 아니면 `None`.

    NOTE: `psutil`을 넣지 않는다 — `batch/ingest.py`가 같은 이유로 표준 라이브러리만 썼다.
          리눅스는 `/proc/self/status`가 현재값(`VmRSS`)과 최고값(`VmHWM`)을 둘 다 준다.
    """
    values = _read_proc_status()
    if values is not None:
        return values[0]
    return _read_windows_rss_mib()


def read_peak_rss_mib() -> float | None:
    """이 프로세스가 지금까지 찍은 최대 상주 메모리(MiB)입니다. 못 재면 `None`입니다."""
    values = _read_proc_status()
    if values is not None:
        return values[1]
    return _read_windows_rss_mib(peak=True)


def _read_proc_status() -> tuple[float, float] | None:
    """`/proc/self/status`에서 (현재 RSS, 최고 RSS)를 MiB로 읽습니다 — 리눅스 전용입니다."""
    try:
        text = Path("/proc/self/status").read_text(encoding="utf-8")
    except OSError:
        return None

    current = peak = None
    for line in text.splitlines():
        if line.startswith("VmRSS:"):
            current = float(line.split()[1]) / 1024
        elif line.startswith("VmHWM:"):
            peak = float(line.split()[1]) / 1024
    if current is None:
        return None
    return current, peak if peak is not None else current


def _read_windows_rss_mib(*, peak: bool = False) -> float | None:
    """Windows에서 psapi로 RSS를 읽습니다 — 로컬 기준선을 같은 스크립트로 뜨기 위한 경로입니다.

    NOTE: `restype`·`argtypes`를 반드시 준다. 기본 반환형이 `c_int`라 64비트에서
          `GetCurrentProcess()`의 의사 핸들이 -1로 잘리고, psapi가 그 핸들을 거부해 호출이
          **예외 없이 0을 돌려준다**(#136에서 실제로 RSS가 통째로 비었다).
    """
    if sys.platform != "win32":
        return None

    import ctypes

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
        return None
    raw = counters.PeakWorkingSetSize if peak else counters.WorkingSetSize
    return float(raw) / 1024 / 1024


def read_cpu_ticks() -> tuple[int, int] | None:
    """`/proc/stat`의 (바쁜 tick, 전체 tick)을 돌려줍니다 — **호스트 전체** 기준입니다.

    Returns:
        (busy, total). 리눅스가 아니면 `None`.

    NOTE: 컨테이너 안에서도 `/proc/stat`은 호스트 것이 보인다. 여기서 보려는 게 바로 그
          호스트 CPU다 — `m7i-flex.large`가 장시간 부하에서 **기준 40%로 내려앉는지**가
          ADR-023 이후의 해석 조건이라(#276), 컨테이너 몫이 아니라 인스턴스 전체를 봐야 한다.
    """
    try:
        first = Path("/proc/stat").read_text(encoding="utf-8").splitlines()[0]
    except (OSError, IndexError):
        return None
    if not first.startswith("cpu "):
        return None

    fields = [int(value) for value in first.split()[1:]]
    total = sum(fields)
    idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
    return total - idle, total


def cpu_percent_between(
    before: tuple[int, int] | None, after: tuple[int, int] | None
) -> float | None:
    """두 `/proc/stat` 스냅샷 사이의 호스트 CPU 사용률(%)입니다. 못 재면 `None`입니다."""
    if before is None or after is None:
        return None
    total_delta = after[1] - before[1]
    if total_delta <= 0:
        return None
    return round((after[0] - before[0]) / total_delta * 100, 1)


# ---- 통계 ----


def percentile(values: Sequence[float], quantile: float) -> float | None:
    """정렬된 표본의 분위수를 선형 보간으로 구합니다. 표본이 없으면 `None`입니다.

    Args:
        values: 표본. 정렬돼 있지 않아도 된다.
        quantile: 0.0 ~ 1.0.

    NOTE: `statistics.quantiles`를 쓰지 않는다. 그쪽은 n개 경계를 한꺼번에 주는 API라
          p95·p99를 따로 뽑으려면 100분할을 만들어야 하고, 표본이 100개 미만인 구간
          (배치 회차)에서는 경계 자체를 못 만든다.
    """
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]

    position = quantile * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def latency_summary(durations: Sequence[float]) -> dict[str, float | int | None]:
    """지연 표본을 회차 표에 그대로 들어갈 모양으로 요약합니다 (단위: ms).

    p50만으로는 lookup 타임아웃 예산을 잡을 수 없어 **p95·p99와 최댓값을 같이** 낸다(#276).
    """
    if not durations:
        return {"count": 0}
    return {
        "count": len(durations),
        "meanMs": round(sum(durations) / len(durations) * 1000, 2),
        "p50Ms": round(percentile(durations, 0.50) * 1000, 2),
        "p95Ms": round(percentile(durations, 0.95) * 1000, 2),
        "p99Ms": round(percentile(durations, 0.99) * 1000, 2),
        "maxMs": round(max(durations) * 1000, 2),
    }


# ---- 이미 로드된 모델을 재활용하는 백엔드 래퍼 ----


class _SharedTimedBackend(EmbeddingBackend):
    """이미 로드된 백엔드를 감싸 **재로드를 막고 추론 시간만 따로 모읍니다.**

    동시성 회차는 상한(`max_concurrency`)이 다른 `EmbeddingProvider`를 여러 개 만드는데,
    provider마다 `load()`를 부르면 모델이 회차 수만큼 새로 올라가 30초씩 날아가고 RSS도
    회차마다 다른 값이 된다. 그래서 로드는 한 번만 하고 provider만 갈아 끼운다.

    추론 시간을 여기서 따로 재는 이유는 **queueing delay를 분리하기 위해서다** —
    호출자가 보는 총 지연에서 이 값을 빼면 동시성 상한에서 밀린 시간이 남는다.
    """

    def __init__(self, inner: EmbeddingBackend) -> None:
        self._inner = inner
        self._loaded = False
        self._lock = threading.Lock()
        self._durations: list[float] = []

    @property
    def name(self) -> str:  # type: ignore[override]
        return self._inner.name

    def load(self) -> None:
        if self._loaded:
            return
        self._inner.load()
        self._loaded = True

    def encode(self, texts: list[str]) -> list[list[float]]:
        started = perf_counter()
        vectors = self._inner.encode(texts)
        elapsed = perf_counter() - started
        with self._lock:
            self._durations.append(elapsed)
        return vectors

    def close(self) -> None:
        """**아무것도 하지 않습니다.** 모델 수명을 provider 교체와 떼어 놓는 자리입니다.

        `EmbeddingProvider.shutdown()`이 백엔드까지 닫는데, 동시성 회차는 상한마다 provider를
        새로 만들고 버린다. 여기서 그대로 닫으면 **두 번째 상한부터 모델 없이 돌아** 회차가
        통째로 깨진다. 실제 반납은 회차를 끝낸 쪽이 `release()`로 한다.
        """
        return None

    def release(self) -> None:
        """모델을 실제로 놓습니다 — 회차 전체가 끝난 뒤 한 번만 부릅니다."""
        self._inner.close()
        self._loaded = False

    def take_durations(self) -> list[float]:
        """지금까지 모인 추론 시간을 돌려주고 비웁니다 — 구간 경계를 여기서 긋습니다."""
        with self._lock:
            collected = self._durations
            self._durations = []
        return collected


# ---- 회차 구간 ----


async def phase_single(
    provider: EmbeddingProvider,
    backend: _SharedTimedBackend,
    queries: Sequence[str],
    *,
    samples: int,
) -> dict[str, object]:
    """1단계 — 단건 질의 임베딩의 지연 분포를 잽니다 (동시성 1, 경쟁 없음).

    큐 앞 lookup이 요청 100%에서 지나는 경로라, 여기 p95·p99가 곧 그 경로의 데드라인
    예산이다(`contracts/embedding.md` 1.1절 `EMBEDDING_TIMEOUT_SECONDS`).
    """
    backend.take_durations()
    cpu_before = read_cpu_ticks()
    durations: list[float] = []
    started = perf_counter()

    for index in range(samples):
        call_started = perf_counter()
        await provider.embed_query(queries[index % len(queries)])
        durations.append(perf_counter() - call_started)

    wall = perf_counter() - started
    return {
        "samples": samples,
        "wallSeconds": round(wall, 2),
        "throughputPerSecond": round(samples / wall, 2) if wall > 0 else None,
        "latency": latency_summary(durations),
        "hostCpuPercent": cpu_percent_between(cpu_before, read_cpu_ticks()),
        "rssMib": round(read_rss_mib() or 0, 1) or None,
    }


async def phase_batch(
    provider: EmbeddingProvider,
    backend: _SharedTimedBackend,
    queries: Sequence[str],
    *,
    sizes: Sequence[int],
    rounds: int,
) -> dict[str, object]:
    """2단계 — 배치 크기별 **건당** 지연을 잽니다. 동적 배칭이 가져갈 이득의 상한입니다.

    동적 배칭은 아직 구현돼 있지 않다. 여기서 재는 건 "배치로 묶으면 건당 얼마나 싸지는가"
    하나이고, 그 차이가 작으면 동적 배칭을 만들 근거가 없다(#276 판정표의 완화책 1번).
    """
    results: list[dict[str, object]] = []

    for size in sizes:
        backend.take_durations()
        cpu_before = read_cpu_ticks()
        per_call: list[float] = []
        started = perf_counter()

        for index in range(rounds):
            texts = [queries[(index * size + offset) % len(queries)] for offset in range(size)]
            call_started = perf_counter()
            await provider.embed_documents(texts)
            per_call.append(perf_counter() - call_started)

        wall = perf_counter() - started
        total_items = size * rounds
        results.append(
            {
                "batchSize": size,
                "rounds": rounds,
                "items": total_items,
                "wallSeconds": round(wall, 2),
                "itemsPerSecond": round(total_items / wall, 2) if wall > 0 else None,
                "perCallLatency": latency_summary(per_call),
                "perItemMeanMs": round(sum(per_call) / total_items * 1000, 2) if per_call else None,
                "hostCpuPercent": cpu_percent_between(cpu_before, read_cpu_ticks()),
            }
        )

    return {"byBatchSize": results}


async def _drive_concurrency(
    provider: EmbeddingProvider,
    queries: Sequence[str],
    *,
    offered: int,
    seconds: float,
) -> tuple[list[float], int, int]:
    """제시 동시성 `offered`로 `seconds`초 동안 질의를 계속 밀어 넣습니다.

    Returns:
        (총 지연 표본, 성공 수, 타임아웃 수).
    """
    deadline = perf_counter() + seconds
    durations: list[float] = []
    timeouts = 0

    # NOTE: 락이 없다. 워커는 코루틴이라 같은 이벤트 루프에서만 돌고, 추론만 스레드로 나간다
    #       (`EmbeddingProvider._embed`). 리스트에 붙이는 지점은 await 사이가 아니다.
    async def worker(slot: int) -> None:
        nonlocal timeouts
        index = slot
        while perf_counter() < deadline:
            call_started = perf_counter()
            try:
                await provider.embed_query(queries[index % len(queries)])
            except EmbeddingTimeoutError:
                timeouts += 1
            else:
                durations.append(perf_counter() - call_started)
            index += offered

    await asyncio.gather(*(worker(slot) for slot in range(offered)))
    return durations, len(durations), timeouts


async def phase_concurrency(
    backend: _SharedTimedBackend,
    queries: Sequence[str],
    *,
    settings_dimension: int,
    timeout_seconds: float,
    offered_levels: Sequence[int],
    cap_levels: Sequence[int],
    seconds: float,
) -> dict[str, object]:
    """3단계 — (제시 동시성 × `EMBEDDING_MAX_CONCURRENCY`) 교차 표를 만듭니다.

    상한만 바꾸면 "제시가 모자라 상한이 안 걸린 것"과 구분되지 않고, 제시만 바꾸면
    "상한이 병목인지 2 vCPU가 병목인지"를 가릴 수 없다. **계약에 적을 확정값을 고르려면
    두 축이 다 있어야 한다**(`contracts/embedding.md` 1.1절).

    Args:
        settings_dimension: 계약 차원(384). provider를 직접 조립하므로 여기서 넘긴다.
        timeout_seconds: 계약 기본값(5.0)을 그대로 준다 — **넉넉하게 바꾸지 않는다.**
            포화에서 이 예산을 넘기는지가 곧 판정 항목이다.
    """
    results: list[dict[str, object]] = []

    for cap in cap_levels:
        provider = EmbeddingProvider(
            backend,
            dimension=settings_dimension,
            max_concurrency=cap,
            timeout_seconds=timeout_seconds,
        )
        await provider.startup()
        try:
            for offered in offered_levels:
                backend.take_durations()
                cpu_before = read_cpu_ticks()
                started = perf_counter()
                durations, succeeded, timeouts = await _drive_concurrency(
                    provider, queries, offered=offered, seconds=seconds
                )
                wall = perf_counter() - started
                inference = backend.take_durations()

                total_p50 = percentile(durations, 0.50)
                inference_p50 = percentile(inference, 0.50)
                queueing_p50 = (
                    round((total_p50 - inference_p50) * 1000, 2)
                    if total_p50 is not None and inference_p50 is not None
                    else None
                )

                results.append(
                    {
                        "maxConcurrency": cap,
                        "offeredConcurrency": offered,
                        "wallSeconds": round(wall, 2),
                        "succeeded": succeeded,
                        "timeouts": timeouts,
                        "throughputPerSecond": round(succeeded / wall, 2) if wall > 0 else None,
                        "totalLatency": latency_summary(durations),
                        "inferenceLatency": latency_summary(inference),
                        # BUSINESS: 총 지연에서 추론 시간을 뺀 몫이 동시성 상한에서 밀린 시간이다.
                        #           **표본별 짝이 아니라 p50끼리의 차이**다 — 추론은 워커 스레드
                        #           안에서 일어나 호출 하나에 붙여 되돌릴 경로가 없다. 회차 판정에
                        #           쓰는 건 "밀림이 있느냐 없느냐"의 크기라 이 근사로 충분하다.
                        "queueingDelayP50Ms": queueing_p50,
                        "hostCpuPercent": cpu_percent_between(cpu_before, read_cpu_ticks()),
                        "rssMib": round(read_rss_mib() or 0, 1) or None,
                    }
                )
        finally:
            # 모델은 공유 백엔드가 들고 있고 그쪽 `close()`가 no-op이라, 여기서 정리되는 건
            # 워커 풀과 세마포어뿐이다. 다음 상한이 모델 로드 없이 바로 뜬다.
            await provider.shutdown()

    return {"grid": results}


async def phase_sustained(
    provider: EmbeddingProvider,
    backend: _SharedTimedBackend,
    queries: Sequence[str],
    *,
    offered: int,
    seconds: float,
    window_seconds: float,
) -> dict[str, object]:
    """4단계 — **버스트가 아니라 지속** 처리량을 잽니다. 최소 10분 연속이 기본값입니다.

    `m7i-flex.large`는 버스터블이 아니지만 **기준 40% · 버스트 100%**가 있어(ADR-023),
    짧게 재면 버스트 구간만 보고 "처리량이 충분하다"로 끝난다. 창 단위로 쪼개 기록하는
    이유는 **뒤 창이 앞 창보다 느려지는지**가 곧 그 판정이기 때문이다.
    """
    backend.take_durations()
    windows: list[dict[str, object]] = []
    all_durations: list[float] = []
    total_timeouts = 0
    started = perf_counter()
    deadline = started + seconds

    while perf_counter() < deadline:
        remaining = deadline - perf_counter()
        span = min(window_seconds, remaining)
        cpu_before = read_cpu_ticks()
        window_started = perf_counter()
        durations, succeeded, timeouts = await _drive_concurrency(
            provider, queries, offered=offered, seconds=span
        )
        wall = perf_counter() - window_started

        all_durations.extend(durations)
        total_timeouts += timeouts
        windows.append(
            {
                "index": len(windows),
                "elapsedSeconds": round(window_started - started, 1),
                "wallSeconds": round(wall, 2),
                "succeeded": succeeded,
                "timeouts": timeouts,
                "throughputPerSecond": round(succeeded / wall, 2) if wall > 0 else None,
                "latency": latency_summary(durations),
                "hostCpuPercent": cpu_percent_between(cpu_before, read_cpu_ticks()),
                "rssMib": round(read_rss_mib() or 0, 1) or None,
            }
        )

    wall = perf_counter() - started
    succeeded = len(all_durations)
    rates = [w["throughputPerSecond"] for w in windows if w["throughputPerSecond"] is not None]
    return {
        "offeredConcurrency": offered,
        "wallSeconds": round(wall, 2),
        "succeeded": succeeded,
        "timeouts": total_timeouts,
        # BUSINESS: **이 값이 `#35`의 `C`다.** 미스 비율 상한 `h₀ ≥ 1 − C / λ`의 분자이고,
        #           버스트 평균이 아니라 지속 구간의 평균이어야 조건이 성립한다.
        "sustainedThroughputPerSecond": round(succeeded / wall, 2) if wall > 0 else None,
        "slowestWindowThroughputPerSecond": min(rates) if rates else None,
        "fastestWindowThroughputPerSecond": max(rates) if rates else None,
        "latency": latency_summary(all_durations),
        "peakRssMib": round(read_peak_rss_mib() or 0, 1) or None,
        "windows": windows,
    }


# ---- 회차 조립 ----


def load_queries(path: Path | None) -> list[str]:
    """질의 표본을 읽습니다 — 없으면 내장 표본으로 떨어집니다.

    부하 회차와 같은 질의(`queries/load-queries.txt`)를 기본으로 쓴다. `#35`가 밀어 넣는
    입력과 다른 문자열로 재면 여기서 나온 `C`를 그쪽 조건에 그대로 못 쓴다.
    """
    if path is not None and path.is_file():
        lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
        queries = [line for line in lines if line and not line.startswith("#")]
        if queries:
            return queries
    return list(FALLBACK_QUERIES)


def describe_host() -> dict[str, object]:
    """회차가 어디서 돌았는지를 남깁니다 — 이게 없으면 수치가 비교 대상을 잃습니다."""
    load_average = None
    if hasattr(os, "getloadavg"):
        try:
            load_average = [round(value, 2) for value in os.getloadavg()]
        except OSError:
            load_average = None

    return {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpuCount": os.cpu_count(),
        "loadAverage": load_average,
        "containers": _running_containers(),
    }


def _running_containers() -> list[str] | None:
    """같이 떠 있는 컨테이너 이름 목록입니다 — "같이 뜬 상태"였다는 증빙입니다.

    NOTE: 벤치 컨테이너 안에는 docker CLI가 없다. 에이전트가 호스트에서 따로 찍으므로
          여기서 못 읽는 것은 정상이고, 그때는 `None`을 남긴다.
    """
    try:
        completed = subprocess.run(  # noqa: S603
            ["docker", "ps", "--format", "{{.Names}}"],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    return [name for name in completed.stdout.splitlines() if name.strip()]


class ResultWriter:
    """구간이 끝날 때마다 결과 파일을 통째로 다시 씁니다 — Spot 회수에 대비한 자리입니다."""

    def __init__(self, path: Path, header: dict[str, object]) -> None:
        self._path = path
        self._document: dict[str, object] = dict(header)
        self._document["phases"] = {}

    def put(self, phase: str, payload: dict[str, object]) -> None:
        """구간 하나의 결과를 넣고 **즉시** 파일에 반영합니다."""
        phases = self._document["phases"]
        assert isinstance(phases, dict)
        phases[phase] = payload
        self.flush()

    def set(self, key: str, value: object) -> None:
        """머리말 항목을 갱신합니다 (완료 시각 · 모델 로드 소요 등)."""
        self._document[key] = value
        self.flush()

    def flush(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(
            json.dumps(self._document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )


async def run(args: argparse.Namespace) -> int:
    """회차 전체를 순서대로 돌리고 결과 파일을 남깁니다 — 이 스크립트의 파이프라인 본체입니다."""
    settings = get_settings()
    queries = load_queries(args.query_file)

    header: dict[str, object] = {
        "label": args.label,
        "issue": 276,
        "startedAt": datetime.now(UTC).isoformat(),
        "host": describe_host(),
        "config": {
            "embeddingBackend": settings.embedding_backend,
            "embeddingModel": settings.embedding_model,
            "embeddingRevision": settings.embedding_revision,
            "embeddingDimension": settings.embedding_dimension,
            "embeddingBatchSize": settings.embedding_batch_size,
            "embeddingTimeoutSeconds": settings.embedding_timeout_seconds,
            "defaultMaxConcurrency": settings.embedding_max_concurrency,
        },
        "plan": {
            "phases": args.phases,
            "samples": args.samples,
            "batchSizes": args.batch_sizes,
            "batchRounds": args.batch_rounds,
            "offeredLevels": args.concurrency_levels,
            "capLevels": args.cap_levels,
            "concurrencySeconds": args.concurrency_seconds,
            "sustainedSeconds": args.sustained_seconds,
        },
        "queryCount": len(queries),
    }
    writer = ResultWriter(args.out, header)

    # ---- 모델 1회 로드 ----
    rss_before = read_rss_mib()
    load_started = perf_counter()
    base = build_provider(settings=settings)
    backend = _SharedTimedBackend(base._backend)  # noqa: SLF001 — 로드된 모델을 재활용하는 유일한 경로
    provider = EmbeddingProvider(
        backend,
        dimension=settings.embedding_dimension,
        max_concurrency=settings.embedding_max_concurrency,
        timeout_seconds=settings.embedding_timeout_seconds,
    )
    await provider.startup()
    load_seconds = perf_counter() - load_started
    rss_after = read_rss_mib()

    writer.set(
        "modelLoad",
        {
            "seconds": round(load_seconds, 2),
            "rssBeforeMib": round(rss_before, 1) if rss_before else None,
            "rssAfterMib": round(rss_after, 1) if rss_after else None,
            "modelRssMib": (round(rss_after - rss_before, 1) if rss_before and rss_after else None),
        },
    )

    # 첫 호출은 지연 로딩과 캐시 예열이 섞인다. 분포에 넣으면 p99가 통째로 그 한 건이 된다.
    for index in range(args.warmup):
        await provider.embed_query(queries[index % len(queries)])

    try:
        if "single" in args.phases:
            print("[bench] phase=single", flush=True)
            writer.put(
                "single", await phase_single(provider, backend, queries, samples=args.samples)
            )

        if "batch" in args.phases:
            print("[bench] phase=batch", flush=True)
            writer.put(
                "batch",
                await phase_batch(
                    provider,
                    backend,
                    queries,
                    sizes=args.batch_sizes,
                    rounds=args.batch_rounds,
                ),
            )

        if "concurrency" in args.phases:
            print("[bench] phase=concurrency", flush=True)
            writer.put(
                "concurrency",
                await phase_concurrency(
                    backend,
                    queries,
                    settings_dimension=settings.embedding_dimension,
                    timeout_seconds=settings.embedding_timeout_seconds,
                    offered_levels=args.concurrency_levels,
                    cap_levels=args.cap_levels,
                    seconds=args.concurrency_seconds,
                ),
            )

        if "sustained" in args.phases:
            print(f"[bench] phase=sustained ({args.sustained_seconds}s)", flush=True)
            writer.put(
                "sustained",
                await phase_sustained(
                    provider,
                    backend,
                    queries,
                    offered=args.sustained_concurrency,
                    seconds=args.sustained_seconds,
                    window_seconds=args.sustained_window_seconds,
                ),
            )
    finally:
        writer.set("finishedAt", datetime.now(UTC).isoformat())
        writer.set("peakRssMib", round(read_peak_rss_mib() or 0, 1) or None)
        await provider.shutdown()
        backend.release()

    print(f"[bench] wrote {args.out}", flush=True)
    return 0


def _int_list(raw: str) -> list[int]:
    return [int(token) for token in raw.split(",") if token.strip()]


def _str_list(raw: str) -> list[str]:
    return [token.strip() for token in raw.split(",") if token.strip()]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="임베딩 계층 단독 마이크로 벤치마크 (#276)",
    )
    parser.add_argument("--out", type=Path, required=True, help="결과 JSON 경로")
    parser.add_argument("--label", default="local", help="회차 이름. 결과 파일에 그대로 남는다")
    parser.add_argument(
        "--query-file",
        type=Path,
        default=DEFAULT_QUERY_FILE,
        help="질의 표본 파일. 없으면 내장 표본을 쓴다",
    )
    parser.add_argument(
        "--phases",
        type=_str_list,
        default=["single", "batch", "concurrency", "sustained"],
        help="돌릴 구간. 쉼표로 구분한다",
    )
    parser.add_argument("--warmup", type=int, default=5, help="분포에서 제외할 예열 호출 수")
    parser.add_argument("--samples", type=int, default=200, help="단건 구간의 호출 수")
    parser.add_argument("--batch-sizes", type=_int_list, default=[1, 8, 16, 32])
    parser.add_argument("--batch-rounds", type=int, default=20, help="배치 크기당 호출 수")
    parser.add_argument("--concurrency-levels", type=_int_list, default=[1, 2, 4, 8])
    parser.add_argument("--cap-levels", type=_int_list, default=[1, 2, 4])
    parser.add_argument("--concurrency-seconds", type=float, default=45.0)
    parser.add_argument(
        "--sustained-seconds",
        type=float,
        default=600.0,
        help="지속 처리량 구간의 길이. **기본 10분 — 줄이면 버스트만 재게 된다**",
    )
    parser.add_argument("--sustained-window-seconds", type=float, default=60.0)
    parser.add_argument(
        "--sustained-concurrency",
        type=int,
        default=2,
        help="지속 구간의 제시 동시성. 기본은 vCPU 수와 같은 2다",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    start = time.time()
    code = asyncio.run(run(args))
    print(f"[bench] total {time.time() - start:.0f}s", flush=True)
    return code


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
