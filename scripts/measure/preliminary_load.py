"""
이 스크립트는 측정 계층에서 **예비 부하 회차를 돌려 병목의 위치를 찾습니다** (#119).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): docker compose(로컬 스택 재기동) · `round_snapshot.py`(부하 전·후 스냅샷과 가드) ·
                메인 서버 `/api/v1/recommendations` · `/actuator/prometheus`
워크플로우 단계: arm 조건으로 재기동 -> 스냅샷(before, 가드) -> [계단식 부하 · 1초 표본] ->
                스냅샷(after) -> 단계별 요약 -> `_docs/reports/raw/`

BUSINESS: **이 회차가 답하는 것은 "어디서 막히나" 하나다.** `K-1`~`K-3`은 판정하지 않는다
          (`SPEC.md` "측정 회차" 절, ADR-019). 발생기와 대상이 한 호스트라 응답시간 절대값은
          본 측정(#35)과 비교할 수 없고, 그 경고를 요약 파일 머리에 박는다.

BUSINESS: **nGrinder가 아니라 이 스크립트로 잰다**(#119 착수 시 결정). 예비 회차는 콘솔 조작 없이
          명령 한 줄로 다시 돌 수 있어야 하고, Windows Docker Desktop에서는 nGrinder 배치
          (`docker-compose.loadgen.yml`)의 host 네트워크가 성립하지 않는다. 대신 **입력 규칙은
          nGrinder 시나리오(`ngrinder/recommendation-load.groovy`)와 같게 둔다** — 같은 질의 세트 ·
          VUser `i`가 인덱스 `i mod 100`부터 순차 순환 · think time 평균 3초에 결정적 분산 ·
          첫 요청 시작 시점 흩기(계약 4절, #342) · 저하를 에러로 세지 않는 분류(계약 9절).

NOTE: **VUser 상한이 코드에 박혀 있다**(`MAX_VUSERS_CEILING`). LLM · 임베딩이 스텁이라 비용은
      0원이지만, 상한 없이 도는 측정 스크립트를 만들지 않는다는 규칙은 비용과 별개다
      (`AGENTS.md` 3절). 가드는 `round_snapshot.py`가 하고, 종료 코드 3이면 부하를 걸지 않는다.

실행 방법 (저장소 루트에서. `.env`가 있어야 compose가 뜬다):

    PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/preliminary_load.py \
        --arm a --steps 10,25,50,100,200,400
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import csv
import hashlib
import json
import os
import statistics
import subprocess
import sys
import threading
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from time import perf_counter, process_time, sleep, time

import httpx

_REPO_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE_DIR = _REPO_ROOT / "infra" / "compose"
_COMPOSE_ARGS = (
    "--env-file",
    "../../.env",
    "-f",
    "docker-compose.yml",
    "-f",
    "docker-compose.local.yml",
)
_SNAPSHOT_SCRIPT = Path(__file__).resolve().parent / "round_snapshot.py"

DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
DEFAULT_QUERY_FILE = Path(__file__).resolve().parent / "queries" / "load-queries.txt"

API_BASE = "http://localhost:8080"
AI_BASE = "http://localhost:8000"

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(`AGENTS.md` 3절). "축소 VUser"의 경계이기도 하다 —
#           이 값을 넘는 부하는 발생기를 분리한 본 측정(#35)의 몫이고, 한 호스트에서 그 이상을
#           걸면 재려던 대상이 아니라 발생기 자신의 CPU를 잰다.
MAX_VUSERS_CEILING = 800
MAX_STEP_SECONDS = 300

# 요청 1건의 클라이언트 쪽 상한. 서버 대기 예산(`wait-timeout` PT5S)보다 넉넉해야 **서버가
# 저하로 접은 것**과 **클라이언트가 먼저 끊은 것**이 섞이지 않는다. 동기 블로킹(arm A)에서는
# Tomcat 대기열에서 기다린 시간이 서버 예산 밖이라, 이 값이 그 대기를 가려내는 상한이 된다.
CLIENT_TIMEOUT_SECONDS = 30.0

# 부하 중 지표를 뜨는 간격. 게이지(busy thread · pending · queue depth)는 부하가 끝나면 0으로
# 돌아가므로 사후 스냅샷 하나로는 "어디가 찼었나"를 말할 수 없다.
SAMPLE_INTERVAL_SECONDS = 1.0
DOCKER_STATS_INTERVAL_SECONDS = 5.0

# 단계가 바뀐 직후의 과도 구간. 새로 들어온 VUser가 같은 순간에 첫 요청을 던지므로, 그 몰림이
# 단계의 대표값에 섞이지 않게 **집계에서만** 뺀다. 부하는 멈추지 않는다(계약 4절과 같은 이유).
DEFAULT_SETTLE_SECONDS = 15

# think time 분산의 반폭(계약 4절). 평균 3초 ± 0.5초 균등. 고정 3초는 같은 순간 투입된 VUser를
# 스텁 지연(1.1초 고정)과 함께 같은 박자로 묶어, 동시 요청이 0 ↔ 최대를 오가는 파도를 만든다(#342).
DEFAULT_THINK_JITTER_MS = 500

# 결정적 수열의 곱수. 둘 다 소수라 반폭 500(주기 1,001 = 7·11·13)과 서로소다 — 한 주기를 돌면
# 모든 값을 정확히 한 번씩 거쳐 평균이 정확히 `think`가 된다. nGrinder 시나리오와 같은 값이다.
_JITTER_VUSER_MULT = 7919
_JITTER_ITER_MULT = 104729
_START_OFFSET_MULT = 619

# 계약 3절 arm 표에서 이 회차가 쓰는 두 열. arm B는 #35의 몫이다(#119 범위).
# NOTE: `RECOMMENDATION_CACHE_LOOKUP_ENABLED=false`는 계약 2절의 회차 조건이다. 켜 둔 채로 돌면
#       히트한 요청이 큐를 지나가지 않아 큐 입력량이 히트율의 함수가 된다.
_COMMON_ENV = {
    "LLM_PROVIDER": "stub",
    "LLM_STUB_LATENCY_MS": "1100",
    "EMBEDDING_BACKEND": "stub",
    "EMBEDDING_MAX_CONCURRENCY": "2",
    "RECOMMENDATION_CACHE_LOOKUP_ENABLED": "false",
    # 조회만 끄면 AI 서버가 응답마다 `semantic_cache`·Redis에 계속 쓴다. 그 upsert가 Chroma 부하에
    # 섞여 "검색이 병목"이라는 결론을 오염시킨다(#119 첫 회차). 캐시 off는 조회와 쓰기 둘 다다.
    "CACHE_WRITE_ENABLED": "false",
    "SERVER_TOMCAT_THREADS_MAX": "200",
    # 스텁 임베딩의 해시 벡터가 근거를 못 찾아 전 요청이 LLM 앞에서 `NO_EVIDENCE`로 끝나지 않게
    # 연다. 없으면 스텁 지연(1.1초)이 한 번도 안 걸려 스레드도 큐도 차지 않는다(계약 3절, #119).
    "RETRIEVAL_MAX_DISTANCE": "2.0",
}
ARM_ENV: dict[str, dict[str, str]] = {
    "a": {**_COMMON_ENV, "RECOMMENDATION_DISPATCH_IMPL": "blocking"},
    "c": {
        **_COMMON_ENV,
        "RECOMMENDATION_DISPATCH_IMPL": "inmemory",
        "RECOMMENDATION_DISPATCH_PARALLELISM": "3",
    },
}
ARM_IMPL = {"a": "blocking", "c": "inmemory"}

# 단계 요약에 싣는 분류 라벨의 순서. nGrinder 시나리오(README 3절)와 같은 이름이다.
LABELS = (
    "ANSWERED",
    "NO_EVIDENCE",
    "DEGRADED:QUEUE_SATURATED",
    "DEGRADED:WAIT_TIMEOUT",
    "DEGRADED:AI_PATH_FAILED",
    "UNPARSED",
    "TRANSPORT_ERROR",
)


@dataclass(frozen=True)
class RequestRecord:
    """요청 1건의 관측값입니다. 단계 요약의 모든 수치가 여기서 나옵니다."""

    vuser: int
    started_s: float
    finished_s: float
    latency_ms: float
    status: int
    label: str


@dataclass
class Sample:
    """1초 표본 — 메인 서버의 게이지와 누적 저하 카운터입니다."""

    t_s: float
    vusers: int
    tomcat_busy: float | None
    tomcat_current: float | None
    tomcat_connections: float | None
    pending: float | None
    queue_depth: float | None
    degraded: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class Step:
    """계단 하나 — `vusers`명이 `[start_s, end_s)` 동안 돈다."""

    index: int
    vusers: int
    start_s: float
    end_s: float


# ---- 분류 ----------------------------------------------------------------------------------


def classify(status: int, body: dict | None) -> str:
    """응답 하나를 계약 9절의 라벨로 나눕니다 — nGrinder 시나리오와 같은 규칙입니다.

    BUSINESS: `200` + `DEGRADED`는 에러가 아니다(ADR-007). HTTP 코드만 보면 세 결과가 하나로
              뭉치므로 본문의 `outcome`을 읽는다.
    """
    if status == 0:
        return "TRANSPORT_ERROR"
    if status != 200:
        return f"HTTP_{status}"
    outcome = (body or {}).get("outcome")
    if not isinstance(outcome, str):
        return "UNPARSED"
    if outcome == "DEGRADED":
        return f"DEGRADED:{(body or {}).get('degradedReason') or 'UNKNOWN'}"
    return outcome


def is_error(label: str) -> bool:
    """계약 9절 — 전송 실패와 `4xx`·`5xx`만 에러입니다."""
    return label == "TRANSPORT_ERROR" or label.startswith("HTTP_")


# ---- 스택 조작 -----------------------------------------------------------------------------


def compose(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    """`infra/compose`에서 docker compose를 실행합니다.

    compose는 `--env-file`보다 **프로세스 환경을 우선**하므로 arm 조건이 저장소 `.env`를 이긴다.
    """
    return subprocess.run(
        ["docker", "compose", *_COMPOSE_ARGS, *args],
        cwd=_COMPOSE_DIR,
        env={**os.environ, **(env or {})},
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def recreate_stack(arm: str) -> None:
    """arm 조건으로 두 서버를 다시 세웁니다 — 앞 회차의 카운터·풀 상태가 이어지지 않게 합니다."""
    result = compose("up", "-d", "--force-recreate", "api", "ai", env=ARM_ENV[arm])
    if result.returncode != 0:
        raise RuntimeError(f"docker compose up 실패: {result.stderr.strip()[:800]}")
    deadline = perf_counter() + 240
    while perf_counter() < deadline:
        if _probe(f"{AI_BASE}/health") and _probe(f"{API_BASE}/actuator/health"):
            return
        sleep(2.0)
    raise RuntimeError("스택이 240초 안에 health 200을 내지 못했다")


def _probe(url: str) -> bool:
    try:
        return httpx.get(url, timeout=3.0).status_code == 200
    except httpx.HTTPError:
        return False


def run_snapshot(round_key: str, phase: str, out_dir: Path) -> int:
    """`round_snapshot.py`로 부하 전·후를 뜹니다. 종료 코드 3이면 호출자가 부하를 걸지 않습니다."""
    result = subprocess.run(
        [
            sys.executable,
            str(_SNAPSHOT_SCRIPT),
            "--round-key",
            round_key,
            "--phase",
            phase,
            "--skip-cloudwatch",
            "--out-dir",
            str(out_dir),
        ],
        cwd=_REPO_ROOT,
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    print(result.stdout.rstrip())
    if result.stderr.strip():
        print(result.stderr.rstrip())
    return result.returncode


def cache_lookup_enabled(metrics_text: str) -> str | None:
    """`recommendation_cache_config_info`의 `lookup_enabled` 라벨을 읽습니다.

    NOTE: #334부터 `round_snapshot.py`의 가드도 이 값을 본다(계약 7절). 이 확인은 그 전에
          compose가 노브를 넘기지 않던 사실이 드러난 자리라(#119) 이중 확인으로 남겨 둔다.
    """
    for line in metrics_text.splitlines():
        if line.startswith("recommendation_cache_config_info{"):
            for pair in line[line.index("{") + 1 : line.index("}")].split(","):
                key, _, value = pair.partition("=")
                if key.strip() == "lookup_enabled":
                    return value.strip().strip('"')
    return None


def probe_answered(query: str) -> str:
    """부하 전에 한 건을 보내 `ANSWERED`로 끝나는지 봅니다.

    BUSINESS: `NO_EVIDENCE`로 끝나면 LLM 스텁(1.1초)을 안 탄 회차다. 거리 상한은 #334부터
              스냅샷 가드가 지표(`recommendation_retrieval_config_info`)로 보지만, 상한이 맞아도
              `rag_documents`가 비어 있으면 같은 증상이라 응답 한 건으로도 확인한다.
    """
    try:
        response = httpx.post(
            f"{API_BASE}/api/v1/recommendations",
            json={"query": query},
            timeout=CLIENT_TIMEOUT_SECONDS,
        )
    except httpx.HTTPError:
        return "TRANSPORT_ERROR"
    try:
        body = response.json()
    except ValueError:
        body = None
    return classify(response.status_code, body)


def cache_writes_stored(metrics_text: str) -> float:
    """AI 서버가 저장한 캐시 쓰기 수(`result="stored"` 합)를 셉니다.

    NOTE: 쓰기 스위치의 적용값은 #334부터 스냅샷 가드가 부하 **전**에 본다
          (`recommendation_cache_write_config_info`). 이건 부하 **후** 결과로 한 번 더 보는 자리다.
          조회만 끈 #119 첫 회차에서 이 값이 5,462였다.
    """
    total = 0.0
    for line in metrics_text.splitlines():
        if line.startswith("recommendation_cache_write_total{") and 'result="stored"' in line:
            total += float(line.rpartition(" ")[2])
    return total


# ---- 표본 ----------------------------------------------------------------------------------


def parse_gauges(text: str) -> dict[str, list[tuple[str, float]]]:
    """프로메테우스 본문을 `이름 -> [(라벨 원문, 값)]`으로 풉니다.

    게이지 몇 개만 쓰므로 가볍게 둡니다.
    """
    parsed: dict[str, list[tuple[str, float]]] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        head, _, raw = line.rpartition(" ")
        try:
            value = float(raw)
        except ValueError:
            continue
        name, _, labels = head.partition("{")
        parsed.setdefault(name, []).append((labels.rstrip("}"), value))
    return parsed


def _first(parsed: dict[str, list[tuple[str, float]]], name: str) -> float | None:
    samples = parsed.get(name)
    return samples[0][1] if samples else None


def to_sample(text: str, t_s: float, vusers: int) -> Sample:
    """스크레이프 본문 하나를 1초 표본으로 옮깁니다."""
    parsed = parse_gauges(text)
    degraded = {
        labels.split('"')[1]: value
        for labels, value in parsed.get("recommendation_degraded_total", [])
        if '"' in labels
    }
    return Sample(
        t_s=t_s,
        vusers=vusers,
        tomcat_busy=_first(parsed, "tomcat_threads_busy_threads"),
        tomcat_current=_first(parsed, "tomcat_threads_current_threads"),
        tomcat_connections=_first(parsed, "tomcat_connections_current_connections"),
        pending=_first(parsed, "recommendation_pending"),
        queue_depth=_first(parsed, "recommendation_queue_depth"),
        degraded=degraded,
    )


class DockerStatsSampler(threading.Thread):
    """컨테이너별 CPU·메모리를 주기적으로 뜹니다.

    한 호스트라 "누가 CPU를 먹었나"가 해석 조건이다.

    `docker stats --no-stream` 한 번이 1~2초 걸려 이벤트 루프를 막으므로 스레드로 뺀다.
    """

    def __init__(self, origin: float) -> None:
        super().__init__(daemon=True)
        self.origin = origin
        self.rows: list[tuple[float, str, str, str]] = []
        self.stop_event = threading.Event()

    def run(self) -> None:
        while not self.stop_event.is_set():
            result = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            t_s = perf_counter() - self.origin
            for line in result.stdout.splitlines():
                parts = line.split("|")
                if len(parts) == 3 and parts[0].startswith("compose-"):
                    self.rows.append((t_s, parts[0], parts[1].rstrip("%"), parts[2]))
            self.stop_event.wait(DOCKER_STATS_INTERVAL_SECONDS)


# ---- 부하 ----------------------------------------------------------------------------------


def think_ms(vuser: int, iteration: int, mean_ms: int, jitter_ms: int) -> int:
    """VUser `vuser`의 `iteration`번째 think time(ms)을 돌려줍니다 — `[mean-jitter, mean+jitter]`.

    BUSINESS: 난수를 쓰지 않는다(계약 5절과 같은 이유 — 라이브러리 버전이 바뀌면 시드가 같아도
              순열이 바뀐다). 정수 산술만 쓰므로 nGrinder 시나리오(Groovy)와 값이 같다.
    """
    span = 2 * jitter_ms + 1
    return mean_ms - jitter_ms + (vuser * _JITTER_VUSER_MULT + iteration * _JITTER_ITER_MULT) % span


def start_offset_ms(vuser: int, mean_ms: int) -> int:
    """VUser가 투입된 뒤 첫 요청까지 기다릴 시간(ms) — `[0, mean)`에 흩어집니다.

    한 계단에 같이 들어온 VUser가 같은 순간에 첫 요청을 던지지 않게 한다(계약 4절 ramp-up).
    """
    return (vuser * _START_OFFSET_MULT) % mean_ms if mean_ms > 0 else 0


def build_steps(vusers: list[int], step_seconds: int) -> list[Step]:
    """계단 목록을 시간축에 펼칩니다. VUser는 줄지 않는다 — 계단식 증가(#119 완료 조건)다."""
    if any(b <= a for a, b in zip(vusers, vusers[1:], strict=False)):
        raise ValueError(f"VUser 계단은 증가해야 한다: {vusers}")
    if vusers[-1] > MAX_VUSERS_CEILING:
        raise ValueError(f"VUser {vusers[-1]}이 상한 {MAX_VUSERS_CEILING}을 넘는다")
    if not 10 <= step_seconds <= MAX_STEP_SECONDS:
        raise ValueError(f"단계 길이는 10~{MAX_STEP_SECONDS}초다: {step_seconds}")
    return [
        Step(index=i, vusers=n, start_s=i * step_seconds, end_s=(i + 1) * step_seconds)
        for i, n in enumerate(vusers)
    ]


async def _vuser(
    number: int,
    client: httpx.AsyncClient,
    queries: list[str],
    think: tuple[int, int],
    origin: float,
    stop_at: float,
    records: list[RequestRecord],
) -> None:
    """VUser 하나 — 질의 `number mod N`부터 순차 순환하며 요청 · think time을 반복합니다.

    `think`는 `(평균 ms, 반폭 ms)`다.
    """
    mean_ms, jitter_ms = think
    index = number % len(queries)
    iteration = 0
    await asyncio.sleep(start_offset_ms(number, mean_ms) / 1000)
    while perf_counter() - origin < stop_at:
        query = queries[index]
        index = (index + 1) % len(queries)
        started = perf_counter()
        status = 0
        body: dict | None = None
        try:
            response = await client.post("/api/v1/recommendations", json={"query": query})
            status = response.status_code
            try:
                body = response.json()
            except ValueError:
                body = None
        except httpx.HTTPError:
            status = 0
        finished = perf_counter()
        records.append(
            RequestRecord(
                vuser=number,
                started_s=started - origin,
                finished_s=finished - origin,
                latency_ms=(finished - started) * 1000,
                status=status,
                label=classify(status, body),
            )
        )
        # think time은 응답 시간에 섞이지 않는다 — nGrinder 시나리오의 `@After`와 같다.
        remaining = stop_at - (perf_counter() - origin)
        if remaining <= 0:
            break
        await asyncio.sleep(min(think_ms(number, iteration, mean_ms, jitter_ms) / 1000, remaining))
        iteration += 1


async def run_load(
    steps: list[Step], queries: list[str], think: tuple[int, int]
) -> tuple[list[RequestRecord], list[Sample], list[tuple[float, str, str, str]], float]:
    """계단식으로 VUser를 늘리며 부하를 겁니다 — 회차의 측정 단계입니다.

    Returns:
        요청 기록 · 1초 표본 · 컨테이너 표본 · 발생기 자신이 쓴 CPU 초.
    """
    records: list[RequestRecord] = []
    samples: list[Sample] = []
    stop_at = steps[-1].end_s
    limits = httpx.Limits(
        max_connections=steps[-1].vusers + 8, max_keepalive_connections=steps[-1].vusers + 8
    )
    cpu_before = process_time()
    origin = perf_counter()
    docker_sampler = DockerStatsSampler(origin)
    docker_sampler.start()

    async with (
        httpx.AsyncClient(
            base_url=API_BASE, timeout=CLIENT_TIMEOUT_SECONDS, limits=limits
        ) as client,
        httpx.AsyncClient(base_url=API_BASE, timeout=5.0) as metrics_client,
    ):
        tasks: list[asyncio.Task] = []
        current = 0

        async def sampler() -> None:
            while perf_counter() - origin < stop_at:
                t_s = perf_counter() - origin
                try:
                    text = (await metrics_client.get("/actuator/prometheus")).text
                    samples.append(to_sample(text, t_s, current))
                except httpx.HTTPError:
                    samples.append(Sample(t_s, current, None, None, None, None, None))
                await asyncio.sleep(SAMPLE_INTERVAL_SECONDS)

        sampler_task = asyncio.create_task(sampler())
        for step in steps:
            delay = step.start_s - (perf_counter() - origin)
            if delay > 0:
                await asyncio.sleep(delay)
            for number in range(current, step.vusers):
                tasks.append(
                    asyncio.create_task(
                        _vuser(number, client, queries, think, origin, stop_at, records)
                    )
                )
            current = step.vusers
            print(f"  단계 {step.index + 1}/{len(steps)} — VUser {step.vusers}", flush=True)
        await asyncio.gather(*tasks)
        await sampler_task

    docker_sampler.stop_event.set()
    docker_sampler.join(timeout=10)
    return records, samples, docker_sampler.rows, process_time() - cpu_before


# ---- 요약 ----------------------------------------------------------------------------------


def percentile(values: list[float], q: float) -> float | None:
    """최근접 순위 분위수입니다. 표본이 없으면 `None`입니다."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(0, min(len(ordered) - 1, int(round(q / 100 * len(ordered))) - 1))
    return ordered[rank]


def summarize_step(
    step: Step,
    records: list[RequestRecord],
    samples: list[Sample],
    settle_s: float,
    think_s: float,
) -> dict[str, object]:
    """단계 하나를 요약합니다.

    집계는 과도 구간을 뺀 `[start + settle, end)`에 **완료된** 요청이다.
    """
    lo, hi = step.start_s + settle_s, step.end_s
    window = [r for r in records if lo <= r.finished_s < hi]
    duration = hi - lo
    labels: dict[str, int] = {}
    for record in window:
        labels[record.label] = labels.get(record.label, 0) + 1
    ok = [r.latency_ms for r in window if not is_error(r.label)]
    answered = [r.latency_ms for r in window if r.label in ("ANSWERED", "NO_EVIDENCE")]
    errors = sum(1 for r in window if is_error(r.label))
    step_samples = [s for s in samples if lo <= s.t_s < hi]

    def peak(attr: str) -> float | None:
        values = [getattr(s, attr) for s in step_samples if getattr(s, attr) is not None]
        return max(values) if values else None

    # 목표 TPS — 응답이 스텁 지연(1.1초)만큼 걸린다고 볼 때의 제시 요청률.
    # 달성 TPS와 나란히 둔다(계약 7절).
    target_tps = step.vusers / (think_s + 1.1)
    return {
        "step": step.index + 1,
        "vusers": step.vusers,
        "window_s": duration,
        "completed": len(window),
        "target_tps": round(target_tps, 1),
        "achieved_tps": round(len(window) / duration, 1) if duration else None,
        "error_rate": round(errors / len(window), 4) if window else None,
        "avg_ms": round(statistics.fmean(ok), 1) if ok else None,
        "p50_ms": _round(percentile(ok, 50)),
        "p95_ms": _round(percentile(ok, 95)),
        "p99_ms": _round(percentile(ok, 99)),
        "max_ms": _round(max(ok) if ok else None),
        "answered_avg_ms": round(statistics.fmean(answered), 1) if answered else None,
        "answered_p99_ms": _round(percentile(answered, 99)),
        "labels": labels,
        "peak_tomcat_busy": peak("tomcat_busy"),
        "peak_tomcat_current": peak("tomcat_current"),
        "peak_connections": peak("tomcat_connections"),
        "peak_pending": peak("pending"),
        "peak_queue_depth": peak("queue_depth"),
    }


def concurrency_by_step(
    steps: list[Step], records: list[RequestRecord], settle_s: float
) -> list[dict[str, float]]:
    """단계마다 **처리 중인 요청 수**를 0.1초 간격으로 세어 평균 · 최소 · 최대를 냅니다.

    최소가 0이면 VUser가 같은 박자로 묶여 서버가 노는 빈 구간이 있다는 뜻이다(#342, #335 2절).
    """
    starts = sorted(r.started_s for r in records)
    ends = sorted(r.finished_s for r in records)
    result: list[dict[str, float]] = []
    for step in steps:
        lo, hi = step.start_s + settle_s, step.end_s
        counts = []
        t = lo
        while t < hi:
            counts.append(bisect.bisect_right(starts, t) - bisect.bisect_right(ends, t))
            t += 0.1
        result.append(
            {
                "mean": round(statistics.fmean(counts), 1) if counts else 0.0,
                "min": min(counts) if counts else 0,
                "max": max(counts) if counts else 0,
            }
        )
    return result


def _round(value: float | None) -> float | None:
    return None if value is None else round(value, 1)


def container_cpu_by_step(
    steps: list[Step], rows: list[tuple[float, str, str, str]], settle_s: float
) -> list[dict[str, float]]:
    """단계마다 컨테이너별 평균 CPU%(docker stats, 코어 100% 기준 합산값)를 냅니다."""
    result: list[dict[str, float]] = []
    for step in steps:
        lo, hi = step.start_s + settle_s, step.end_s
        per: dict[str, list[float]] = {}
        for t_s, name, cpu, _mem in rows:
            if lo <= t_s < hi:
                try:
                    per.setdefault(name.removeprefix("compose-").removesuffix("-1"), []).append(
                        float(cpu)
                    )
                except ValueError:
                    continue
        result.append({name: round(statistics.fmean(v), 1) for name, v in per.items()})
    return result


def render_summary(
    *,
    round_key: str,
    arm: str,
    steps: list[Step],
    rows: list[dict[str, object]],
    cpu: list[dict[str, float]],
    concurrency: list[dict[str, float]],
    generator_cpu_s: float,
    settle_s: float,
    think_s: float,
    think_jitter_s: float,
    queries_sha: str,
) -> str:
    """단계 표를 마크다운으로 만듭니다.

    판정 절은 비워서 낸다 — 수치는 스크립트, 판정은 사람이다.
    """
    nl = "\n"
    total_s = steps[-1].end_s
    head = [
        f"# 예비 부하 — `{round_key}` (#119)",
        "",
        "> ⚠️ **예비 회차 원본이다. `K-1`~`K-3`에 올리지 않는다.**",
        "> 발생기와 대상이 한 호스트(로컬 PC · Docker Desktop)에 있어 응답시간 절대값은",
        "> 본 측정(#35)과 비교할 수 없다. 이 표가 답하는 것은",
        '> **어디가 먼저 차는가**뿐이다 (`SPEC.md` "측정 회차" 절).',
        "",
        "## 조건",
        "",
        "| 항목 | 값 |",
        "| --- | --- |",
        f"| arm | `{arm}` — `impl={ARM_IMPL[arm]}` |",
        f"| 환경변수 | `{json.dumps(ARM_ENV[arm], ensure_ascii=False)}` |",
        f"| VUser 계단 | {' → '.join(str(s.vusers) for s in steps)} · "
        f"단계당 {int(steps[0].end_s)}초 |",
        f"| think time | 평균 {think_s:g}초 · 균등 ±{think_jitter_s:g}초 (결정적 수열) · "
        f"첫 요청 시점 [0, {think_s:g}초)에 흩음 |",
        f"| 집계 | 단계 시작 후 {settle_s:g}초를 뺀 구간에 **완료된** 요청 |",
        f"| 질의 세트 SHA-256 | `{queries_sha}` |",
        f"| 발생기 CPU | {generator_cpu_s:.1f} CPU초 / {total_s:.0f}초 = "
        f"평균 {generator_cpu_s / total_s * 100:.0f}% (1코어 기준) |",
        "",
        "## 단계별 부하 결과",
        "",
        "`avg`·분위수는 에러를 뺀 값(저하 포함), "
        "`정상 avg`·`정상 p99`는 `ANSWERED`·`NO_EVIDENCE`만이다(계약 9절).",
        "",
        "| 단계 | VUser | 목표 TPS | 달성 TPS | 에러율 | avg | p50 | p95 | p99 | max "
        "| 정상 avg | 정상 p99 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in rows:
        head.append(
            f"| {r['step']} | {r['vusers']} | {r['target_tps']} | {r['achieved_tps']} | "
            f"{_pct(r['error_rate'])} | {r['avg_ms']} | {r['p50_ms']} | {r['p95_ms']} | "
            f"{r['p99_ms']} | "
            f"{r['max_ms']} | {r['answered_avg_ms']} | {r['answered_p99_ms']} |"
        )
    head += [
        "",
        "## 단계별 결과 분류 — 저하 사유별 (계약 9절)",
        "",
        "| 단계 | VUser | 완료 | " + " | ".join(f"`{label}`" for label in LABELS) + " | 기타 |",
        "| --- | --- | --- | " + " | ".join("---" for _ in LABELS) + " | --- |",
    ]
    for r in rows:
        labels: dict[str, int] = r["labels"]  # type: ignore[assignment]
        other = {k: v for k, v in labels.items() if k not in LABELS}
        head.append(
            f"| {r['step']} | {r['vusers']} | {r['completed']} | "
            + " | ".join(str(labels.get(label, 0)) for label in LABELS)
            + f" | {json.dumps(other, ensure_ascii=False) if other else 0} |"
        )
    head += [
        "",
        "## 단계별 측정 지점 최대값 (1초 표본)",
        "",
        "`대기 연결 ≈ 연결 − busy`다. Tomcat은 accept 대기열을 지표로 내지 않아 "
        "연결 수에서 일하는 스레드를 뺀 값으로 본다.",
        "",
        "| 단계 | VUser | Tomcat busy | Tomcat current | 연결 | 대기 연결(추정) "
        "| `pending` | 큐 깊이 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in rows:
        busy, conn = r["peak_tomcat_busy"], r["peak_connections"]
        waiting = None if busy is None or conn is None else max(0.0, conn - busy)  # type: ignore[operator]
        head.append(
            f"| {r['step']} | {r['vusers']} | {_num(busy)} | {_num(r['peak_tomcat_current'])} | "
            f"{_num(conn)} | {_num(waiting)} | {_num(r['peak_pending'])} | "
            f"{_num(r['peak_queue_depth'])} |"
        )
    head += [
        "",
        "## 단계별 동시 요청 (요청 원본 · 0.1초 표본)",
        "",
        "최소가 0이면 VUser가 같은 박자로 묶여 파도 사이에 서버가 논다(#342).",
        "",
        "| 단계 | VUser | 평균 | 최소 | 최대 |",
        "| --- | --- | --- | --- | --- |",
    ]
    for step, conc in zip(steps, concurrency, strict=True):
        head.append(
            f"| {step.index + 1} | {step.vusers} | {conc['mean']:g} | {conc['min']:g} | "
            f"{conc['max']:g} |"
        )
    names = sorted({name for step_cpu in cpu for name in step_cpu})
    head += [
        "",
        "## 단계별 컨테이너 CPU% (docker stats 평균 · 100% = 1코어)",
        "",
        "| 단계 | VUser | " + " | ".join(f"`{n}`" for n in names) + " |",
        "| --- | --- | " + " | ".join("---" for _ in names) + " |",
    ]
    for step, step_cpu in zip(steps, cpu, strict=True):
        head.append(
            f"| {step.index + 1} | {step.vusers} | "
            + " | ".join(str(step_cpu.get(n, "")) for n in names)
            + " |"
        )
    head += ["", "## 판정", "", "(사람이 적는다)", ""]
    return nl.join(head)


def _pct(value: object) -> str:
    return "" if value is None else f"{float(value) * 100:.2f}%"  # type: ignore[arg-type]


def _num(value: object) -> str:
    return "" if value is None else f"{float(value):g}"  # type: ignore[arg-type]


def write_raw(
    out_dir: Path,
    prefix: str,
    records: list[RequestRecord],
    samples: list[Sample],
    docker_rows: list[tuple[float, str, str, str]],
) -> None:
    """요청 · 1초 표본 · 컨테이너 표본을 CSV로 남깁니다 — 요약을 다시 계산할 수 있는 원본입니다."""
    with (out_dir / f"{prefix}-requests.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["vuser", "started_s", "finished_s", "latency_ms", "status", "label"])
        for r in sorted(records, key=lambda r: r.started_s):
            writer.writerow(
                [
                    r.vuser,
                    f"{r.started_s:.3f}",
                    f"{r.finished_s:.3f}",
                    f"{r.latency_ms:.1f}",
                    r.status,
                    r.label,
                ]
            )
    reasons = sorted({k for s in samples for k in s.degraded})
    with (out_dir / f"{prefix}-samples.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "t_s",
                "vusers",
                "tomcat_busy",
                "tomcat_current",
                "connections",
                "pending",
                "queue_depth",
            ]
            + [f"degraded_total:{r}" for r in reasons]
        )
        for s in samples:
            writer.writerow(
                [
                    f"{s.t_s:.1f}",
                    s.vusers,
                    s.tomcat_busy,
                    s.tomcat_current,
                    s.tomcat_connections,
                    s.pending,
                    s.queue_depth,
                ]
                + [s.degraded.get(r) for r in reasons]
            )
    with (out_dir / f"{prefix}-docker.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["t_s", "container", "cpu_percent", "mem_usage"])
        for row in docker_rows:
            writer.writerow([f"{row[0]:.1f}", *row[1:]])


# ---- 진입점 --------------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="예비 부하 회차 — 계단식 VUser로 병목의 위치를 찾는다 (#119)"
    )
    parser.add_argument(
        "--arm",
        required=True,
        choices=sorted(ARM_ENV),
        help="계약 3절의 arm. 예비 회차는 a · c 둘뿐이다",
    )
    parser.add_argument(
        "--steps", required=True, help="VUser 계단. 쉼표로 구분한 증가 수열 (예: 10,25,50,100)"
    )
    parser.add_argument("--step-seconds", type=int, default=60, help="단계 하나의 길이(초)")
    parser.add_argument(
        "--settle-seconds",
        type=float,
        default=DEFAULT_SETTLE_SECONDS,
        help="단계 시작 후 집계에서 뺄 과도 구간(초)",
    )
    parser.add_argument(
        "--think-ms", type=int, default=3000, help="think time 평균. 계약 4절의 3초가 기본이다"
    )
    parser.add_argument(
        "--think-jitter-ms",
        type=int,
        default=DEFAULT_THINK_JITTER_MS,
        help="think time 분산의 반폭. 계약 4절의 0.5초가 기본이다",
    )
    parser.add_argument("--queries", type=Path, default=DEFAULT_QUERY_FILE)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument(
        "--no-recreate",
        action="store_true",
        help="스택을 다시 세우지 않는다. 이미 arm 조건으로 떠 있을 때만",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        steps = build_steps([int(v) for v in args.steps.split(",")], args.step_seconds)
    except ValueError as error:
        print(f"[거부] {error}")
        return 2
    if args.settle_seconds >= args.step_seconds:
        print("[거부] 과도 구간이 단계 길이보다 길다")
        return 2
    if not 0 <= args.think_jitter_ms < args.think_ms:
        print("[거부] think time 반폭은 0 이상, 평균 미만이어야 한다")
        return 2

    round_key = f"{ARM_IMPL[args.arm]}-{args.arm}-vu{steps[-1].vusers}"
    raw = args.queries.read_bytes()
    queries = [line.strip() for line in raw.decode("utf-8").split("\n") if line.strip()]
    queries_sha = hashlib.sha256(raw).hexdigest()
    args.out_dir.mkdir(parents=True, exist_ok=True)

    if not args.no_recreate:
        print(f"스택 재기동 — arm {args.arm}")
        recreate_stack(args.arm)

    print(f"스냅샷(before) — {round_key}")
    if run_snapshot(round_key, "before", args.out_dir) != 0:
        print("[멈춤] 프리플라이트가 통과하지 못했다. 부하를 걸지 않는다.")
        return 3
    probe_label = probe_answered(queries[0])
    if probe_label != "ANSWERED":
        print(
            f"[멈춤] 부하 전 확인 요청이 {probe_label}로 끝났다. "
            "LLM 스텁 경로를 안 타는 회차다(계약 3절)."
        )
        return 3
    lookup = cache_lookup_enabled(httpx.get(f"{API_BASE}/actuator/prometheus", timeout=10).text)
    if lookup != "false":
        print(
            f"[멈춤] 캐시 조회가 꺼져 있지 않다(lookup_enabled={lookup}). "
            "계약 2절의 회차 조건이 아니다."
        )
        return 3

    total = int(steps[-1].end_s)
    print(
        f"부하 시작 — {len(steps)}단계 · 총 {total}초 · "
        f"started_at={datetime.now().isoformat(timespec='seconds')}"
    )
    records, samples, docker_rows, generator_cpu = asyncio.run(
        run_load(steps, queries, (args.think_ms, args.think_jitter_ms))
    )
    print(f"부하 종료 — 요청 {len(records)}건")

    # 대기 레지스트리가 비워질 때까지 기다린다(`wait-timeout` 5초 + 여유). 비지 않으면 누수다.
    sleep(8.0)
    run_snapshot(round_key, "after", args.out_dir)
    written = cache_writes_stored(httpx.get(f"{AI_BASE}/internal/metrics", timeout=10).text)
    if written:
        print(
            f"[경고] 부하 중 캐시 쓰기 {written:g}건 — 캐시 off 회차가 아니다(계약 2절). "
            "Chroma 부하에 upsert가 섞였다."
        )

    today = datetime.now().strftime("%y%m%d")
    prefix = f"{today}-prelim-{round_key}"
    write_raw(args.out_dir, prefix, records, samples, docker_rows)
    rows = [
        summarize_step(s, records, samples, args.settle_seconds, args.think_ms / 1000)
        for s in steps
    ]
    cpu = container_cpu_by_step(steps, docker_rows, args.settle_seconds)
    concurrency = concurrency_by_step(steps, records, args.settle_seconds)
    summary = render_summary(
        round_key=round_key,
        arm=args.arm,
        steps=steps,
        rows=rows,
        cpu=cpu,
        concurrency=concurrency,
        generator_cpu_s=generator_cpu,
        settle_s=args.settle_seconds,
        think_s=args.think_ms / 1000,
        think_jitter_s=args.think_jitter_ms / 1000,
        queries_sha=queries_sha,
    )
    summary_path = args.out_dir / f"{prefix}.md"
    summary_path.write_text(summary, encoding="utf-8", newline="\n")
    (args.out_dir / f"{prefix}-steps.json").write_text(
        json.dumps(
            {
                "round_key": round_key,
                "recorded_at": time(),
                "steps": rows,
                "container_cpu": cpu,
                "concurrency": concurrency,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
        newline="\n",
    )
    print(f"저장: {summary_path}")
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
