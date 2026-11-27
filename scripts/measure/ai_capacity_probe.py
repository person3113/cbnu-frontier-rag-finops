"""
이 스크립트는 측정 계층에서 **AI 호출 경로의 처리 상한이 어디서 새는지를 가릅니다** (#335).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): AI 서버 `/internal/recommend` · `/internal/metrics` ·
                메인 서버 `/api/v1/recommendations` · `docker stats`
워크플로우 단계: [동시성 계단 × 대상(ai | api) · 닫힌 루프] -> 단계별 요약 -> 구간 분해 ->
                `_docs/reports/raw/`

BUSINESS: **답하려는 질문은 하나다 — AI 직접(약 60 TPS)과 Spring 경유(약 34 TPS)가 왜
          갈리나**(#119 5절). 그래서 부하 모양을 예비 회차(think time 3초 · 계단식 VUser)와
          다르게 **닫힌 루프(think time 0)**로 둔다. 동시성 N이 곧 대상에 걸린 동시 요청 수라,
          두 대상을 같은 N에서 나란히 놓으면 차이가 곧 "한 홉"의 값이 된다.

BUSINESS: **시간을 세 구간으로 쪼갠다.** 클라이언트가 잰 왕복 · AI 서버 히스토그램이 잰
          핸들러 안 시간(`recommendation_duration_seconds` 증분) · 응답 `meta`의 검색·LLM 시간
          (ai 대상만). "왕복 − 핸들러"가 크면 AI 서버 **앞**(이벤트 루프 · 연결 · Spring ·
          발생기)이, 검색 시간이 크면 Chroma · `to_thread` 풀이 원인이다.

NOTE: #119에서 이 진단을 커밋하지 않은 스크립트로 돌렸고, 그 값을 다시 재현할 수단이 남지 않았다.
      이번에는 스크립트째 남긴다.

NOTE: **동시성 상한이 코드에 박혀 있다**(`MAX_CONCURRENCY_CEILING`). LLM · 임베딩이 스텁이라
      0원이지만, 상한 없이 도는 측정 스크립트를 만들지 않는다(`AGENTS.md` 3절).
      스택 조건(스텁 · 캐시 off · `RETRIEVAL_MAX_DISTANCE=2.0`)은 이 스크립트가 세우지 않는다 —
      부르는 쪽이 compose로 세우고, 요약 머리에 AI 서버 설정 지표를 그대로 싣는다.

실행 방법 (저장소 루트에서):

    PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/ai_capacity_probe.py \
        --target ai --concurrency 10,40,80,160 --seconds 30 --procs 4 --label local-ai
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import subprocess
import sys
import threading
import uuid
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter, process_time, sleep, time

import httpx

_REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
DEFAULT_QUERY_FILE = Path(__file__).resolve().parent / "queries" / "load-queries.txt"

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(`AGENTS.md` 3절). 예비 회차의 AI 쪽 동시 요청이
#           최대 약 200(Tomcat `maxThreads`)이었으므로 그 두 배까지만 연다.
MAX_CONCURRENCY_CEILING = 400
MAX_LEVEL_SECONDS = 180

# 단계 시작 직후 연결 수립 몰림을 집계에서 뺀다. 부하는 멈추지 않는다.
SETTLE_SECONDS = 5.0

# 서버 예산(`ai-request-timeout` 4s · `wait-timeout` 5s)보다 넉넉해야 서버가 접은 것과
# 클라이언트가 끊은 것이 섞이지 않는다.
CLIENT_TIMEOUT_SECONDS = 30.0

# AI 직접 호출의 만료 시각 여유. 이 스크립트가 재려는 것은 처리 상한이지 만료 폐기가 아니다.
EXPIRES_IN_SECONDS = 60

_TARGET_PATHS = {"ai": "/internal/recommend", "api": "/api/v1/recommendations"}
_DURATION_METRIC = "recommendation_duration_seconds"
_CONFIG_PREFIXES = (
    "recommendation_llm_config_info",
    "recommendation_embedding_config_info",
    "recommendation_cache_config_info",
)


class DockerStatsSampler(threading.Thread):
    """컨테이너별 CPU를 주기적으로 뜹니다. 한 호스트라 "누가 CPU를 먹었나"가 해석 조건입니다."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.rows: list[tuple[float, str, float]] = []
        self.stop_event = threading.Event()

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                result = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
            except FileNotFoundError:
                # 인스턴스에서는 이 프로브가 일회성 컨테이너 안에서 돌아 `docker`가 없다.
                # 컨테이너 CPU는 바깥 에이전트(`ai-capacity-agent.sh`)가 따로 뜬다.
                return
            now = perf_counter()
            for line in result.stdout.splitlines():
                name, _, cpu = line.partition("|")
                try:
                    self.rows.append((now, name, float(cpu.rstrip("%"))))
                except ValueError:
                    continue
            self.stop_event.wait(3.0)

    def mean_between(self, lo: float, hi: float) -> dict[str, float]:
        grouped: dict[str, list[float]] = {}
        for t, name, cpu in self.rows:
            if lo <= t < hi:
                grouped.setdefault(name, []).append(cpu)
        return {name: round(statistics.fmean(v), 1) for name, v in sorted(grouped.items())}


def histogram_totals(text: str) -> tuple[float, float]:
    """AI 서버 처리시간 히스토그램의 (합, 건수)를 읽습니다. 단계 전후 차이가 그 단계의 값입니다."""
    total = count = 0.0
    for line in text.splitlines():
        if line.startswith(f"{_DURATION_METRIC}_sum"):
            total = float(line.rpartition(" ")[2])
        elif line.startswith(f"{_DURATION_METRIC}_count"):
            count = float(line.rpartition(" ")[2])
    return total, count


def config_lines(text: str) -> list[str]:
    """회차 조건을 증명하는 설정 지표 줄만 뽑습니다 — 요약 머리에 그대로 싣습니다."""
    return [line for line in text.splitlines() if line.startswith(_CONFIG_PREFIXES)]


def percentile(values: list[float], q: float) -> float | None:
    """최근접 순위 분위수입니다. `preliminary_load.py`와 같은 정의입니다."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(0, min(len(ordered) - 1, int(round(q / 100 * len(ordered))) - 1))
    return round(ordered[rank], 1)


def label_of(status: int, body: dict | None) -> str:
    """계약 9절 분류를 줄여 씁니다 — `200` + `DEGRADED`는 사유까지 남깁니다."""
    if status == 0:
        return "TRANSPORT_ERROR"
    if status != 200:
        return f"HTTP_{status}"
    outcome = (body or {}).get("outcome")
    if outcome == "DEGRADED":
        return f"DEGRADED:{(body or {}).get('degradedReason') or 'UNKNOWN'}"
    return outcome if isinstance(outcome, str) else "UNPARSED"


async def _worker(
    number: int,
    target: str,
    client: httpx.AsyncClient,
    queries: list[str],
    stop_at: float,
    records: list[dict],
) -> None:
    """닫힌 루프 하나 — 응답을 받자마자 다음 질의를 보냅니다.

    NOTE: 시각은 `time()`(벽시계)이다. 발생기가 여러 프로세스로 갈리므로 프로세스 사이에서
          같은 축이어야 창(window)을 하나로 자를 수 있다.
    """
    index = number % len(queries)
    while time() < stop_at:
        query = queries[index]
        index = (index + 1) % len(queries)
        if target == "ai":
            payload = {
                "correlationId": str(uuid.uuid4()),
                "query": query,
                "expiresAt": (
                    datetime.now(UTC) + timedelta(seconds=EXPIRES_IN_SECONDS)
                ).isoformat(),
            }
        else:
            payload = {"query": query}
        started = time()
        status, body = 0, None
        try:
            response = await client.post(_TARGET_PATHS[target], json=payload)
            status = response.status_code
            try:
                body = response.json()
            except ValueError:
                body = None
        except httpx.HTTPError:
            status = 0
        finished = time()
        meta = (body or {}).get("meta") or {}
        records.append(
            {
                "finished": finished,
                "latency_ms": (finished - started) * 1000,
                "label": label_of(status, body),
                "search_ms": meta.get("searchLatencyMs"),
                "llm_ms": meta.get("llmLatencyMs"),
            }
        )


def _drive(job: tuple[str, str, list[int], float, list[str]]) -> tuple[list[dict], float]:
    """발생기 프로세스 하나 — 맡은 워커 번호들을 `stop_at`까지 돌립니다.

    BUSINESS: **발생기를 여러 프로세스로 가르는 이유다.** 단일 프로세스 httpx로 잰 첫 측정에서
              동시성 240일 때 AI CPU는 남는데 "핸들러 밖" 시간만 3.7초로 컸다 — 발생기 자신의
              대기가 섞였을 수 있어, 프로세스를 나누고 발생기 CPU를 같이 적는다(#335).

    Returns:
        요청 기록과 이 프로세스가 쓴 CPU 초.
    """
    target, base_url, numbers, stop_at, queries = job

    async def run() -> list[dict]:
        records: list[dict] = []
        size = len(numbers) + 4
        limits = httpx.Limits(max_connections=size, max_keepalive_connections=size)
        async with httpx.AsyncClient(
            base_url=base_url, timeout=CLIENT_TIMEOUT_SECONDS, limits=limits
        ) as client:
            await asyncio.gather(
                *(_worker(n, target, client, queries, stop_at, records) for n in numbers)
            )
        return records

    cpu_before = process_time()
    records = asyncio.run(run())
    return records, process_time() - cpu_before


def run_level(
    target: str,
    base_url: str,
    ai_base: str,
    concurrency: int,
    seconds: int,
    procs: int,
    queries: list[str],
    stats: DockerStatsSampler,
) -> dict[str, object]:
    """동시성 한 단계를 `procs`개 발생기 프로세스로 나눠 돌리고 요약을 돌려줍니다."""
    origin = time()
    window_lo = origin + SETTLE_SECONDS
    window_hi = origin + seconds
    jobs = [
        (target, base_url, list(range(p, concurrency, procs)), window_hi, queries)
        for p in range(min(procs, concurrency))
    ]
    with ProcessPoolExecutor(max_workers=len(jobs)) as pool:
        futures = [pool.submit(_drive, job) for job in jobs]
        sleep(max(0.0, window_lo - time()))
        # NOTE: 핸들러 시간은 창 안에서 **완료된** 요청의 합이라 클라이언트 쪽 창과 정확히 겹치지는
        #       않는다. 닫힌 루프 정상 상태에서는 평균이 같게 나온다 — 단계 평균으로만 쓴다.
        #       uvicorn 워커가 둘 이상이면 스크레이프가 그중 하나만 보므로 이 열은 표본값이다.
        before = histogram_totals(httpx.get(f"{ai_base}/internal/metrics", timeout=10.0).text)
        sleep(max(0.0, window_hi - time()))
        after = histogram_totals(httpx.get(f"{ai_base}/internal/metrics", timeout=10.0).text)
        results = [future.result() for future in futures]
    records = [record for chunk, _ in results for record in chunk]
    generator_cpu_s = sum(cpu for _, cpu in results)
    perf_lo, perf_hi = _to_perf(window_lo), _to_perf(window_hi)

    window = [r for r in records if window_lo <= r["finished"] < window_hi]
    duration = window_hi - window_lo
    labels: dict[str, int] = {}
    for record in window:
        labels[record["label"]] = labels.get(record["label"], 0) + 1
    latencies = [r["latency_ms"] for r in window]
    searches = [r["search_ms"] for r in window if r["search_ms"] is not None]
    llms = [r["llm_ms"] for r in window if r["llm_ms"] is not None]
    handled = after[1] - before[1]
    handler_mean_ms = (after[0] - before[0]) / handled * 1000 if handled else None
    client_mean_ms = statistics.fmean(latencies) if latencies else None

    return {
        "target": target,
        "concurrency": concurrency,
        "window_s": round(duration, 1),
        "completed": len(window),
        "tps": round(len(window) / duration, 1),
        "labels": labels,
        "client_mean_ms": _round(client_mean_ms),
        "p50_ms": percentile(latencies, 50),
        "p95_ms": percentile(latencies, 95),
        "p99_ms": percentile(latencies, 99),
        "ai_handled": int(handled),
        "ai_handler_mean_ms": _round(handler_mean_ms),
        # 왕복 − 핸들러: AI 서버 **앞**에서 쓴 시간(연결 · 이벤트 루프 대기 · Spring).
        "outside_handler_ms": _round(
            client_mean_ms - handler_mean_ms
            if client_mean_ms is not None and handler_mean_ms is not None
            else None
        ),
        "search_mean_ms": _round(statistics.fmean(searches) if searches else None),
        "search_p95_ms": percentile(searches, 95),
        "llm_mean_ms": _round(statistics.fmean(llms) if llms else None),
        "cpu_mean_pct": stats.mean_between(perf_lo, perf_hi),
        # 발생기 CPU(코어 수 환산). 1.0에 가까운 프로세스가 있으면 그 단계는 발생기를 잰 것이다.
        "generator_cores": round(generator_cpu_s / seconds, 2),
        "generator_procs": len(jobs),
    }


def _to_perf(wall: float) -> float:
    """벽시계 시각을 `docker stats` 표본의 축(`perf_counter`)으로 옮깁니다."""
    return perf_counter() - (time() - wall)


def _round(value: float | None) -> float | None:
    return round(value, 1) if value is not None else None


def render_markdown(meta: dict[str, object], levels: list[dict[str, object]]) -> str:
    """단계 요약을 표 하나로 옮깁니다. 해석은 리포트가 하고 여기는 숫자만 둡니다."""
    lines = [
        f"# AI 경로 처리 상한 프로브 — {meta['label']} (#335)",
        "",
        f"- 시각: {meta['started_at']} · 대상: `{meta['target']}` · 닫힌 루프(think time 0) · "
        f"단계 {meta['seconds']}초(앞 {SETTLE_SECONDS:.0f}초 집계 제외) · "
        f"발생기 {meta['procs']}프로세스",
        "- AI 서버 설정 지표:",
        "",
        "```",
        *meta["config"],
        "```",
        "",
        "| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 "
        "| 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |",
        "|" + " --- |" * 14,
    ]
    for level in levels:
        labels = " · ".join(f"{k} {v}" for k, v in sorted(level["labels"].items()))
        cpu = " · ".join(
            f"{name.removeprefix('compose-').removesuffix('-1')} {pct}%"
            for name, pct in level["cpu_mean_pct"].items()
            if pct >= 1.0
        )
        lines.append(
            f"| {level['concurrency']} | {level['tps']} | {level['client_mean_ms']} "
            f"| {level['p50_ms']} | {level['p95_ms']} | {level['p99_ms']} "
            f"| {level['ai_handler_mean_ms']} | {level['outside_handler_ms']} "
            f"| {level['search_mean_ms']} | {level['search_p95_ms']} "
            f"| {level['llm_mean_ms']} | {labels} | {cpu} "
            f"| {level['generator_cores']} ({level['generator_procs']}프로세스) |"
        )
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="AI 호출 경로 처리 상한 프로브 (#335)")
    parser.add_argument("--target", choices=sorted(_TARGET_PATHS), required=True)
    parser.add_argument("--concurrency", default="10,40,80,160", help="쉼표로 구분한 동시성 계단")
    parser.add_argument("--seconds", type=int, default=30, help="단계 하나의 길이(초)")
    parser.add_argument(
        "--procs", type=int, default=4, help="발생기 프로세스 수 — 동시성을 이 수로 나눠 건다"
    )
    parser.add_argument("--label", required=True, help="출력 파일 이름에 붙일 회차 이름")
    parser.add_argument("--ai-base", default="http://localhost:8000")
    parser.add_argument("--api-base", default="http://localhost:8080")
    parser.add_argument("--queries", type=Path, default=DEFAULT_QUERY_FILE)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    levels_in = [int(v) for v in args.concurrency.split(",") if v.strip()]
    if not levels_in or max(levels_in) > MAX_CONCURRENCY_CEILING or min(levels_in) < 1:
        raise SystemExit(f"동시성은 1~{MAX_CONCURRENCY_CEILING}이다: {levels_in}")
    if not 10 <= args.seconds <= MAX_LEVEL_SECONDS:
        raise SystemExit(f"단계 길이는 10~{MAX_LEVEL_SECONDS}초다: {args.seconds}")

    queries = [q for q in args.queries.read_text(encoding="utf-8").splitlines() if q.strip()]
    base_url = args.ai_base if args.target == "ai" else args.api_base
    config = config_lines(httpx.get(f"{args.ai_base}/internal/metrics", timeout=10.0).text)
    started_at = datetime.now().astimezone().isoformat(timespec="seconds")

    stats = DockerStatsSampler()
    stats.start()
    levels: list[dict[str, object]] = []
    for concurrency in levels_in:
        print(f"  {args.target} · 동시성 {concurrency} · {args.seconds}초", flush=True)
        level = run_level(
            args.target,
            base_url,
            args.ai_base,
            concurrency,
            args.seconds,
            args.procs,
            queries,
            stats,
        )
        print(
            f"    TPS {level['tps']} · 왕복 {level['client_mean_ms']}ms · 핸들러 "
            f"{level['ai_handler_mean_ms']}ms · 검색 {level['search_mean_ms']}ms · 발생기 "
            f"{level['generator_cores']}코어 · {level['labels']}",
            flush=True,
        )
        levels.append(level)
    stats.stop_event.set()

    meta = {
        "label": args.label,
        "target": args.target,
        "seconds": args.seconds,
        "procs": args.procs,
        "started_at": started_at,
        "config": config,
    }
    stem = f"{datetime.now():%y%m%d}-ai-capacity-{args.label}"
    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / f"{stem}.json").write_text(
        json.dumps({"meta": meta, "levels": levels}, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (args.out_dir / f"{stem}.md").write_text(render_markdown(meta, levels), encoding="utf-8")
    print(f"  → {args.out_dir / stem}.md")
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
