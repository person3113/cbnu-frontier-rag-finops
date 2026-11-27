"""
이 모듈은 진단 회차(`obs1`)에서 별도 관측 인스턴스(`obs`)의 Prometheus 5초 시계열을 추출하고,
발생기 전수 집계(`census`) 및 호스트 자원 표본과의 UTC epoch 시간축 정합을 검증합니다 (#416).

상위(호출자): 사람 또는 진단 회차 오케스트레이션 (`stop-obs.ps1` 실행 전 호출)
하위(협력 모듈): Prometheus HTTP API (`/api/v1/query_range`, `/api/v1/targets`),
                 `_docs/reports/raw/` 아래 nGrinder · exact · 에이전트 CSV 원본
워크플로우 단계: 진단 회차(`obs1`) 완료 -> SSM 포트포워딩(`19090 -> obs:9090`) ->
                 [시계열 추출 · 정합 검증] -> `stop-obs.ps1` -> 리포트 집계

BUSINESS: **`obs` 인스턴스는 `stop-obs.ps1`로 내리는 순간 루트 볼륨과 함께 TSDB가 사라진다**
          (ADR-039 결정 2). 회차 전·후 텍스트 스냅샷(`metrics-api`, `metrics-ai`)만으로는
          870초 동안 어느 시점에 큐 적체 · AI in-flight · 힙 · 스레드가 먼저 차올랐는지
          복원할 수 없으므로, 내리기 전에 5초 시계열을 JSON 원본으로 고정한다.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

_MEASURE_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _MEASURE_DIR.parents[1]
DEFAULT_RAW_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
DEFAULT_PROM_URL = "http://localhost:19090"
DEFAULT_STEP_SEC = 5
DEFAULT_PAD_SEC = 60
WINDOW_START_OFFSET_SEC = 390
WINDOW_END_OFFSET_SEC = 870

# ADR-039 3절 · #416 완료 조건이 요구하는 핵심 시계열 쿼리 목록.
# `queue_depth`는 `impl=inmemory`에서 큐 대기 길이, `impl=kafka`에서 파티션별 records-lag 합이다
# (`RecommendationKafkaConsumer`가 스크레이프 시점에 합산해 같은 이름으로 노출한다).
PROM_QUERIES: dict[str, str] = {
    "up": "up",
    "scrape_sample_timestamp": "timestamp(up)",
    "scrape_duration_seconds": "scrape_duration_seconds",
    "scrape_samples_scraped": "scrape_samples_scraped",
    "api_process_cpu": 'process_cpu_usage{job="app"}',
    "api_system_cpu": 'system_cpu_usage{job="app"}',
    "api_heap_used_bytes": 'sum(jvm_memory_used_bytes{job="app",area="heap"})',
    "api_heap_max_bytes": 'sum(jvm_memory_max_bytes{job="app",area="heap"})',
    "api_nonheap_used_bytes": 'sum(jvm_memory_used_bytes{job="app",area="nonheap"})',
    "api_gc_pause_rate": 'sum(rate(jvm_gc_pause_seconds_sum{job="app"}[30s]))',
    "api_gc_pause_count": 'sum(jvm_gc_pause_seconds_count{job="app"})',
    "api_gc_pause_sum": 'sum(jvm_gc_pause_seconds_sum{job="app"})',
    "api_gc_pause_max": 'max(jvm_gc_pause_seconds_max{job="app"})',
    "tomcat_threads_busy": 'tomcat_threads_busy_threads{job="app",name=~".*-8080"}',
    "tomcat_threads_current": 'tomcat_threads_current_threads{job="app",name=~".*-8080"}',
    "tomcat_threads_max": 'tomcat_threads_config_max_threads{job="app",name=~".*-8080"}',
    "tomcat_connections_current": (
        'tomcat_connections_current_connections{job="app",name=~".*-8080"}'
    ),
    "hikari_active": 'hikaricp_connections_active{job="app"}',
    "hikari_pending": 'hikaricp_connections_pending{job="app"}',
    "recommendation_pending": 'recommendation_pending{job="app"}',
    "queue_depth": 'recommendation_queue_depth{job="app"}',
    "queue_active": 'recommendation_queue_active{job="app"}',
    "queue_wait_count": 'recommendation_queue_wait_seconds_count{job="app"}',
    "queue_wait_sum": 'recommendation_queue_wait_seconds_sum{job="app"}',
    "queue_wait_rate_sec": (
        'rate(recommendation_queue_wait_seconds_sum{job="app"}[30s]) / '
        'clamp_min(rate(recommendation_queue_wait_seconds_count{job="app"}[30s]), 1e-9)'
    ),
    "queue_process_count": 'recommendation_queue_process_seconds_count{job="app"}',
    "queue_process_sum": 'recommendation_queue_process_seconds_sum{job="app"}',
    "queue_process_rate_sec": (
        'rate(recommendation_queue_process_seconds_sum{job="app"}[30s]) / '
        'clamp_min(rate(recommendation_queue_process_seconds_count{job="app"}[30s]), 1e-9)'
    ),
    "queue_expired_total": 'recommendation_queue_expired_total{job="app"}',
    "wait_timeout_total": 'recommendation_wait_timeout_total{job="app"}',
    "degraded_total": 'recommendation_degraded_total{job="app"}',
    "api_ai_circuit_state": 'recommendation_ai_circuit_state{job="app"}',
    "api_ai_call_failure": 'recommendation_ai_call_total{job="app",outcome="failure"}',
    "api_ai_call_short_circuited": (
        'recommendation_ai_call_total{job="app",outcome="short_circuited"}'
    ),
    "api_ai_circuit_open": 'recommendation_ai_circuit_transition_total{job="app",to="open"}',
    "ai_inflight": 'recommendation_inflight{job="ai"}',
    "ai_duration_count": 'recommendation_duration_seconds_count{job="ai"}',
    "ai_outcome_total": 'recommendation_outcome_total{job="ai"}',
    "ai_duration_sum": 'recommendation_duration_seconds_sum{job="ai"}',
    "ai_duration_p95_sec": (
        "histogram_quantile(0.95, sum by (le, outcome) "
        '(rate(recommendation_duration_seconds_bucket{job="ai"}[30s])))'
    ),
    "ai_rss_bytes": 'process_resident_memory_bytes{job="ai"}',
    "ai_cpu_cores": 'rate(process_cpu_seconds_total{job="ai"}[30s])',
}

REQUIRED_WINDOW_SERIES: tuple[str, ...] = (
    "up",
    "api_process_cpu",
    "api_heap_used_bytes",
    "tomcat_threads_busy",
    "recommendation_pending",
    "queue_depth",
    "queue_active",
    "ai_inflight",
)


def _http_json(url: str, *, timeout: float = 15.0) -> dict:
    with urllib.request.urlopen(url, timeout=timeout) as response:  # noqa: S310
        return json.loads(response.read().decode("utf-8"))


def query_range(prom_url: str, expr: str, *, start: int, end: int, step: int) -> list[dict]:
    """Prometheus `/api/v1/query_range`를 호출해 시계열 목록을 돌려줍니다."""
    params = urllib.parse.urlencode(
        {"query": expr, "start": str(start), "end": str(end), "step": f"{step}s"}
    )
    payload = _http_json(f"{prom_url.rstrip('/')}/api/v1/query_range?{params}")
    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query_range 실패 ({expr}): {payload}")
    result = payload.get("data", {}).get("result", [])
    series_list: list[dict] = []
    for item in result:
        values = [[int(float(ts)), float(val)] for ts, val in item.get("values", [])]
        series_list.append({"metric": item.get("metric", {}), "values": values})
    return series_list


def fetch_targets(prom_url: str) -> list[dict]:
    """스크레이프 대상의 상태와 최근 스크레이프 소요 시간을 읽습니다."""
    payload = _http_json(f"{prom_url.rstrip('/')}/api/v1/targets")
    active = payload.get("data", {}).get("activeTargets", [])
    return [
        {
            "job": target.get("labels", {}).get("job"),
            "instance": target.get("labels", {}).get("instance"),
            "scrapeUrl": target.get("scrapeUrl"),
            "health": target.get("health"),
            "lastError": target.get("lastError"),
            "lastScrape": target.get("lastScrape"),
            "lastScrapeDuration": target.get("lastScrapeDuration"),
            "scrapeInterval": target.get("scrapeInterval"),
            "scrapeTimeout": target.get("scrapeTimeout"),
        }
        for target in active
    ]


def round_epoch_bounds(ngrinder_path: Path) -> tuple[int, int]:
    """`<stamp>-ngrinder-<roundKey>.json`에서 회차 시작·종료 UTC epoch(초)를 꺼냅니다."""
    data = json.loads(ngrinder_path.read_text(encoding="utf-8"))
    result = data.get("result", {})
    start_ms = int(result["startTime"])
    end_ms = int(result.get("finishTime") or result["endTime"])
    return start_ms // 1000, end_ms // 1000


def _csv_epoch_bounds(path: Path) -> tuple[int, int, int] | None:
    """에이전트 CSV(`epoch` · `epoch_sec`, `|` · `,`)의 최소·최대 시각과 표본 수를 돌려줍니다."""
    if not path.exists():
        return None
    epochs: list[int] = []
    with path.open(encoding="utf-8") as handle:
        first_line = handle.readline()
        if not first_line:
            return None
        delimiter = "|" if "|" in first_line else ","
        handle.seek(0)
        reader = csv.DictReader(handle, delimiter=delimiter)
        for row in reader:
            raw_ts = row.get("epoch") or row.get("epoch_sec")
            if raw_ts and raw_ts.isdigit():
                epochs.append(int(raw_ts))
    if not epochs:
        return None
    return min(epochs), max(epochs), len(epochs)


def _agent_csv_paths(
    raw_dir: Path, date_prefix: str, issue: int, round_key: str
) -> dict[str, Path]:
    label = f"i{issue}-{round_key}"
    host_dir = raw_dir / f"{date_prefix}-ai-capacity-{label}"
    return {
        "docker.csv": host_dir / f"{label}-docker.csv",
        "host.csv": host_dir / f"{label}-host.csv",
        "ai-docker.csv": host_dir / "ai" / f"{label}-ai-docker.csv",
        "ai-host.csv": host_dir / "ai" / f"{label}-ai-host.csv",
    }


def _check_exact_census(
    raw_dir: Path, date_prefix: str, round_key: str, win_start: int, win_end: int
) -> tuple[str | None, int]:
    """`<stamp>-exact-<roundKey>.json`에서 전수 집계(`census`) 여부와 프로세스 수를 판정합니다."""
    exact_path = raw_dir / f"{date_prefix}-exact-{round_key}.json"
    if not exact_path.exists():
        return None, 0
    exact = json.loads(exact_path.read_text(encoding="utf-8"))
    if isinstance(exact, dict):
        return exact.get("coverage"), len(exact.get("sources") or exact.get("processes") or [])
    ngrinder_path = raw_dir / f"{date_prefix}-ngrinder-{round_key}.json"
    meta = (
        json.loads(ngrinder_path.read_text(encoding="utf-8")).get("result", {})
        if ngrinder_path.exists()
        else {}
    )
    sys.path.insert(0, str(_MEASURE_DIR))
    import ngrinder_round  # noqa: PLC0415

    summary = ngrinder_round.summarize_exact(exact, meta, round_key, (win_start, win_end))
    return summary.get("coverage"), len(summary.get("processes", []))


def verify_round_observability(
    *,
    raw_dir: Path,
    date_prefix: str,
    issue: int,
    round_key: str,
    prom_record: dict,
) -> list[str]:
    """`#416` 완료 조건 5번째 줄(발생기 10개 프로세스 + 시간축 정합)을 검증합니다."""
    problems: list[str] = []
    win_start = int(prom_record["window"]["startEpochSec"])
    win_end = int(prom_record["window"]["endEpochSec"])

    coverage, sources = _check_exact_census(raw_dir, date_prefix, round_key, win_start, win_end)
    if coverage is None:
        problems.append(f"exact 원본 없음: {date_prefix}-exact-{round_key}.json")
    elif coverage != "census" or sources != 10:
        problems.append(f"발생기 전수 집계 불일치: coverage={coverage}, sources={sources}")

    series_map: dict[str, dict] = prom_record.get("queries", {})
    for key in REQUIRED_WINDOW_SERIES:
        if round_key.startswith(("dx-blocking-", "blocking-")) and key in {
            "queue_depth",
            "queue_active",
        }:
            continue
        entry = series_map.get(key, {})
        series_list = entry.get("series", [])
        in_win = sum(
            1
            for s in series_list
            for ts, _ in s.get("values", [])
            if win_start <= int(ts) <= win_end
        )
        if in_win == 0:
            problems.append(
                f"집계 구간[{win_start}, {win_end}]에 Prometheus 시계열 비어 있음: {key}"
            )

    for suffix, csv_path in _agent_csv_paths(raw_dir, date_prefix, issue, round_key).items():
        bounds = _csv_epoch_bounds(csv_path)
        if bounds is None:
            problems.append(f"호스트 에이전트 시계열 없음/비어 있음: {suffix} ({csv_path.name})")
            continue
        min_ts, max_ts, count = bounds
        if min_ts > win_start or max_ts < win_end:
            problems.append(
                f"{csv_path.name} 시간축이 집계 구간[{win_start}, {win_end}]을 덮지 못함: "
                f"[{min_ts}, {max_ts}] ({count}표본)"
            )
    return problems


def fetch_queries(prom_url: str, *, start: int, end: int, step: int) -> dict:
    """부하 종료 후 독립적인 TSDB 읽기만 네 개씩 묶어 수신 시간을 줄입니다."""

    def fetch(item):
        name, expr = item
        return name, {
            "expr": expr,
            "series": query_range(prom_url, expr, start=start, end=end, step=step),
        }

    with ThreadPoolExecutor(max_workers=4) as workers:
        return dict(workers.map(fetch, PROM_QUERIES.items()))


def arrival_observation_problems(record: dict, *, virtual: bool = False) -> list[str]:
    """종료 후 회복으로 가려진180초 수집 단절과 필수 지표 누락을 찾습니다."""
    start = record["window"]["startEpochSec"]
    end = record["window"]["endEpochSec"]
    if end <= start:
        raise ValueError("관측 구간이 비었다")
    problems = []
    queries = record.get("queries", {})

    def points(metric, job=None):
        return sorted(
            (float(epoch), float(value))
            for series in queries.get(metric, {}).get("series", [])
            if job is None or series.get("metric", {}).get("job") == job
            for epoch, value in series.get("values", [])
            if start <= float(epoch) < end and math.isfinite(float(value))
        )

    for job in ("app", "ai", "prometheus"):
        samples = points("up", job)
        if not samples:
            problems.append(f"{job}: up 시계열 없음")
            continue
        boundaries = [start, *(epoch for epoch, _ in samples), end]
        if any(b - a >= 180 for a, b in zip(boundaries, boundaries[1:], strict=False)):
            problems.append(f"{job}: 수집 간격180초 이상")
        down_since = None
        for epoch, value in [*samples, (end, 1)]:
            if value != 1 and down_since is None:
                down_since = epoch
            elif value == 1 and down_since is not None:
                if epoch - down_since >= 180:
                    problems.append(f"{job}: up=0 지속180초 이상")
                down_since = None
        timestamps = points("scrape_sample_timestamp", job)
        if not timestamps or any(epoch - sampled >= 180 for epoch, sampled in timestamps):
            problems.append(f"{job}: 실제 scrape 시각 누락/180초 지연")
    required = ["api_process_cpu", "api_heap_used_bytes", "ai_inflight", "ai_cpu_cores"]
    if not virtual:
        required += ["tomcat_threads_busy", "tomcat_threads_current", "tomcat_threads_max"]
    for metric in required:
        if not points(metric):
            problems.append(f"필수 지표 없음:{metric}")
    return problems


def export_command(args: argparse.Namespace) -> int:
    raw_dir: Path = args.raw_dir
    ngrinder_path = raw_dir / f"{args.date}-ngrinder-{args.round_key}.json"
    if not ngrinder_path.exists():
        print(f"[거부] nGrinder 요약 파일이 없다: {ngrinder_path}")
        return 2

    start_sec, end_sec = round_epoch_bounds(ngrinder_path)
    win_start = start_sec + WINDOW_START_OFFSET_SEC
    win_end = min(end_sec, start_sec + WINDOW_END_OFFSET_SEC)
    query_start = start_sec - args.pad_sec
    query_end = end_sec + args.pad_sec

    targets = fetch_targets(args.prom_url)
    queries_out = fetch_queries(args.prom_url, start=query_start, end=query_end, step=args.step)

    agent_axes = {}
    for suffix, csv_path in _agent_csv_paths(
        raw_dir, args.date, args.issue, args.round_key
    ).items():
        bounds = _csv_epoch_bounds(csv_path)
        if bounds is not None:
            agent_axes[suffix] = {
                "minEpochSec": bounds[0],
                "maxEpochSec": bounds[1],
                "samples": bounds[2],
            }

    record = {
        "capturedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "roundKey": args.round_key,
        "issue": args.issue,
        "promUrl": args.prom_url,
        "stepSec": args.step,
        "round": {"startEpochSec": start_sec, "endEpochSec": end_sec},
        "window": {"startEpochSec": win_start, "endEpochSec": win_end},
        "queryRange": {"startEpochSec": query_start, "endEpochSec": query_end},
        "targets": targets,
        "agentTimeAxes": agent_axes,
        "queries": queries_out,
    }
    problems = verify_round_observability(
        raw_dir=raw_dir,
        date_prefix=args.date,
        issue=args.issue,
        round_key=args.round_key,
        prom_record=record,
    )
    record["verification"] = {"ok": not problems, "problems": problems}

    out_path = raw_dir / f"{args.date}-prom-{args.round_key}.json"
    out_path.write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"저장: {out_path}")
    if problems:
        for problem in problems:
            print(f"[경고] {problem}")
        return 3
    print("검증 통과: census(10 프로세스) 및 Prometheus · 에이전트 UTC epoch 시간축 정합 확인.")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="obs Prometheus 5초 시계열 추출 및 시간축 정합 검증 (#416)"
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    exp = sub.add_parser("export", help="회차 구간 query_range 시계열을 JSON으로 저장하고 검증한다")
    exp.add_argument(
        "--round-key",
        required=True,
        help="진단 회차 키 (예: dx-inmemory-t200-p12-vu1000-obs1-imp0-r1)",
    )
    exp.add_argument("--date", required=True, help="원본 파일 날짜 접두사 (예: 261101)")
    exp.add_argument("--issue", type=int, default=416, help="이슈 번호 (기본: 416)")
    exp.add_argument("--prom-url", default=DEFAULT_PROM_URL, help="포트포워딩된 Prometheus 주소")
    exp.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR, help="원본 디렉터리")
    exp.add_argument("--step", type=int, default=DEFAULT_STEP_SEC, help="query_range step(초)")
    exp.add_argument(
        "--pad-sec", type=int, default=DEFAULT_PAD_SEC, help="회차 전·후 여유 구간(초)"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.cmd == "export":
        return export_command(args)
    return 2


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
