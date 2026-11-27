"""
이 모듈은 `#460` 워커 처리 범위 탐색(`inmemory` `p12~384` 단계 확장 및 `Kafka` 대표 두 점 대조)의
원본 무결성을 검증하고, 중단 규칙·후보 선정·시계열 집계·시각화(CSV·PNG·SVG)를 생성합니다.

상위(호출자): `_docs/reports/raw/261107-worker-sweep-round.ps1`,
             `_docs/reports/261107-worker-sweep.md`
하위(협력 모듈): `scripts/measure/diag_manifest.py`, `_docs/reports/raw/` 아래
                 `#416` 기준선(`261101-*`) 및 `#460` 회차(`261107-*`) 원본 파일
워크플로우 단계: 진단 회차 수집 -> [manifest·적용값·워커/파티션 검증 -> 후보 판정] -> 보고서·인계

BUSINESS: **외부 연결 없이 보존된 로컬 원본만으로 표와 그래프가 100% 재현되어야 한다.**
          발생기 워커 로그 회전으로 `exact`가 표본(`sample`)이 된 회차는 전수(`census`)와 섞지 않고
          생존 워커 표본 수치와 Prometheus 480초 서버 카운터 차이를 나란히 기록한다.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import re
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/measure"))
import diag_manifest  # noqa: E402

RAW_DIR = ROOT / "_docs/reports/raw"
MANIFEST_PATH = RAW_DIR / "261107-diag-manifest-m2.json"
LEDGER_PATH = RAW_DIR / "diag-ledger.jsonl"
DEFAULT_CHUNK_DIR = ROOT / "data/raw/measurement-459-m1-261106"

ROUND_RE = re.compile(
    r"^dx-(?P<impl>inmemory|kafka)-t(?P<threads>\d+)-p(?P<parallelism>\d+)"
    r"-vu(?P<vusers>\d+)-obs(?P<obs>\d+)-imp(?P<imp>\d+)-r(?P<rep>\d+)$"
)

INMEMORY_SWEEP_STEPS: tuple[int, ...] = (12, 24, 48, 96, 192, 384)
REUSED_416_KEYS: frozenset[str] = frozenset(
    {
        "dx-inmemory-t200-p12-vu1000-obs1-imp0-r1",
        "dx-kafka-t200-p12-vu1000-obs1-imp0-r1",
    }
)

WINDOW_START_OFFSET_SEC = 390
WINDOW_END_OFFSET_SEC = 870
WINDOW_DURATION_SEC = WINDOW_END_OFFSET_SEC - WINDOW_START_OFFSET_SEC
EXPECTED_LOADGEN_PROCESSES = 10
EXPECTED_QUEUE_CSV_SAMPLES = 240
PROM_STEP_SEC = 5
EXPECTED_PROM_WINDOW_SAMPLES = WINDOW_DURATION_SEC // PROM_STEP_SEC
TIMELINE_BIN_SEC = 30
EXPECTED_TOPIC_NAMES: tuple[str, ...] = (
    "recommendation-command",
    "recommendation-result",
    "recommendation-dlq",
)
EXPECTED_KAFKA_GROUPS: tuple[str, ...] = (
    "recommendation-api",
    "recommendation-api-reply",
)

REQUIRED_PROM_SERIES: tuple[str, ...] = (
    "up",
    "api_process_cpu",
    "api_system_cpu",
    "api_heap_used_bytes",
    "api_heap_max_bytes",
    "api_nonheap_used_bytes",
    "api_gc_pause_rate",
    "tomcat_threads_busy",
    "tomcat_threads_current",
    "tomcat_threads_max",
    "tomcat_connections_current",
    "hikari_active",
    "hikari_pending",
    "recommendation_pending",
    "queue_depth",
    "queue_active",
    "queue_wait_count",
    "queue_wait_sum",
    "queue_process_count",
    "queue_process_sum",
    "queue_expired_total",
    "wait_timeout_total",
    "degraded_total",
    "ai_inflight",
    "ai_duration_count",
    "ai_duration_sum",
    "ai_duration_p95_sec",
    "ai_rss_bytes",
    "ai_cpu_cores",
)


# ---- 기본 파일·시계열 유틸리티 ----


def read_json(path: Path) -> dict | list:
    return json.loads(path.read_text(encoding="utf-8"))


def parse_round_key(round_key: str) -> dict[str, str | int] | None:
    match = ROUND_RE.match(round_key)
    if not match:
        return None
    return {
        "impl": match.group("impl"),
        "threads": int(match.group("threads")),
        "parallelism": int(match.group("parallelism")),
        "vusers": int(match.group("vusers")),
        "obs": int(match.group("obs")),
        "imp": int(match.group("imp")),
        "rep": int(match.group("rep")),
    }


def stats(values: list[float]) -> dict[str, float | int] | None:
    """표본 배열의 평균·중앙값·p95(nearest-rank)·최소·최대값을 계산합니다."""
    clean = [float(v) for v in values if v is not None and not math.isnan(float(v))]
    if not clean:
        return None
    ordered = sorted(clean)
    n = len(ordered)
    p50_idx = max(0, math.ceil(0.50 * n) - 1)
    p95_idx = max(0, math.ceil(0.95 * n) - 1)
    return {
        "samples": n,
        "mean": round(sum(ordered) / n, 4),
        "p50": round(ordered[p50_idx], 4),
        "p95": round(ordered[p95_idx], 4),
        "min": round(ordered[0], 4),
        "max": round(ordered[-1], 4),
    }


def input_problems(manifest: dict, chunk_dir: Path) -> list[str]:
    """로컬 청크·질의·시나리오 파일이 고정 manifest 해시와 일치하는지 검사합니다."""
    problems: list[str] = []
    inputs = manifest.get("inputs", {})
    if not chunk_dir.exists():
        problems.append(f"로컬 청크 디렉터리 없음: {chunk_dir}")
    else:
        chunks = diag_manifest.chunk_record(chunk_dir)
        if chunks.get("treeSha256") != inputs.get("chunks", {}).get("treeSha256"):
            problems.append("로컬 청크 해시 불일치")
        if chunks.get("totalCount") != inputs.get("chunks", {}).get("totalCount"):
            problems.append("로컬 청크 건수 불일치")
    if diag_manifest.sha256_file(diag_manifest.QUERY_FILE) != inputs.get("queries", {}).get(
        "sha256"
    ):
        problems.append("질의 파일 해시 불일치")
    if diag_manifest.sha256_file(diag_manifest.SCENARIO_FILE) != inputs.get("scenarioSha256"):
        problems.append("nGrinder 시나리오 해시 불일치")
    return problems


def load_worker_entries(ledger_path: Path) -> list[dict]:
    """장부에서 `#416` 재사용 `p12` 두 회차와 `#460` 회차를 순서대로 읽습니다."""
    if not ledger_path.exists():
        return []
    entries: list[dict] = []
    seen: set[str] = set()
    for line in ledger_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        key = item.get("roundKey", "")
        issue = item.get("issue")
        parsed = parse_round_key(key)
        if not parsed or parsed["obs"] != 1:
            continue
        if (issue == 416 and key in REUSED_416_KEYS) or issue == 460:
            if key not in seen:
                seen.add(key)
                entries.append(item)
    return entries


# ---- Prometheus 및 호스트 시계열 파싱 ----


def prom_values(
    prom_record: dict,
    query_name: str,
    win_start: int,
    win_end: int,
    *,
    label_filter: dict[str, str] | None = None,
) -> dict[int, float]:
    """같은 초의 시계열 값만 합산해 `[win_start, win_end)` 구간의 `{sec: val}`을 돌려줍니다."""
    series_list = prom_record.get("queries", {}).get(query_name, {}).get("series", [])
    by_sec: dict[int, float] = {}
    for item in series_list:
        metric = item.get("metric", {})
        if label_filter and any(metric.get(k) != v for k, v in label_filter.items()):
            continue
        for ts, raw_val in item.get("values", []):
            sec = int(float(ts))
            if win_start <= sec < win_end:
                val = float(raw_val)
                if not math.isnan(val):
                    by_sec[sec] = by_sec.get(sec, 0.0) + val
    return dict(sorted(by_sec.items()))


def prom_counter_delta(
    prom_record: dict,
    query_name: str,
    win_start: int,
    win_end: int,
    *,
    label_filter: dict[str, str] | None = None,
) -> tuple[float, int]:
    """`[win_start, win_end]` 경계 안의 카운터 증가분과 경과 초(`span`)를 계산합니다."""
    series_list = prom_record.get("queries", {}).get(query_name, {}).get("series", [])
    total_delta = 0.0
    max_span = 0
    for item in series_list:
        metric = item.get("metric", {})
        if label_filter and any(metric.get(k) != v for k, v in label_filter.items()):
            continue
        pts = [
            (int(float(ts)), float(val))
            for ts, val in item.get("values", [])
            if win_start <= int(float(ts)) <= win_end and not math.isnan(float(val))
        ]
        if len(pts) >= 2:
            pts.sort(key=lambda x: x[0])
            total_delta += max(0.0, pts[-1][1] - pts[0][1])
            max_span = max(max_span, pts[-1][0] - pts[0][0])
    return round(total_delta, 6), max_span


def prom_counter_delta_by_label(
    prom_record: dict,
    query_name: str,
    label_key: str,
    win_start: int,
    win_end: int,
) -> dict[str, float]:
    """라벨 값별로 `[win_start, win_end]` 구간의 카운터 증가분을 집계합니다."""
    series_list = prom_record.get("queries", {}).get(query_name, {}).get("series", [])
    out: dict[str, float] = {}
    for item in series_list:
        metric = item.get("metric", {})
        label_val = str(metric.get(label_key, "unknown"))
        pts = [
            (int(float(ts)), float(val))
            for ts, val in item.get("values", [])
            if win_start <= int(float(ts)) <= win_end and not math.isnan(float(val))
        ]
        if len(pts) >= 2:
            pts.sort(key=lambda x: x[0])
            delta = max(0.0, pts[-1][1] - pts[0][1])
            out[label_val] = round(out.get(label_val, 0.0) + delta, 6)
    return out


def scrape_health(prom_record: dict, win_start: int, win_end: int) -> dict[str, dict]:
    """Prometheus `up` 시계열에서 타깃별(`app`, `ai`, `prometheus`) 성공률을 확인합니다."""
    series_list = prom_record.get("queries", {}).get("up", {}).get("series", [])
    jobs: dict[str, dict] = {}
    for item in series_list:
        job = item.get("metric", {}).get("job", "unknown")
        vals = [
            float(val)
            for ts, val in item.get("values", [])
            if win_start <= int(float(ts)) < win_end
        ]
        down = sum(1 for v in vals if v < 1.0)
        jobs[job] = {
            "samples": len(vals),
            "downSamples": down,
            "upRate": (len(vals) - down) / len(vals) if vals else 0.0,
        }
    return jobs


def parse_mem_bytes(raw: str) -> float:
    text = raw.strip()
    units = (
        ("GiB", 1024**3),
        ("MiB", 1024**2),
        ("KiB", 1024.0),
        ("GB", 1e9),
        ("MB", 1e6),
        ("kB", 1e3),
        ("B", 1.0),
    )
    for suffix, scale in units:
        if text.endswith(suffix):
            try:
                return float(text[: -len(suffix)].strip()) * scale
            except ValueError:
                return 0.0
    return 0.0


def parse_host_resources(host_dir: Path, label: str, win_start: int, win_end: int) -> dict:
    """`ai-capacity-agent.sh`가 남긴 `/proc/stat` 및 `docker stats` CSV를 집계합니다."""
    host_csv = host_dir / f"{label}-host.csv"
    docker_csv = host_dir / f"{label}-docker.csv"
    out: dict = {"hostCpuPct": None, "memAvailableMiB": None, "containers": {}}

    if host_csv.exists():
        rows: list[tuple[int, int, int, int]] = []
        with host_csv.open(encoding="utf-8") as handle:
            for row in csv.DictReader(handle, delimiter="|"):
                try:
                    rows.append(
                        (
                            int(row["epoch"]),
                            int(row["cpu_busy_ticks"]),
                            int(row["cpu_total_ticks"]),
                            int(row["mem_available_kb"]),
                        )
                    )
                except (KeyError, ValueError):
                    continue
        cpus: list[float] = []
        mems: list[float] = []
        for idx in range(1, len(rows)):
            _, busy0, tot0, _ = rows[idx - 1]
            ts1, busy1, tot1, mem1 = rows[idx]
            if win_start <= ts1 < win_end and tot1 > tot0:
                cpus.append((busy1 - busy0) / (tot1 - tot0) * 100.0)
                mems.append(mem1 / 1024.0)
        out["hostCpuPct"] = stats(cpus)
        out["memAvailableMiB"] = stats(mems)

    if docker_csv.exists():
        by_container: dict[str, dict[str, list[float]]] = {}
        by_ts_cpu_sum: dict[int, float] = {}
        with docker_csv.open(encoding="utf-8") as handle:
            for row in csv.DictReader(handle, delimiter="|"):
                try:
                    ts = int(row["epoch"])
                except (KeyError, ValueError):
                    continue
                if not (win_start <= ts < win_end):
                    continue
                cname = row.get("container", "").removeprefix("compose-").removesuffix("-1")
                cpu_raw = row.get("cpu_percent", "").replace("%", "").strip()
                cpu_val = float(cpu_raw) if cpu_raw else 0.0
                mem_parts = row.get("mem_usage", "").split("/")
                used_b = parse_mem_bytes(mem_parts[0]) if mem_parts else 0.0
                limit_b = parse_mem_bytes(mem_parts[1]) if len(mem_parts) > 1 else 0.0
                bucket = by_container.setdefault(cname, {"cpu": [], "memMiB": [], "memPct": []})
                bucket["cpu"].append(cpu_val)
                bucket["memMiB"].append(used_b / (1024**2))
                if limit_b > 0:
                    bucket["memPct"].append(used_b / limit_b * 100.0)
                if cname in {"ai", "chroma"}:
                    by_ts_cpu_sum[ts] = by_ts_cpu_sum.get(ts, 0.0) + cpu_val
        for cname, bucket in by_container.items():
            out["containers"][cname] = {
                "cpuPct": stats(bucket["cpu"]),
                "memoryMiB": stats(bucket["memMiB"]),
                "memoryLimitPct": stats(bucket["memPct"]),
            }
        if by_ts_cpu_sum:
            out["aiAndChromaCpuPctSum"] = stats(list(by_ts_cpu_sum.values()))
    return out


# ---- 발생기 exact · 히스토그램 · queue.csv 집계 ----


def load_exact_window(
    exact_path: Path, round_key: str, win_start: int, win_end: int
) -> tuple[dict[tuple[int, int], dict], list[str], str]:
    """프로세스별 최종 스냅샷을 선택하고 480초 집계 구간 커버리지를 판정합니다.

    Returns:
        `(selected_by_process, problems, window_coverage)` 튜플.
        - `census_window`: 10개 프로세스 모두 집계 구간 `[win_start, win_end)`를 덮음.
        - `sample_workers`: 일부 워커만 로그 회전에서 살아남아 표본으로만 유효함.
        - `none`: 스냅샷이 없거나 손상됨.
    """
    if not exact_path.exists():
        return {}, ["missing_exact"], "none"
    raw = read_json(exact_path)
    if not isinstance(raw, list) or not raw:
        return {}, ["empty_exact"], "none"

    selected: dict[tuple[int, int], dict] = {}
    problems: list[str] = []

    def rank(snap: dict) -> tuple[int, int]:
        seq = str(snap.get("seq", ""))
        if seq == "final":
            return (3, 999999)
        if seq == "final_rolled":
            return (2, 999998)
        return (1, int(seq)) if seq.isdigit() else (0, 0)

    for snap in raw:
        ident = snap.get("identity")
        rows = snap.get("rows")
        if not isinstance(ident, list) or len(ident) != 4 or not isinstance(rows, list):
            problems.append("invalid_exact_snapshot")
            continue
        version, key, agent_s, proc_s = ident
        if version != "v1" or key != round_key:
            problems.append("exact_identity_mismatch")
            continue
        proc_id = (int(agent_s), int(proc_s))
        prev = selected.get(proc_id)
        if prev is None or rank(snap) > rank(prev):
            selected[proc_id] = snap

    if not selected:
        return {}, problems or ["no_valid_exact_snapshot"], "none"

    expected = {(0, p) for p in range(EXPECTED_LOADGEN_PROCESSES)}
    all_cover_window = True
    for snap in selected.values():
        seq = str(snap.get("seq", ""))
        max_sec = max((int(r[0]) for r in snap.get("rows", []) if len(r) >= 4), default=0)
        if seq != "final" and not (seq.isdigit() and int(seq) >= 29 and max_sec >= win_end - 30):
            all_cover_window = False

    if set(selected.keys()) == expected and all_cover_window and not problems:
        return selected, [], "census_window"
    return selected, problems, "sample_workers"


def summarize_observed(
    selected: dict[tuple[int, int], dict],
    win_start: int,
    win_end: int,
    window_coverage: str,
) -> dict:
    """선택된 워커 스냅샷에서 480초 집계 구간의 응답 분류·지연 평균을 계산합니다."""
    by_label: dict[str, dict[str, int]] = {}
    for snap in selected.values():
        seen: set[tuple[int, str]] = set()
        for row in snap.get("rows", []):
            if len(row) != 4:
                continue
            sec, label, count, nanos = int(row[0]), str(row[1]), int(row[2]), int(row[3])
            if (sec, label) in seen or not (win_start <= sec < win_end):
                continue
            seen.add((sec, label))
            slot = by_label.setdefault(label, {"count": 0, "nanos": 0})
            slot["count"] += count
            slot["nanos"] += nanos

    answered = by_label.get("ANSWERED", {"count": 0, "nanos": 0})
    no_ev = by_label.get("NO_EVIDENCE", {"count": 0, "nanos": 0})
    degraded_by_reason: dict[str, int] = {}
    degraded_nanos = 0
    error_count = 0
    for label, slot in by_label.items():
        if label.startswith("DEGRADED:"):
            reason = label.split(":", 1)[1]
            degraded_by_reason[reason] = degraded_by_reason.get(reason, 0) + slot["count"]
            degraded_nanos += slot["nanos"]
        elif label == "TRANSPORT_ERROR" or label.startswith("HTTP_"):
            error_count += slot["count"]

    degraded_count = sum(degraded_by_reason.values())
    normal_count = answered["count"] + no_ev["count"]
    normal_nanos = answered["nanos"] + no_ev["nanos"]
    total_count = normal_count + degraded_count + error_count
    proc_count = len(selected)
    scale = EXPECTED_LOADGEN_PROCESSES / proc_count if proc_count > 0 else 0.0

    raw_ans_tps = answered["count"] / WINDOW_DURATION_SEC
    return {
        "windowCoverage": window_coverage,
        "workerProcessCount": proc_count,
        "expectedProcessCount": EXPECTED_LOADGEN_PROCESSES,
        "observedCompletionCount": total_count,
        "answeredCount": answered["count"],
        "noEvidenceCount": no_ev["count"],
        "degradedCount": degraded_count,
        "degradedByReason": degraded_by_reason,
        "httpOrTransportErrorCount": error_count,
        "answeredPerSecond": round(raw_ans_tps, 6),
        "workerScaledAnsweredPerSecond": round(raw_ans_tps * scale, 6) if proc_count else None,
        "degradedPerSecond": round(degraded_count / WINDOW_DURATION_SEC, 6),
        "answeredRate": round(answered["count"] / total_count, 6) if total_count else None,
        "degradedRate": round(degraded_count / total_count, 6) if total_count else None,
        "errorRate": round(error_count / total_count, 6) if total_count else None,
        "answeredMeanMs": round(answered["nanos"] / answered["count"] / 1e6, 2)
        if answered["count"]
        else None,
        "includingDegradedMeanMs": round(
            (normal_nanos + degraded_nanos) / (normal_count + degraded_count) / 1e6, 2
        )
        if (normal_count + degraded_count)
        else None,
    }


def p95_interval(
    latency_path: Path, win_start: int, win_end: int, label_filter: str = "ANSWERED"
) -> dict:
    """누적 히스토그램 CSV에서 `[win_start, win_end)` 구간의 백분위 상·하한 구간을 계산합니다."""
    if not latency_path.exists():
        return {"lowerMs": None, "upperMs": None, "sampleCount": 0}
    buckets: dict[float, int] = {}
    for line in latency_path.read_text(encoding="utf-8").splitlines():
        parts = line.split(",")
        if len(parts) != 4 or parts[0] == "bucket_epoch_sec":
            continue
        try:
            sec = int(parts[0])
            lbl = parts[1]
            le = float("inf") if parts[2] == "+Inf" else float(parts[2])
            cnt = int(parts[3])
        except ValueError:
            continue
        if lbl == label_filter and win_start <= sec < win_end:
            buckets[le] = buckets.get(le, 0) + cnt

    total = sum(buckets.values())
    if total <= 0:
        return {"lowerMs": None, "upperMs": None, "sampleCount": 0}

    # RecommendScenario.groovy의 표준 버킷 경계 (빈 버킷이어도 인접 하한을 정확히 잡는다)
    defined_bounds = sorted(
        set(buckets.keys())
        | {float(b) for b in range(50, 10001, 50)}
        | {12000.0, 15000.0, 20000.0, 30000.0, 60000.0, float("inf")}
    )
    target = math.ceil(0.95 * total)
    acc = 0
    prev_bound = 0.0
    for bound in defined_bounds:
        acc += buckets.get(bound, 0)
        if acc >= target:
            upper = None if math.isinf(bound) else int(bound)
            return {"lowerMs": int(prev_bound), "upperMs": upper, "sampleCount": total}
        prev_bound = bound
    return {"lowerMs": int(prev_bound), "upperMs": None, "sampleCount": total}


def summarize_queue_csv(queue_csv_path: Path, win_start: int, win_end: int) -> dict:
    """Controller 2초 간격 `queue.csv`에서 480초 구간의 HTTP 완료량과 평균 지연을 읽습니다."""
    if not queue_csv_path.exists():
        return {"samples": 0, "tests": 0, "errors": 0, "httpTps": 0.0, "meanMs": None}
    tests = 0
    errors = 0
    weighted_ms = 0.0
    samples = 0
    with queue_csv_path.open(encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            try:
                ts = int(
                    datetime.strptime(row["DateTime"], "%Y-%m-%d %H:%M:%S")
                    .replace(tzinfo=UTC)
                    .timestamp()
                )
                t_cnt = int(float(row["Tests"]))
                e_cnt = int(float(row["Errors"]))
                m_ms = float(row["Mean_Test_Time_(ms)"])
            except (KeyError, ValueError):
                continue
            if win_start <= ts < win_end:
                tests += t_cnt
                errors += e_cnt
                weighted_ms += t_cnt * m_ms
                samples += 1
    return {
        "samples": samples,
        "tests": tests,
        "errors": errors,
        "httpTps": round(tests / WINDOW_DURATION_SEC, 4),
        "meanMs": round(weighted_ms / tests, 2) if tests > 0 else None,
    }


def summarize_outcome_csv(outcome_path: Path, win_start: int, win_end: int) -> dict:
    """30초 버킷 `outcome` CSV에서 `[win_start, win_end)` 구간의 분류별 건수와 비율을 집계합니다."""
    if not outcome_path.exists():
        return {"total": 0, "answered": 0, "answeredTps": None, "answeredRate": None, "byLabel": {}}
    by_label: dict[str, int] = {}
    for line in outcome_path.read_text(encoding="utf-8").splitlines():
        parts = line.split(",")
        if len(parts) != 3 or parts[0] == "bucket_epoch_sec":
            continue
        try:
            sec, label, cnt = int(parts[0]), parts[1], int(parts[2])
        except ValueError:
            continue
        if win_start <= sec < win_end:
            by_label[label] = by_label.get(label, 0) + cnt
    total = sum(by_label.values())
    ans = by_label.get("ANSWERED", 0)
    return {
        "total": total,
        "answered": ans,
        "answeredTps": round(ans / WINDOW_DURATION_SEC, 6) if total > 0 else None,
        "answeredRate": round(ans / total, 6) if total > 0 else None,
        "byLabel": by_label,
    }


def recover_rolled_logs_from_named_texts(
    named_texts: list[tuple[str, str]],
    round_key: str,
    win_start: int,
) -> tuple[list[dict], list[str], list[str]]:
    """워커 로그 회전으로 `BEGIN final`이 잘린 파일에서 온전한 구간·히스토그램을 복원합니다.

    BUSINESS: `recommendation-load.groovy`의 `logCsvSnapshot('final')`은
              `CSV_SNAPSHOT_BEGIN final` -> `EXACT_META` -> `EXACT_CSV` ->
              `OUTCOME_CSV` -> `LATENCY_CSV` -> `CSV_SNAPSHOT_END final` 순서로 찍는다.
              로그가 `EXACT_CSV` 도중 회전되면 파일 첫머리에 `EXACT_CSV` 후반부,
              머리글이 온전한 `OUTCOME_CSV`·`LATENCY_CSV`, 그리고 `CSV_SNAPSHOT_END final`이 남는다.
              첫 `EXACT_CSV` 초가 `win_start` 이하인 프로세스는 480초 집계 구간이 무손실이므로
              `seq='final_rolled'`(`sample_workers`)로 복원하고,
              머리글부터 시작하는 `OUTCOME_CSV`·`LATENCY_CSV`는 전 프로세스를 복원한다.
    """
    snapshots: list[dict] = []
    outcome_lines: list[str] = []
    latency_lines: list[str] = []

    for filename, text in named_texts:
        m_proc = re.search(r"-(\d+)\.log$", filename)
        proc_idx = int(m_proc.group(1)) if m_proc else -1
        lines = text.splitlines()

        first_begin_idx = next(
            (i for i, ln in enumerate(lines) if "CSV_SNAPSHOT_BEGIN " in ln), None
        )
        first_end_idx = next((i for i, ln in enumerate(lines) if "CSV_SNAPSHOT_END " in ln), None)
        if first_end_idx is None:
            continue
        if first_begin_idx is not None and first_begin_idx < first_end_idx:
            # 온전한 BEGIN~END 쌍이 있는 파일은 기존 파서가 이미 처리한다.
            continue

        prefix = lines[:first_end_idx]
        end_seq = lines[first_end_idx].split("CSV_SNAPSHOT_END ", 1)[1].strip()
        if end_seq != "final" or proc_idx < 0:
            continue

        oc_block = [ln.split("OUTCOME_CSV ", 1)[1].strip() for ln in prefix if "OUTCOME_CSV " in ln]
        if oc_block and oc_block[0].startswith("bucket_epoch_sec,"):
            outcome_lines.extend(oc_block)

        lc_block = [ln.split("LATENCY_CSV ", 1)[1].strip() for ln in prefix if "LATENCY_CSV " in ln]
        if lc_block and lc_block[0].startswith("bucket_epoch_sec,"):
            latency_lines.extend(lc_block)

        ex_rows: list[list[int | str]] = []
        for ln in prefix:
            if "EXACT_CSV " not in ln:
                continue
            parts = ln.split("EXACT_CSV ", 1)[1].strip().split(",")
            if len(parts) != 4:
                continue
            try:
                ex_rows.append([int(parts[0]), parts[1], int(parts[2]), int(parts[3])])
            except ValueError:
                continue

        if ex_rows:
            first_sec = min(int(r[0]) for r in ex_rows)
            if first_sec <= win_start:
                snapshots.append(
                    {
                        "seq": "final_rolled",
                        "identity": ["v1", round_key, "0", str(proc_idx)],
                        "rows": ex_rows,
                        "firstSurvivedSec": first_sec,
                    }
                )

    return snapshots, outcome_lines, latency_lines


def recover_rolled_logs_from_controller(
    raw_dir: Path,
    stamp: str,
    round_key: str,
    base_url: str = "http://localhost:18081",
) -> dict:
    """Controller에 남아 있는 `log.zip`에서 회전된 `final` 덤프를 보충 저장합니다."""
    ngrinder_path = raw_dir / f"{stamp}-ngrinder-{round_key}.json"
    if not ngrinder_path.exists():
        return {"recovered": False, "reason": "missing_ngrinder_json"}

    ng_meta = read_json(ngrinder_path).get("result", {})
    test_id = ng_meta.get("id")
    start_sec = int(ng_meta.get("startTime") or 0) // 1000
    win_start = start_sec + WINDOW_START_OFFSET_SEC
    if not test_id:
        return {"recovered": False, "reason": "missing_test_id"}

    exact_path = raw_dir / f"{stamp}-exact-{round_key}.json"
    outcome_path = raw_dir / f"{stamp}-outcome-{round_key}.csv"
    latency_path = raw_dir / f"{stamp}-latency-{round_key}.csv"

    existing_exact = read_json(exact_path) if exact_path.exists() else []
    if (
        isinstance(existing_exact, list)
        and len(existing_exact) >= EXPECTED_LOADGEN_PROCESSES
        and outcome_path.exists()
        and latency_path.exists()
    ):
        return {"recovered": False, "reason": "already_complete"}

    import ngrinder_round as nr  # noqa: PLC0415

    client = nr.login(base_url)
    logs_resp = client.get(f"/perftest/api/{test_id}/logs")
    names = logs_resp.json() if logs_resp.status_code == 200 else []
    named_texts: list[tuple[str, str]] = []
    for name in names:
        blob = client.get(f"/perftest/{test_id}/download_log/{name}")
        if blob.status_code != 200:
            continue
        if name.endswith(".zip") or blob.content[:2] == b"PK":
            with zipfile.ZipFile(io.BytesIO(blob.content)) as zf:
                for member in zf.namelist():
                    named_texts.append((member, zf.read(member).decode("utf-8", "replace")))
        else:
            named_texts.append((name, blob.content.decode("utf-8", "replace")))

    rolled_snaps, oc_lines, lc_lines = recover_rolled_logs_from_named_texts(
        named_texts, round_key, win_start
    )
    existing_procs = {
        (int(s["identity"][2]), int(s["identity"][3]))
        for s in (existing_exact if isinstance(existing_exact, list) else [])
        if isinstance(s.get("identity"), list) and len(s["identity"]) == 4
    }
    merged_snaps = list(existing_exact) if isinstance(existing_exact, list) else []
    for snap in rolled_snaps:
        pid = (int(snap["identity"][2]), int(snap["identity"][3]))
        if pid not in existing_procs:
            merged_snaps.append(snap)
            existing_procs.add(pid)

    if merged_snaps:
        exact_path.write_text(
            json.dumps(merged_snaps, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    if oc_lines and not outcome_path.exists():
        outcome_path.write_text("\n".join(oc_lines) + "\n", encoding="utf-8")
    if lc_lines and not latency_path.exists():
        latency_path.write_text("\n".join(lc_lines) + "\n", encoding="utf-8")

    return {
        "recovered": bool(rolled_snaps or oc_lines or lc_lines),
        "testId": test_id,
        "exactProcesses": len(merged_snaps),
        "outcomeLines": len(oc_lines),
        "latencyLines": len(lc_lines),
    }


# ---- 워커 스레드 · Kafka 스냅샷 · CloudWatch 검증 ----


def check_worker_threads_file(host_dir: Path, label: str, impl: str, parallelism: int) -> dict:
    """`<label>-queue-workers.txt`에서 실제 자체 큐 워커 스레드 수를 확인합니다."""
    path = host_dir / f"{label}-queue-workers.txt"
    if not path.exists():
        return {"exists": False, "workerCount": None, "matchesParallelism": impl == "kafka"}
    lines = [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if "recommendation-queue-worker-" in line
    ]
    count = len(lines)
    matches = (count == parallelism) if impl == "inmemory" else (count == 0)
    return {
        "exists": True,
        "workerCount": count,
        "matchesParallelism": matches,
        "file": path.name,
    }


def summarize_kafka_snapshots(
    raw_dir: Path, stamp: str, round_key: str, parallelism: int
) -> tuple[dict, list[str]]:
    """Kafka 부하 전·후 스냅샷 JSON에서 파티션·그룹 배정·poll 설정·lag 소진을 검증합니다."""
    before_path = raw_dir / f"{stamp}-kafka-{round_key}-before.json"
    after_path = raw_dir / f"{stamp}-kafka-{round_key}-after.json"
    problems: list[str] = []
    if not before_path.exists():
        problems.append("missing_kafka_before_snapshot")
    if not after_path.exists():
        problems.append("missing_kafka_after_snapshot")
    if problems:
        return {"status": "missing"}, problems

    before = read_json(before_path)
    after = read_json(after_path)

    def inspect_phase(snap: dict, phase: str) -> dict:
        topics_desc = snap.get("topics", {}).get("describe", {})
        topic_partitions: dict[str, int] = {}
        for tname in EXPECTED_TOPIC_NAMES:
            p_cnt = topics_desc.get(tname, {}).get("partitionCount")
            topic_partitions[tname] = p_cnt
            if p_cnt != parallelism:
                problems.append(
                    f"kafka_{phase}_topic_partition_mismatch:{tname}:{p_cnt}!={parallelism}"
                )
        groups_info: dict[str, dict] = {}
        for gname in EXPECTED_KAFKA_GROUPS:
            g = snap.get("groups", {}).get(gname, {})
            state = g.get("state")
            members = g.get("memberCount")
            assigned = len(g.get("assignedPartitions", []))
            unassigned = len(g.get("unassignedPartitions", []))
            offsets = g.get("offsets", [])
            log_end_sum = sum(int(o.get("logEnd") or 0) for o in offsets)
            current_sum = sum(
                int(o.get("current") or 0) for o in offsets if o.get("current") is not None
            )
            lag_total = g.get("lagTotal")
            groups_info[gname] = {
                "state": state,
                "memberCount": members,
                "assignedPartitionCount": assigned,
                "unassignedPartitionCount": unassigned,
                "logEndSum": log_end_sum,
                "currentOffsetSum": current_sum,
                "lagTotal": lag_total,
            }
            if state != "Stable":
                problems.append(f"kafka_{phase}_group_not_stable:{gname}:{state}")
            if members != parallelism or assigned != parallelism or unassigned != 0:
                problems.append(
                    f"kafka_{phase}_group_assignment_mismatch:{gname}:m={members},a={assigned},u={unassigned}"
                )
        return {
            "topicPartitions": topic_partitions,
            "offsetsTopicPresent": snap.get("topics", {}).get("offsetsTopicPresent"),
            "groups": groups_info,
            "consumer": snap.get("consumer"),
            "settle": snap.get("settle"),
            "guardRequests": snap.get("guardRequests"),
        }

    b_sum = inspect_phase(before, "before")
    a_sum = inspect_phase(after, "after")
    if a_sum.get("settle", {}).get("lagDrained") is not True:
        problems.append("kafka_after_lag_not_drained")
    guard_ans = (b_sum.get("guardRequests") or {}).get("outcomes", {}).get("ANSWERED", 0)
    if guard_ans < 3:
        problems.append(f"kafka_before_guard_requests_failed:{guard_ans}")

    b_cmd_end = b_sum.get("groups", {}).get("recommendation-api", {}).get("logEndSum", 0)
    a_cmd_end = a_sum.get("groups", {}).get("recommendation-api", {}).get("logEndSum", 0)
    b_rep_end = b_sum.get("groups", {}).get("recommendation-api-reply", {}).get("logEndSum", 0)
    a_rep_end = a_sum.get("groups", {}).get("recommendation-api-reply", {}).get("logEndSum", 0)

    return {
        "status": "verified" if not problems else "invalid",
        "before": b_sum,
        "after": a_sum,
        "offsetDelta": {
            "commandLogEndDelta": max(0, int(a_cmd_end) - int(b_cmd_end)),
            "replyLogEndDelta": max(0, int(a_rep_end) - int(b_rep_end)),
        },
    }, problems


def read_cloudwatch_cpu(raw_dir: Path, stamp: str, role: str, round_key: str) -> dict | None:
    """`<stamp>-cloudwatch-<role>-<roundKey>.json`에서 5분 평균/최대 CPU를 추출합니다."""
    path = raw_dir / f"{stamp}-cloudwatch-{role}-{round_key}.json"
    if not path.exists():
        return None
    data = read_json(path)
    if not isinstance(data, dict):
        return {"datapoints": 0, "averagePct": None, "maximumPct": None}
    points = data.get("Datapoints")
    if not isinstance(points, list):
        cpu_metric = (data.get("metrics") or {}).get("CPUUtilization")
        points = cpu_metric if isinstance(cpu_metric, list) else []
    avgs = [
        float(p["Average"] if "Average" in p else p["avg"])
        for p in points
        if isinstance(p, dict) and ("Average" in p or "avg" in p)
    ]
    maxs = [
        float(p["Maximum"] if "Maximum" in p else p["max"])
        for p in points
        if isinstance(p, dict) and ("Maximum" in p or "max" in p)
    ]
    if not avgs and not maxs:
        return {"datapoints": 0, "averagePct": None, "maximumPct": None}
    return {
        "datapoints": len(points),
        "averagePct": round(sum(avgs) / len(avgs), 2) if avgs else None,
        "maximumPct": round(max(maxs), 2) if maxs else None,
    }


# ---- 단일 회차 종합 검증 및 집계 ----


def collect_round(raw_dir: Path, entry: dict, manifest: dict) -> dict:
    """장부 항목 하나의 모든 원본 파일을 검증하고 480초 집계 구간 지표를 추출합니다."""
    stamp = str(entry["stamp"])
    round_key = str(entry["roundKey"])
    parsed = parse_round_key(round_key) or {
        "impl": "unknown",
        "threads": 0,
        "parallelism": 0,
        "vusers": 0,
        "obs": 1,
        "imp": 0,
        "rep": 1,
    }
    impl = str(parsed["impl"])
    threads = int(parsed["threads"])
    parallelism = int(parsed["parallelism"])
    rep = int(parsed["rep"])
    issue = int(entry.get("issue") or (416 if round_key in REUSED_416_KEYS else 460))

    label = f"i{issue}-{round_key}"
    host_dir = raw_dir / f"{stamp}-ai-capacity-{label}"
    config_path = raw_dir / f"{stamp}-config-{round_key}.json"
    ngrinder_path = raw_dir / f"{stamp}-ngrinder-{round_key}.json"
    exact_path = raw_dir / f"{stamp}-exact-{round_key}.json"
    latency_path = raw_dir / f"{stamp}-latency-{round_key}.csv"
    queue_csv_path = raw_dir / f"{stamp}-queue-{round_key}.csv"
    prom_path = raw_dir / f"{stamp}-prom-{round_key}.json"

    problems: list[str] = []
    warnings: list[str] = []

    for req_name, req_path in (
        ("missing_config", config_path),
        ("missing_ngrinder", ngrinder_path),
        ("missing_exact", exact_path),
        ("missing_latency", latency_path),
        ("missing_queue_csv", queue_csv_path),
        ("missing_prom", prom_path),
    ):
        if not req_path.exists():
            problems.append(req_name)

    manifest_problems: list[str] = []
    applied: dict = {}
    config_data: dict = {}
    if config_path.exists():
        config_data = read_json(config_path)
        round_manifest = manifest
        entry_manifest_str = str(entry.get("manifest") or "").strip()
        if entry_manifest_str:
            cand_m = ROOT / entry_manifest_str
            if not cand_m.exists():
                cand_m = raw_dir / Path(entry_manifest_str).name
            if cand_m.exists():
                round_manifest = read_json(cand_m)
        if host_dir.exists() and round_manifest:
            manifest_problems = diag_manifest.check_problems(round_manifest, config_data, host_dir)
            if manifest_problems:
                problems.extend(f"manifest:{p}" for p in manifest_problems)
        applied = config_data.get("before", {}).get("applied", {})
        dispatch_cfg = applied.get("dispatch", {})
        if dispatch_cfg.get("impl") != impl:
            problems.append("applied_impl_mismatch")
        if str(dispatch_cfg.get("parallelism")) != str(parallelism):
            problems.append("applied_parallelism_mismatch")
        if impl == "inmemory" and str(dispatch_cfg.get("capacity")) != "10":
            problems.append("applied_capacity_mismatch")
        if str(dispatch_cfg.get("wait_timeout")) != "PT5S":
            problems.append("applied_wait_timeout_mismatch")
        if str(dispatch_cfg.get("ai_request_timeout")) != "PT4S":
            problems.append("applied_ai_timeout_mismatch")
        if str(dispatch_cfg.get("retry")) != "1":
            problems.append("applied_retry_mismatch")
        if int(float(applied.get("tomcatThreadsConfigMax") or 0)) != threads:
            problems.append("applied_tomcat_threads_mismatch")
        if (
            applied.get("llm", {}).get("provider") != "stub"
            or str(applied.get("llm", {}).get("stub_latency_ms")) != "1100"
        ):
            problems.append("applied_llm_stub_mismatch")
        if applied.get("embedding", {}).get("backend") != "stub":
            problems.append("applied_embedding_stub_mismatch")
        if (
            applied.get("cache", {}).get("lookup_enabled") != "false"
            or applied.get("cacheWrite", {}).get("enabled") != "false"
        ):
            problems.append("applied_cache_not_disabled")

    worker_check = check_worker_threads_file(host_dir, label, impl, parallelism)
    if impl == "inmemory" and not worker_check["matchesParallelism"]:
        problems.append("worker_thread_count_mismatch")

    kafka_info: dict = {"status": "skipped", "reason": "impl=inmemory"}
    if impl == "kafka":
        kafka_info, k_probs = summarize_kafka_snapshots(raw_dir, stamp, round_key, parallelism)
        problems.extend(k_probs)

    abort_info = None
    start_sec = 0
    end_sec = 0
    win_start = 0
    win_end = 0
    status_name = None
    if ngrinder_path.exists():
        ng_raw = read_json(ngrinder_path)
        abort_info = ng_raw.get("abort")
        if abort_info:
            problems.append("aborted")
        res = ng_raw.get("result", {})
        st = res.get("status")
        status_name = st.get("name") if isinstance(st, dict) else st
        if status_name != "FINISHED":
            problems.append("not_finished")
        start_sec = int(res.get("startTime") or 0) // 1000
        end_sec = int(res.get("finishTime") or res.get("endTime") or 0) // 1000
        win_start = start_sec + WINDOW_START_OFFSET_SEC
        win_end = start_sec + WINDOW_END_OFFSET_SEC
        if end_sec < win_end:
            problems.append("incomplete_window")

    selected_exact, exact_probs, window_coverage = load_exact_window(
        exact_path, round_key, win_start, win_end
    )
    problems.extend(exact_probs)
    observed = summarize_observed(selected_exact, win_start, win_end, window_coverage)
    if window_coverage == "sample_workers":
        warnings.append(
            f"exact_sample_workers:{observed['workerProcessCount']}/{EXPECTED_LOADGEN_PROCESSES}"
        )
    elif window_coverage == "none" and "missing_exact" not in problems:
        problems.append("no_exact_coverage")

    exact_census = {
        "coverage": "none",
        "problems": [],
        "processCount": 0,
        "finalProcessCount": 0,
        "logAllTotalCount": 0,
        "controllerReportedTotalCount": None,
    }
    if exact_path.exists() and ngrinder_path.exists():
        import ngrinder_round as nr  # noqa: PLC0415

        raw_snaps = read_json(exact_path)
        ng_res = read_json(ngrinder_path).get("result", {})
        if isinstance(raw_snaps, list) and isinstance(ng_res, dict):
            ex_sum = nr.summarize_exact(raw_snaps, ng_res, round_key, (win_start, win_end))
            matching_snaps = [
                item
                for item in raw_snaps
                if isinstance(item, dict) and item.get("identity", [])[:2] == ["v1", round_key]
            ]
            final_proc_cnt = len(
                {
                    tuple(item["identity"][2:])
                    for item in matching_snaps
                    if item.get("seq") == "final"
                }
            )
            log_all_tot = sum(
                v["count"] for v in ex_sum.get("by_reason", {}).get("all", {}).values()
            )
            c_tests = ng_res.get("tests")
            c_errs = ng_res.get("errors")
            ctrl_tot = (
                int(c_tests) + int(c_errs) if c_tests is not None and c_errs is not None else None
            )
            exact_census = {
                "coverage": ex_sum.get("coverage"),
                "problems": ex_sum.get("problems", []),
                "processCount": len(ex_sum.get("processes", [])),
                "finalProcessCount": final_proc_cnt,
                "logAllTotalCount": log_all_tot,
                "controllerReportedTotalCount": ctrl_tot,
            }

    ans_p95 = p95_interval(latency_path, win_start, win_end, "ANSWERED")
    outcome_path = raw_dir / f"{stamp}-outcome-{round_key}.csv"
    outcome_win = summarize_outcome_csv(outcome_path, win_start, win_end)
    ctrl_win = summarize_queue_csv(queue_csv_path, win_start, win_end)
    if queue_csv_path.exists() and ctrl_win["samples"] < EXPECTED_QUEUE_CSV_SAMPLES - 5:
        warnings.append(f"queue_csv_samples:{ctrl_win['samples']}/{EXPECTED_QUEUE_CSV_SAMPLES}")

    prom_summary: dict = {}
    server_window: dict = {}
    circuit_summary: dict = {}
    scrape_summary: dict = {}
    if prom_path.exists() and win_end > win_start:
        prom_record = read_json(prom_path)
        scrape_summary = scrape_health(prom_record, win_start, win_end)
        for job, s_info in scrape_summary.items():
            if s_info["samples"] == 0:
                problems.append(f"scrape_missing:{job}")
            elif s_info["downSamples"] > 0:
                warnings.append(f"scrape_partial:{job}:{s_info['downSamples']}/{s_info['samples']}")

        for req_series in REQUIRED_PROM_SERIES:
            vals = prom_values(prom_record, req_series, win_start, win_end)
            if not vals:
                problems.append(f"missing_series:{req_series}")

        heap_used = prom_values(prom_record, "api_heap_used_bytes", win_start, win_end)
        heap_max = prom_values(prom_record, "api_heap_max_bytes", win_start, win_end)
        heap_pct = [
            heap_used[s] / heap_max[s] * 100.0 for s in heap_used if heap_max.get(s, 0.0) > 0
        ]
        q_act_by_ts = prom_values(prom_record, "queue_active", win_start, win_end)
        r_pend_by_ts = prom_values(prom_record, "recommendation_pending", win_start, win_end)
        in_flight_backlog = [
            max(0.0, r_pend_by_ts[s] - q_act_by_ts[s]) for s in r_pend_by_ts if s in q_act_by_ts
        ]

        prom_summary = {
            "queueDepth": stats(
                list(prom_values(prom_record, "queue_depth", win_start, win_end).values())
            ),
            "queueActive": stats(list(q_act_by_ts.values())),
            "recommendationPending": stats(list(r_pend_by_ts.values())),
            "inFlightBacklogEst": stats(in_flight_backlog),
            "queueWaitRateMs": stats(
                [
                    v * 1000.0
                    for v in prom_values(
                        prom_record, "queue_wait_rate_sec", win_start, win_end
                    ).values()
                ]
            ),
            "queueProcessRateMs": stats(
                [
                    v * 1000.0
                    for v in prom_values(
                        prom_record, "queue_process_rate_sec", win_start, win_end
                    ).values()
                ]
            ),
            "tomcatBusy": stats(
                list(prom_values(prom_record, "tomcat_threads_busy", win_start, win_end).values())
            ),
            "tomcatCurrent": stats(
                list(
                    prom_values(prom_record, "tomcat_threads_current", win_start, win_end).values()
                )
            ),
            "tomcatMax": stats(
                list(prom_values(prom_record, "tomcat_threads_max", win_start, win_end).values())
            ),
            "tomcatConnections": stats(
                list(
                    prom_values(
                        prom_record, "tomcat_connections_current", win_start, win_end
                    ).values()
                )
            ),
            "hikariActive": stats(
                list(prom_values(prom_record, "hikari_active", win_start, win_end).values())
            ),
            "hikariPending": stats(
                list(prom_values(prom_record, "hikari_pending", win_start, win_end).values())
            ),
            "apiProcessCpuPct": stats(
                [
                    v * 100.0
                    for v in prom_values(
                        prom_record, "api_process_cpu", win_start, win_end
                    ).values()
                ]
            ),
            "apiSystemCpuPct": stats(
                [
                    v * 100.0
                    for v in prom_values(prom_record, "api_system_cpu", win_start, win_end).values()
                ]
            ),
            "apiHeapUsedMiB": stats([v / (1024**2) for v in heap_used.values()]),
            "apiHeapRatioPct": stats(heap_pct),
            "apiNonHeapUsedMiB": stats(
                [
                    v / (1024**2)
                    for v in prom_values(
                        prom_record, "api_nonheap_used_bytes", win_start, win_end
                    ).values()
                ]
            ),
            "apiGcPauseMsPerSec": stats(
                [
                    v * 1000.0
                    for v in prom_values(
                        prom_record, "api_gc_pause_rate", win_start, win_end
                    ).values()
                ]
            ),
            "aiInFlight": stats(
                list(prom_values(prom_record, "ai_inflight", win_start, win_end).values())
            ),
            "aiDurationP95Ms": stats(
                [
                    v * 1000.0
                    for v in prom_values(
                        prom_record, "ai_duration_p95_sec", win_start, win_end
                    ).values()
                ]
            ),
            "aiRssMiB": stats(
                [
                    v / (1024**2)
                    for v in prom_values(prom_record, "ai_rss_bytes", win_start, win_end).values()
                ]
            ),
            "aiCpuCores": stats(
                list(prom_values(prom_record, "ai_cpu_cores", win_start, win_end).values())
            ),
        }

        qp_cnt, qp_span = prom_counter_delta(prom_record, "queue_process_count", win_start, win_end)
        qp_sum, _ = prom_counter_delta(prom_record, "queue_process_sum", win_start, win_end)
        qw_cnt, qw_span = prom_counter_delta(prom_record, "queue_wait_count", win_start, win_end)
        qw_sum, _ = prom_counter_delta(prom_record, "queue_wait_sum", win_start, win_end)
        deg_cnt, deg_span = prom_counter_delta(prom_record, "degraded_total", win_start, win_end)
        deg_by_reason = prom_counter_delta_by_label(
            prom_record, "degraded_total", "reason", win_start, win_end
        )
        wt_cnt, _ = prom_counter_delta(prom_record, "wait_timeout_total", win_start, win_end)
        exp_by_stage = prom_counter_delta_by_label(
            prom_record, "queue_expired_total", "stage", win_start, win_end
        )
        ai_cnt, ai_span = prom_counter_delta(prom_record, "ai_duration_count", win_start, win_end)
        ai_sum, _ = prom_counter_delta(prom_record, "ai_duration_sum", win_start, win_end)

        span_sec = qp_span or deg_span or ai_span or WINDOW_DURATION_SEC
        ai_failed_deg = deg_by_reason.get("AI_PATH_FAILED", 0.0)
        # inmemory에서는 워커 완료 건수(qp_cnt) 중 AI_PATH_FAILED와 ai 단계 만료를 뺀 값이
        # 곧 응답 완료(ANSWERED)다.
        inmem_ans_est = max(0.0, qp_cnt - ai_failed_deg - exp_by_stage.get("ai", 0.0))
        inmem_tot_est = inmem_ans_est + deg_cnt

        server_window = {
            "spanSec": span_sec,
            "queueProcessCount": round(qp_cnt, 1),
            "queueProcessPerSec": round(qp_cnt / span_sec, 4) if span_sec else None,
            "queueProcessMeanMs": round(qp_sum / qp_cnt * 1000.0, 2) if qp_cnt > 0 else None,
            "queueWaitCount": round(qw_cnt, 1),
            "queueWaitPerSec": round(qw_cnt / (qw_span or span_sec), 4) if span_sec else None,
            "queueWaitMeanMs": round(qw_sum / qw_cnt * 1000.0, 2) if qw_cnt > 0 else None,
            "degradedTotal": round(deg_cnt, 1),
            "degradedPerSec": round(deg_cnt / span_sec, 4) if span_sec else None,
            "degradedByReason": deg_by_reason,
            "waitTimeoutTotal": round(wt_cnt, 1),
            "queueExpiredByStage": exp_by_stage,
            "queueExpiredTotal": round(sum(exp_by_stage.values()), 1),
            "aiDurationCount": round(ai_cnt, 1),
            "aiDurationPerSec": round(ai_cnt / (ai_span or span_sec), 4) if span_sec else None,
            "aiDurationMeanMs": round(ai_sum / ai_cnt * 1000.0, 2) if ai_cnt > 0 else None,
            "inmemoryAnsweredCountEst": round(inmem_ans_est, 1) if impl == "inmemory" else None,
            "inmemoryAnsweredPerSecEst": round(inmem_ans_est / span_sec, 6)
            if impl == "inmemory" and span_sec
            else None,
            "inmemoryAnsweredRateEst": round(inmem_ans_est / inmem_tot_est, 6)
            if impl == "inmemory" and inmem_tot_est > 0
            else None,
        }

        c_state_vals = list(
            prom_values(prom_record, "api_ai_circuit_state", win_start, win_end).values()
        )
        c_fail_delta, _ = prom_counter_delta(prom_record, "api_ai_call_failure", win_start, win_end)
        c_short_delta, _ = prom_counter_delta(
            prom_record, "api_ai_call_short_circuited", win_start, win_end
        )
        c_open_delta, _ = prom_counter_delta(prom_record, "api_ai_circuit_open", win_start, win_end)
        if not c_state_vals and config_data:
            after_c = config_data.get("after", {}).get("aiCircuit", {})
            before_c = config_data.get("before", {}).get("aiCircuit", {})
            c_state_vals = [float(after_c.get("state") or 0.0)]
            c_fail_delta = float((after_c.get("calls") or {}).get("outcome=failure", 0.0)) - float(
                (before_c.get("calls") or {}).get("outcome=failure", 0.0)
            )
            c_short_delta = float(
                (after_c.get("calls") or {}).get("outcome=short_circuited", 0.0)
            ) - float((before_c.get("calls") or {}).get("outcome=short_circuited", 0.0))
            c_open_delta = float((after_c.get("transitions") or {}).get("to=open", 0.0)) - float(
                (before_c.get("transitions") or {}).get("to=open", 0.0)
            )
        circuit_summary = {
            "maxState": max(c_state_vals) if c_state_vals else 0.0,
            "failureDelta": round(c_fail_delta, 1),
            "shortCircuitedDelta": round(c_short_delta, 1),
            "openTransitionDelta": round(c_open_delta, 1),
        }

    app_res = (
        parse_host_resources(host_dir, label, win_start, win_end)
        if host_dir.exists() and win_end > win_start
        else {}
    )
    ai_res = (
        parse_host_resources(host_dir / "ai", f"{label}-ai", win_start, win_end)
        if (host_dir / "ai").exists() and win_end > win_start
        else {}
    )
    if not app_res.get("hostCpuPct"):
        problems.append("missing_app_host_csv")
    if not ai_res.get("hostCpuPct"):
        problems.append("missing_ai_host_csv")

    cw_summary = {
        role: read_cloudwatch_cpu(raw_dir, stamp, role, round_key)
        for role in ("app", "ai", "broker", "edge", "obs", "gen-controller", "gen-agent")
    }

    if problems:
        status = "incomplete"
    elif window_coverage == "census_window":
        status = "complete"
    else:
        status = "sample_workers"

    answered_tps = observed["answeredPerSecond"] if status == "complete" else None
    if status == "complete":
        effective_tps = observed["answeredPerSecond"]
        effective_tps_source = "exact_10_workers"
        effective_rate = observed["answeredRate"]
    elif status == "sample_workers" and impl == "inmemory":
        effective_tps = server_window.get("inmemoryAnsweredPerSecEst")
        effective_tps_source = "prometheus_480s_server_counter_delta"
        effective_rate = server_window.get("inmemoryAnsweredRateEst")
    elif status == "sample_workers" and impl == "kafka":
        effective_tps = outcome_win.get("answeredTps") or observed.get(
            "workerScaledAnsweredPerSecond"
        )
        effective_tps_source = (
            "outcome_csv_10_workers_window"
            if outcome_win.get("answeredTps") is not None
            else "exact_worker_scaled"
        )
        effective_rate = outcome_win.get("answeredRate") or observed.get("answeredRate")
    else:
        effective_tps = None
        effective_tps_source = None
        effective_rate = None

    return {
        "stamp": stamp,
        "issue": issue,
        "roundKey": round_key,
        "impl": impl,
        "threads": threads,
        "parallelism": parallelism,
        "rep": rep,
        "status": status,
        "problems": sorted(set(problems)),
        "warnings": sorted(set(warnings)),
        "manifestProblems": manifest_problems,
        "workerCheck": worker_check,
        "kafka": kafka_info,
        "abort": abort_info,
        "window": {
            "startEpochSec": win_start,
            "endEpochSec": win_end,
            "durationSec": WINDOW_DURATION_SEC,
            "roundStartEpochSec": start_sec,
            "roundEndEpochSec": end_sec,
        },
        "answeredTPS": answered_tps,
        "effectiveAnsweredTPS": effective_tps,
        "effectiveAnsweredTPSSource": effective_tps_source,
        "effectiveAnsweredRate": effective_rate,
        "observedAnsweredPerSecond": observed["answeredPerSecond"],
        "observed": observed,
        "exactCensus": exact_census,
        "outcomeWindow": outcome_win,
        "answeredP95": ans_p95,
        "controllerWindow": ctrl_win,
        "serverWindow": server_window,
        "prometheus": prom_summary,
        "circuit": circuit_summary,
        "scrape": scrape_summary,
        "resources": {
            "app": app_res,
            "ai": ai_res,
            "cloudwatch": cw_summary,
        },
    }


# ---- 중단 규칙 및 후보 선정 ----


def evaluate_inmemory_sweep(rounds: list[dict]) -> dict:
    """`inmemory` `r1` 탐색 회차(`p12 -> 24 -> 48 -> 96 -> 192 -> 384`)에 중단 규칙을 적용합니다."""
    r1_by_p: dict[int, dict] = {}
    for item in rounds:
        if (
            item.get("impl") == "inmemory"
            and item.get("rep") == 1
            and item.get("status") in {"complete", "sample_workers"}
            and item.get("effectiveAnsweredTPS") is not None
        ):
            r1_by_p[int(item["parallelism"])] = item

    steps_evaluated: list[dict] = []
    consecutive_stalled = 0
    stopped_at_p: int | None = None
    stop_reason: str | None = None

    ordered_ps = [p for p in INMEMORY_SWEEP_STEPS if p in r1_by_p]
    for idx, p_val in enumerate(ordered_ps):
        cur = r1_by_p[p_val]
        cur_tps = float(cur["effectiveAnsweredTPS"])
        cur_rate = float(cur["effectiveAnsweredRate"] or 0.0)
        cur_mean = cur.get("observed", {}).get("answeredMeanMs")
        cur_p95 = cur.get("answeredP95", {}).get("upperMs")
        cur_circuit_open = float(cur.get("circuit", {}).get("openTransitionDelta") or 0.0)

        if idx == 0:
            steps_evaluated.append(
                {
                    "parallelism": p_val,
                    "roundKey": cur["roundKey"],
                    "effectiveAnsweredTPS": cur_tps,
                    "effectiveAnsweredRate": cur_rate,
                    "answeredMeanMs": cur_mean,
                    "answeredP95UpperMs": cur_p95,
                    "tpsGainPct": None,
                    "rateGainPp": None,
                    "p95Improved": None,
                    "stalledStep": False,
                    "consecutiveStalled": 0,
                }
            )
            continue

        prev = r1_by_p[ordered_ps[idx - 1]]
        prev_tps = float(prev["effectiveAnsweredTPS"])
        prev_rate = float(prev["effectiveAnsweredRate"] or 0.0)
        prev_p95 = prev.get("answeredP95", {}).get("upperMs")

        tps_gain_pct = ((cur_tps - prev_tps) / prev_tps * 100.0) if prev_tps > 0 else 0.0
        rate_gain_pp = (cur_rate - prev_rate) * 100.0
        p95_improved = cur_p95 is not None and prev_p95 is not None and int(cur_p95) < int(prev_p95)
        stalled = tps_gain_pct < 5.0 and rate_gain_pp <= 0.5 and not p95_improved
        if stalled:
            consecutive_stalled += 1
        else:
            consecutive_stalled = 0

        steps_evaluated.append(
            {
                "parallelism": p_val,
                "roundKey": cur["roundKey"],
                "effectiveAnsweredTPS": cur_tps,
                "effectiveAnsweredRate": cur_rate,
                "answeredMeanMs": cur_mean,
                "answeredP95UpperMs": cur_p95,
                "tpsGainPct": round(tps_gain_pct, 2),
                "rateGainPp": round(rate_gain_pp, 4),
                "p95Improved": p95_improved,
                "stalledStep": stalled,
                "consecutiveStalled": consecutive_stalled,
                "circuitOpenDelta": cur_circuit_open,
            }
        )
        if consecutive_stalled >= 2 and stopped_at_p is None:
            stopped_at_p = p_val
            stop_reason = "two_consecutive_steps_under_5pct_tps_gain"

    aborted_inmemory = [
        r["parallelism"]
        for r in rounds
        if r.get("impl") == "inmemory" and "aborted" in r.get("problems", [])
    ]
    if aborted_inmemory and stopped_at_p is None:
        stopped_at_p = min(aborted_inmemory)
        stop_reason = "abort_condition_triggered"

    upper_bound_unconfirmed = (
        384 in r1_by_p
        and stopped_at_p is None
        and bool(steps_evaluated)
        and (steps_evaluated[-1].get("tpsGainPct") or 0.0) >= 5.0
    )

    return {
        "steps": steps_evaluated,
        "stoppedAtParallelism": stopped_at_p,
        "stopReason": stop_reason,
        "upperBoundReachedWithoutPlateau": upper_bound_unconfirmed,
    }


def choose_candidate(rounds: list[dict], *, impl: str = "inmemory") -> dict:
    """응답 품질 기준(평균·p95 <= 2,000ms, 서킷 열림 0)을 만족하는 후보 `p*`를 고릅니다.

    단일 탐색(`r1`)과 재확인(`r2`)이 모두 존재하고 품질 기준을 통과해야 확정(`confirmed=True`)으로
    표시하며, 탐색 단계에서는 `provisionalParallelism`으로 예비 후보를 돌려줍니다.
    """
    valid = [
        r
        for r in rounds
        if r.get("impl") == impl
        and r.get("status") in {"complete", "sample_workers"}
        and r.get("effectiveAnsweredTPS") is not None
    ]
    if not valid:
        return {
            "impl": impl,
            "parallelism": None,
            "provisionalParallelism": None,
            "confirmed": False,
            "reason": "no_valid_rounds",
        }

    def passes_quality(item: dict) -> bool:
        mean_ms = item.get("observed", {}).get("answeredMeanMs")
        p95_upper = item.get("answeredP95", {}).get("upperMs")
        c_open = float(item.get("circuit", {}).get("openTransitionDelta") or 0.0)
        err_cnt = int(item.get("observed", {}).get("httpOrTransportErrorCount") or 0)
        return (
            mean_ms is not None
            and mean_ms <= 2000.0
            and p95_upper is not None
            and p95_upper <= 2000
            and c_open == 0.0
            and err_cnt == 0
        )

    by_p: dict[int, list[dict]] = {}
    for item in valid:
        by_p.setdefault(int(item["parallelism"]), []).append(item)

    qualifying_r1 = [
        items[0]
        for p_val, items in sorted(by_p.items())
        if any(r.get("rep") == 1 and passes_quality(r) for r in items)
    ]
    if not qualifying_r1:
        # 2,000ms 이내가 없으면 가장 높은 effectiveAnsweredTPS 점을 예비 비교점으로 기록한다.
        best_any = max(valid, key=lambda r: float(r["effectiveAnsweredTPS"]))
        return {
            "impl": impl,
            "parallelism": None,
            "provisionalParallelism": int(best_any["parallelism"]),
            "confirmed": False,
            "reason": "no_point_within_2000ms_latency_target",
        }

    peak_tps = max(
        float(
            next(r["effectiveAnsweredTPS"] for r in by_p[int(item["parallelism"])] if r["rep"] == 1)
        )
        for item in qualifying_r1
    )
    # 최고 처리량의 95% 이상을 달성하는 가장 작은 병렬도 p* 선택 (과도한 동시성/하류 압력 방지)
    provisional_p = min(
        int(item["parallelism"])
        for item in qualifying_r1
        if float(
            next(r["effectiveAnsweredTPS"] for r in by_p[int(item["parallelism"])] if r["rep"] == 1)
        )
        >= peak_tps * 0.95
    )

    p_rounds = by_p.get(provisional_p, [])
    confirmed = len(p_rounds) >= 2 and all(passes_quality(r) for r in p_rounds)
    return {
        "impl": impl,
        "parallelism": provisional_p if confirmed else None,
        "provisionalParallelism": provisional_p,
        "confirmed": confirmed,
        "peakEffectiveAnsweredTPS": round(peak_tps, 4),
        "reason": "confirmed_with_r2" if confirmed else "awaiting_r2_confirmation",
    }


def select_representative_points(rounds: list[dict], inmemory_candidate: dict) -> dict:
    """자체 큐 탐색 결과에서 대표 두 점(`p12`와 후보 `p*`) 및 Kafka 실제 대조 점을 정리합니다."""
    cand_p = inmemory_candidate.get("parallelism") or inmemory_candidate.get(
        "provisionalParallelism"
    )
    inmem_ps = sorted(
        {
            int(r["parallelism"])
            for r in rounds
            if r.get("impl") == "inmemory" and r.get("status") in {"complete", "sample_workers"}
        }
    )
    second_p = cand_p if cand_p and cand_p != 12 else (inmem_ps[-1] if len(inmem_ps) > 1 else 12)
    target_pair = sorted({12, second_p}) if second_p else [12]

    kafka_ps = sorted(
        {
            int(r["parallelism"])
            for r in rounds
            if r.get("impl") == "kafka" and r.get("status") in {"complete", "sample_workers"}
        }
    )
    same_p_compared = bool(cand_p and cand_p in kafka_ps)
    return {
        "inmemoryRepresentativePoints": target_pair,
        "kafkaComparedPoints": kafka_ps,
        "sameCandidateParallelismCompared": same_p_compared,
        "note": (
            f"자체 큐 기준점 p12와 후보 p{cand_p} 동일 병렬도에서 Kafka 대조 완료"
            if same_p_compared
            else f"자체 큐 후보 p{cand_p}와 Kafka 비교점({kafka_ps}) 분리 기록"
        ),
    }


# ---- 시계열 추출 및 도표 생성 ----


def observed_timeline(raw_dir: Path, point: dict) -> list[dict]:
    """단일 회차의 30초 구간별 완료 건수·답변율·지연 평균 시계열을 생성합니다."""
    stamp = point["stamp"]
    round_key = point["roundKey"]
    exact_path = raw_dir / f"{stamp}-exact-{round_key}.json"
    start_sec = int(point["window"]["roundStartEpochSec"])
    selected, _, _ = load_exact_window(
        exact_path,
        round_key,
        int(point["window"]["startEpochSec"]),
        int(point["window"]["endEpochSec"]),
    )
    bins: dict[int, dict[str, int]] = {
        offset: {"answered": 0, "degraded": 0, "errors": 0, "ans_nanos": 0}
        for offset in range(0, WINDOW_END_OFFSET_SEC, TIMELINE_BIN_SEC)
    }
    for snap in selected.values():
        seen: set[tuple[int, str]] = set()
        for row in snap.get("rows", []):
            if len(row) != 4:
                continue
            sec, label, count, nanos = int(row[0]), str(row[1]), int(row[2]), int(row[3])
            if (sec, label) in seen:
                continue
            seen.add((sec, label))
            rel = sec - start_sec
            if not (0 <= rel < WINDOW_END_OFFSET_SEC):
                continue
            b_start = (rel // TIMELINE_BIN_SEC) * TIMELINE_BIN_SEC
            slot = bins[b_start]
            if label == "ANSWERED":
                slot["answered"] += count
                slot["ans_nanos"] += nanos
            elif label.startswith("DEGRADED:"):
                slot["degraded"] += count
            elif label == "TRANSPORT_ERROR" or label.startswith("HTTP_"):
                slot["errors"] += count

    rows: list[dict] = []
    for b_start, slot in sorted(bins.items()):
        total = slot["answered"] + slot["degraded"] + slot["errors"]
        rows.append(
            {
                "roundKey": round_key,
                "impl": point["impl"],
                "parallelism": point["parallelism"],
                "rep": point["rep"],
                "elapsedStartSec": b_start,
                "elapsedEndSec": b_start + TIMELINE_BIN_SEC,
                "observedCompletionCount": total,
                "answeredCount": slot["answered"],
                "degradedCount": slot["degraded"],
                "errorCount": slot["errors"],
                "answeredPerSecond": round(slot["answered"] / TIMELINE_BIN_SEC, 4)
                if total > 0
                else None,
                "answeredRate": round(slot["answered"] / total, 6) if total > 0 else None,
                "answeredMeanMs": round(slot["ans_nanos"] / slot["answered"] / 1e6, 2)
                if slot["answered"] > 0
                else None,
            }
        )
    return rows


def display_points(
    series: dict[int, float], start_sec: int, step_sec: int = 5
) -> tuple[list[float], list[float]]:
    """결측 구간에 `NaN`을 끼워 넣어 선 그래프가 빈 표본 구간을 가로질러 이어지지 않게 합니다."""
    xs: list[float] = []
    ys: list[float] = []
    prev_sec: int | None = None
    for sec, val in sorted(series.items()):
        if prev_sec is not None and sec - prev_sec > step_sec * 1.5:
            xs.append(float("nan"))
            ys.append(float("nan"))
        xs.append(float(sec - start_sec))
        ys.append(float(val))
        prev_sec = sec
    return xs, ys


def write_outputs(summary: dict, figure_dir: Path, raw_dir: Path = RAW_DIR) -> None:
    """집계 요약에서 CSV 2종과 비교·시계열 그래프(PNG·SVG)를 생성합니다."""
    rounds = [
        r for r in summary.get("rounds", []) if r.get("status") in {"complete", "sample_workers"}
    ]
    if not rounds:
        return

    import matplotlib  # noqa: PLC0415

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: PLC0415

    figure_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {"font.family": "Malgun Gothic", "font.size": 9.5, "axes.unicode_minus": False}
    )

    # 1. rounds.csv 저장
    csv_rows: list[dict] = []
    for r in summary.get("rounds", []):
        obs = r.get("observed", {})
        srv = r.get("serverWindow", {})
        prom = r.get("prometheus", {})
        res = r.get("resources", {})
        app_c = (res.get("app", {}).get("containers") or {}).get("api", {})
        cw = res.get("cloudwatch", {})
        csv_rows.append(
            {
                "roundKey": r.get("roundKey"),
                "stamp": r.get("stamp"),
                "issue": r.get("issue"),
                "impl": r.get("impl"),
                "threads": r.get("threads"),
                "parallelism": r.get("parallelism"),
                "rep": r.get("rep"),
                "status": r.get("status"),
                "windowCoverage": obs.get("windowCoverage"),
                "workerProcessCount": obs.get("workerProcessCount"),
                "effectiveAnsweredTPS": r.get("effectiveAnsweredTPS"),
                "effectiveAnsweredTPSSource": r.get("effectiveAnsweredTPSSource"),
                "effectiveAnsweredRate": r.get("effectiveAnsweredRate"),
                "observedAnsweredPerSecond": obs.get("answeredPerSecond"),
                "workerScaledAnsweredPerSecond": obs.get("workerScaledAnsweredPerSecond"),
                "observedAnsweredRate": obs.get("answeredRate"),
                "answeredMeanMs": obs.get("answeredMeanMs"),
                "answeredP95LowerMs": r.get("answeredP95", {}).get("lowerMs"),
                "answeredP95UpperMs": r.get("answeredP95", {}).get("upperMs"),
                "controllerHttpTps": r.get("controllerWindow", {}).get("httpTps"),
                "controllerMeanMs": r.get("controllerWindow", {}).get("meanMs"),
                "serverQueueProcessCount": srv.get("queueProcessCount"),
                "serverQueueProcessPerSec": srv.get("queueProcessPerSec"),
                "serverQueueProcessMeanMs": srv.get("queueProcessMeanMs"),
                "serverQueueWaitCount": srv.get("queueWaitCount"),
                "serverQueueWaitMeanMs": srv.get("queueWaitMeanMs"),
                "serverDegradedTotal": srv.get("degradedTotal"),
                "serverDegradedQueueSaturated": (srv.get("degradedByReason") or {}).get(
                    "QUEUE_SATURATED", 0.0
                ),
                "serverDegradedWaitTimeout": (srv.get("degradedByReason") or {}).get(
                    "WAIT_TIMEOUT", 0.0
                ),
                "serverDegradedAiPathFailed": (srv.get("degradedByReason") or {}).get(
                    "AI_PATH_FAILED", 0.0
                ),
                "serverQueueExpiredQueue": (srv.get("queueExpiredByStage") or {}).get("queue", 0.0),
                "serverQueueExpiredAi": (srv.get("queueExpiredByStage") or {}).get("ai", 0.0),
                "serverAiDurationCount": srv.get("aiDurationCount"),
                "serverAiDurationMeanMs": srv.get("aiDurationMeanMs"),
                "queueDepthMean": (prom.get("queueDepth") or {}).get("mean"),
                "queueDepthMax": (prom.get("queueDepth") or {}).get("max"),
                "queueActiveMean": (prom.get("queueActive") or {}).get("mean"),
                "queueActiveMax": (prom.get("queueActive") or {}).get("max"),
                "pendingMean": (prom.get("recommendationPending") or {}).get("mean"),
                "pendingMax": (prom.get("recommendationPending") or {}).get("max"),
                "aiInFlightMean": (prom.get("aiInFlight") or {}).get("mean"),
                "aiInFlightMax": (prom.get("aiInFlight") or {}).get("max"),
                "apiHeapMeanMiB": (prom.get("apiHeapUsedMiB") or {}).get("mean"),
                "apiHeapMaxMiB": (prom.get("apiHeapUsedMiB") or {}).get("max"),
                "appHostCpuMeanPct": (res.get("app", {}).get("hostCpuPct") or {}).get("mean"),
                "apiContainerCpuMeanPct": (app_c.get("cpuPct") or {}).get("mean"),
                "apiContainerMemMeanMiB": (app_c.get("memoryMiB") or {}).get("mean"),
                "aiHostCpuMeanPct": (res.get("ai", {}).get("hostCpuPct") or {}).get("mean"),
                "aiAndChromaCpuMeanPct": (res.get("ai", {}).get("aiAndChromaCpuPctSum") or {}).get(
                    "mean"
                ),
                "aiRssMeanMiB": (prom.get("aiRssMiB") or {}).get("mean"),
                "brokerCwCpuAvgPct": (cw.get("broker") or {}).get("averagePct"),
                "brokerCwCpuMaxPct": (cw.get("broker") or {}).get("maximumPct"),
                "circuitOpenDelta": r.get("circuit", {}).get("openTransitionDelta"),
            }
        )
    if csv_rows:
        with (figure_dir / "rounds.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(csv_rows[0].keys()))
            writer.writeheader()
            writer.writerows(csv_rows)

    # 2. observed-timeline.csv 저장
    timeline_rows: list[dict] = []
    for r in rounds:
        timeline_rows.extend(observed_timeline(raw_dir, r))
    if timeline_rows:
        with (figure_dir / "observed-timeline.csv").open(
            "w", newline="", encoding="utf-8"
        ) as handle:
            writer = csv.DictWriter(handle, fieldnames=list(timeline_rows[0].keys()))
            writer.writeheader()
            writer.writerows(timeline_rows)

    def save_fig(fig: plt.Figure, stem: str, caption: str) -> None:
        fig.text(0.015, 0.012, caption, fontsize=8.5)
        fig.tight_layout(rect=(0, 0.055, 1, 0.94))
        for ext in ("png", "svg"):
            fig.savefig(figure_dir / f"{stem}.{ext}", dpi=180, facecolor="white")
        svg_path = figure_dir / f"{stem}.svg"
        svg_path.write_text(
            "\n".join(line.rstrip() for line in svg_path.read_text(encoding="utf-8").splitlines())
            + "\n",
            encoding="utf-8",
        )
        plt.close(fig)

    # 3. 그림 1: worker-sweep (자체 큐 병렬도 확장 + Kafka 대조 곡선)
    fig, axes = plt.subplots(2, 3, figsize=(15, 8.8))
    fig.suptitle(
        "C 워커 처리 범위 탐색 — 자체 큐(inmemory) 단계 확장 및 Kafka 대표 점 대조 (#460)",
        fontsize=12.5,
    )
    style_map = {
        ("inmemory", 1): ("#0072B2", "o", "-", "자체 큐 r1 (탐색)"),
        ("inmemory", 2): ("#56B4E9", "s", "--", "자체 큐 r2 (재확인)"),
        ("kafka", 1): ("#D55E00", "^", "-", "Kafka r1 (대조)"),
        ("kafka", 2): ("#E69F00", "D", "--", "Kafka r2 (재확인)"),
    }

    for (impl, rep), (color, marker, ls, lbl) in style_map.items():
        sub = sorted(
            [r for r in rounds if r["impl"] == impl and r["rep"] == rep],
            key=lambda x: int(x["parallelism"]),
        )
        if not sub:
            continue
        xs = [int(r["parallelism"]) for r in sub]
        tps_y = [float(r["effectiveAnsweredTPS"] or 0.0) for r in sub]
        rate_y = [float(r["effectiveAnsweredRate"] or 0.0) * 100.0 for r in sub]
        mean_y = [float(r["observed"]["answeredMeanMs"] or 0.0) for r in sub]
        p95_y = [float(r["answeredP95"]["upperMs"] or 0.0) for r in sub]
        wait_y = [float(r["serverWindow"].get("queueWaitMeanMs") or 0.0) for r in sub]
        proc_y = [float(r["serverWindow"].get("queueProcessMeanMs") or 0.0) for r in sub]
        ai_inf_y = [
            float((r["prometheus"].get("aiInFlight") or {}).get("mean") or 0.0) for r in sub
        ]
        ai_cpu_y = [
            float(
                (r["resources"].get("ai", {}).get("aiAndChromaCpuPctSum") or {}).get("mean")
                or (r["resources"].get("ai", {}).get("hostCpuPct") or {}).get("mean")
                or 0.0
            )
            for r in sub
        ]

        axes[0, 0].plot(xs, tps_y, color=color, marker=marker, linestyle=ls, label=lbl)
        axes[0, 1].plot(xs, rate_y, color=color, marker=marker, linestyle=ls, label=lbl)
        axes[0, 2].plot(xs, mean_y, color=color, marker=marker, linestyle=ls, label=f"{lbl} 평균")
        axes[0, 2].plot(
            xs,
            p95_y,
            color=color,
            marker=marker,
            linestyle=":",
            alpha=0.75,
            label=f"{lbl} p95 상한",
        )
        axes[1, 0].plot(
            xs, wait_y, color=color, marker=marker, linestyle=ls, label=f"{lbl} 큐 대기"
        )
        axes[1, 0].plot(
            xs, proc_y, color=color, marker="x", linestyle=":", alpha=0.8, label=f"{lbl} 워커 처리"
        )
        axes[1, 1].plot(xs, ai_inf_y, color=color, marker=marker, linestyle=ls, label=lbl)
        axes[1, 2].plot(xs, ai_cpu_y, color=color, marker=marker, linestyle=ls, label=lbl)

    from matplotlib.ticker import ScalarFormatter  # noqa: PLC0415

    axes[0, 2].axhline(
        2000, color="#CC0000", linestyle="--", linewidth=1.0, label="K-3 2,000ms 기준"
    )
    axes[0, 2].set_ylim(800, 8600)
    axes[1, 0].set_ylim(-200, 6200)
    panel_meta = [
        (axes[0, 0], "480초 유효 답변 처리량 (ANSWERED 건/초)", "건/초", "lower right", 1),
        (axes[0, 1], "480초 유효 답변율 (ANSWERED / 완료 요청, %)", "%", "lower right", 1),
        (axes[0, 2], "480초 비저하(ANSWERED) 지연 평균 및 p95 상한 (ms)", "ms", "upper right", 2),
        (axes[1, 0], "서버 큐 대기 평균 vs 워커 처리 평균 (ms)", "ms", "upper right", 1),
        (axes[1, 1], "AI 컨테이너 동시 처리 수 평균 (in-flight, 건)", "건", "upper left", 1),
        (axes[1, 2], "AI+Chroma 컨테이너 CPU 합산 평균 (%, 200%=2코어)", "%", "lower right", 1),
    ]
    all_ps = sorted({int(r["parallelism"]) for r in rounds})
    for ax, title, ylabel, leg_loc, leg_cols in panel_meta:
        ax.set_title(title)
        ax.set_xlabel("워커/컨슈머 병렬도 (p, log2 눈금)")
        ax.set_ylabel(ylabel)
        ax.set_xscale("log", base=2)
        ax.set_xticks(all_ps)
        ax.xaxis.set_major_formatter(ScalarFormatter())
        ax.minorticks_off()
        ax.grid(True, linestyle="--", alpha=0.4)
        ax.legend(loc=leg_loc, ncol=leg_cols, fontsize=6.9, framealpha=0.88)

    save_fig(
        fig,
        "worker-sweep",
        "주: 모든 수치는 870초 부하 중 [390s, 870s) 480초 집계 구간 기준이다. "
        "inmemory p12(#416 재사용)는 워커 5개 로그 회전 표본이라 처리량·답변율은 "
        "Prometheus 480초 서버 카운터 차이(10.71건/초, 3.29%)를 함께 표기했다.",
    )

    # 4. 그림 2: worker-sweep-timeline (Prometheus 5초 시계열 비교)
    fig, axes = plt.subplots(2, 2, figsize=(14, 8.2))
    fig.suptitle(
        "워커 병렬도 및 큐 구현체별 부하 중 5초 시계열 (UTC epoch 정렬, [390s, 870s) 집계 구간)",
        fontsize=12.5,
    )
    palette = [
        "#0072B2",
        "#009E73",
        "#56B4E9",
        "#CC79A7",
        "#E69F00",
        "#D55E00",
        "#332288",
        "#882255",
    ]
    r1_rounds = sorted(
        [r for r in rounds if r["rep"] == 1],
        key=lambda x: (0 if x["impl"] == "inmemory" else 1, int(x["parallelism"])),
    )
    for idx, r in enumerate(r1_rounds):
        prom_path = raw_dir / f"{r['stamp']}-prom-{r['roundKey']}.json"
        if not prom_path.exists():
            continue
        prec = read_json(prom_path)
        t0 = int(r["window"]["roundStartEpochSec"])
        q_start, q_end = t0, int(r["window"]["roundEndEpochSec"])
        color = palette[idx % len(palette)]
        ls = "-" if r["impl"] == "inmemory" else "--"
        lbl = f"{'자체 큐' if r['impl'] == 'inmemory' else 'Kafka'} p{r['parallelism']}"

        xs, ys = display_points(prom_values(prec, "queue_depth", q_start, q_end), t0)
        axes[0, 0].plot(xs, ys, color=color, linestyle=ls, linewidth=1.3, label=lbl)

        xs, ys = display_points(prom_values(prec, "recommendation_pending", q_start, q_end), t0)
        axes[0, 1].plot(xs, ys, color=color, linestyle=ls, linewidth=1.3, label=lbl)

        xs, ys = display_points(prom_values(prec, "ai_inflight", q_start, q_end), t0)
        axes[1, 0].plot(xs, ys, color=color, linestyle=ls, linewidth=1.3, label=lbl)

        heap_s = {
            k: v / (1024**2)
            for k, v in prom_values(prec, "api_heap_used_bytes", q_start, q_end).items()
        }
        xs, ys = display_points(heap_s, t0)
        axes[1, 1].plot(xs, ys, color=color, linestyle=ls, linewidth=1.3, label=lbl)

    tl_meta = [
        (axes[0, 0], "큐 적체 길이 / 부하 중 Kafka 파티션 records-lag 합 (건)"),
        (axes[0, 1], "서블릿 비동기 대기 요청 수 (recommendation_pending, 건)"),
        (axes[1, 0], "AI 컨테이너 동시 처리 수 (recommendation_inflight, 건)"),
        (axes[1, 1], "Spring JVM Heap 사용량 (MiB)"),
    ]
    for ax, title in tl_meta:
        ax.axvspan(390, 870, color="#E8F5E9", alpha=0.55)
        ax.set_title(title)
        ax.set_xlabel("회차 시작 후 경과 시간 (초)")
        ax.set_xlim(0, 880)
        ax.grid(True, linestyle="--", alpha=0.4)
        ax.legend(loc="upper left", fontsize=8.0, ncol=2)

    save_fig(
        fig,
        "worker-sweep-timeline",
        "주: 초록 음영([390s, 870s))이 480초 집계 구간이다. "
        "Kafka의 queue_depth는 부하 종료 후가 아니라 부하 중 5초마다 수집한 "
        "파티션 records-lag 합이다.",
    )


def build_summary(
    raw_dir: Path,
    manifest_path: Path,
    ledger_path: Path,
    *,
    entries: list[dict] | None = None,
) -> dict:
    """장부에서 `#416` 재사용 회차와 `#460` 회차를 모아 전체 요약을 생성합니다."""
    manifest = read_json(manifest_path) if manifest_path.exists() else {}
    raw_entries = entries if entries is not None else load_worker_entries(ledger_path)
    rounds = [collect_round(raw_dir, item, manifest) for item in raw_entries]
    inmem_sweep = evaluate_inmemory_sweep(rounds)
    inmem_cand = choose_candidate(rounds, impl="inmemory")
    kafka_cand = choose_candidate(rounds, impl="kafka")
    rep_points = select_representative_points(rounds, inmem_cand)

    issue_460_count = sum(1 for item in raw_entries if int(item.get("issue") or 0) == 460)
    reused_416_count = sum(1 for item in raw_entries if int(item.get("issue") or 0) == 416)

    return {
        "generatedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "manifest": str(manifest_path),
        "ledger": str(ledger_path),
        "roundCounts": {
            "issue460Executed": issue_460_count,
            "issue460Cap": 10,
            "reusedFrom416": reused_416_count,
            "totalAnalyzed": len(rounds),
        },
        "inmemorySweep": inmem_sweep,
        "inmemoryCandidate": inmem_cand,
        "kafkaCandidate": kafka_cand,
        "representativeComparison": rep_points,
        "rounds": rounds,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="#460 C 워커 처리 범위 탐색 및 Kafka 대조 집계·시각화 도구"
    )
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--manifest", type=Path, default=MANIFEST_PATH)
    parser.add_argument("--ledger", type=Path, default=LEDGER_PATH)
    parser.add_argument("--chunk-dir", type=Path, default=DEFAULT_CHUNK_DIR)
    parser.add_argument("--check-inputs", action="store_true")
    parser.add_argument("--recover-rolled-logs", action="store_true")
    parser.add_argument("--round-key", default="")
    parser.add_argument("--stamp", default="")
    parser.add_argument("--base", default="http://localhost:18081")
    parser.add_argument("--summary-out", type=Path)
    parser.add_argument("--figure-dir", type=Path)
    args = parser.parse_args(argv)

    if args.recover_rolled_logs:
        if not args.round_key or not args.stamp:
            parser.error("--recover-rolled-logs 에는 --round-key 와 --stamp 가 필요합니다")
        res = recover_rolled_logs_from_controller(
            args.raw_dir, args.stamp, args.round_key, args.base
        )
        print(json.dumps(res, ensure_ascii=False))
        return 0

    if args.check_inputs:
        manifest = read_json(args.manifest)
        probs = input_problems(manifest, args.chunk_dir)
        if probs:
            for p in probs:
                print(f"[거부] {p}")
            return 2
        print("Local manifest inputs match")
        return 0

    summary = build_summary(args.raw_dir, args.manifest, args.ledger)
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    if args.figure_dir:
        write_outputs(summary, args.figure_dir, raw_dir=args.raw_dir)
    print(
        json.dumps(
            {
                "roundCounts": summary["roundCounts"],
                "inmemorySweep": summary["inmemorySweep"],
                "inmemoryCandidate": summary["inmemoryCandidate"],
                "representativeComparison": summary["representativeComparison"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
