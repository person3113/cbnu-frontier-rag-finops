"""#459의 스레드 탐색 원본을 같은 완료 구간으로 집계합니다.

상위: 보고서 작성자와 회차 실행자. 하위: #458 manifest, 장부, 발생기와 관측 원본.
단계: 회차 수신 -> 누락·입력 대조 -> 집계 JSON·CSV·그래프 -> 후보 검토.
BUSINESS: 표본 답변 수를 전체 답변 TPS로 올리지 않습니다. 전수 확인에 실패한 회차와
          중단한 회차는 보존하지만 자동 후보 선정에서는 제외합니다. 외부 호출은 없습니다.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import diag_manifest
import ngrinder_round
import round_snapshot
from first_round_comparison import BOUNDS

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"
REQUIRED_SERIES = (
    "api_process_cpu",
    "api_heap_used_bytes",
    "api_gc_pause_count",
    "api_gc_pause_sum",
    "tomcat_threads_busy",
    "tomcat_threads_current",
    "tomcat_threads_max",
    "hikari_pending",
    "ai_inflight",
    "ai_rss_bytes",
    "ai_duration_count",
    "ai_duration_sum",
)
OPTIONAL_SERIES = (
    "api_system_cpu",
    "api_nonheap_used_bytes",
    "tomcat_connections_current",
    "hikari_active",
    "ai_cpu_cores",
    "ai_duration_p95_sec",
)


def read_json(path: Path):
    """PowerShell의 UTF-8 BOM을 포함한 JSON도 읽습니다."""
    return json.loads(path.read_text(encoding="utf-8-sig"))


def input_problems(manifest: dict, chunk_dir: Path) -> list[str]:
    """기동·업로드 전에 로컬 입력이 고정 manifest와 같은지 확인합니다."""
    actual = diag_manifest.chunk_record(chunk_dir)
    expected = manifest["inputs"]
    problems = []
    if actual["files"] != expected["chunks"]["files"]:
        problems.append("로컬 청크 해시 불일치")
    if actual["expectedDocuments"] != expected["chunks"]["expectedDocuments"]:
        problems.append("로컬 청크 건수 불일치")
    if diag_manifest.sha256_file(diag_manifest.QUERY_FILE) != expected["queries"]["sha256"]:
        problems.append("로컬 질의 해시 불일치")
    if diag_manifest.sha256_file(diag_manifest.SCENARIO_FILE) != expected["scenarioSha256"]:
        problems.append("로컬 시나리오 해시 불일치")
    return problems


def stats(values: list[float]) -> dict | None:
    """표본이 없는 지표는 0 대신 미수집으로 남깁니다."""
    if not values:
        return None
    ordered = sorted(values)
    return {
        "n": len(values),
        "mean": statistics.fmean(values),
        "p95": ordered[max(0, math.ceil(len(ordered) * 0.95) - 1)],
        "max": max(values),
    }


def display_points(values: dict[int, float], origin: int, max_gap: int) -> tuple[list, list]:
    """관측 공백은 선으로 보간하지 않고 그래프를 끊습니다."""
    xs, ys = [], []
    previous = None
    for sec in sorted(values):
        if previous is not None and sec - previous > max_gap:
            xs.append(math.nan)
            ys.append(math.nan)
        xs.append(sec - origin)
        ys.append(values[sec])
        previous = sec
    return xs, ys


def prom_values(record: dict, name: str, start: int, end: int) -> dict[int, float]:
    """라벨별 값을 같은 UTC 초에서 더하고 서로 다른 시각은 섞지 않습니다."""
    values: dict[int, float] = defaultdict(float)
    for series in record.get("queries", {}).get(name, {}).get("series", []):
        for sec, value in series.get("values", []):
            if start <= sec < end and math.isfinite(value):
                values[int(sec)] += float(value)
    return dict(values)


def p95_interval(path: Path, start: int, end: int) -> dict | None:
    """답변 히스토그램의 p95를 칸의 하한·상한으로 표시합니다."""
    bins: dict[float, int] = defaultdict(int)
    epochs = []
    with path.open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream):
            if row["bucket_epoch_sec"] == "bucket_epoch_sec":
                continue
            sec = int(row["bucket_epoch_sec"])
            if row["label"] == "ANSWERED" and start <= sec < end:
                bins[float(row["le_ms"])] += int(row["count"])
                epochs.append(sec)
    total = sum(bins.values())
    if not total:
        return None
    cumulative = 0
    for upper, count in sorted(bins.items()):
        if math.isfinite(upper) and upper not in BOUNDS:
            raise ValueError(f"알 수 없는 히스토그램 경계: {upper}")
        cumulative += count
        if cumulative >= total * 0.95:
            index = BOUNDS.index(upper) if math.isfinite(upper) else len(BOUNDS)
            lower = BOUNDS[index - 1] if index else 0
            return {
                "lowerMs": lower,
                "upperMs": upper if math.isfinite(upper) else None,
                "sampleCount": total,
                "bucketWindowEpochSec": [min(epochs), max(epochs) + 30],
                "coverage": "sample_30s_buckets",
            }
    return None


def controller_window(path: Path, start: int, end: int) -> dict:
    """Controller의 2초 보고 구간은 완료 초 집계와 구분해서 남깁니다."""
    tests, errors, latency_sum, epochs = 0, 0, 0.0, []
    with path.open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream):
            if row["DateTime"] == "DateTime":
                continue
            sec = int(
                datetime.strptime(row["DateTime"], "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=UTC)
                .timestamp()
            )
            if start <= sec < end:
                count = int(row["Tests"])
                tests += count
                errors += int(row["Errors"])
                latency_sum += count * float(row["Mean_Test_Time_(ms)"])
                epochs.append(sec)
    return {
        "samples": len(epochs),
        "tests": tests,
        "errors": errors,
        "completionPerSecond": (tests + errors) / (end - start),
        "includingDegradedMeanMs": latency_sum / tests if tests else None,
        "errorRate": errors / (tests + errors) if tests + errors else None,
        "reportWindowEpochSec": [min(epochs), max(epochs)] if epochs else None,
    }


def host_resources(path: Path, start: int, end: int) -> dict:
    """호스트 CPU와 가용 메모리를 컨테이너 사용량과 구분해 집계합니다."""
    with path.open(encoding="utf-8-sig") as stream:
        rows = list(csv.DictReader(stream, delimiter="|"))
    cpu, available, intervals = [], [], []
    for previous, row in zip(rows, rows[1:], strict=False):
        sec = int(row["epoch"])
        if not start <= sec < end:
            continue
        ticks = int(row["cpu_total_ticks"]) - int(previous["cpu_total_ticks"])
        if ticks > 0:
            cpu.append((int(row["cpu_busy_ticks"]) - int(previous["cpu_busy_ticks"])) / ticks * 100)
        available.append(int(row["mem_available_kb"]) / 1024)
        intervals.append(sec - int(previous["epoch"]))
    return {
        "cpuPct": stats(cpu),
        "availableMiB": stats(available),
        "availableMinMiB": min(available) if available else None,
        "intervalSec": stats(intervals),
        "coversWindow": bool(rows)
        and int(rows[0]["epoch"]) <= start
        and int(rows[-1]["epoch"]) >= end,
    }


def memory_mib(text: str) -> float:
    """docker stats의 메모리 단위를 MiB로 맞춥니다."""
    for unit, factor in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("B", 1 / 1048576)):
        if text.endswith(unit):
            return float(text.removesuffix(unit).strip()) * factor
    raise ValueError(f"알 수 없는 docker 메모리 단위: {text}")


def docker_resources(path: Path, start: int, end: int) -> dict:
    """캐시를 제외하는 docker 메모리 사용량을 순수 RSS라고 부르지 않습니다."""
    values: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(list))
    with path.open(encoding="utf-8-sig") as stream:
        for row in csv.DictReader(stream, delimiter="|"):
            if not start <= int(row["epoch"]) < end:
                continue
            used, limit = row["mem_usage"].split("/")
            item = values[row["container"]]
            item["epochs"].append(int(row["epoch"]))
            item["cpuPctOneCore"].append(float(row["cpu_percent"].removesuffix("%")))
            item["memoryMiB"].append(memory_mib(used.strip()))
            item["memoryLimitPct"].append(
                memory_mib(used.strip()) / memory_mib(limit.strip()) * 100
            )
    output = {}
    for name, item in values.items():
        epochs = sorted(item.pop("epochs"))
        output[name] = {key: stats(val) for key, val in item.items()}
        output[name]["windowEpochSec"] = [epochs[0], epochs[-1]]
        output[name]["intervalSec"] = stats(
            [b - a for a, b in zip(epochs, epochs[1:], strict=False)]
        )
    return output


def collect_round(raw: Path, entry: dict, manifest: dict) -> dict:
    """누락이나 실패도 회차 결과로 남기고 비교 가능한 값만 계산합니다."""
    stamp, key = entry["stamp"], entry["roundKey"]
    parsed = round_snapshot.parse_round_key(key)
    if parsed.impl != "blocking" or not parsed.diag:
        raise ValueError(f"blocking 진단 회차만 집계합니다: {key}")
    # #406이 같은 집계를 D(가상 스레드)에 쓴다. 가상 스레드는 Tomcat 스레드 지표가 `absent`다.
    virtual = bool(parsed.virtual)
    issue = int(entry.get("issue") or 459)
    paths = {
        kind: raw / f"{stamp}-{kind}-{key}.{suffix}"
        for kind, suffix in (
            ("config", "json"),
            ("ngrinder", "json"),
            ("exact", "json"),
            ("prom", "json"),
            ("latency", "csv"),
            ("queue", "csv"),
        )
    }
    result = {
        "roundKey": key,
        "stamp": stamp,
        "threads": parsed.threads,
        "virtual": virtual,
        "rep": parsed.rep,
        "problems": [],
        "warnings": [],
        "sources": [],
    }
    for kind, path in paths.items():
        if not path.exists():
            result["problems"].append(f"missing:{kind}")
        else:
            result["sources"].append(path.name)
    if result["problems"]:
        result["status"] = "incomplete"
        return result
    meta = read_json(paths["ngrinder"])
    if ngrinder_round._status_name(meta["result"]) != "FINISHED":
        result["problems"].append("not_finished")
    config = read_json(paths["config"])
    start = int(meta["result"]["startTime"]) // 1000
    win = (start + 390, start + 870)
    result["startEpochSec"] = start
    result["windowEpochSec"] = list(win)
    result["abort"] = meta.get("abort")
    if meta.get("abort"):
        result["problems"].append("aborted")
    finish = int(meta["result"].get("finishTime") or meta["result"].get("endTime") or 0) // 1000
    if finish < win[1]:
        result["problems"].append("incomplete_window")
    label = f"i{issue}-{key}"
    host_dir = raw / f"{stamp}-ai-capacity-{label}"
    result["problems"].extend(diag_manifest.check_problems(manifest, config, host_dir))
    applied = config.get("before", {}).get("applied", {})
    result["applied"] = applied
    expected = {
        "llm": {"provider": "stub", "stub_latency_ms": "1100"},
        "embedding": {"backend": "stub", "max_concurrency": "2"},
        "cache": {"lookup_enabled": "false"},
        "cacheWrite": {"enabled": "false"},
        "retrieval": {"max_distance": "2.0"},
        "dispatch": {"impl": "blocking"},
    }
    for group, fields in expected.items():
        for name, value in fields.items():
            if applied.get(group, {}).get(name) != value:
                result["problems"].append(f"applied_mismatch:{group}.{name}")
    configured = applied.get("tomcatThreadsConfigMax")
    if virtual:
        # 가상 스레드는 스레드 풀이 없다. 센티넬 -1 또는 `absent`만 맞는 값이다(계약 7절).
        if configured not in (-1, -1.0, "-1", "absent"):
            result["problems"].append("applied_config_max_threads_mismatch")
    elif configured != result["threads"]:
        result["problems"].append("applied_config_max_threads_mismatch")
    snapshots = read_json(paths["exact"])
    exact = ngrinder_round.summarize_exact(snapshots, meta["result"], key, win)
    result["exactCoverage"] = exact["coverage"]
    result["exactProblems"] = exact["problems"]
    result["processCount"] = len(exact["processes"])
    result["processes"] = exact["processes"]
    matching = [item for item in snapshots if item["identity"][0:2] == ["v1", key]]
    result["finalProcessCount"] = len(
        {tuple(item["identity"][2:]) for item in matching if item["seq"] == "final"}
    )
    groups = exact["by_reason"]["window"]
    total = sum(v["count"] for v in groups.values())
    answered = groups.get("ANSWERED", {"count": 0, "latency_sum_ns": 0})
    result["observed"] = {
        "byReason": groups,
        "answeredCount": answered["count"],
        "completionCount": total,
        "answeredRate": answered["count"] / total if total else None,
        "answeredMeanMs": answered["latency_sum_ns"] / answered["count"] / 1e6
        if answered["count"]
        else None,
        "coverage": exact["coverage"],
        "completionPerSecond": total / 480,
        "errorRate": sum(
            value["count"]
            for reason, value in groups.items()
            if reason == "TRANSPORT_ERROR" or reason.startswith("HTTP_")
        )
        / total
        if total
        else None,
    }
    result["answeredTPS"] = answered["count"] / 480 if exact["coverage"] == "census" else None
    result["observedAnsweredPerSecond"] = answered["count"] / 480
    result["answeredP95"] = p95_interval(paths["latency"], *win)
    result["controllerWindow"] = controller_window(paths["queue"], *win)
    if not result["controllerWindow"]["samples"]:
        result["problems"].append("controller_window_empty")
    elif result["controllerWindow"]["samples"] != 240:
        result["warnings"].append("controller_window_samples_not_240")
    prom = read_json(paths["prom"])
    up_series = prom.get("queries", {}).get("up", {}).get("series", [])
    for job in ("app", "ai", "prometheus"):
        samples = [
            v
            for series in up_series
            if series.get("metric", {}).get("job") == job
            for sec, v in series.get("values", [])
            if win[0] <= sec < win[1]
        ]
        if not samples or not any(v == 1 for v in samples):
            result["problems"].append(f"scrape_down_or_missing:{job}")
        elif any(v != 1 for v in samples):
            result["warnings"].append(
                f"scrape_partial:{job}:{sum(v != 1 for v in samples)}/{len(samples)}"
            )
    result["prometheus"] = {}
    for name in REQUIRED_SERIES:
        if virtual and name.startswith("tomcat_threads_"):
            result["prometheus"][name] = stats(list(prom_values(prom, name, *win).values()))
            continue
        values = prom_values(prom, name, *win)
        result["prometheus"][name] = stats(list(values.values()))
        if not values:
            result["problems"].append(f"missing_series:{name}")
        elif min(values) > win[0] + 5 or max(values) < win[1] - 5:
            result["warnings"].append(f"incomplete_series_window:{name}")
        elif any(b - a > 10 for a, b in zip(sorted(values), sorted(values)[1:], strict=False)):
            result["warnings"].append(f"series_gap:{name}")
        result["prometheus"][name] = (
            {
                **result["prometheus"][name],
                "maxGapSec": max(
                    (b - a for a, b in zip(sorted(values), sorted(values)[1:], strict=False)),
                    default=None,
                ),
            }
            if values
            else None
        )
    for name in OPTIONAL_SERIES:
        result["prometheus"][name] = stats(list(prom_values(prom, name, *win).values()))
    circuit = prom_values(prom, "api_ai_circuit_state", *win)
    result["aiCircuitObservedStates"] = sorted(set(circuit.values()))
    result["counterDelta"] = {}
    for name in (
        "api_gc_pause_count",
        "api_gc_pause_sum",
        "ai_duration_count",
        "ai_duration_sum",
        "ai_outcome_total",
        "api_ai_call_failure",
        "api_ai_call_short_circuited",
        "api_ai_circuit_open",
    ):
        values = prom_values(prom, name, win[0], win[1] + 1)
        seconds = sorted(values)
        if seconds and seconds[0] == win[0] and seconds[-1] == win[1]:
            if all(values[b] >= values[a] for a, b in zip(seconds, seconds[1:], strict=False)):
                result["counterDelta"][name] = values[seconds[-1]] - values[seconds[0]]
    counters = result["counterDelta"]
    result["aiInternalMeanSec"] = (
        counters.get("ai_duration_sum", 0) / counters["ai_duration_count"]
        if counters.get("ai_duration_count") and "ai_duration_sum" in counters
        else None
    )
    max_threads = prom_values(prom, "tomcat_threads_max", *win)
    if not virtual and max_threads and set(max_threads.values()) != {float(result["threads"])}:
        result["problems"].append("applied_max_threads_mismatch")
    result["resources"] = {}
    for role, prefix, folder in (("app", label, host_dir), ("ai", label + "-ai", host_dir / "ai")):
        host_path, docker_path = folder / f"{prefix}-host.csv", folder / f"{prefix}-docker.csv"
        if not host_path.exists() or not docker_path.exists():
            result["problems"].append(f"missing_host:{role}")
            continue
        host = host_resources(host_path, *win)
        docker = docker_resources(docker_path, *win)
        result["resources"][role] = {"host": host, "containers": docker}
        if not host["coversWindow"] or not docker:
            result["problems"].append(f"incomplete_host_window:{role}")
        if not host["intervalSec"] or host["intervalSec"]["max"] > 15:
            result["warnings"].append(f"host_sample_gap:{role}")
        for name, container in docker.items():
            lo, hi = container["windowEpochSec"]
            intervals = container["intervalSec"]
            if lo > win[0] + 10 or hi < win[1] - 10 or not intervals or intervals["max"] > 15:
                result["warnings"].append(f"container_sample_gap:{role}:{name}")
    result["status"] = (
        "incomplete"
        if result["problems"]
        else ("sample" if exact["coverage"] != "census" else "complete")
    )
    if result["status"] == "incomplete":
        result["answeredTPS"] = None
    return result


def choose_candidate(rounds: list[dict]) -> dict:
    """95% 휴리스틱은 전수 자료에만 적용하며 품질 악화 후보를 제외합니다."""
    points = [r for r in rounds if r["status"] == "complete" and r.get("answeredTPS")]
    if len({p["threads"] for p in points}) < 2:
        return {"threads": None, "reason": "서로 다른 설정의 비교 가능한 전수 회차가 두 개 미만"}
    best = max(points, key=lambda r: r["answeredTPS"])
    baselines = [point for point in points if point["threads"] == 200]
    if not baselines:
        return {"threads": None, "reason": "200 기준선의 전수 검증이 없어 자동 선택 불가"}
    baseline = baselines[0]
    reference_rate = max(best["observed"]["answeredRate"], baseline["observed"]["answeredRate"])
    reference_mean = min(best["observed"]["answeredMeanMs"], baseline["observed"]["answeredMeanMs"])
    candidates = []
    for point in points:
        if point["answeredTPS"] < best["answeredTPS"] * 0.95:
            continue
        if point["observed"]["answeredRate"] <= reference_rate - 0.01:
            continue
        if point["observed"]["answeredMeanMs"] > reference_mean * 1.1:
            continue
        p95, best_p95 = point.get("answeredP95"), best.get("answeredP95")
        if not p95 or not best_p95 or not best_p95.get("upperMs"):
            continue
        if p95["lowerMs"] >= best_p95["upperMs"] * 1.1:
            continue
        candidates.append(point)
    selected = min(candidates, key=lambda r: r["threads"]) if candidates else None
    return {
        "threads": selected["threads"] if selected else None,
        "reason": "최상위 TPS 95%와 품질 조건을 만족하는 작은 설정; 확인 회차 재검토"
        if selected
        else "TPS 95%와 품질 조건을 함께 만족하는 후보 없음; 절충 관계 검토 필요",
        "bestAnsweredTPS": best["answeredTPS"],
        "statisticalSignificance": "not_tested",
        "requiresReview": True,
    }


def observed_timeline(raw: Path, point: dict) -> list[dict]:
    """완료 초 기록을 30초 구간으로 묶되 원본이 없는 구간을 0으로 채우지 않습니다.

    중복 덤프 선택은 기존 발생기 집계기를 그대로 씁니다. 구간을 잘게 나누어도
    전수 확인 실패가 사라지지 않으므로 모든 행에 회차의 수집 범위를 남깁니다.
    """
    prefix = f"{point['stamp']}-"
    key = point["roundKey"]
    snapshots = read_json(raw / f"{prefix}exact-{key}.json")
    meta = read_json(raw / f"{prefix}ngrinder-{key}.json")["result"]
    start = point["startEpochSec"]
    rows = []
    for elapsed in range(0, 870, 30):
        groups = ngrinder_round.summarize_exact(
            snapshots, meta, key, (start + elapsed, start + elapsed + 30)
        )["by_reason"]["window"]
        total = sum(value["count"] for value in groups.values())
        answered = groups.get("ANSWERED", {"count": 0, "latency_sum_ns": 0})
        count = answered["count"]
        rows.append(
            {
                "roundKey": key,
                "elapsedStartSec": elapsed,
                "elapsedEndSec": elapsed + 30,
                "answeredCount": count,
                "observedCompletionCount": total,
                "answeredPerSecond": count / 30 if total else None,
                "answeredRate": count / total if total else None,
                "answeredMeanMs": answered["latency_sum_ns"] / count / 1e6 if count else None,
                "coverage": point["exactCoverage"],
            }
        )
    return rows


def write_outputs(summary: dict, folder: Path, raw: Path = RAW) -> None:
    """실제 관측한 회차만 표와 그래프로 내보냅니다. 미실행 곡선은 만들지 않습니다."""
    folder.mkdir(parents=True, exist_ok=True)
    fields = (
        "roundKey",
        "threads",
        "rep",
        "status",
        "answeredTPS",
        "observedAnsweredPerSecond",
        "exactCoverage",
        "processCount",
        "finalProcessCount",
    )
    with (folder / "rounds.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(summary["rounds"])
    points = [r for r in summary["rounds"] if r.get("observed") and r["status"] != "incomplete"]
    if not points:
        return
    import matplotlib  # noqa: PLC0415

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: PLC0415

    fig, axes = plt.subplots(1, 3, figsize=(13, 4), constrained_layout=True)
    for point in points:
        x = point["threads"]
        exact = point.get("answeredTPS")
        axes[0].scatter(
            x,
            exact if exact is not None else point["observedAnsweredPerSecond"],
            marker="o" if exact is not None else "x",
            color="#3569a8",
        )
        axes[0].annotate(
            f"r{point['rep']} {point['exactCoverage']}",
            (x, point["observedAnsweredPerSecond"]),
            xytext=(
                -6 if x >= 600 else 6,
                10 if point["rep"] == 2 else -12 if point["rep"] == 3 else 6,
            ),
            textcoords="offset points",
            ha="right" if x >= 600 else "left",
            fontsize=7,
        )
        if point["observed"]["answeredMeanMs"] is not None:
            axes[1].scatter(x, point["observed"]["answeredMeanMs"], color="#d17918")
        containers = point.get("resources", {}).get("app", {}).get("containers", {})
        api = next((value for name, value in containers.items() if "-api-" in name), None)
        if api and api["memoryMiB"]:
            axes[2].scatter(x, api["memoryMiB"]["max"], color="#26947f")
    for axis, title in zip(
        axes,
        (
            "Answered / sec (x: observed)",
            "Answered mean (observed, ms)",
            "API max Docker memory\n(MiB; not pure RSS)",
        ),
        strict=True,
    ):
        axis.set(xlabel="Tomcat max threads", title=title)
        axis.grid(alpha=0.2)
    for extension in ("png", "svg"):
        fig.savefig(folder / f"thread-sweep.{extension}", dpi=160)
    plt.close(fig)
    fig, axes = plt.subplots(2, 3, figsize=(13, 7), constrained_layout=True)
    panels = (
        ("tomcat_threads_busy", "Tomcat busy threads", 1),
        ("ai_inflight", "AI in-flight", 1),
        ("api_process_cpu", "API process CPU (all cores, %)", 100),
        ("api_heap_used_bytes", "JVM heap used (MiB)", 1 / 1048576),
        ("ai_host_cpu", "AI host non-idle CPU (%; includes steal)", 1),
        ("ai_rss_bytes", "AI process RSS (MiB)", 1 / 1048576),
    )
    for point in points:
        record = read_json(raw / f"{point['stamp']}-prom-{point['roundKey']}.json")
        start = point["startEpochSec"]
        for axis, (name, _, factor) in zip(axes.flat, panels, strict=True):
            values = prom_values(record, name, start, start + 871)
            max_gap = record.get("stepSec", 5)
            if name == "ai_host_cpu":
                label = f"i459-{point['roundKey']}"
                host_file = (
                    raw / f"{point['stamp']}-ai-capacity-{label}" / "ai" / f"{label}-ai-host.csv"
                )
                with host_file.open(encoding="utf-8-sig") as stream:
                    rows = list(csv.DictReader(stream, delimiter="|"))
                for previous, row in zip(rows, rows[1:], strict=False):
                    sec = int(row["epoch"])
                    total = int(row["cpu_total_ticks"]) - int(previous["cpu_total_ticks"])
                    if start <= sec < start + 871 and total > 0:
                        values[sec] = (
                            (int(row["cpu_busy_ticks"]) - int(previous["cpu_busy_ticks"]))
                            / total
                            * 100
                        )
                max_gap = 15
            xs, ys = display_points(values, start, max_gap)
            axis.plot(
                xs,
                [value * factor for value in ys],
                label=f"t{point['threads']} r{point['rep']}",
                linewidth=0.9,
                linestyle="--" if point["rep"] > 1 else "-",
            )
    for axis, (_, title, _) in zip(axes.flat, panels, strict=True):
        axis.axvspan(390, 870, alpha=0.06, color="black")
        axis.set(title=title, xlabel="Seconds since each round start (UTC timestamps)")
        axis.grid(alpha=0.2)
    axes.flat[0].legend(fontsize=7, ncol=2)
    for extension in ("png", "svg"):
        fig.savefig(folder / f"thread-sweep-timeline.{extension}", dpi=160)
    plt.close(fig)

    fig, axes = plt.subplots(2, 2, figsize=(12, 7), constrained_layout=True)
    observed_rows = []
    circuit_rows = []
    circuit_labels = []
    for point in points:
        rows = observed_timeline(raw, point)
        observed_rows.extend(rows)
        style = {"label": f"t{point['threads']} r{point['rep']}", "linewidth": 0.9}
        for axis, field, factor in zip(
            axes.flat,
            ("answeredPerSecond", "answeredRate", "answeredMeanMs"),
            (1, 100, 1),
            strict=False,
        ):
            axis.plot(
                [row["elapsedStartSec"] + 15 for row in rows],
                [row[field] * factor if row[field] is not None else math.nan for row in rows],
                **style,
            )
        record = read_json(raw / f"{point['stamp']}-prom-{point['roundKey']}.json")
        start = point["startEpochSec"]
        circuit = prom_values(record, "api_ai_circuit_state", start, start + 871)
        circuit_rows.append([circuit.get(start + sec, math.nan) for sec in range(0, 871, 5)])
        circuit_labels.append(style["label"])
    # 불연속 상태를 여러 선으로 겹치면 어느 회차가 열렸는지 가려진다.
    # 실제 5초 표본만 칠하고, 수집되지 않은 상태는 공백으로 남긴다.
    from matplotlib.colors import BoundaryNorm, ListedColormap  # noqa: PLC0415

    state_colors = ListedColormap(["#dce4ed", "#e9ac44", "#c94444"])
    state_colors.set_bad("white")
    states = axes.flat[3].imshow(
        circuit_rows,
        cmap=state_colors,
        norm=BoundaryNorm([-0.5, 0.5, 1.5, 2.5], state_colors.N),
        interpolation="nearest",
        aspect="auto",
        extent=(-2.5, 872.5, len(circuit_rows) - 0.5, -0.5),
    )
    axes.flat[3].set_yticks(range(len(circuit_labels)), circuit_labels, fontsize=8)
    colorbar = fig.colorbar(states, ax=axes.flat[3], ticks=[0, 1, 2])
    colorbar.ax.set_yticklabels(["closed", "half-open", "open"])
    titles = (
        "Answered / sec (30s observed bins)",
        "Answered rate (observed, %)",
        "Answered mean (observed, ms)",
        "API AI circuit state (5s samples; blank = missing)",
    )
    for axis, title in zip(axes.flat, titles, strict=True):
        if axis is axes.flat[3]:
            axis.axvline(390, color="black", alpha=0.4, linestyle="--")
            axis.axvline(870, color="black", alpha=0.4, linestyle="--")
        else:
            axis.axvspan(390, 870, alpha=0.06, color="black")
        axis.set(title=title, xlabel="Seconds since each round start")
        axis.grid(alpha=0.2)
    axes.flat[0].legend(fontsize=7, ncol=2)
    for extension in ("png", "svg"):
        fig.savefig(folder / f"thread-sweep-answers-timeline.{extension}", dpi=160)
    plt.close(fig)
    with (folder / "observed-timeline.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(observed_rows[0]))
        writer.writeheader()
        writer.writerows(observed_rows)


def main() -> None:
    """장부에 실제로 기록된 #459 회차만 집계합니다."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=RAW)
    parser.add_argument("--manifest", type=Path, default=RAW / "261101-diag-manifest-m1.json")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--figures", type=Path)
    parser.add_argument("--check-inputs", action="store_true")
    parser.add_argument("--chunk-dir", type=Path)
    args = parser.parse_args()
    if args.check_inputs:
        if args.chunk_dir is None:
            parser.error("--check-inputs에는 --chunk-dir가 필요합니다")
        problems = input_problems(read_json(args.manifest), args.chunk_dir)
        for problem in problems:
            print(problem)
        if problems:
            raise SystemExit(2)
        print("Local manifest inputs match")
        return
    if args.out is None:
        parser.error("집계에는 --out이 필요합니다")
    entries = [
        json.loads(line)
        for line in (args.raw_dir / "diag-ledger.jsonl")
        .read_text(encoding="utf-8-sig")
        .splitlines()
        if line.strip()
    ]
    rounds = [
        collect_round(args.raw_dir, e, read_json(args.manifest))
        for e in entries
        if e["issue"] == 459 and not e.get("smoke")
    ]
    summary = {
        "issue": 459,
        "manifest": args.manifest.name,
        "rounds": rounds,
        "candidate": choose_candidate(rounds),
        "status": "not_run" if not rounds else "collected",
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.figures:
        write_outputs(summary, args.figures, args.raw_dir)
    print(f"{len(rounds)}회차 집계 -> {args.out}; 후보 {summary['candidate']['threads']}")


if __name__ == "__main__":
    main()
