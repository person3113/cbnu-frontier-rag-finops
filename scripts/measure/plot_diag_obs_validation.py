"""
이 모듈은 `#416` 진단 기준선(`obs` on/off, `inmemory` · `kafka` `p12`) 네 회차의 원본 무결성을
확인하고, 보고서 표 · 그래프(CSV · PNG · SVG)를 재생성합니다.

상위(호출자): `_docs/reports/261101-diagnostic-obs-validation.md` 재현 명령
하위(협력 모듈): `scripts/measure/diag_manifest.py`, `scripts/measure/ngrinder_round.py`,
                 `_docs/reports/raw/261101-*` 원본 파일
워크플로우 단계: 진단 4회차 수집 완료 -> [원본 검증 · 집계 · 시각화] -> 리포트 참조

BUSINESS: **외부 연결 없이 보존된 로컬 원본만으로 표와 그림이 100% 재현되어야 한다.**
          과거 `#289` · `#290` · `#38` 원본이나 판정을 덮어쓰지 않고 `#416` 전용 산출물만 갱신한다.
"""

from __future__ import annotations

import csv
import json
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs" / "reports" / "raw"
OUT = ROOT / "_docs" / "reports" / "figures" / "261101-diagnostic-obs-validation"
MANIFEST = RAW / "261101-diag-manifest-m1.json"

ROUNDS: tuple[tuple[str, str, str], ...] = (
    ("dx-inmemory-t200-p12-vu1000-obs0-imp0-r1", "자체 큐 p12", "obs off"),
    ("dx-inmemory-t200-p12-vu1000-obs1-imp0-r1", "자체 큐 p12", "obs on"),
    ("dx-kafka-t200-p12-vu1000-obs0-imp0-r1", "Kafka p12", "obs off"),
    ("dx-kafka-t200-p12-vu1000-obs1-imp0-r1", "Kafka p12", "obs on"),
)


def _parse_prom_text(path: Path) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#"):
            continue
        m = re.match(r"^([a-zA-Z_:][a-zA-Z0-9_:]*(?:\{[^}]*\})?)\s+([-+0-9.eE]+)$", line.strip())
        if m:
            out[m.group(1)] = float(m.group(2))
    return out


def _sum_metric(metrics: dict[str, float], prefix: str, filter_sub: str = "") -> float:
    total = 0.0
    for k, v in metrics.items():
        if (k == prefix or k.startswith(prefix + "{")) and (not filter_sub or filter_sub in k):
            total += v
    return total


def _host_window_stats(path: Path, win_start: int, win_end: int) -> dict[str, float]:
    rows: list[tuple[int, int, int, int]] = []
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f, delimiter="|"):
            rows.append(
                (
                    int(r["epoch"]),
                    int(r["cpu_busy_ticks"]),
                    int(r["cpu_total_ticks"]),
                    int(r["mem_available_kb"]),
                )
            )
    cpus: list[float] = []
    mems: list[float] = []
    for i in range(1, len(rows)):
        _, b0, tot0, _ = rows[i - 1]
        t1, b1, tot1, m1 = rows[i]
        if win_start <= t1 < win_end and tot1 > tot0:
            cpus.append((b1 - b0) / (tot1 - tot0) * 100.0)
            mems.append(m1 / 1024.0)
    cpus.sort()
    return {
        "cpu_mean_pct": round(sum(cpus) / len(cpus), 2),
        "cpu_p95_pct": round(cpus[int(0.95 * (len(cpus) - 1))], 2),
        "cpu_max_pct": round(max(cpus), 2),
        "mem_avail_mean_mb": round(sum(mems) / len(mems), 1),
        "mem_avail_min_mb": round(min(mems), 1),
    }


def _docker_window_stats(
    path: Path, container: str, win_start: int, win_end: int
) -> dict[str, float]:
    cpus: list[float] = []
    mems: list[float] = []
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f, delimiter="|"):
            ts = int(r["epoch"])
            if r["container"] != container or not (win_start <= ts < win_end):
                continue
            cpu_s = r["cpu_percent"].replace("%", "").strip()
            mem_s = r["mem_usage"].split("/")[0].strip()
            cpus.append(float(cpu_s) if cpu_s else 0.0)
            if mem_s.endswith("GiB"):
                mems.append(float(mem_s[:-3]) * 1024.0)
            elif mem_s.endswith("MiB"):
                mems.append(float(mem_s[:-3]))
            elif mem_s.endswith("KiB"):
                mems.append(float(mem_s[:-3]) / 1024.0)
    cpus.sort()
    return {
        "cpu_mean_pct": round(sum(cpus) / len(cpus), 2),
        "cpu_p95_pct": round(cpus[int(0.95 * (len(cpus) - 1))], 2),
        "mem_mean_mb": round(sum(mems) / len(mems), 1),
        "mem_max_mb": round(max(mems), 1),
    }


def _queue_csv_window(path: Path, win_start: int, win_end: int) -> dict[str, float | int]:
    tests = 0
    errors = 0
    weighted_ms = 0.0
    samples = 0
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            dt = int(
                datetime.strptime(r["DateTime"], "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=UTC)
                .timestamp()
            )
            if win_start <= dt < win_end:
                t = int(r["Tests"])
                tests += t
                errors += int(r["Errors"])
                weighted_ms += t * float(r["Mean_Test_Time_(ms)"])
                samples += 1
    return {
        "window_samples": samples,
        "window_tests": tests,
        "window_errors": errors,
        "window_http_tps": round(tests / 480.0, 3),
        "window_mean_ms": round(weighted_ms / tests, 3) if tests else 0.0,
    }


def _save(fig: plt.Figure, name: str, note: str) -> None:
    fig.text(0.02, 0.015, note, fontsize=9)
    fig.tight_layout(rect=(0, 0.07, 1, 0.95))
    for ext in ("png", "svg"):
        fig.savefig(OUT / f"{name}.{ext}", dpi=180, facecolor="white")
    svg = OUT / f"{name}.svg"
    svg.write_text(
        "\n".join(line.rstrip() for line in svg.read_text(encoding="utf-8").splitlines()) + "\n",
        encoding="utf-8",
    )
    plt.close(fig)


def main() -> None:
    """네 회차 manifest 정합을 확인한 뒤 요약 CSV와 그래프 2종을 생성합니다."""
    sys.path.insert(0, str(ROOT / "scripts" / "measure"))
    import ngrinder_round  # noqa: PLC0415

    OUT.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {"font.family": "Malgun Gothic", "font.size": 10, "axes.unicode_minus": False}
    )

    rows: list[dict] = []
    for key, impl_label, obs_label in ROUNDS:
        subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts" / "measure" / "diag_manifest.py"),
                "check",
                "--manifest",
                str(MANIFEST),
                "--config",
                str(RAW / f"261101-config-{key}.json"),
                "--host-dir",
                str(RAW / f"261101-ai-capacity-i416-{key}"),
            ],
            check=True,
            cwd=ROOT,
        )
        ng = json.loads((RAW / f"261101-ngrinder-{key}.json").read_text(encoding="utf-8"))["result"]
        start_sec = int(ng["startTime"]) // 1000
        win_start, win_end = start_sec + 390, start_sec + 870
        q_win = _queue_csv_window(RAW / f"261101-queue-{key}.csv", win_start, win_end)

        exact_raw = json.loads((RAW / f"261101-exact-{key}.json").read_text(encoding="utf-8"))
        exact_sum = ngrinder_round.summarize_exact(exact_raw, ng, key, (win_start, win_end))
        win_ans = exact_sum["by_reason"]["window"].get("ANSWERED", {}).get("count", 0)
        win_deg = sum(
            v["count"]
            for k_lbl, v in exact_sum["by_reason"]["window"].items()
            if k_lbl.startswith("DEGRADED:")
        )
        win_sample_n = win_ans + win_deg

        api_b = _parse_prom_text(RAW / f"261101-metrics-api-{key}-before.txt")
        api_a = _parse_prom_text(RAW / f"261101-metrics-api-{key}-after.txt")
        ai_b = _parse_prom_text(RAW / f"261101-metrics-ai-{key}-before.txt")
        ai_a = _parse_prom_text(RAW / f"261101-metrics-ai-{key}-after.txt")

        hdir = RAW / f"261101-ai-capacity-i416-{key}"
        label = f"i416-{key}"
        app_host = _host_window_stats(hdir / f"{label}-host.csv", win_start, win_end)
        ai_host = _host_window_stats(hdir / "ai" / f"{label}-ai-host.csv", win_start, win_end)
        api_doc = _docker_window_stats(
            hdir / f"{label}-docker.csv", "compose-api-1", win_start, win_end
        )
        ai_doc = _docker_window_stats(
            hdir / "ai" / f"{label}-ai-docker.csv", "compose-ai-1", win_start, win_end
        )

        rows.append(
            {
                "round_key": key,
                "impl": impl_label,
                "obs": obs_label,
                "start_epoch_sec": start_sec,
                "window_start_sec": win_start,
                "window_end_sec": win_end,
                **q_win,
                "exact_processes": len(exact_sum["processes"]),
                "exact_coverage": exact_sum["coverage"],
                "exact_window_sample_n": win_sample_n,
                "exact_window_answered": win_ans,
                "exact_window_answered_pct": round(win_ans / win_sample_n * 100.0, 4)
                if win_sample_n
                else 0.0,
                "exact_window_answered_mean_ms": round(
                    exact_sum["means"]["window"]["normal_mean_ms"], 2
                ),
                "server_round_ai_completed": round(
                    _sum_metric(ai_a, "recommendation_duration_seconds_count")
                    - _sum_metric(ai_b, "recommendation_duration_seconds_count")
                ),
                "server_round_queue_process": round(
                    _sum_metric(api_a, "recommendation_queue_process_seconds_count")
                    - _sum_metric(api_b, "recommendation_queue_process_seconds_count")
                ),
                "server_round_queue_wait_mean_ms": round(
                    (
                        _sum_metric(api_a, "recommendation_queue_wait_seconds_sum")
                        - _sum_metric(api_b, "recommendation_queue_wait_seconds_sum")
                    )
                    / max(
                        1.0,
                        _sum_metric(api_a, "recommendation_queue_wait_seconds_count")
                        - _sum_metric(api_b, "recommendation_queue_wait_seconds_count"),
                    )
                    * 1000.0,
                    1,
                ),
                "server_round_degraded_total": round(
                    _sum_metric(api_a, "recommendation_degraded_total")
                    - _sum_metric(api_b, "recommendation_degraded_total")
                ),
                "server_round_prom_scrapes": round(
                    _sum_metric(
                        api_a, "http_server_requests_seconds_count", 'uri="/actuator/prometheus"'
                    )
                    - _sum_metric(
                        api_b, "http_server_requests_seconds_count", 'uri="/actuator/prometheus"'
                    )
                ),
                "server_round_prom_scrape_sum_ms": round(
                    (
                        _sum_metric(
                            api_a, "http_server_requests_seconds_sum", 'uri="/actuator/prometheus"'
                        )
                        - _sum_metric(
                            api_b, "http_server_requests_seconds_sum", 'uri="/actuator/prometheus"'
                        )
                    )
                    * 1000.0,
                    1,
                ),
                "app_host_cpu_mean_pct": app_host["cpu_mean_pct"],
                "app_host_cpu_p95_pct": app_host["cpu_p95_pct"],
                "app_host_mem_avail_min_mb": app_host["mem_avail_min_mb"],
                "api_container_cpu_mean_pct": api_doc["cpu_mean_pct"],
                "api_container_mem_mean_mb": api_doc["mem_mean_mb"],
                "ai_host_cpu_mean_pct": ai_host["cpu_mean_pct"],
                "ai_host_cpu_p95_pct": ai_host["cpu_p95_pct"],
                "ai_container_cpu_mean_pct": ai_doc["cpu_mean_pct"],
                "ai_container_mem_mean_mb": ai_doc["mem_mean_mb"],
            }
        )

    with (OUT / "obs-comparison.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    # 그림 1: obs off vs on 비교 (HTTP TPS, 비저하 평균 지연, 호스트 CPU, API 컨테이너 메모리)
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    fig.suptitle(
        "진단 기준선 obs off vs obs on 비교 (자체 큐 p12 · Kafka p12, 단일 쌍)", fontsize=13
    )
    x_pos = [0, 1]
    width = 0.34
    colors = {"obs off": "#0072B2", "obs on": "#E69F00"}

    panels = [
        ("window_http_tps", "480초 전체 HTTP 완료 (건/초)"),
        ("exact_window_answered_mean_ms", "480초 비저하(ANSWERED) 표본 평균 지연 (ms)"),
        ("app_host_cpu_mean_pct", "앱 호스트(/proc/stat) 480초 평균 CPU (%)"),
        ("api_container_mem_mean_mb", "API 컨테이너(docker stats) 480초 평균 메모리 (MiB)"),
    ]
    for ax, (col, title) in zip(axes.flat, panels, strict=True):
        for idx, obs_lbl in enumerate(("obs off", "obs on")):
            sub = [r for r in rows if r["obs"] == obs_lbl]
            vals = [r[col] for r in sub]
            offset = (idx - 0.5) * width
            bars = ax.bar(
                [p + offset for p in x_pos],
                vals,
                width=width,
                color=colors[obs_lbl],
                label=obs_lbl,
            )
            for b, v in zip(bars, vals, strict=True):
                ax.annotate(
                    f"{v:.1f}" if isinstance(v, float) else str(v),
                    (b.get_x() + b.get_width() / 2, b.get_height()),
                    xytext=(0, 4),
                    textcoords="offset points",
                    ha="center",
                    fontsize=9,
                )
        ax.set_title(title)
        ax.set_xticks(x_pos, ["자체 큐 p12", "Kafka p12"])
        ax.set_ylim(bottom=0, top=ax.get_ylim()[1] * 1.28)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.legend(loc="upper center", ncol=2, frameon=True)

    _save(
        fig,
        "obs-on-off-comparison",
        "주: 단일 쌍(각 1회차) 관측값이며 통계적 유의성이나 자연 분산 범위를 주장하지 않는다. "
        "자체 큐 obs on의 비저하 평균은 생존 5개 워커 표본 기준.",
    )

    # 그림 2: obs1 회차의 Prometheus 5초 시계열 (큐 대기/랙, 서블릿 pending, AI in-flight, Heap)
    fig, axes = plt.subplots(2, 2, figsize=(13, 8), sharex=False)
    fig.suptitle(
        "obs on 회차의 UTC epoch 정렬 5초 시계열 (Prometheus + 호스트 /proc/stat)", fontsize=13
    )

    obs1_keys = [
        ("dx-inmemory-t200-p12-vu1000-obs1-imp0-r1", "자체 큐 p12 (obs on)", "#0072B2"),
        ("dx-kafka-t200-p12-vu1000-obs1-imp0-r1", "Kafka p12 (obs on)", "#D55E00"),
    ]
    for key, label, color in obs1_keys:
        prom = json.loads((RAW / f"261101-prom-{key}.json").read_text(encoding="utf-8"))
        t0 = int(prom["round"]["startEpochSec"])
        q = prom["queries"]

        def _rel_xy(qname: str, _t0: int = t0, _q: dict = q) -> tuple[list[int], list[float]]:
            pts = _q[qname]["series"][0]["values"]
            return [int(p[0]) - _t0 for p in pts], [float(p[1]) for p in pts]

        tx, y_pend = _rel_xy("recommendation_pending")
        axes[0, 0].plot(tx, y_pend, color=color, label=label, linewidth=1.4)

        tx, y_depth = _rel_xy("queue_depth")
        axes[0, 1].plot(tx, y_depth, color=color, label=label, linewidth=1.4)

        tx, y_inf = _rel_xy("ai_inflight")
        axes[1, 0].plot(tx, y_inf, color=color, label=label, linewidth=1.4)

        tx, y_heap = _rel_xy("api_heap_used_bytes")
        axes[1, 1].plot(
            tx, [v / (1024 * 1024) for v in y_heap], color=color, label=label, linewidth=1.4
        )

    titles = [
        (axes[0, 0], "서블릿 비동기 대기 (recommendation_pending, 건)"),
        (axes[0, 1], "큐 적체 / Kafka 파티션 랙 합 (recommendation_queue_depth, 건)"),
        (axes[1, 0], "AI 컨테이너 동시 처리 (recommendation_inflight, 건)"),
        (axes[1, 1], "Spring JVM Heap 사용량 (MiB)"),
    ]
    for ax, title in titles:
        ax.axvspan(390, 870, color="#E8F5E9", alpha=0.6, label="집계 구간 [390s, 870s)")
        ax.set_title(title)
        ax.set_xlabel("회차 시작 후 경과 시간 (초, UTC epoch 기준)")
        ax.set_xlim(0, 880)
        ax.grid(True, linestyle="--", alpha=0.4)
        ax.legend(loc="upper left", fontsize=8.5)

    _save(
        fig,
        "obs1-timeseries-alignment",
        "주: 모든 시계열은 회차별 nGrinder startTime(UTC 초)을 원점(0초)으로 정렬한 5초 간격 "
        "Prometheus 표본이다. 초록 음영은 480초 집계 구간.",
    )
    print(f"생성 완료: {OUT}")


if __name__ == "__main__":
    main()
