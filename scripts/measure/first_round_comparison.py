"""#440의 고정 원본을 집계해 면담용 그래프와 계산 근거를 만든다.

상위: 저장소 루트에서 실행하는 보고서 작성자.
하위: 2026-09-24 nGrinder·발생기·서버·docker stats 원본, Matplotlib.
단계: 원본 읽기 -> 구간·분모 대조 -> 로컬 그래프와 summary.json 저장. 외부 호출은 없다.
"""

import argparse
import csv
import hashlib
import json
import math
import statistics
from collections import Counter, defaultdict
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"
OUTPUT = ROOT / "_docs/reports/assets/261018-first-round-method-comparison"
KEYS = ("blocking-a-vu1000", "blocking-b-vu1000", "inmemory-c-vu1000", "blocking-d-vu1000")
NAMES = ("A: Tomcat 200", "B: Tomcat 400", "C: queue / 3 workers", "D: virtual threads")
COLORS = ("#3569a8", "#d17918", "#26947f", "#9855a0")
BOUNDS = (
    50,
    100,
    200,
    300,
    500,
    750,
    1000,
    1100,
    1150,
    1200,
    1300,
    1500,
    1750,
    2000,
    2500,
    3000,
    4000,
    5000,
    6000,
    8000,
    10000,
    15000,
    20000,
    30000,
    60000,
)


def read_csv(path, delimiter=","):
    """프로세스별로 이어 붙인 CSV에서 반복 헤더만 제외하고 읽는다."""
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, delimiter=delimiter)
        first = reader.fieldnames[0]
        return [row for row in reader if row[first] != first]


def epoch(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC).timestamp()


def counter_value(path, name):
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    raise ValueError(f"Missing metric: {path.name}: {name}")


def histogram_stats(hist):
    """비누적 히스토그램에서 평균 범위·중앙값 근사·백분위 상한을 구한다."""
    total = sum(hist.values())
    assert total > 0 and all(count >= 0 for count in hist.values())
    lower, upper, cumulative = 0.0, 0.0, 0
    quantiles = {}
    for bound, count in sorted(hist.items()):
        assert bound in BOUNDS, f"Unknown or unbounded histogram bin: {bound}"
        index = BOUNDS.index(bound)
        lo = BOUNDS[index - 1] if index else 0
        lower += lo * count
        upper += bound * count
        cumulative += count
        for q in (50, 95, 99):
            if q not in quantiles and cumulative >= total * q / 100:
                quantiles[q] = bound
    return {
        "n": total,
        "mean_lower_ms": lower / total,
        "mean_upper_ms": upper / total,
        "mean_midpoint_ms": (lower + upper) / (2 * total),
        "quantile_upper_ms": quantiles,
    }


def collect(key):
    """arm 하나를 같은 시각 기준으로 집계하고 서로 다른 관측 구간을 남긴다."""
    sources = []

    def source(name):
        path = RAW / name
        sources.append(path)
        return path

    meta = json.loads(source(f"260924-ngrinder-{key}.json").read_text(encoding="utf-8"))["result"]
    start = meta["startTime"] / 1000
    lo, hi = start + 390, start + 870
    rows = read_csv(source(f"260924-queue-{key}.csv"))
    timeline = [
        {
            "elapsed_s": epoch(r["DateTime"]) - start,
            "vuser": int(r["vuser"]),
            "tps": float(r["TPS"]),
            "mean_ms": float(r["Mean_Test_Time_(ms)"]),
            "tests": int(r["Tests"]),
            "errors": int(r["Errors"]),
        }
        for r in rows
    ]
    window = [r for r in timeline if 390 <= r["elapsed_s"] < 870]
    assert len(window) == 240
    assert all(b["elapsed_s"] - a["elapsed_s"] == 2 for a, b in pairwise(window))
    assert all(r["vuser"] == 1000 and r["errors"] == 0 for r in window)
    tests = sum(r["tests"] for r in window)
    assert math.isclose(sum(r["tps"] * 2 for r in window), tests)

    # NOTE: #211처럼 시작 시각을 초로 버림한 뒤 버킷 시작 시각으로 선택한다.
    bucket_lo, bucket_hi = int(start) + 390, int(start) + 870
    outcomes = Counter()
    buckets = set()
    for row in read_csv(source(f"260924-outcome-{key}.csv")):
        bucket = int(row["bucket_epoch_sec"])
        if bucket_lo <= bucket < bucket_hi:
            outcomes[row["label"]] += int(row["count"])
            buckets.add(bucket)
    histograms = defaultdict(Counter)
    for row in read_csv(source(f"260924-latency-{key}.csv")):
        if bucket_lo <= int(row["bucket_epoch_sec"]) < bucket_hi:
            histograms[row["label"]][float(row["le_ms"])] += int(row["count"])
    assert dict(outcomes) == {label: sum(h.values()) for label, h in histograms.items()}
    answered = histogram_stats(histograms["ANSWERED"])

    samples = defaultdict(dict)
    cpu_path = source(f"260924-ai-capacity-q211-{key}/ai/q211-{key}-ai-docker.csv")
    for row in read_csv(cpu_path, delimiter="|"):
        if lo <= int(row["epoch"]) < hi and row["container"] in (
            "compose-ai-1",
            "compose-chroma-1",
        ):
            samples[int(row["epoch"])][row["container"]] = float(row["cpu_percent"].rstrip("%"))
    # NOTE: 같은 시각의 두 컨테이너가 모두 있는 점만 쓴다. 결측을 0이나 보간으로 채우지 않는다.
    cpu = [
        {"elapsed_s": t - start, "two_vcpu_percent": sum(v.values()) / 2}
        for t, v in sorted(samples.items())
        if len(v) == 2
    ]
    assert cpu
    host = source(f"260924-ai-capacity-q211-{key}/ai/q211-{key}-ai-host-before.txt")
    assert "nproc=2" in host.read_text(encoding="utf-8")

    ai_paths = [source(f"260924-metrics-ai-{key}-{phase}.txt") for phase in ("before", "after")]
    duration, count = [
        counter_value(ai_paths[1], "recommendation_duration_seconds_" + suffix)
        - counter_value(ai_paths[0], "recommendation_duration_seconds_" + suffix)
        for suffix in ("sum", "count")
    ]
    config = json.loads(source(f"260924-config-{key}.json").read_text(encoding="utf-8"))
    ai_mean = duration / count * 1000
    total = sum(outcomes.values())
    mean = sum(r["mean_ms"] * r["tests"] for r in window) / tests
    result = {
        "key": key,
        "start_epoch": start,
        "window_utc": [datetime.fromtimestamp(t, UTC).isoformat() for t in (lo, hi)],
        "sample_count": len(window),
        "tests": tests,
        "tps": tests / 480,
        "mean_including_degraded_ms": mean,
        "mean_excluding_degraded_ms": answered["mean_midpoint_ms"]
        if total != outcomes["ANSWERED"]
        else mean,
        "answered_histogram": answered,
        "outcomes": dict(outcomes),
        "outcome_total": total,
        "outcome_percent": {k: v / total * 100 for k, v in outcomes.items()},
        "selected_bucket_epochs": sorted(buckets),
        "first_sample_elapsed_s": timeline[0]["elapsed_s"],
        "first_1000_vuser_elapsed_s": next(r["elapsed_s"] for r in timeline if r["vuser"] == 1000),
        "cpu_n": len(cpu),
        "cpu_mean_percent": statistics.mean(r["two_vcpu_percent"] for r in cpu),
        "cpu_max_percent": max(r["two_vcpu_percent"] for r in cpu),
        "cpu_sample_gap_mean_s": statistics.mean(
            b["elapsed_s"] - a["elapsed_s"] for a, b in pairwise(cpu)
        ),
        "ai_mean_ms": ai_mean,
        "ai_count": count,
        "server_snapshot_utc": [config[p]["capturedAt"] for p in ("before", "after")],
        "applied": config["before"]["applied"],
    }
    if key.startswith("inmemory"):
        queue = config["after"]["queue"]
        result["queue_wait_plus_process_ms"] = sum(
            sum(queue[s].values()) / sum(queue[n].values()) * 1000
            for s, n in (("waitSeconds", "waitCount"), ("processSeconds", "processCount"))
        )
    result["sources"] = {
        str(p.relative_to(ROOT)).replace("\\", "/"): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sources
    }
    return result, timeline, cpu


def figures(data, output):
    """그래프 세 장을 PNG로 저장한다. OS별 한글 폰트 의존을 피하려고 축은 영어로 쓴다."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 11,
            "axes.spines.top": False,
            "axes.spines.right": False,
        }
    )

    def save(fig, name):
        fig.savefig(output / name, dpi=160, facecolor="white")
        plt.close(fig)

    fig, axes = plt.subplots(3, 1, figsize=(12, 10), sharex=True, layout="constrained")
    for (_, timeline, _), name, color in zip(data, NAMES, COLORS, strict=True):
        x = [r["elapsed_s"] / 60 for r in timeline]
        for ax, field in zip(axes[:2], ("tps", "mean_ms"), strict=True):
            ax.plot(x, [r[field] for r in timeline], color=color, lw=1, label=name)
        axes[2].step(
            x,
            [r["vuser"] for r in timeline],
            where="post",
            color=color,
            lw=1.2,
            alpha=0.8,
            label=name,
        )
    for ax, ylabel in zip(
        axes, ("TPS (all responses)", "Mean response (ms)", "Actual VUser"), strict=True
    ):
        ax.axvspan(0, 4.5, color="#eef0f3")
        ax.axvspan(4.5, 6.5, color="#fff0d4")
        ax.axvspan(6.5, 14.5, color="#e7f3e9")
        for x in (4.5, 6.5, 14.5):
            ax.axvline(x, color="#555555", ls="--", lw=0.8)
        ax.set(ylabel=ylabel, xlim=(0, 14.7), ylim=(0, None))
        ax.grid(alpha=0.2)
    axes[0].set_title("2026-09-24 | 2 s samples | LLM stub 1,100 ms / embedding stub / cache off")
    axes[0].legend(ncols=2, loc="upper left", fontsize=10)
    axes[2].text(1, 400, "Planned ramp", ha="center")
    axes[2].text(5.5, 400, "Planned\nwarm-up", ha="center")
    axes[2].text(10.5, 400, "Aggregation: 390 <= elapsed < 870 s (480 s)", ha="center")
    axes[2].set_xlabel(
        "Minutes from nGrinder result.startTime (UTC); actual 1,000 VUser at ~4.9 min"
    )
    save(fig, "01-timeline.png")

    summaries = [d[0] for d in data]
    fig, axes = plt.subplots(1, 2, figsize=(12, 6.5), layout="constrained")
    fig.suptitle("2026-09-24 | Response latency and composition (different source resolutions)")
    x = list(range(4))
    for offset, field, label, color in (
        (-0.18, "mean_including_degraded_ms", "Including degraded (2 s samples)", "#657f9b"),
        (
            0.18,
            "mean_excluding_degraded_ms",
            "Excluding degraded (C: histogram estimate)",
            "#dc9a42",
        ),
    ):
        values = [s[field] for s in summaries]
        bars = axes[0].bar([i + offset for i in x], values, width=0.34, label=label, color=color)
        axes[0].bar_label(bars, fmt="%.0f", padding=3, fontsize=10)
    h = summaries[2]["answered_histogram"]
    mid = h["mean_midpoint_ms"]
    axes[0].errorbar(
        2.18,
        mid,
        yerr=[[mid - h["mean_lower_ms"]], [h["mean_upper_ms"] - mid]],
        fmt="none",
        color="black",
        capsize=4,
    )
    axes[0].set(ylabel="Mean response (ms)", ylim=(0, 6200), xticks=x, xticklabels=list("ABCD"))
    axes[0].legend(loc="upper left", fontsize=9)
    axes[0].grid(axis="y", alpha=0.2)
    axes[0].set_title("C whisker: possible mean range within bins", fontsize=11)
    bottom = [0.0] * 4
    for label, color in (
        ("ANSWERED", "#26947f"),
        ("DEGRADED:QUEUE_SATURATED", "#dc9a42"),
        ("DEGRADED:WAIT_TIMEOUT", "#9855a0"),
    ):
        values = [s["outcome_percent"].get(label, 0) for s in summaries]
        axes[1].bar(x, values, bottom=bottom, label=label.replace("DEGRADED:", ""), color=color)
        bottom = [a + b for a, b in zip(bottom, values, strict=True)]
    axes[1].set(
        ylabel="% of selected 30 s outcome-bucket responses",
        ylim=(0, 110),
        xticks=x,
        xticklabels=list("ABCD"),
    )
    axes[1].legend(loc="lower left", fontsize=9)
    axes[1].set_title(
        "C: ANSWERED 0.762% / QUEUE_SATURATED 99.173%\nWAIT_TIMEOUT 0.067%", fontsize=11
    )
    fig.supxlabel(
        "A/B/D: no degraded responses. C: queue and worker limit also changed. No error responses."
    )
    save(fig, "02-response-composition.png")

    fig, axes = plt.subplots(1, 2, figsize=(12, 6), layout="constrained")
    for (_, _, cpu), name, color in zip(data, NAMES, COLORS, strict=True):
        axes[0].plot(
            [r["elapsed_s"] / 60 for r in cpu],
            [r["two_vcpu_percent"] for r in cpu],
            color=color,
            lw=1,
            label=name,
        )
    axes[0].axhline(100, color="#555555", ls="--", lw=0.8)
    axes[0].set(
        xlabel="Minutes from result.startTime; aggregation only",
        ylabel="(AI + Chroma container CPU %) / 2",
        xlim=(6.5, 14.5),
        ylim=(0, 115),
    )
    axes[0].legend(fontsize=9, loc="lower right")
    axes[0].set_title("2 vCPU capacity proxy; paired docker stats only", fontsize=11)
    bars = axes[1].bar(x, [s["ai_mean_ms"] for s in summaries], color=COLORS)
    axes[1].bar_label(bars, fmt="%.0f", padding=4)
    axes[1].set(ylabel="AI handler mean (ms)", xticks=x, xticklabels=list("ABCD"), ylim=(0, 1550))
    axes[1].set_title("Server counter deltas: entire run, NOT 480 s", fontsize=11)
    for ax in axes:
        ax.grid(axis="y", alpha=0.2)
    fig.suptitle("2026-09-24 | AI host: c7i-flex.large / 2 vCPU | LLM stub 1,100 ms")
    fig.supxlabel(
        "CPU excludes host OS / other processes; "
        "slight >100% is retained as recorded. No interpolation."
    )
    save(fig, "03-ai-cpu-duration.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    data = [collect(key) for key in KEYS]
    args.output.mkdir(parents=True, exist_ok=True)
    figures(data, args.output)
    result = {
        "measurement_date": "2026-09-24",
        "report_date": "2026-10-18",
        "window_seconds": [390, 870],
        "arms": [item[0] for item in data],
    }
    (args.output / "summary.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    for s, _, _ in data:
        print(
            f"{s['key']}: TPS={s['tps']:.4f}, mean={s['mean_including_degraded_ms']:.3f} ms, "
            f"outcomes={s['outcome_total']}, cpu_n={s['cpu_n']}"
        )


if __name__ == "__main__":
    main()
