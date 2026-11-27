"""#502 실험 3(유입 1600건/초, 앱 직행)의 완료 회차를 검증·집계하고 표와 그래프를 만듭니다.

상위: 측정 결과 정리자.
하위: worker_arrival_report 회차 집계 · Prometheus · docker stats · 발생기 호스트 원본.
단계: 체크포인트 · 원본 SHA · 재생 -> 실험 2와 같은 지표 -> 자원 지표 추가 -> CSV/JSON/그래프.
BUSINESS: 지표와 그래프 규칙은 실험 1·2와 같다.
          교수님 관심인 앱 · 브로커 · AI · 발생기 자원을 더한다.
          빈 조건은 표에 빈 칸으로 남기고 지어내지 않는다.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import subprocess
from pathlib import Path

import method_arrival_report as mar
import round_abort as ra
import worker_arrival_report as war

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"
PREFIX = "261124-i502"
WORKERS = (100, 200, 400, 800, 1600)
MANIFESTS = {
    300: RAW / "261124-zero-manifest-m10-direct-rps300.json",
    1600: RAW / "261124-zero-manifest-m10-direct-rps1600.json",
}
BUCKET = "cbnu-frontier-rag-finops-state-000000000000"
EXPERIMENT2_P80 = {"inmemory": 72.42, "kafka": 36.9}
# 토픽 대기를 고친 뒤 다시 잰 Kafka p800 확인 회차(#502 갈림길 3, 사용자 결정 2026-11-25)
RETRY_KEYS = ("dx-kafka-t200-p800-rps1600-obs1-imp0-r2",)
API_LIMIT_MIB = 2048


def keys() -> list[str]:
    result = [f"dx-{impl}-t200-p80-rps300-obs1-imp0-r2" for impl in ("inmemory", "kafka")]
    for impl in ("inmemory", "kafka"):
        result += [f"dx-{impl}-t200-p{w}-rps1600-obs1-imp0-r1" for w in WORKERS]
    return result + list(RETRY_KEYS)


def docker_cpu(path: Path, marker: str, start: float, end: float) -> dict:
    """docker stats CPU%(100 = 한 코어)를 집계 구간에서 평균 · 최대로 냅니다."""
    values = []
    for line in path.read_text(encoding="utf8").splitlines():
        parts = line.split("|")
        if len(parts) == 4 and parts[0].isdigit() and start <= int(parts[0]) < end:
            if marker in parts[1] and parts[2].endswith("%"):
                values.append(float(parts[2].rstrip("%")))
    return {
        "mean": statistics.mean(values) if values else None,
        "max": max(values) if values else None,
    }


def loadgen_cpu(stamp: str, key: str, start: float, end: float) -> dict:
    """발생기 호스트 CPU 비율을 S3 원본에서 받아 집계 구간만 봅니다. 받은 원본은 raw에 남깁니다."""
    ready = mar.read(RAW / f"{stamp}-arrival-ready-{key}.json")
    local = RAW / f"{stamp}-arrival-{key}" / "loadgen-host.csv"
    if not local.exists():
        subprocess.run(
            [
                "aws",
                "s3",
                "cp",
                f"s3://{BUCKET}/measure/loadgen/{ready['instanceId']}/host.csv",
                str(local),
                "--only-show-errors",
            ],
            check=True,
            timeout=60,
        )
    samples = ra.parse_host_csv(local.read_text(encoding="utf8"))
    ratios = [
        v
        for a, b in zip(samples, samples[1:], strict=False)
        if start <= b.epoch < end and (v := ra.cpu_ratio(a, b)) is not None
    ]
    return {
        "mean": statistics.mean(ratios) if ratios else None,
        "max": max(ratios) if ratios else None,
    }


def mem_mib(text: str) -> float:
    value = text.split("/")[0].strip()
    for unit, scale in (("GiB", 1024.0), ("MiB", 1.0), ("KiB", 1 / 1024)):
        if value.endswith(unit):
            return float(value[: -len(unit)]) * scale
    return float("nan")


def failed_kafka(key: str) -> dict:
    """끝나지 못한 Kafka 회차의 중단 지점과 부하 전 유휴 메모리를 원본에서 뽑습니다."""
    row = {"key": key, "workers": int(key.split("-p")[1].split("-")[0])}
    folders = sorted(RAW.glob(f"*-arrival-{key}"))
    folders = [f for f in folders if f.is_dir()]
    if not folders:
        # 부하 전에 멈춘 회차는 실행기 오류 로그 마지막 실패 줄이 이유다
        row["stage"], row["reason"] = "stack-boot", None
        for err in sorted(RAW.glob(f"{PREFIX}-{key}-*.err")):
            for line in err.read_text(encoding="utf8", errors="replace").splitlines():
                if "배포 실패:" in line:
                    row["stage"] = "broker-boot" if "브로커" in line else "app-boot"
                    row["reason"] = line.split("배포 실패:")[1].strip()
        return row
    folder = folders[-1]
    stamp = folder.name.split("-")[0]
    row["stage"], row["reason"] = "complete", None
    for stage in ("warmup-rps400", "warmup-rps800", "job"):
        stop = folder / stage / "stop.txt"
        if stop.exists():
            row["stage"], row["reason"] = stage, stop.read_text(encoding="utf8").strip()
            break
    first = folder / "warmup-rps400" / "summary.json"
    load_start = mar.read(first)["admissionOriginNs"] / 1e9 if first.exists() else math.inf
    docker = RAW / f"{stamp}-ai-capacity-i502-{key}" / f"i502-{key}-docker.csv"
    idle, peak = [], []
    if docker.exists():
        for line in docker.read_text(encoding="utf8").splitlines():
            parts = line.split("|")
            if len(parts) == 4 and parts[0].isdigit() and "-api-" in parts[1]:
                mib = mem_mib(parts[3])
                peak.append(mib)
                if load_start - 60 <= int(parts[0]) < load_start:
                    idle.append(mib)
    row["idleApiMiB"] = max(idle) if idle else None
    row["peakApiMiB"] = max(peak) if peak else None
    return row


def collect(key: str) -> dict:
    rate = 300 if "-rps300-" in key else 1600
    manifest = MANIFESTS[rate]
    allowed = (80,) if rate == 300 else WORKERS
    row = war.collect_worker_round(
        key,
        issue_source=502,
        prefix=PREFIX,
        manifest_path=manifest,
        pinned=mar.sha(manifest),
        allowed_workers=allowed,
        replay_prefix=PREFIX,
    )
    checkpoint = mar.read(RAW / f"{PREFIX}-{key}-complete.json")
    stamp = checkpoint["stamp"]
    prom = mar.read(RAW / f"{stamp}-prom-{key}.json")
    summary = mar.read(ROOT / checkpoint["folder"] / "job/summary.json")
    start, end = summary["windowStartNs"] / 1e9, summary["windowEndNs"] / 1e9
    row["arrivalRate"] = rate
    row["maxScheduleLagMs"] = summary.get("maxScheduleLagMs")
    for field, metric in (
        ("appHostCpu", "api_system_cpu"),
        ("gcPauseRate", "api_gc_pause_rate"),
        ("tomcatConnections", "tomcat_connections_current"),
        ("queueProcessSec", "queue_process_rate_sec"),
    ):
        values = mar.prom_values(prom, metric, start, end)
        row[f"{field}Mean"] = statistics.mean(values) if values else None
        row[f"{field}Max"] = max(values) if values else None
    host = RAW / f"{stamp}-ai-capacity-i502-{key}"
    ai = docker_cpu(host / "ai" / f"i502-{key}-ai-docker.csv", "-ai-", start, end)
    app = docker_cpu(host / f"i502-{key}-docker.csv", "-api-", start, end)
    row["aiContainerCpuMeanPct"], row["aiContainerCpuMaxPct"] = ai["mean"], ai["max"]
    row["appContainerCpuMeanPct"], row["appContainerCpuMaxPct"] = app["mean"], app["max"]
    gen = loadgen_cpu(stamp, key, start, end)
    row["loadgenCpuMean"], row["loadgenCpuMax"] = gen["mean"], gen["max"]
    return row


def plot_lines(rows: list[dict], out: Path, metric: str, title: str, scale=1.0, theory=False):
    import matplotlib  # noqa: PLC0415

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: PLC0415

    figure, axis = plt.subplots(figsize=(8.0, 4.8), layout="constrained")
    for impl, color in (("inmemory", "#d97706"), ("kafka", "#15803d")):
        selected = sorted(
            (r for r in rows if r["impl"] == impl and r["arrivalRate"] == 1600),
            key=lambda r: r["workers"],
        )
        if not selected:
            continue
        axis.plot(
            [r["workers"] for r in selected],
            [r[metric] * scale if r.get(metric) is not None else math.nan for r in selected],
            "o-",
            label=impl,
            color=color,
            linewidth=2.0,
            markersize=7,
        )
    if theory:
        axis.plot(
            list(WORKERS),
            [min(w / 1.1, 1600) for w in WORKERS],
            "--",
            color="#64748b",
            label="theoretical worker limit (W / 1.1s)",
        )
    axis.set_xscale("log", base=2)
    axis.set_xticks(list(WORKERS), [str(w) for w in WORKERS])
    axis.set(
        xlabel="Configured workers / Kafka partitions (Tomcat=200, 1600 RPS arrival)",
        ylabel=title,
        title=title,
    )
    axis.grid(alpha=0.25)
    axis.legend()
    for extension in ("png", "svg"):
        figure.savefig(out / f"{metric}.{extension}", dpi=160)
    plt.close(figure)


def plot_memory(rows: list[dict], failures: list[dict], out: Path) -> None:
    """자체 큐 부하 중 최대와 Kafka 부하 전 유휴 메모리를 컨테이너 한도와 같이 그립니다."""
    import matplotlib  # noqa: PLC0415

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: PLC0415

    figure, axis = plt.subplots(figsize=(8.0, 4.8), layout="constrained")
    selected = sorted(
        (r for r in rows if r["impl"] == "inmemory" and r["arrivalRate"] == 1600),
        key=lambda r: r["workers"],
    )
    axis.plot(
        [r["workers"] for r in selected],
        [r["apiContainerMaxMiB"] for r in selected],
        "o-",
        color="#d97706",
        label="inmemory: max during 1600 RPS load",
        linewidth=2.0,
        markersize=7,
    )
    idle = sorted((f for f in failures if f.get("idleApiMiB")), key=lambda f: f["workers"])
    axis.plot(
        [f["workers"] for f in idle],
        [f["idleApiMiB"] for f in idle],
        "s-",
        color="#15803d",
        label="kafka: idle before any load (round then OOM-killed)",
        linewidth=2.0,
        markersize=7,
    )
    axis.axhline(
        API_LIMIT_MIB, color="#b91c1c", linestyle="--", label="api container limit (2 GiB)"
    )
    axis.set_xscale("log", base=2)
    axis.set_xticks(list(WORKERS), [str(w) for w in WORKERS])
    axis.set(
        xlabel="Configured workers / Kafka partitions (Tomcat=200)",
        ylabel="App container memory (MiB)",
        title="App container memory vs workers",
    )
    axis.grid(alpha=0.25)
    axis.legend()
    for extension in ("png", "svg"):
        figure.savefig(out / f"apiMemoryVsLimit.{extension}", dpi=160)
    plt.close(figure)


def plots(rows: list[dict], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    plot_lines(rows, out, "answeredPerSec", "Answered responses / second", theory=True)
    plot_lines(rows, out, "completedPerSec", "All completed responses / second")
    plot_lines(rows, out, "windowAnsweredRate", "Answered / all completed (%)", scale=100)
    plot_lines(rows, out, "answeredMeanMs", "Mean answered latency (ms)")
    plot_lines(rows, out, "appHostCpuMean", "Mean app host CPU (%, 2 vCPU)", scale=100)
    plot_lines(rows, out, "apiHeapMaxMiB", "Max app JVM heap used (MiB)")
    plot_lines(rows, out, "apiContainerMaxMiB", "Max app container memory (MiB)")
    plot_lines(rows, out, "aiContainerCpuMeanPct", "Mean AI container CPU (%, 100 = 1 core)")
    plot_lines(rows, out, "queueProcessSecMean", "Mean worker processing time (s)")
    plot_lines(rows, out, "brokerPeakCpuPct", "Peak broker CPU (%, CloudWatch 5 min)")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    rows, missing, failures = [], [], []
    for key in keys():
        if not (RAW / f"{PREFIX}-{key}-complete.json").exists():
            missing.append(key)
            if "-kafka-" in key and "-rps1600-" in key:
                failures.append(failed_kafka(key))
            continue
        rows.append(collect(key))
    summary = {
        "issue": 502,
        "engine": "vegeta-fixed-arrival-v1",
        "validRounds": len(rows),
        "missingRounds": missing,
        "failedKafkaRounds": failures,
        "experiment2P80AnsweredPerSec": EXPERIMENT2_P80,
        "rows": rows,
    }
    path = RAW / f"{PREFIX}-final-summary.json"
    path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf8", newline="\n"
    )
    skip = {"resources", "windowCounts", "allCounts", "workerThreadsCheck", "kafkaSnapshot"}
    fields = [k for k in rows[0] if k not in skip and k != "queueCounters"] if rows else []
    with path.with_suffix(".csv").open("w", newline="", encoding="utf8") as stream:
        writer = csv.DictWriter(stream, fields, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    if rows:
        out = ROOT / "_docs/reports/assets/261124-arrival-1600"
        plots(rows, out)
        plot_memory(rows, failures, out)
    print(json.dumps({"validRounds": len(rows), "missing": missing}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
