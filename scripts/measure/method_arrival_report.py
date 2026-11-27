"""#474의 완료된 고정 유입률 회차를 검증·재생하고 표와 그래프로 집계합니다.

상위: 측정 결과 정리자. 하위: 회차 체크포인트·Vegeta 압축 원본·Prometheus·m8 manifest.
단계: 완료/파일 SHA -> 원본 재생 -> 같은 완료 구간의 지표 -> CSV/JSON/그래프.
BUSINESS: 부분 회차를 유효 결과에 넣지 않고, 전체 완료와 정상 답변의 분모를 분리합니다.
기존3초 KPI 결과와 합치지 않으며 외부 서비스에 부하를 보내지 않습니다.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import math
import shutil
import statistics
import subprocess
import threading
from pathlib import Path

import arrival_collect as collector
import diag_manifest as dm
import diag_obs_export as obs
import round_abort as ra
import round_snapshot

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"
PREFIX = "261113-i474"
MANIFEST = RAW / "261113-zero-manifest-m9-mgmt8081.json"
PINNED = "0c8c3ffcbf1098ac524ef0757dd837676742a0f53bf763e66ac5a7739edcf659"
EXPECTED_JVM_VERSION = "25.0.5+8-LTS"
METRICS = (
    "sourceValid",
    "actualRate",
    "maxScheduleLagMs",
    "sequenceComplete",
    "completed",
    "windowCounts",
    "allCounts",
    "answeredPerSec",
    "completedPerSec",
    "windowMeanMs",
    "answeredMeanMs",
    "windowP95Ms",
    "answeredP95Ms",
    "windowAnsweredRate",
)


def read(path: Path) -> dict:
    """PowerShell의 BOM도 허용하되 원본 바이트의 SHA는 별도로 검사합니다."""
    return json.loads(path.read_text(encoding="utf-8-sig"))


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def replay(folder: Path, destination: Path) -> dict:
    """압축 Vegeta 원본을 고정 Windows 바이너리로 재생해 집계와 대조합니다."""
    source = folder / "results.bin.gz"
    config, expected = read(folder / "config.json"), read(folder / "summary.json")
    assets = read(RAW / "261113-arrival-assets.json")["binaries"]["windows"]
    binary = ROOT / assets["path"]
    if sha(binary) != assets["sha256"]:
        raise ValueError("재생용 Vegeta 바이너리 SHA 불일치")
    inputs = {
        name: sha(folder / name) for name in ("results.bin.gz", "config.json", "summary.json")
    }
    cache = destination / "verified.json"
    if cache.exists() and read(cache).get("inputs") == inputs:
        return read(cache)
    destination.mkdir(parents=True, exist_ok=True)
    errors = []
    with (destination / "decode.stderr").open("wb") as stderr:
        process = subprocess.Popen(
            [str(binary), "encode", "-to=json"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
        )

        def feed():
            try:
                with gzip.open(source, "rb") as archive:
                    shutil.copyfileobj(archive, process.stdin)
            except Exception as error:
                errors.append(f"{type(error).__name__}:{error}")
            finally:
                process.stdin.close()

        writer = threading.Thread(target=feed, daemon=True)
        writer.start()
        aggregate = collector.Aggregate(config, destination)
        try:
            for line in process.stdout:
                aggregate.add(json.loads(line))
            writer.join(timeout=30)
            code = process.wait(timeout=30)
        finally:
            if process.poll() is None:
                process.kill()
        if code or errors or writer.is_alive():
            raise ValueError(f"원본 재생 실패:{code}:{errors}")
    actual = aggregate.finish()
    mismatches = [name for name in METRICS if actual.get(name) != expected.get(name)]
    if mismatches:
        raise ValueError(f"원본 재생과 요약 불일치:{mismatches}")
    result = {"inputs": inputs, "records": actual["completed"], "metricsMatched": list(METRICS)}
    cache.write_text(json.dumps(result, indent=2) + "\n", encoding="utf8", newline="\n")
    return result


def prom_values(record: dict, metric: str, start: float, end: float) -> list[float]:
    """동일 집계 구간의 유한 시계열 값만 모읍니다. 지표 없음은 빈 배열입니다."""
    return [
        value
        for series in record.get("queries", {}).get(metric, {}).get("series", [])
        for epoch, raw in series.get("values", [])
        if start <= float(epoch) < end and math.isfinite(value := float(raw))
    ]


def collect(key: str, *, manifest_path=MANIFEST, pinned=PINNED, prefix=PREFIX) -> dict:
    """유효 완료 체크포인트 한 개에서 같은 분모와 기간의 지표를 꺼냅니다."""
    checkpoint = read(RAW / f"{prefix}-{key}-complete.json")
    if checkpoint["manifestSha256"] != pinned:
        raise ValueError(f"다른 manifest:{key}")
    folder = ROOT / checkpoint["folder"]
    stamp = checkpoint["stamp"]
    prom_path = RAW / f"{stamp}-prom-{key}.json"
    for path, field in (
        (folder / "job/summary.json", "summarySha256"),
        (folder / "job/done.json", "doneSha256"),
        (prom_path, "promSha256"),
    ):
        if sha(path) != checkpoint[field]:
            raise ValueError(f"완료 체크포인트 SHA 불일치:{path}")
    done = read(folder / "job/done.json")
    if done["status"]["state"] != "complete":
        raise ValueError(f"미완료 발생기:{key}")
    for name, expected_sha in done["files"].items():
        if Path(name).name != name or sha(folder / "job" / name) != expected_sha:
            raise ValueError(f"원본 파일 SHA 불일치:{key}:{name}")
    host = RAW / f"{stamp}-ai-capacity-i474-{key}"
    manifest = read(manifest_path)
    config = read(RAW / f"{stamp}-config-{key}.json")
    problems = dm.check_problems(manifest, config, host)
    expected_jvm = manifest.get("runtime", {}).get("jvmVersion") or EXPECTED_JVM_VERSION
    for phase in ("before", "after"):
        actual_jvm = (((config.get(phase) or {}).get("runtime") or {}).get("jvm") or {}).get(
            "version"
        )
        if actual_jvm != expected_jvm:
            problems.append(f"{phase}: JVM {actual_jvm} != {expected_jvm}")
    if problems:
        raise ValueError(f"실제 조건 불일치:{key}:{problems}")
    verified = replay(folder / "job", RAW / f"{prefix}-replay" / key)
    summary, prom = read(folder / "job/summary.json"), read(prom_path)
    if not summary["sourceValid"] or prom["missingHealthyTargets"]:
        raise ValueError(f"발생기 또는 관측 검증 실패:{key}")
    parsed = round_snapshot.parse_round_key(key)
    if manifest.get("observability", {}).get("managementPort") == 8081:
        problems = obs.arrival_observation_problems(prom, virtual=parsed.virtual)
        if problems:
            raise ValueError(f"집계 중 관측 불완전:{problems}")
    start, end = summary["windowStartNs"] / 1e9, summary["windowEndNs"] / 1e9
    row = {
        "key": key,
        "stamp": stamp,
        "impl": parsed.impl,
        "threads": "virt" if parsed.virtual else parsed.threads,
        "sourceValid": True,
        "replayedRecords": verified["records"],
        **{name: summary[name] for name in METRICS if name in summary},
        "windowSeconds": summary["windowSeconds"],
        "resources": {},
    }
    for metric in (
        "api_process_cpu",
        "api_heap_used_bytes",
        "tomcat_threads_current",
        "tomcat_threads_busy",
        "ai_inflight",
        "ai_cpu_cores",
    ):
        values = prom_values(prom, metric, start, end)
        if metric.startswith("tomcat_threads"):
            values = [value for value in values if value >= 0]
        row["resources"][metric] = {
            "samples": len(values),
            "mean": statistics.mean(values) if values else None,
            "max": max(values) if values else None,
            "status": "present"
            if values
            else "absent"
            if parsed.virtual and metric.startswith("tomcat_threads")
            else "missing",
        }
    for role, path, marker in (
        ("app", host / f"i474-{key}-docker.csv", "-api-"),
        ("ai", host / "ai" / f"i474-{key}-ai-docker.csv", "-ai-"),
    ):
        memory = []
        for line in path.read_text(encoding="utf8").splitlines():
            parts = line.split("|")
            if (
                len(parts) == 4
                and parts[0].isdigit()
                and start <= int(parts[0]) < end
                and marker in parts[1]
            ):
                memory.append(ra.parse_size(parts[3].split("/", 1)[0]))
        row["resources"][f"{role}_container_memory_bytes"] = {
            "samples": len(memory),
            "max": max(memory) if memory else None,
        }
    for field, metric, statistic, scale in (
        ("apiCpuMeanPct", "api_process_cpu", "mean", 100),
        ("apiHeapMaxMiB", "api_heap_used_bytes", "max", 1 / 2**20),
        ("apiContainerMaxMiB", "app_container_memory_bytes", "max", 1 / 2**20),
        ("aiContainerMaxMiB", "ai_container_memory_bytes", "max", 1 / 2**20),
        ("tomcatCurrentMax", "tomcat_threads_current", "max", 1),
    ):
        value = row["resources"][metric][statistic]
        row[field] = value * scale if value is not None else None
    return row


def plots(rows: list[dict], out: Path) -> None:
    """설정 스레드 수를 x축에 두고 한 지표씩 그립니다."""
    import matplotlib  # noqa: PLC0415

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: PLC0415

    out.mkdir(parents=True, exist_ok=True)
    measurements = (
        ("answeredPerSec", "Answered responses / second", 1),
        ("completedPerSec", "All completed responses / second", 1),
        ("answeredMeanMs", "Mean answered latency (ms)", 1),
        ("windowMeanMs", "Mean all-response latency (ms)", 1),
        ("windowAnsweredRate", "Answered / all completed (%)", 100),
        ("apiCpuMeanPct", "Mean app process CPU (%)", 1),
        ("apiHeapMaxMiB", "Max sampled app heap (MiB)", 1),
        ("apiContainerMaxMiB", "Max sampled app container memory (MiB)", 1),
        ("aiContainerMaxMiB", "Max sampled AI container memory (MiB)", 1),
        ("tomcatCurrentMax", "Max sampled Tomcat platform threads", 1),
    )
    baseline = next((row for row in rows if row["threads"] == "virt"), None)
    for metric, title, scale in measurements:
        figure, axis = plt.subplots(figsize=(8.2, 4.8), layout="constrained")
        for impl, color in (("blocking", "#2563eb"), ("inmemory", "#d97706"), ("kafka", "#15803d")):
            selected = sorted(
                (r for r in rows if r["impl"] == impl and r["threads"] != "virt"),
                key=lambda r: int(r["threads"]),
            )
            axis.plot(
                [int(r["threads"]) for r in selected],
                [r[metric] * scale if r[metric] is not None else math.nan for r in selected],
                "o-",
                label=impl,
                color=color,
            )
        if baseline and baseline[metric] is not None:
            axis.axhline(
                baseline[metric] * scale, color="#9333ea", linestyle="--", label="virtual baseline"
            )
        axis.set_xscale("log", base=2)
        axis.set_xticks([100, 200, 400, 800, 1600], ["100", "200", "400", "800", "1600"])
        axis.set(xlabel="Configured maximum platform threads", ylabel=title, title=title)
        axis.grid(alpha=0.2)
        axis.legend()
        for extension in ("png", "svg"):
            figure.savefig(out / f"{metric}.{extension}", dpi=160)
        plt.close(figure)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-partial", action="store_true")
    parser.add_argument("--manifest", type=Path, default=MANIFEST)
    parser.add_argument("--readiness", type=Path, default=RAW / "261113-i474-ondemand-plan.json")
    parser.add_argument("--prefix", default=PREFIX)
    args = parser.parse_args()
    readiness = read(args.readiness)
    pinned = readiness["manifestSha256"]
    if sha(args.manifest) != pinned:
        raise ValueError("고정 manifest SHA 불일치")
    keys = readiness["mainRoundKeys"]
    found = [key for key in keys if (RAW / f"{args.prefix}-{key}-complete.json").exists()]
    if len(found) != 16 and not args.allow_partial:
        raise ValueError(f"완료16회 필요. 현재{len(found)}회")
    rows = [
        collect(key, manifest_path=args.manifest, pinned=pinned, prefix=args.prefix)
        for key in found
    ]
    suffix = "partial" if len(rows) != 16 else "final"
    summary = {
        "issue": 474,
        "manifestSha256": pinned,
        "engine": "vegeta-fixed-arrival-v1",
        "validRounds": len(rows),
        "plannedRounds": 16,
        "rows": rows,
    }
    path = RAW / f"{args.prefix}-{suffix}-summary.json"
    path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf8", newline="\n"
    )
    if rows:
        fields = [k for k in rows[0] if k not in ("resources", "windowCounts", "allCounts")]
        with path.with_suffix(".csv").open("w", newline="", encoding="utf8") as stream:
            writer = csv.DictWriter(stream, fields, extrasaction="ignore", lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    if len(rows) == 16:
        plots(rows, ROOT / "_docs/reports/assets/261113-method-arrival")
    print(json.dumps({"validRounds": len(rows), "summary": str(path.relative_to(ROOT))}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
