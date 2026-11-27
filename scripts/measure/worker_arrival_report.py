"""#475의 완료된 고정 유입률 워커 비교 회차를 검증·재생하고 표와 그래프로 집계합니다.

상위: 측정 결과 정리자. 하위: 회차 체크포인트·Vegeta 압축 원본·Prometheus·Kafka 스냅샷·m9 manifest.
단계: 완료/파일 SHA -> 원본 재생 -> 같은 완료 구간의 지표·큐 깊이·Kafka lag -> CSV/JSON/그래프.
BUSINESS: 부분 회차를 유효 결과에 넣지 않고, 전체 완료와 정상 답변의 분모를 분리합니다.
기존 3초 KPI 결과와 합치지 않으며 외부 서비스에 부하를 보내지 않습니다.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
from pathlib import Path

import diag_manifest as dm
import diag_obs_export as obs
import method_arrival_report as mar
import round_abort as ra
import round_snapshot

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"
PREFIX_475 = "261116-i475"
PREFIX_474 = "261113-i474"
MANIFEST = RAW / "261113-zero-manifest-m9-mgmt8081.json"
PINNED = "0c8c3ffcbf1098ac524ef0757dd837676742a0f53bf763e66ac5a7739edcf659"
EXPECTED_JVM_VERSION = "25.0.5+8-LTS"


def _counter_diff(config: dict, section: str, field: str, key: str | None = None) -> float:
    before_sec = (config.get("before") or {}).get(section) or {}
    after_sec = (config.get("after") or {}).get(section) or {}
    if key is None:
        b_val = float(before_sec.get(field) or 0.0)
        a_val = float(after_sec.get(field) or 0.0)
    else:
        b_map = before_sec.get(field) or {}
        a_map = after_sec.get(field) or {}
        b_val = float(b_map.get(key) or 0.0)
        a_val = float(a_map.get(key) or 0.0)
    return max(0.0, a_val - b_val)


def _kafka_snapshot_summary(stamp: str, key: str, expected_workers: int) -> dict:
    before_path = RAW / f"{stamp}-kafka-{key}-before.json"
    after_path = RAW / f"{stamp}-kafka-{key}-after.json"
    if not before_path.exists() or not after_path.exists():
        raise ValueError(f"Kafka 스냅샷 누락:{key}")
    before = mar.read(before_path)
    after = mar.read(after_path)
    topics_b = (before.get("topics") or {}).get("describe") or {}
    topics_a = (after.get("topics") or {}).get("describe") or {}
    for topic in ("recommendation-command", "recommendation-result", "recommendation-dlq"):
        if (topics_b.get(topic) or {}).get("partitionCount") != expected_workers:
            raise ValueError(f"before 토픽 파티션 불일치:{key}:{topic}")
        if (topics_a.get(topic) or {}).get("partitionCount") != expected_workers:
            raise ValueError(f"after 토픽 파티션 불일치:{key}:{topic}")
    if not (before.get("topics") or {}).get("offsetsTopicPresent"):
        raise ValueError(f"__consumer_offsets 누락:{key}")

    groups_summary = {}
    for group in ("recommendation-api", "recommendation-api-reply"):
        gb = (before.get("groups") or {}).get(group) or {}
        ga = (after.get("groups") or {}).get(group) or {}
        if gb.get("state") != "Stable" or ga.get("state") != "Stable":
            raise ValueError(f"Kafka 그룹 상태 불안정:{key}:{group}")
        if gb.get("memberCount") != expected_workers or ga.get("memberCount") != expected_workers:
            raise ValueError(f"Kafka 컨슈머 멤버 수 불일치:{key}:{group}")
        if (
            len(gb.get("assignedPartitions") or []) != expected_workers
            or len(ga.get("assignedPartitions") or []) != expected_workers
        ):
            raise ValueError(f"Kafka 파티션 배정 누락:{key}:{group}")
        if (gb.get("unassignedPartitions") or []) or (ga.get("unassignedPartitions") or []):
            raise ValueError(f"Kafka 미배정 파티션 존재:{key}:{group}")
        ids_before = {m["consumerId"] for m in (gb.get("members") or [])}
        ids_after = {m["consumerId"] for m in (ga.get("members") or [])}
        b_end = sum(int(o.get("logEnd") or 0) for o in (gb.get("offsets") or []))
        a_end = sum(int(o.get("logEnd") or 0) for o in (ga.get("offsets") or []))
        groups_summary[group] = {
            "stateBefore": gb.get("state"),
            "stateAfter": ga.get("state"),
            "memberCount": ga.get("memberCount"),
            "assignedCount": len(ga.get("assignedPartitions") or []),
            "membersUnchanged": ids_before == ids_after,
            "logEndDelta": a_end - b_end,
            "lagTotalBefore": int(gb.get("lagTotal") or 0),
            "lagTotalAfter": int(ga.get("lagTotal") or 0),
        }
    consumer_cfg = before.get("consumer") or {}
    settle_after = after.get("settle") or {}
    return {
        "partitionCount": expected_workers,
        "offsetsTopicPartitions": (topics_b.get("__consumer_offsets") or {}).get("partitionCount"),
        "maxPollRecords": consumer_cfg.get("maxPollRecords"),
        "maxPollIntervalMs": consumer_cfg.get("maxPollIntervalMs"),
        "sessionTimeoutMs": consumer_cfg.get("sessionTimeoutMs"),
        "heartbeatIntervalMs": consumer_cfg.get("heartbeatIntervalMs"),
        "groups": groups_summary,
        "afterLagDrained": settle_after.get("lagDrained"),
        "afterSettleWaitedSeconds": settle_after.get("waitedSeconds"),
    }


def _check_worker_threads(host_dir: Path, label: str, impl: str, expected_workers: int) -> dict:
    path = host_dir / f"{label}-queue-workers.txt"
    if not path.exists():
        return {"exists": False, "workerCount": None}
    lines = [
        ln.strip()
        for ln in path.read_text(encoding="utf-8").splitlines()
        if "recommendation-queue-worker-" in ln
    ]
    if impl == "inmemory" and len(lines) != expected_workers:
        raise ValueError(
            f"자체 큐 워커 스레드 수 불일치:{label}:{len(lines)} != {expected_workers}"
        )
    return {"exists": True, "workerCount": len(lines)}


def collect_worker_round(
    key: str,
    *,
    issue_source: int,
    prefix: str,
    manifest_path: Path = MANIFEST,
    pinned: str = PINNED,
    allowed_workers: tuple[int, ...] = (20, 40, 80),
    replay_prefix: str = PREFIX_475,
) -> dict:
    """체크포인트 한 개에서 발생기·Prometheus·큐 내부 카운터·Kafka 스냅샷 지표를 꺼냅니다."""
    checkpoint = mar.read(RAW / f"{prefix}-{key}-complete.json")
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
        # #502 배치 체크포인트에는 doneSha256이 없다. done.json은 아래에서 파일별 SHA로 다시 본다.
        if field in checkpoint and mar.sha(path) != checkpoint[field]:
            raise ValueError(f"완료 체크포인트 SHA 불일치:{path}")
    done = mar.read(folder / "job/done.json")
    if done["status"]["state"] != "complete":
        raise ValueError(f"미완료 발생기:{key}")
    for name, expected_sha in done["files"].items():
        if Path(name).name != name or mar.sha(folder / "job" / name) != expected_sha:
            raise ValueError(f"원본 파일 SHA 불일치:{key}:{name}")

    label = f"i{issue_source}-{key}"
    host = RAW / f"{stamp}-ai-capacity-{label}"
    manifest = mar.read(manifest_path)
    config = mar.read(RAW / f"{stamp}-config-{key}.json")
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

    verified = mar.replay(folder / "job", RAW / f"{replay_prefix}-replay" / key)
    summary, prom = mar.read(folder / "job/summary.json"), mar.read(prom_path)
    if not summary["sourceValid"] or prom["missingHealthyTargets"]:
        raise ValueError(f"발생기 또는 관측 검증 실패:{key}")
    parsed = round_snapshot.parse_round_key(key)
    if parsed.threads != 200 or parsed.parallelism not in allowed_workers:
        raise ValueError(f"실험 축(t200, p{allowed_workers})과 다름:{key}")
    if manifest.get("observability", {}).get("managementPort") == 8081:
        obs_problems = obs.arrival_observation_problems(prom, virtual=parsed.virtual)
        if obs_problems:
            raise ValueError(f"집계 중 관측 불완전:{obs_problems}")

    worker_threads = _check_worker_threads(host, label, parsed.impl, parsed.parallelism)
    kafka_meta = (
        _kafka_snapshot_summary(stamp, key, parsed.parallelism) if parsed.impl == "kafka" else None
    )

    start, end = summary["windowStartNs"] / 1e9, summary["windowEndNs"] / 1e9
    row = {
        "key": key,
        "issueSource": issue_source,
        "stamp": stamp,
        "impl": parsed.impl,
        "threads": parsed.threads,
        "workers": parsed.parallelism,
        "theoreticalMaxPerSec": round(parsed.parallelism / 1.1, 2),
        "sourceValid": True,
        "replayedRecords": verified["records"],
        **{name: summary[name] for name in mar.METRICS if name in summary},
        "windowSeconds": summary["windowSeconds"],
        "degradedPerSec": (summary["completed"] - summary["allCounts"].get("ANSWERED", 0))
        if False
        else round(summary["completedPerSec"] - summary["answeredPerSec"], 4),
        "resources": {},
        "workerThreadsCheck": worker_threads,
        "kafkaSnapshot": kafka_meta,
    }

    for metric in (
        "api_process_cpu",
        "api_heap_used_bytes",
        "tomcat_threads_current",
        "tomcat_threads_busy",
        "recommendation_pending",
        "queue_depth",
        "queue_active",
        "ai_inflight",
        "ai_cpu_cores",
    ):
        values = mar.prom_values(prom, metric, start, end)
        if metric.startswith("tomcat_threads"):
            values = [value for value in values if value >= 0]
        row["resources"][metric] = {
            "samples": len(values),
            "mean": statistics.mean(values) if values else None,
            "max": max(values) if values else None,
            "status": "present" if values else "missing",
        }

    for role, path, marker in (
        ("app", host / f"{label}-docker.csv", "-api-"),
        ("ai", host / "ai" / f"{label}-ai-docker.csv", "-ai-"),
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
        ("tomcatBusyMean", "tomcat_threads_busy", "mean", 1),
        ("pendingMean", "recommendation_pending", "mean", 1),
        ("pendingMax", "recommendation_pending", "max", 1),
        ("queueDepthMean", "queue_depth", "mean", 1),
        ("queueDepthMax", "queue_depth", "max", 1),
        ("queueActiveMean", "queue_active", "mean", 1),
        ("queueActiveMax", "queue_active", "max", 1),
        ("aiInflightMean", "ai_inflight", "mean", 1),
        ("aiInflightMax", "ai_inflight", "max", 1),
    ):
        value = row["resources"][metric][statistic]
        row[field] = value * scale if value is not None else None

    impl_lbl = f"impl={parsed.impl}"
    wait_sec = _counter_diff(config, "queue", "waitSeconds", impl_lbl)
    wait_cnt = _counter_diff(config, "queue", "waitCount", impl_lbl)
    proc_sec = _counter_diff(config, "queue", "processSeconds", impl_lbl)
    proc_cnt = _counter_diff(config, "queue", "processCount", impl_lbl)
    accepted = _counter_diff(config, "queue", "dispatch", f"{impl_lbl},outcome=accepted")
    rejected = _counter_diff(config, "queue", "dispatch", f"{impl_lbl},outcome=rejected")
    exp_queue = _counter_diff(config, "queue", "expired", f"{impl_lbl},stage=queue")
    exp_ai = _counter_diff(config, "queue", "expired", f"{impl_lbl},stage=ai")
    wait_timeout = _counter_diff(config, "waiting", "waitTimeout", "(라벨 없음)")
    orphaned = _counter_diff(config, "waiting", "resultOrphaned", "(라벨 없음)")

    row["queueCounters"] = {
        "accepted": int(round(accepted)),
        "rejected": int(round(rejected)),
        "waitCount": int(round(wait_cnt)),
        "waitMeanMs": round(wait_sec / wait_cnt * 1000.0, 2) if wait_cnt > 0 else None,
        "processCount": int(round(proc_cnt)),
        "processPerSec870": round(proc_cnt / 870.0, 2),
        "processMeanMs": round(proc_sec / proc_cnt * 1000.0, 2) if proc_cnt > 0 else None,
        "expiredQueue": int(round(exp_queue)),
        "expiredAi": int(round(exp_ai)),
        "waitTimeout": int(round(wait_timeout)),
        "resultOrphaned": int(round(orphaned)),
    }
    sat = (config.get("after") or {}).get("saturation") or {}
    row["edgePeakCpuPct"] = (sat.get("edge") or {}).get("peakCpuPercent")
    broker_sat = sat.get("broker")
    row["brokerPeakCpuPct"] = (
        broker_sat.get("peakCpuPercent") if isinstance(broker_sat, dict) else None
    )
    row["queueWaitMeanMs"] = row["queueCounters"]["waitMeanMs"]
    row["queueProcessPerSec"] = row["queueCounters"]["processPerSec870"]
    row["resultOrphanedCount"] = row["queueCounters"]["resultOrphaned"]
    return row


def plots(rows: list[dict], out: Path) -> None:
    """설정 워커/컨슈머 수(20·40·80)를 x축에 두고 한 지표씩 그립니다."""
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
        ("queueDepthMean", "Mean queue depth / consumer lag (records)", 1),
        ("pendingMean", "Mean in-flight pending requests", 1),
        ("queueWaitMeanMs", "Mean queue wait before AI call (ms)", 1),
        ("aiInflightMean", "Mean downstream AI concurrent requests", 1),
        ("apiContainerMaxMiB", "Max sampled app container memory (MiB)", 1),
    )

    for metric, title, scale in measurements:
        figure, axis = plt.subplots(figsize=(8.0, 4.8), layout="constrained")
        for impl, color in (("inmemory", "#d97706"), ("kafka", "#15803d")):
            selected = sorted(
                (r for r in rows if r["impl"] == impl),
                key=lambda r: int(r["workers"]),
            )
            axis.plot(
                [int(r["workers"]) for r in selected],
                [r[metric] * scale if r[metric] is not None else math.nan for r in selected],
                "o-",
                label=impl,
                color=color,
                linewidth=2.0,
                markersize=7,
            )
        if metric == "answeredPerSec":
            workers_x = [20, 40, 80]
            axis.plot(
                workers_x,
                [w / 1.1 for w in workers_x],
                "--",
                color="#64748b",
                label="theoretical worker limit (W / 1.1s)",
            )
        axis.set_xscale("log", base=2)
        axis.set_xticks([20, 40, 80], ["20", "40", "80"])
        axis.set(
            xlabel="Configured workers / Kafka partitions (Tomcat=200)", ylabel=title, title=title
        )
        axis.grid(alpha=0.25)
        axis.legend()
        for extension in ("png", "svg"):
            figure.savefig(out / f"{metric}.{extension}", dpi=160)
        plt.close(figure)

    # 정상·저하 분모를 함께 보이는 누적 막대 그래프 (ADR-045 결정 6)
    figure, axis = plt.subplots(figsize=(8.6, 5.0), layout="constrained")
    ordered = sorted(rows, key=lambda r: (0 if r["impl"] == "inmemory" else 1, int(r["workers"])))
    labels = [f"{r['impl']}\np{r['workers']}" for r in ordered]
    x_pos = list(range(len(ordered)))
    ans_vals = [r["answeredPerSec"] for r in ordered]
    sat_vals = [
        r["windowCounts"].get("DEGRADED_QUEUE_SATURATED", 0) / r["windowSeconds"] for r in ordered
    ]
    to_vals = [
        r["windowCounts"].get("DEGRADED_WAIT_TIMEOUT", 0) / r["windowSeconds"] for r in ordered
    ]
    err_vals = [r["windowCounts"].get("TRANSPORT_ERROR", 0) / r["windowSeconds"] for r in ordered]

    axis.bar(x_pos, ans_vals, label="ANSWERED / s", color="#2563eb")
    bottom1 = ans_vals
    axis.bar(
        x_pos,
        sat_vals,
        bottom=bottom1,
        label="DEGRADED_QUEUE_SATURATED / s",
        color="#f59e0b",
    )
    bottom2 = [a + b for a, b in zip(bottom1, sat_vals, strict=True)]
    axis.bar(
        x_pos,
        to_vals,
        bottom=bottom2,
        label="DEGRADED_WAIT_TIMEOUT / s",
        color="#ef4444",
    )
    bottom3 = [a + b for a, b in zip(bottom2, to_vals, strict=True)]
    axis.bar(
        x_pos,
        err_vals,
        bottom=bottom3,
        label="TRANSPORT_ERROR / s",
        color="#64748b",
    )
    axis.set_xticks(x_pos, labels)
    axis.set(
        ylabel="Completed requests / second (window 480s)",
        title="Throughput composition by outcome (300 RPS fixed arrival)",
    )
    axis.grid(axis="y", alpha=0.25)
    axis.legend(loc="upper right")
    for extension in ("png", "svg"):
        figure.savefig(out / f"outcomeCompositionPerSec.{extension}", dpi=160)
    plt.close(figure)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=MANIFEST)
    parser.add_argument("--plan", type=Path, default=RAW / "261116-i475-ondemand-plan.json")
    args = parser.parse_args()

    plan = mar.read(args.plan)
    pinned = plan["manifestSha256"]
    if mar.sha(args.manifest) != pinned:
        raise ValueError("고정 manifest SHA 불일치")

    specs = [
        ("dx-inmemory-t200-p20-rps300-obs1-imp0-r1", 475, PREFIX_475),
        ("dx-inmemory-t200-p40-rps300-obs1-imp0-r1", 474, PREFIX_474),
        ("dx-inmemory-t200-p80-rps300-obs1-imp0-r1", 475, PREFIX_475),
        ("dx-kafka-t200-p20-rps300-obs1-imp0-r1", 475, PREFIX_475),
        ("dx-kafka-t200-p40-rps300-obs1-imp0-r1", 474, PREFIX_474),
        ("dx-kafka-t200-p80-rps300-obs1-imp0-r1", 475, PREFIX_475),
    ]
    rows = [
        collect_worker_round(
            key, issue_source=issue_src, prefix=prefix, manifest_path=args.manifest, pinned=pinned
        )
        for key, issue_src, prefix in specs
    ]

    summary = {
        "issue": 475,
        "manifestSha256": pinned,
        "engine": "vegeta-fixed-arrival-v1",
        "validRounds": len(rows),
        "newRounds": 4,
        "reusedFrom474": 2,
        "rows": rows,
    }
    path = RAW / f"{PREFIX_475}-final-summary.json"
    path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf8", newline="\n"
    )
    fields = [
        k
        for k in rows[0]
        if k
        not in (
            "resources",
            "windowCounts",
            "allCounts",
            "workerThreadsCheck",
            "kafkaSnapshot",
            "queueCounters",
        )
    ]
    with path.with_suffix(".csv").open("w", newline="", encoding="utf8") as stream:
        writer = csv.DictWriter(stream, fields, extrasaction="ignore", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

    plots(rows, ROOT / "_docs/reports/assets/261116-worker-arrival")
    print(json.dumps({"validRounds": len(rows), "summary": str(path.relative_to(ROOT))}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
