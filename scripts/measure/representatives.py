"""#406 대표 A·C·D 비교를 같은 완료 구간 지표 한 장으로 모읍니다.

상위: 보고서 작성자. 하위: #459 스레드 탐색 집계(thread_sweep.py), #460 워커 탐색 최종 요약, 장부.
단계: 회차 수신 -> [대표군 정규화 -> 표·그래프] -> 병목 판정(사람이 보고서에 적음).
BUSINESS: 서로 다른 manifest(m1 · m2 · m3)의 회차를 한 표에 놓되 manifest 열을 지우지 않습니다.
          표본(sample) 회차의 답변 속도는 관측값으로만 적고 전수 TPS로 올리지 않습니다.
          외부 호출은 없습니다.
"""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

import thread_sweep

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"
LEDGER = RAW / "diag-ledger.jsonl"
WORKER_SUMMARY = RAW / "261107-worker-sweep-final-summary.json"

# (그룹 키, 표시 이름, 원본 종류, 회차 키 목록). 같은 설정은 한 번만 넣는다.
# 원본 종류: blocking = thread_sweep.collect_round로 새로 집계, worker = #460 최종 요약에서 읽는다.
GROUPS: list[tuple[str, str, str, list[str]]] = [
    (
        "A200",
        "A 200 (기준)",
        "blocking",
        [f"dx-blocking-t200-vu1000-obs1-imp0-r{n}" for n in (2, 3, 4)],
    ),
    ("B400", "B 400", "blocking", [f"dx-blocking-t400-vu1000-obs1-imp0-r{n}" for n in (1, 2)]),
    (
        "Dvirt",
        "D 가상 스레드",
        "blocking",
        [f"dx-blocking-tvirt-vu1000-obs1-imp0-r{n}" for n in (1, 2)],
    ),
    ("Cp12", "C 자체 큐 p12", "worker", ["dx-inmemory-t200-p12-vu1000-obs1-imp0-r1"]),
    (
        "Cp96",
        "C 자체 큐 p96",
        "worker",
        [f"dx-inmemory-t200-p96-vu1000-obs1-imp0-r{n}" for n in (1, 2)],
    ),
    ("Kp12", "D' Kafka p12", "worker", ["dx-kafka-t200-p12-vu1000-obs1-imp0-r1"]),
    (
        "Kp96",
        "D' Kafka p96",
        "worker",
        [f"dx-kafka-t200-p96-vu1000-obs1-imp0-r{n}" for n in (1, 2)],
    ),
]


def read_ledger() -> list[dict]:
    """장부의 본회차(스모크 제외)를 키별 마지막 줄로 읽습니다."""
    entries: dict[str, dict] = {}
    for line in LEDGER.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        if not item.get("smoke"):
            entries[item["roundKey"]] = item
    return list(entries.values())


def manifest_label(entry: dict) -> str:
    """장부의 manifest 파일 이름에서 m1·m2·m3 꼬리표를 뽑습니다."""
    name = Path(str(entry.get("manifest") or "")).stem
    return name.rsplit("-", 1)[-1] if name else "?"


def stat(block: dict | None, field: str = "mean"):
    """통계 묶음에서 값 하나를 읽습니다. 묶음이 없으면 None입니다."""
    return None if not block else block.get(field)


def blocking_row(result: dict) -> dict:
    """thread_sweep.collect_round 결과를 공통 열로 옮깁니다."""
    observed = result.get("observed") or {}
    prom = result.get("prometheus") or {}
    delta = result.get("counterDelta") or {}
    app = (result.get("resources") or {}).get("app", {})
    ai = (result.get("resources") or {}).get("ai", {})
    ai_containers = ai.get("containers", {})
    cpu_sum = sum(
        stat(c.get("cpuPctOneCore")) or 0
        for name, c in ai_containers.items()
        if name in ("compose-ai-1", "compose-chroma-1")
    )
    api = app.get("containers", {}).get("compose-api-1", {})
    heap = stat(prom.get("api_heap_used_bytes"), "max")
    return {
        "answeredPerSec": result.get("observedAnsweredPerSecond"),
        "answeredRate": observed.get("answeredRate"),
        "answeredMeanMs": observed.get("answeredMeanMs"),
        "p95Lower": (result.get("answeredP95") or {}).get("lowerMs"),
        "p95Upper": (result.get("answeredP95") or {}).get("upperMs"),
        "completionPerSec": observed.get("completionPerSecond"),
        "degraded": {
            k: v["count"] for k, v in (observed.get("byReason") or {}).items() if k != "ANSWERED"
        },
        "aiInternalMeanSec": result.get("aiInternalMeanSec"),
        "aiInflightMean": stat(prom.get("ai_inflight")),
        "aiInflightMax": stat(prom.get("ai_inflight"), "max"),
        # 가상 스레드는 센티넬 -1이 오므로 평균에서 뺀다(`absent`, 계약 7절).
        "tomcatBusyMean": (
            None if result.get("virtual") else stat(prom.get("tomcat_threads_busy"))
        ),
        "pendingMean": None,
        "queueWaitMeanMs": None,
        "appHostCpuPct": stat((app.get("host") or {}).get("cpuPct")),
        "aiHostCpuPct": stat((ai.get("host") or {}).get("cpuPct")),
        "aiChromaCpuPctOf2vCPU": cpu_sum / 2 if cpu_sum else None,
        "apiContainerMemMaxMiB": stat(api.get("memoryMiB"), "max"),
        "heapMaxMiB": heap / 2**20 if heap else None,
        "gcPauseSumSec": delta.get("api_gc_pause_sum"),
        "circuitFailure": delta.get("api_ai_call_failure"),
        "circuitShortCircuit": delta.get("api_ai_call_short_circuited"),
        "circuitOpen": delta.get("api_ai_circuit_open"),
        "stamp": result.get("stamp"),
        "startEpochSec": result.get("startEpochSec"),
        "coverage": result.get("exactCoverage"),
        "status": result.get("status"),
        "problems": result.get("problems", []),
        "warnings": result.get("warnings", []),
    }


def worker_row(result: dict) -> dict:
    """#460 최종 요약의 회차를 공통 열로 옮깁니다."""
    observed = result.get("observed") or {}
    prom = result.get("prometheus") or {}
    server = result.get("serverWindow") or {}
    circuit = result.get("circuit") or {}
    app = (result.get("resources") or {}).get("app", {})
    ai = (result.get("resources") or {}).get("ai", {})
    api = app.get("containers", {}).get("api", {})
    heap = stat(prom.get("apiHeapUsedMiB"), "max")
    degraded = dict(observed.get("degradedByReason") or {})
    ai_ms = server.get("aiDurationMeanMs")
    return {
        "answeredPerSec": result.get("effectiveAnsweredTPS"),
        "answeredRate": result.get("effectiveAnsweredRate"),
        "answeredMeanMs": observed.get("answeredMeanMs"),
        "p95Lower": (result.get("answeredP95") or {}).get("lowerMs"),
        "p95Upper": (result.get("answeredP95") or {}).get("upperMs"),
        "completionPerSec": (observed.get("observedCompletionCount") or 0) / 480 or None,
        "degraded": degraded,
        "aiInternalMeanSec": ai_ms / 1000 if ai_ms else None,
        "aiInflightMean": stat(prom.get("aiInFlight")),
        "aiInflightMax": stat(prom.get("aiInFlight"), "max"),
        "tomcatBusyMean": stat(prom.get("tomcatBusy")),
        "pendingMean": stat(prom.get("recommendationPending")),
        "queueWaitMeanMs": server.get("queueWaitMeanMs"),
        "appHostCpuPct": stat(app.get("hostCpuPct")),
        "aiHostCpuPct": stat(ai.get("hostCpuPct")),
        "aiChromaCpuPctOf2vCPU": (stat(ai.get("aiAndChromaCpuPctSum")) or 0) / 2 or None,
        "apiContainerMemMaxMiB": stat(api.get("memoryMiB"), "max"),
        "heapMaxMiB": heap,
        "gcPauseSumSec": None,
        "circuitFailure": circuit.get("failureDelta"),
        "circuitShortCircuit": circuit.get("shortCircuitedDelta"),
        "circuitOpen": circuit.get("openTransitionDelta"),
        "coverage": (result.get("exactCensus") or {}).get("coverage")
        or observed.get("windowCoverage"),
        "status": result.get("status"),
        "problems": result.get("problems", []),
        "warnings": result.get("warnings", []),
    }


def collect(raw: Path = RAW) -> dict:
    """대표군 회차를 모아 정규화한 요약을 만듭니다. 없는 회차는 건너뛰고 missing에 적습니다."""
    ledger = {e["roundKey"]: e for e in read_ledger()}
    worker = {}
    if WORKER_SUMMARY.exists():
        data = json.loads(WORKER_SUMMARY.read_text(encoding="utf-8-sig"))
        worker = {r["roundKey"]: r for r in data["rounds"]}
    manifests: dict[str, dict] = {}
    rows: list[dict] = []
    missing: list[str] = []
    for group, title, kind, keys in GROUPS:
        for key in keys:
            entry = ledger.get(key)
            if not entry:
                missing.append(key)
                continue
            label = manifest_label(entry)
            if kind == "blocking":
                path = raw / Path(str(entry.get("manifest") or "")).name
                if str(path) not in manifests:
                    manifests[str(path)] = json.loads(path.read_text(encoding="utf-8-sig"))
                result = thread_sweep.collect_round(raw, entry, manifests[str(path)])
                row = blocking_row(result)
            else:
                if key not in worker:
                    missing.append(key)
                    continue
                row = worker_row(worker[key])
            rows.append(
                {
                    "group": group,
                    "title": title,
                    "roundKey": key,
                    "issue": entry.get("issue"),
                    "manifest": label,
                    **row,
                }
            )
    return {"groups": [g[0] for g in GROUPS], "rows": rows, "missing": missing}


CSV_COLUMNS = [
    "group",
    "roundKey",
    "issue",
    "manifest",
    "status",
    "coverage",
    "answeredPerSec",
    "answeredRate",
    "answeredMeanMs",
    "p95Lower",
    "p95Upper",
    "completionPerSec",
    "aiInternalMeanSec",
    "aiInflightMean",
    "aiInflightMax",
    "tomcatBusyMean",
    "pendingMean",
    "queueWaitMeanMs",
    "appHostCpuPct",
    "aiHostCpuPct",
    "aiChromaCpuPctOf2vCPU",
    "apiContainerMemMaxMiB",
    "heapMaxMiB",
    "gcPauseSumSec",
    "circuitFailure",
    "circuitShortCircuit",
    "circuitOpen",
]


def write_outputs(summary: dict, out: Path, figures: Path | None) -> None:
    """요약 JSON과 CSV를 쓰고, matplotlib가 있으면 그림도 그립니다."""
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    if figures is None:
        return
    figures.mkdir(parents=True, exist_ok=True)
    with (figures / "rounds.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(summary["rows"])
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    plt.rcParams.update({"font.family": "Malgun Gothic", "axes.unicode_minus": False})
    titles = {g[0]: g[1] for g in GROUPS}
    present = [g for g in summary["groups"] if any(r["group"] == g for r in summary["rows"])]
    panels = (
        ("answeredPerSec", "답변 완료 속도(건/초)"),
        ("answeredRate", "답변율"),
        ("answeredMeanMs", "답변 평균 지연(ms)"),
        ("aiInflightMean", "AI in-flight 평균"),
    )
    fig, axes = plt.subplots(1, len(panels), figsize=(5 * len(panels), 4.2))
    for axis, (field, label) in zip(axes, panels, strict=True):
        for index, group in enumerate(present):
            values = [
                r[field] for r in summary["rows"] if r["group"] == group and r[field] is not None
            ]
            axis.scatter([index] * len(values), values, s=40)
        axis.set_xticks(range(len(present)))
        axis.set_xticklabels([titles[g] for g in present], rotation=35, ha="right", fontsize=8)
        axis.set_title(label, fontsize=10)
    fig.tight_layout()
    fig.savefig(figures / "representatives.png", dpi=130)
    fig.savefig(figures / "representatives.svg")
    plt.close(fig)


def timeline_figure(summary: dict, figures: Path, raw: Path = RAW) -> None:
    """회차 시작 기준 같은 시간축에 AI in-flight와 서킷 상태를 겹쳐 그립니다(blocking 전용)."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    plt.rcParams.update({"font.family": "Malgun Gothic", "axes.unicode_minus": False})
    picks = [
        r
        for r in summary["rows"]
        if r.get("startEpochSec") and r["group"] in ("A200", "B400", "Dvirt")
    ]
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(11, 7), sharex=True)
    for row in picks:
        prom = thread_sweep.read_json(raw / f"{row['stamp']}-prom-{row['roundKey']}.json")
        origin = row["startEpochSec"]
        name = f"{row['group']} {row['roundKey'].rsplit('-', 1)[-1]} ({row['manifest']})"
        for axis, series in ((top, "ai_inflight"), (bottom, "api_ai_circuit_state")):
            values = thread_sweep.prom_values(prom, series, origin, origin + 880)
            xs = sorted(values)
            axis.plot([x - origin for x in xs], [values[x] for x in xs], lw=1, label=name)
    top.set_ylabel("AI in-flight")
    bottom.set_ylabel("서킷 상태(0 closed · 2 open)")
    bottom.set_xlabel("회차 시작 후 초")
    for axis in (top, bottom):
        axis.axvspan(390, 870, color="0.9", zorder=0)
    top.legend(fontsize=7, ncol=2)
    fig.tight_layout()
    fig.savefig(figures / "representatives-timeline.png", dpi=130)
    fig.savefig(figures / "representatives-timeline.svg")
    plt.close(fig)


def concurrency_figure(summary: dict, figures: Path) -> None:
    """AI in-flight 평균에 따른 AI 내부 평균과 답변율을 한 장에 그립니다(#406 동시성 곡선)."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    plt.rcParams.update({"font.family": "Malgun Gothic", "axes.unicode_minus": False})
    titles = {g[0]: g[1] for g in GROUPS}
    fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4.2))
    for group in summary["groups"]:
        rows = [
            r
            for r in summary["rows"]
            if r["group"] == group and r["aiInflightMean"] and r["aiInternalMeanSec"]
        ]
        if not rows:
            continue
        xs = [r["aiInflightMean"] for r in rows]
        left.scatter(xs, [r["aiInternalMeanSec"] for r in rows], s=40, label=titles[group])
        right.scatter(xs, [r["answeredRate"] for r in rows], s=40, label=titles[group])
    left.axhline(4.0, color="0.4", ls="--", lw=1)
    left.text(5, 4.05, "AI 호출 제한 4초", fontsize=8)
    left.set_xlabel("AI in-flight 평균")
    left.set_ylabel("AI 내부 평균 처리 시간(초)")
    right.set_xlabel("AI in-flight 평균")
    right.set_ylabel("답변율(집계 구간 완료 요청 대비)")
    left.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(figures / "representatives-concurrency.png", dpi=130)
    fig.savefig(figures / "representatives-concurrency.svg")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--figures", type=Path)
    args = parser.parse_args()
    summary = collect()
    write_outputs(summary, args.out, args.figures)
    if args.figures:
        timeline_figure(summary, args.figures)
        concurrency_figure(summary, args.figures)
    for row in summary["rows"]:
        print(
            f"{row['group']:6} {row['roundKey'][-8:]:8} {row['manifest']} "
            f"{row['status']:10} ans/s={row['answeredPerSec']} rate={row['answeredRate']}"
        )
    if summary["missing"]:
        print("없는 회차:", ", ".join(summary["missing"]))


if __name__ == "__main__":
    main()
