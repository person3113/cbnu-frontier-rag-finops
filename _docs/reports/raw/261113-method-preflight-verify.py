"""#483 스모크 원본을 manifest·응답·측정 코드·정리 증빙과 대조합니다.

상위: 준비 실행 종료 후 검증자. 하위: 로컬 원본과 진단 계약 검사기. AWS/LLM 호출은 없습니다.
본회차 미실행과 두 팔의 실측이 모두 확인돼야 passed로 기록합니다.
"""

import csv
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts/measure"))
import diag_manifest as dm  # noqa: E402
import round_abort as ra  # noqa: E402

RAW = ROOT / "_docs/reports/raw"


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def main():
    plan = read(RAW / "261113-method-preflight-plan-v4.json")
    manifest = read(ROOT / plan["manifest"])
    ledger = dm.read_ledger(dm.DEFAULT_LEDGER)
    problems, arms = [], []
    for entry in plan["smokes"]:
        key, label = entry["roundKey"], entry["label"]
        matches = list(RAW.glob(f"261113-{label}-a*-connection.json"))
        if len(matches) != 1:
            problems.append(f"{key}: 고유 연결 원본이 없다: {len(matches)}")
            continue
        path = matches[0]
        probe = read(path)
        runtime_label = path.name.removeprefix("261113-").removesuffix("-connection.json")
        if (
            not probe.get("passed")
            or probe.get("completedRequests") != 400
            or probe.get("counts") != {"ANSWERED": 400}
            or probe.get("requestedRateRps") != 244
        ):
            problems.append(f"{key}:244건/초400건 전부 정상 답변이 아니다")
        rows = [r for r in ledger if r["roundKey"] == key and r.get("smoke") and r["issue"] == 483]
        if entry["runNgrinder"] and len(rows) != 1:
            problems.append(f"{key}: 고유 nGrinder 스모크 장부가 없다")
            continue
        stamp = rows[0]["stamp"] if entry["runNgrinder"] else f"261113-rate-t{entry['threads']}"
        host_dir = RAW / f"{stamp}-ai-capacity-{runtime_label}"
        config = read(RAW / f"{stamp}-config-{key}.json")
        problems += [f"{key}: {p}" for p in dm.check_problems(manifest, config, host_dir)]
        source_files = list(host_dir.rglob("*-measure-code.sha256"))
        if len(source_files) != 2:
            problems.append(f"{key}: 앱·AI 실행 코드 해시가 모두 없다")
        for source in source_files:
            actual = {
                Path(name.strip()).name: digest
                for line in source.read_text().splitlines()
                for digest, _, name in [line.partition("  ")]
            }
            if actual != manifest["inputs"]["measurementScripts"]:
                problems.append(f"{key}: 실제 실행 코드가 manifest와 다르다")
        if entry["runNgrinder"]:
            run = read(RAW / f"{stamp}-ngrinder-{key}.json")
            status = run["result"].get("status")
            if isinstance(status, dict):
                status = status.get("name")
            if run.get("abort") or status != "FINISHED":
                problems.append(f"{key}: nGrinder가 정상 종료되지 않았다")
            counts = Counter()
            with (RAW / f"{stamp}-outcome-{key}.csv").open() as source:
                for row in csv.DictReader(source):
                    counts[row["label"]] += int(row["count"])
            with (RAW / f"{stamp}-queue-{key}.csv").open() as source:
                errors = sum(float(row["Errors"]) for row in csv.DictReader(source))
            exact = read(RAW / f"{stamp}-exact-{key}.json")
            expected = run["request"]["agentCount"] * run["request"]["processes"]
            if (
                errors
                or not counts.get("ANSWERED")
                or set(counts) != {"ANSWERED"}
                or len(exact) != expected
                or any(row["seq"] != "final" for row in exact)
            ):
                problems.append(f"{key}: 응답 분류/오류/종료 전수 덤프가 맞지 않는다")
            pipeline = {"outcomes": dict(counts), "errors": errors, "finalSnapshots": len(exact)}
        else:
            pipeline = None
        for state in host_dir.rglob("*-containers.csv"):
            states = ra.parse_containers_csv(state.read_text())
            if any(r[2] > 0 or r[3] or r[4] != "running" for r in states):
                problems.append(f"{key}: OOM/재시작/비정상 상태가 있었다")
        kernel = {}
        for host in host_dir.rglob("*-host.csv"):
            samples = ra.parse_host_csv(host.read_text())
            if not samples:
                problems.append(f"{key}: 5열 호스트 표본 없음:{host.name}")
            kernel[host.name] = {
                "samples": len(samples),
                "minimumAvailableRatio": min(
                    (r.available / r.memory for r in samples), default=None
                ),
            }
        if len(kernel) != 2:
            problems.append(f"{key}: 앱·AI 호스트 표본 누락")
        for role in ("controller", "agent") if entry["runNgrinder"] else ():
            file = RAW / f"{stamp}-loadgen-{role}-host-{key}.csv"
            if not file.exists() or not ra.parse_host_csv(file.read_text()):
                problems.append(f"{key}: 발생기{role} 호스트 표본 누락")
        metrics = probe.get("metrics", [])
        if not metrics or any("error" in sample for sample in metrics):
            problems.append(f"{key}: 연결 프로브 관측 표본 실패/누락")
        latencies = sorted(r["latencyMs"] for r in probe.get("records", []))
        arms.append(
            {
                "key": key,
                "requestedRateRps": 244,
                "ngrinderRun": entry["runNgrinder"],
                "pipeline": pipeline,
                "runtimeLabel": runtime_label,
                "stamp": stamp,
                "connectionAnswered": probe.get("counts", {}).get("ANSWERED", 0),
                "connectionLatencyP50Ms": latencies[len(latencies) // 2] if latencies else None,
                "connectionLatencyP95Ms": latencies[int(len(latencies) * 0.95)]
                if latencies
                else None,
                "observedAiInflightMax": max(
                    (r.get("aiInflight", 0) for r in metrics), default=None
                ),
                "observedTomcatThreadsMax": max(
                    (r.get("tomcatThreads", 0) for r in metrics), default=None
                ),
                "kernel": kernel,
            }
        )
    main_rounds = [r for r in ledger if r["issue"] == 474 and not r.get("smoke")]
    if main_rounds:
        problems.append("이번 준비에서 #474 본회차가 실행됐다")
    shutdowns = sorted(RAW.glob("261113-method-preflight-shutdown-a*.json"))
    shutdown = read(shutdowns[-1]) if shutdowns else {}
    confirmation_path = RAW / "261113-method-preflight-final-ec2.json"
    confirmation = read(confirmation_path) if confirmation_path.exists() else {}
    if shutdown.get("cleanupExit") != 0 or confirmation.get("active") != []:
        problems.append("자원 종료가 확인되지 않았다")
    bursts = []
    for filename in (
        "261113-i483-connection-t1600-r1-a1-connection.json",
        "261113-i483-connection-tvirt-r1-a2-connection.json",
    ):
        record = read(RAW / filename)
        bursts.append({"source": filename, "passed": record["passed"], "counts": record["counts"]})
    bound = plan["alreadySpentServiceRequestsBound"] + plan["remainingValidationUpperBound"]
    if bound > 5000:
        problems.append("전체 준비 요청 상한을 넘었다")
    summary = {
        "normalArrivalPreflightPassed": not problems,
        "burstPreflightPassed": all(r["passed"] for r in bursts),
        "burstResults": bursts,
        "serviceRequestsUpperBound": bound,
        "budgetScope": (
            "유한 추천 요청·프로브의 명시적 계측 GET·시나리오·고정 가드 여유다. "
            "Prometheus/S3/CloudWatch 백그라운드 관측은 별도이며 가동시간·비용 상한으로 제한한다."
        ),
        "manifest": plan["manifest"],
        "availabilityZone": plan["availabilityZone"],
        "arms": arms,
        "mainRoundsExecuted": len(main_rounds),
        "shutdown": shutdown,
        "finalEc2": confirmation,
        "problems": problems,
        "limitsOfInterpretation": (
            "짧은 연결 점검이다. 발생기는 앱CPU를 공유한다. "
            "TPS 증빙이나1000VU 본회차 성능 또는1600건 순간폭주 통과를 보장하지 않는다."
        ),
    }
    (RAW / "261113-method-preflight-summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
    )
    print(json.dumps(summary, ensure_ascii=False))
    return 0 if not problems else 3


if __name__ == "__main__":
    raise SystemExit(main())
