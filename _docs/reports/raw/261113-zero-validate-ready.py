"""#485의 실제 원본 재생·입력 대조·16회 실행 전 한도 검증 기록입니다.

상위: 예비 측정 종료 후 검증. 하위: 고정 발생기·수집기·manifest·DryRun 실행기.
원본 바이트/SHA와 분류를 재확인하며 실제 장부와 클라우드 자원은 변경하지 않습니다.
"""

import gzip
import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts/measure"))
import arrival_collect as ac  # noqa: E402
import diag_manifest as dm  # noqa: E402
import round_abort as ra  # noqa: E402
import round_snapshot as snapshot  # noqa: E402


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    raw = ROOT / "_docs/reports/raw"
    pilot = raw / "261113-zero-r2-arrival-pilot"
    manifest_path = raw / "261113-zero-manifest-m8.json"
    manifest = read(manifest_path)
    selection = read(pilot / "selection.json")
    assert selection["selectedRate"] == manifest["profile"]["arrivalRate"] == 300
    assert manifest["profile"]["thinkMs"] == manifest["profile"]["thinkJitterMs"] == 0
    assert manifest["generator"]["python"] == read(pilot / "ready.json")["python"]
    assert manifest["runtime"]["jvmVersion"]
    key = "dx-blocking-tvirt-rps300-obs1-imp0-r90"
    config = read(raw / f"261113-zero-r2-config-{key}.json")
    assert "before" in config and "after" in config
    problems = dm.check_problems(manifest, config, raw / "261113-zero-r2-ai-capacity-i485-zero-r2")
    assert not problems, problems
    binary = ROOT / "data/arrival/vegeta-12.13.0/windows/vegeta.exe"
    from arrival_assets import WINDOWS_BINARY_SHA

    assert sha(binary) == WINDOWS_BINARY_SHA
    replayed = []
    for rate in (50, 150, 300):
        folder = pilot / f"rps{rate}"
        done = read(folder / "done.json")
        assert done["status"]["state"] == "complete"
        for name, expected in done["files"].items():
            assert Path(name).name == name and sha(folder / name) == expected, name
        job = read(folder / "request.json")
        with gzip.open(folder / "results.bin.gz", "rb") as stream:
            encoded = subprocess.run(
                [str(binary), "encode", "-to=json"],
                input=stream.read(),
                capture_output=True,
                check=True,
            )
        with tempfile.TemporaryDirectory(prefix="i485-replay-") as directory:
            replay = ac.consume(encoded.stdout.decode("utf8").splitlines(), job, Path(directory))
        original = read(folder / "summary.json")
        for field in (
            "sourceValid",
            "actualRate",
            "maxScheduleLagMs",
            "sequenceComplete",
            "allCounts",
            "allP95Ms",
            "allMeanMs",
            "allAnsweredRate",
            "windowCounts",
            "answeredPerSec",
            "completedPerSec",
            "sourceErrors",
            "decodeErrors",
        ):
            assert replay[field] == original[field], (rate, field)
        assert replay["sourceValid"] and replay["allAnsweredRate"] == 1
        replayed.append(
            {
                "rate": rate,
                "count": replay["completed"],
                "rawSha256": sha(folder / "results.bin.gz"),
            }
        )
    assert sum(r["count"] for r in replayed) == 4700
    begin = (
        min(read(pilot / f"rps{r}" / "summary.json")["admissionOriginNs"] for r in (50, 150, 300))
        / 1e9
    )
    end = read(pilot / "rps300/summary.json")["epoch"]
    host_dir = raw / "261113-zero-r2-ai-capacity-i485-zero-r2"
    hosts = {
        "app": host_dir / "i485-zero-r2-host.csv",
        "ai": host_dir / "ai/i485-zero-r2-ai-host.csv",
        "agent": pilot / "final-agent-host.csv",
        "controller": pilot / "final-controller-host.csv",
    }
    host_checks = {}
    for host, path in hosts.items():
        text = path.read_text(encoding="utf8")
        rows = ra.parse_host_csv(text)
        assert rows and rows[0].epoch <= begin and rows[-1].epoch >= end, host
        selected = [r for r in rows if begin - 3 <= r.epoch <= end + 3]
        assert len(selected) >= 2
        assert max(b.epoch - a.epoch for a, b in zip(selected, selected[1:], strict=False)) <= 15
        assert not ra.system_host_abort(
            host,
            text,
            now=rows[-1].epoch + 1,
            start=begin - 3,
            loadgen=host in ("agent", "controller"),
        )
        host_checks[host] = {
            "minimumAvailableRatio": min(r.available / r.memory for r in selected),
            "sourceSha256": sha(path),
        }
    for directory, prefix in ((host_dir, "i485-zero-r2"), (host_dir / "ai", "i485-zero-r2-ai")):
        states = ra.parse_containers_csv((directory / f"{prefix}-containers.csv").read_text())
        assert not ra.container_abort(states, begin - 3)
        stats = ra.parse_docker_csv((directory / f"{prefix}-docker.csv").read_text())
        assert not ra.memory_abort(stats, begin - 3)
    assert read(raw / "261113-zero-r2-final-active.json") == []
    assert read(raw / "261113-zero-r2-shutdown.json")["cleanupExit"] == 0
    instances = read(raw / "261113-zero-r2-instances.json")
    assert len(instances) == 6
    assert all(
        r["zone"] == "ap-northeast-2b" and r["lifecycle"] == "spot" and r["state"] == "terminated"
        for r in instances
    )
    ledger_hash = sha(dm.DEFAULT_LEDGER)
    entries = dm.read_ledger(dm.DEFAULT_LEDGER)
    assert len([e for e in entries if e["issue"] == 485]) == 1
    assert not [e for e in entries if e["issue"] == 474 and not e.get("smoke")]
    keys = []
    dry_runs = []
    for impl in ("blocking", "inmemory", "kafka"):
        for threads in ("100", "200", "400", "800", "1600"):
            prefix = f"dx-{impl}-t{threads}" + ("-p40" if impl != "blocking" else "")
            keys.append((impl, threads, prefix + "-rps300-obs1-imp0-r1"))
    keys.append(("blocking", "virt", "dx-blocking-tvirt-rps300-obs1-imp0-r1"))
    assert len(keys) == len(set(k for _, _, k in keys)) == 16
    for impl, threads, key in keys:
        parsed = snapshot.parse_round_key(key)
        assert parsed.arrival_rate == 300
        assert not dm.profile_problems(vusers=1000, duration_sec=870, smoke=False, arrival_rate=300)
        assert not dm.budget_problems(entries, issue=474, smoke=False, round_key=key)
        entries.append({"issue": 474, "roundKey": key, "smoke": False, "maxRequests": 261001})
        assert (
            sum(e.get("maxRequests", 0) for e in entries if not e.get("smoke"))
            <= dm.TOTAL_MAX_REQUESTS
        )
        result = subprocess.run(
            [
                "powershell",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                "scripts/ops/run-arrival-round.ps1",
                "-Manifest",
                str(manifest_path),
                "-Impl",
                impl,
                "-Threads",
                threads,
                "-Parallelism",
                "40",
                "-DryRun",
            ],
            cwd=ROOT,
            capture_output=True,
            encoding="utf8",
            errors="replace",
            check=True,
        )
        assert f"dry-run {key};" in result.stdout
        dry_runs.append(key)
    rejected = dm.budget_problems(
        entries, issue=474, smoke=False, round_key="dx-blocking-t100-rps300-obs1-imp0-r2"
    )
    assert rejected and any("16" in p for p in rejected)
    assert sha(dm.DEFAULT_LEDGER) == ledger_hash
    readiness = {
        "specVersion": "v0.30-zero-think-arrival",
        "manifest": str(manifest_path.relative_to(ROOT)).replace("\\", "/"),
        "manifestSha256": sha(manifest_path),
        "validationScriptSha256": sha(Path(__file__)),
        "pilotSelection": "261113-zero-r2-arrival-pilot/selection.json",
        "pilotOriginalReplay": replayed,
        "pilotRequests": 4700,
        "selectedRate": 300,
        "thinkMs": 0,
        "aiFixedDelayMs": 1100,
        "circuitEnabled": False,
        "inputChecksBeforeAndAfterPassed": True,
        "hostChecks": host_checks,
        "oomRestartContainerAndMemoryChecksPassed": True,
        "cleanupExit": 0,
        "finalRunningOrPendingInstances": [],
        "mainRoundKeys": dry_runs,
        "sequentialBudgetAndPowerShellDryRunPassed": True,
        "seventeenthRoundRejected": True,
        "mainRequestsUpperFor16Rounds": 16 * 261001,
        "mainRoundsExecuted": 0,
        "environment": {"TF_VAR_availability_zone": "ap-northeast-2b"},
        "limitation": (
            "Short rate-selection pilot only; "
            "no sustained 870-second run or cross-method performance claim."
        ),
    }
    (raw / "261113-zero-readiness.json").write_text(
        json.dumps(readiness, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
    )
    print(json.dumps({"replayed": 4700, "dryRuns": len(dry_runs), "mainRoundsExecuted": 0}))


if __name__ == "__main__":
    main()
