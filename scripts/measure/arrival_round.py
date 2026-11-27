"""0초 고정 유입률 진단의 유한 작업·감시·원본 수신을 조율합니다 (#485).

상위: 진단 실행자. 하위: 기존 Terraform 출력/S3·고정 Vegeta Agent·호스트 중단 판정.
단계: 입력/ready/한도 -> 유한 작업 -> 하드웨어 감시/stop -> 원본 SHA -> 요청률 선정.
기존 nGrinder/KPI 실행 경로와 원본은 건드리지 않습니다.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import arrival_assets
import arrival_profile
import arrival_worker
import diag_manifest as dm
import diag_obs_export as obs
import round_abort as ra
import round_snapshot

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "_docs/reports/raw"


def aws(arguments: list[str], *, check=True) -> str:
    result = subprocess.run(["aws", *arguments], capture_output=True, text=True, timeout=45)
    if check and result.returncode:
        raise RuntimeError(result.stderr[:1000])
    return result.stdout if result.returncode == 0 else ""


def tf(name: str, *, as_json=False):
    result = subprocess.run(
        [
            "terraform",
            f"-chdir={ROOT / 'infra/terraform'}",
            "output",
            "-json" if as_json else "-raw",
            name,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    return json.loads(result.stdout) if as_json else result.stdout.strip()


def object_json(uri: str) -> dict | None:
    text = ra.s3_text(uri)
    try:
        return json.loads(text) if text else None
    except ValueError:
        return None


# 예비 요청 상한. #485는 유입률 선정, #502는 1600건/초 발생기·AI 스텁 예비 확인이다.
PILOT_REQUEST_CAPS = {485: 5_000, 502: 1_000_000}


def target_url(manifest: dict) -> str:
    """manifest가 고른 경로로 추천 URL을 만듭니다.

    BUSINESS: #502부터 발생기가 앞단을 건너뛰고 앱 8080에 바로 쏜다(ADR-050). 앞단 t4g.small과
              Nginx 연결 한도 2,048이 1600건/초에서 먼저 막히기 때문이다.
              값이 없으면 옛 앞단 경로다.
    """
    route = manifest["profile"].get("target", "edge")
    if route == "app-direct":
        return f"http://{tf('app_private_ip')}:8080/api/v1/recommendations"
    if route != "edge":
        raise ValueError(f"모르는 대상 경로:{route}")
    return f"http://{tf('edge_public_ip')}/api/v1/recommendations"


def targets_file(target: str, out: Path) -> tuple[Path, str]:
    if not target.startswith("http://") or not target.endswith("/api/v1/recommendations"):
        raise ValueError("명시한 추천 HTTP 경로가 아니다")
    queries = dm.QUERY_FILE.read_text(encoding="utf8").splitlines()
    rows = [
        {
            "method": "POST",
            "url": target,
            "header": {"Content-Type": ["application/json; charset=UTF-8"]},
            "body": base64.b64encode(
                json.dumps({"query": q}, ensure_ascii=False).encode()
            ).decode(),
        }
        for q in queries
        if q.strip()
    ]
    path = out / "targets.jsonl"
    data = ("\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n").encode()
    path.write_bytes(data)
    return path, hashlib.sha256(data).hexdigest()


def upload_assets(bucket: str, record_path: Path) -> None:
    record = json.loads(record_path.read_text(encoding="utf-8-sig"))
    binary = Path(record["binaries"]["linux"]["path"])
    if (
        record["version"] != arrival_assets.VERSION
        or dm.sha256_file(binary) != arrival_assets.LINUX_BINARY_SHA
    ):
        raise ValueError("검증된 Linux 발생기가 아니다")
    aws(
        [
            "s3",
            "cp",
            str(binary),
            f"s3://{bucket}/measure/arrival/assets/{arrival_assets.LINUX_BINARY_SHA}/vegeta",
            "--only-show-errors",
        ]
    )


def wait_ready(bucket: str, agent: str, manifest: dict, destination: Path) -> dict:
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        ready = object_json(f"s3://{bucket}/measure/arrival/ready/{agent}.json")
        if ready:
            expected = manifest["generator"]
            for field in ("version", "binarySha256", "codeSha256"):
                if ready.get(field) != expected[field]:
                    raise ValueError(f"발생기 {field} 불일치")
            if expected.get("python") and expected["python"] != ready.get("python"):
                raise ValueError("발생기 Python 버전이 바뀌었다")
            destination.write_text(json.dumps(ready, indent=2) + "\n", encoding="utf8")
            return ready
        time.sleep(5)
    raise RuntimeError("발생기 ready가180초 안에 오지 않았다")


def hardware(bucket: str, label: str, ids: dict, started: float) -> ra.Abort | None:
    prefix = f"s3://{bucket}/measure/ai-capacity/result/{label}"
    containers = ra.host_sources(prefix)
    base = prefix.rstrip("/")
    name = base.rsplit("/", 1)[1]
    systems = [
        ("app", f"{base}/{name}-host.csv", False),
        ("ai", f"{base}/ai/{name}-ai-host.csv", False),
    ]
    systems += [
        (f"loadgen-{role}", f"s3://{bucket}/measure/loadgen/{iid}/host.csv", True)
        for role, iid in ids.items()
    ]
    uris = [u for _, a, b in containers for u in (a, b)] + [u for _, u, _ in systems]
    with ThreadPoolExecutor(max_workers=8) as pool:
        texts = dict(zip(uris, pool.map(ra.s3_text, uris), strict=True))
    now = time.time()
    for host, a, b in containers:
        abort = ra.host_abort(host, texts[a], texts[b], now=now, start=started)
        if abort:
            return abort
    for host, uri, source in systems:
        abort = ra.system_host_abort(host, texts[uri], now=now, start=started, loadgen=source)
        if abort:
            return abort
    return None


def fetch_done(bucket: str, job: dict, out: Path, done: dict) -> dict:
    aws(
        [
            "s3",
            "sync",
            f"s3://{bucket}/measure/arrival/result/{job['jobId']}",
            str(out),
            "--only-show-errors",
        ]
    )
    for name, expected in done["files"].items():
        if Path(name).name != name or dm.sha256_file(out / name) != expected:
            raise ValueError(f"최종 원본 SHA 불일치:{name}")
    status = done["status"]
    if status.get("state") != "complete":
        raise RuntimeError(f"작업 완료 아님:{status}")
    summary = json.loads((out / "summary.json").read_text(encoding="utf8"))
    if not summary.get("sourceValid"):
        raise RuntimeError("목표 유입/시퀀스/원본 검증 실패")
    return summary


def source_abort(metrics: dict | None, started: float, now: float) -> ra.Abort | None:
    if metrics and (metrics.get("sourceErrors") or metrics.get("decodeErrors")):
        return ra.Abort("generator", "발생기 자원 또는 결과 해석 오류", now)
    epoch = metrics.get("epoch") if metrics else None
    return ra.collector_abort(epoch, now, started, "고정 유입률 수집기")


def run_one(bucket: str, ids: dict, job: dict, out: Path, label: str) -> dict:
    arrival_worker.validate_job(job)
    if out.exists():
        raise ValueError("기존 실행 원본을 덮지 않는다")
    out.mkdir(parents=True)
    request = out / "request.json"
    request.write_text(json.dumps(job, indent=2) + "\n", encoding="utf8")
    started = time.time()
    abort = hardware(bucket, label, ids, started - 60)
    if abort:
        raise RuntimeError(f"부하 전 하드웨어 가드:{abort}")
    aws(
        [
            "s3",
            "cp",
            str(request),
            f"s3://{bucket}/measure/arrival/request/{ids['agent']}.json",
            "--only-show-errors",
        ]
    )
    deadline = time.monotonic() + job["durationSec"] + 180
    stopped = None
    while time.monotonic() < deadline:
        done = object_json(f"s3://{bucket}/measure/arrival/result/{job['jobId']}/done.json")
        if done:
            result = fetch_done(bucket, job, out, done)
            if stopped:
                raise RuntimeError(f"안전 중단:{stopped}")
            return result
        if not stopped:
            stopped = hardware(bucket, label, ids, started)
            metrics = object_json(
                f"s3://{bucket}/measure/arrival/result/{job['jobId']}/metrics.json"
            )
            stopped = stopped or source_abort(metrics, started, time.time())
            if stopped:
                marker = out / "stop.txt"
                marker.write_text(str(stopped))
                aws(
                    [
                        "s3",
                        "cp",
                        str(marker),
                        f"s3://{bucket}/measure/arrival/stop/{job['jobId']}",
                        "--only-show-errors",
                    ]
                )
        time.sleep(10)
    marker = out / "stop.txt"
    marker.write_text("deadline")
    aws(
        [
            "s3",
            "cp",
            str(marker),
            f"s3://{bucket}/measure/arrival/stop/{job['jobId']}",
            "--only-show-errors",
        ]
    )
    aws(
        [
            "s3",
            "sync",
            f"s3://{bucket}/measure/arrival/result/{job['jobId']}",
            str(out),
            "--only-show-errors",
        ],
        check=False,
    )
    raise RuntimeError("작업 완료 상한 초과. 부분 원본을 보존했다")


def pilot(args) -> int:
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf8"))
    if manifest["profile"]["purpose"] != "rate-selection":
        raise ValueError("예비 선정 manifest가 아니다")
    bucket = tf("state_bucket_name")
    ids = tf("loadgen_instance_ids", as_json=True)
    if tf("arrival_runner_enabled") != "true":
        raise ValueError("고정 유입률 Agent가 켜져 있지 않다")
    if args.issue not in PILOT_REQUEST_CAPS:
        raise ValueError(f"예비 상한 표에 없는 이슈다:#{args.issue}")
    key = args.round_key or f"arrival-pilot-{args.stamp}-r1"
    out = RAW / (
        f"{args.stamp}-arrival-pilot" if args.issue == 485 else f"{args.stamp}-arrival-{key}"
    )
    out.mkdir(exist_ok=False)
    wait_ready(bucket, ids["agent"], manifest, out / "ready.json")
    if dm.sha256_file(dm.QUERY_FILE) != manifest["inputs"]["queries"]["sha256"]:
        raise ValueError("질의 SHA 불일치")
    targets, targets_sha = targets_file(target_url(manifest), out)
    aws(
        [
            "s3",
            "cp",
            str(targets),
            f"s3://{bucket}/measure/arrival/targets/{targets_sha}.jsonl",
            "--only-show-errors",
        ]
    )
    upload_assets(bucket, Path(args.assets))
    entries = dm.read_ledger(dm.DEFAULT_LEDGER)
    bound = manifest["profile"]["maxRequests"]
    cap = PILOT_REQUEST_CAPS[args.issue]
    if (
        bound > cap
        or any(e["roundKey"] == key for e in entries)
        or sum(
            e.get("maxRequests", 0) for e in entries if e["issue"] == args.issue and e.get("smoke")
        )
        + bound
        > cap
    ):
        raise ValueError("예비 요청/재실행 상한")
    if sum(bool(e.get("smoke")) for e in entries) >= dm.SMOKE_ROUND_CAP:
        raise ValueError("전체 스모크 상한")
    with dm.DEFAULT_LEDGER.open("a", encoding="utf8") as stream:
        stream.write(
            json.dumps(
                {
                    "recordedAt": datetime.now(UTC).isoformat(),
                    "issue": args.issue,
                    "roundKey": key,
                    "smoke": True,
                    "engine": arrival_profile.ENGINE,
                    "maxRequests": bound,
                    "manifest": Path(args.manifest).name,
                }
            )
            + "\n"
        )
    results = []
    for stage in manifest["profile"]["stages"]:
        job = {
            "jobId": f"ar{args.issue}-{args.stamp}-r{stage['rate']}-{uuid.uuid4().hex[:8]}",
            **stage,
            "binarySha256": arrival_assets.LINUX_BINARY_SHA,
            "binaryKey": f"measure/arrival/assets/{arrival_assets.LINUX_BINARY_SHA}/vegeta",
            "targetsSha256": targets_sha,
            "targetsKey": f"measure/arrival/targets/{targets_sha}.jsonl",
            "windowStartSec": 0,
            "windowEndSec": stage["durationSec"],
        }
        print(f"[arrival] {stage['rate']}RPS {stage['durationSec']}초", flush=True)
        summary = run_one(bucket, ids, job, out / f"rps{stage['rate']}", args.label)
        summary["rate"] = stage["rate"]
        results.append(summary)
    time.sleep(35)  # 호스트3초 표본의 S3 업로드30초를 기다린다.
    source = ra.s3_text(f"s3://{bucket}/measure/loadgen/{ids['agent']}/host.csv")
    if not source:
        raise RuntimeError("발생기 호스트 원본 누락")
    (out / "source-host.csv").write_text(source, encoding="utf8")
    samples = ra.parse_host_csv(source)
    for result in results:
        begin = result["admissionOriginNs"] / 1e9
        end = (
            begin
            + next(
                s["durationSec"]
                for s in manifest["profile"]["stages"]
                if s["rate"] == result["rate"]
            )
            + 3
        )
        selected = [r for r in samples if begin - 3 <= r.epoch <= end]
        ratios = [
            v
            for a, b in zip(selected, selected[1:], strict=False)
            if (v := ra.cpu_ratio(a, b)) is not None
        ]
        result["sourceCpuMaxRatio"] = max(ratios) if ratios else None
        result["sourceAvailableRatio"] = min(
            (r.available / r.memory for r in selected), default=None
        )
    selected = arrival_profile.select_rate(results)
    result = {
        "selectedRate": selected,
        "results": results,
        "selectionRule": (
            "150 이상, 실제 유입99%, 지연250ms, 정상99%, p95<=2s, CPU<85%, 가용 메모리>=10%"
        ),
        "mainRoundsExecuted": 0,
    }
    (out / "selection.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf8"
    )
    print(json.dumps({"selectedRate": selected, "mainRoundsExecuted": 0}))
    # NOTE: #502 예비는 유입률을 고르지 않는다. 결과만 남기고 판단은 실행자가 한다.
    if args.issue != 485:
        return 0
    return 0 if selected else 3


def main_round(args) -> int:
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf8"))
    if manifest["profile"]["purpose"] != "method-comparison" or not manifest["generator"].get(
        "python"
    ):
        raise ValueError("선정·발생기 런타임이 고정된 본회차 manifest가 필요하다")
    key = round_snapshot.parse_round_key(args.round_key)
    if key.arrival_rate != manifest["profile"]["arrivalRate"]:
        raise ValueError("키와 manifest 유입률이 다르다")
    bucket = tf("state_bucket_name")
    ids = tf("loadgen_instance_ids", as_json=True)
    if tf("arrival_runner_enabled") != "true":
        raise ValueError("고정 유입률 Agent가 아니다")
    out = RAW / f"{args.stamp}-arrival-{args.round_key}"
    if out.exists():
        raise ValueError("회차 원본이 이미 존재한다")
    before = [
        sys.executable,
        str(ROOT / "scripts/measure/round_snapshot.py"),
        "--round-key",
        args.round_key,
        "--phase",
        "before",
        "--mode",
        "deploy",
        "--date",
        args.stamp,
    ]
    subprocess.run(before, check=True)
    host_dir = RAW / f"{args.stamp}-ai-capacity-{args.label}"
    subprocess.run(
        [
            "powershell",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(ROOT / "scripts/ops/run-ai-capacity.ps1"),
            "-Fetch",
            "-Label",
            args.label,
            "-Stamp",
            args.stamp,
        ],
        check=True,
    )
    problems = dm.check_problems(
        manifest,
        json.loads(
            (RAW / f"{args.stamp}-config-{args.round_key}.json").read_text(encoding="utf-8-sig")
        ),
        host_dir,
    )
    if problems:
        raise ValueError(str(problems))
    ready_path = RAW / f"{args.stamp}-arrival-ready-{args.round_key}.json"
    wait_ready(bucket, ids["agent"], manifest, ready_path)
    if dm.sha256_file(dm.QUERY_FILE) != manifest["inputs"]["queries"]["sha256"]:
        raise ValueError("질의 해시 불일치")
    out.mkdir()
    target, sha = targets_file(target_url(manifest), out)
    aws(
        [
            "s3",
            "cp",
            str(target),
            f"s3://{bucket}/measure/arrival/targets/{sha}.jsonl",
            "--only-show-errors",
        ]
    )
    upload_assets(bucket, Path(args.assets))
    rate = manifest["profile"]["arrivalRate"]
    duration = manifest["profile"]["durationSec"]
    budget = [
        "budget",
        "--issue",
        str(args.issue),
        "--round-key",
        args.round_key,
        "--arrival-rate",
        str(rate),
        "--duration-sec",
        str(duration),
        "--manifest",
        Path(args.manifest).name,
        "--stamp",
        args.stamp,
        "--record",
    ]
    if dm.main(budget):
        raise ValueError("실행 상한 거부")
    job = {
        "jobId": f"ar{args.issue}-{args.stamp}-{uuid.uuid4().hex[:12]}",
        "rate": rate,
        "durationSec": duration,
        "maxRequests": manifest["profile"]["maxRequests"],
        "windowStartSec": manifest["profile"]["windowSec"][0],
        "windowEndSec": manifest["profile"]["windowSec"][1],
        "binarySha256": arrival_assets.LINUX_BINARY_SHA,
        "binaryKey": f"measure/arrival/assets/{arrival_assets.LINUX_BINARY_SHA}/vegeta",
        "targetsSha256": sha,
        "targetsKey": f"measure/arrival/targets/{sha}.jsonl",
    }
    # BUSINESS: #502 예비 1차에서 1600건/초를 식은 JVM에 바로 넣자 35초 만에 api가 재시작했고,
    #           400 · 800건/초를 먼저 넣은 2차는 버텼다. 그래서 manifest가 정한 예열을 본 작업 앞에
    #           따로 돌린다. 예열 원본은 warmup 아래에 두고 집계에는 넣지 않는다.
    for warm_rate, warm_seconds in manifest["profile"].get("warmupStages", []):
        print(f"[arrival] 예열 {warm_rate}RPS {warm_seconds}초", flush=True)
        warm = {
            **job,
            "jobId": f"ar{args.issue}-{args.stamp}-w{warm_rate}-{uuid.uuid4().hex[:8]}",
            "rate": warm_rate,
            "durationSec": warm_seconds,
            "maxRequests": arrival_profile.request_bound(warm_rate, warm_seconds),
            "windowStartSec": 0,
            "windowEndSec": warm_seconds,
        }
        run_one(bucket, ids, warm, out / f"warmup-rps{warm_rate}", args.label)
    # run_one은 새 디렉터리를 생성한다. 입력 준비 디렉터리를 별도 job 하위로 분리한다.
    summary = run_one(bucket, ids, job, out / "job", args.label)
    after = before.copy()
    after[after.index("before")] = "after"
    subprocess.run(after, check=True)
    release = out / "release.txt"
    release.write_text(datetime.now(UTC).isoformat())
    aws(
        [
            "s3",
            "cp",
            str(release),
            f"s3://{bucket}/measure/ai-capacity/result/{args.label}/release",
            "--only-show-errors",
        ]
    )
    time.sleep(60)
    subprocess.run(
        [
            "powershell",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(ROOT / "scripts/ops/run-ai-capacity.ps1"),
            "-Fetch",
            "-Label",
            args.label,
            "-Stamp",
            args.stamp,
        ],
        check=True,
    )
    problems = dm.check_problems(
        manifest,
        json.loads(
            (RAW / f"{args.stamp}-config-{args.round_key}.json").read_text(encoding="utf-8-sig")
        ),
        host_dir,
    )
    if problems:
        raise ValueError(str(problems))
    print(
        json.dumps(
            {
                "sourceValid": summary["sourceValid"],
                "actualRate": summary["actualRate"],
                "counts": summary["windowCounts"],
            }
        )
    )
    return 0


def export_observability(args) -> int:
    folder = RAW / f"{args.stamp}-arrival-{args.round_key}"
    summary = json.loads((folder / "job/summary.json").read_text(encoding="utf8"))
    config = json.loads((folder / "job/config.json").read_text(encoding="utf8"))
    start = summary["admissionOriginNs"] // 1_000_000_000
    end = start + config["durationSec"] + 30
    targets = obs.fetch_targets(args.prom_url)
    queries = obs.fetch_queries(args.prom_url, start=start - 30, end=end, step=5)
    missing = [
        job
        for job in ("app", "ai", "prometheus")
        if not any(t["job"] == job and t["health"] == "up" for t in targets)
    ]
    record = {
        "engine": arrival_profile.ENGINE,
        "roundKey": args.round_key,
        "round": {"startEpochSec": start, "endEpochSec": end},
        "window": {
            "startEpochSec": summary["windowStartNs"] // 1_000_000_000,
            "endEpochSec": summary["windowEndNs"] // 1_000_000_000,
        },
        "targets": targets,
        "queries": queries,
        "sourceValid": summary["sourceValid"],
        "missingHealthyTargets": missing,
    }
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8-sig"))
    problems = []
    if manifest.get("observability", {}).get("managementPort") == 8081:
        problems = obs.arrival_observation_problems(
            record, virtual=round_snapshot.parse_round_key(args.round_key).virtual
        )
        record["observationProblems"] = problems
    (RAW / f"{args.stamp}-prom-{args.round_key}.json").write_text(
        json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf8", newline="\n"
    )
    if missing:
        raise ValueError(f"관측 target 누락:{missing}")
    if problems:
        raise ValueError(f"집계 구간 관측 불완전:{problems}")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("pilot", "run", "export"))
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--assets", required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--stamp", default=datetime.now().strftime("%y%m%d"))
    parser.add_argument("--round-key")
    parser.add_argument("--issue", type=int, default=474)
    parser.add_argument("--prom-url", default="http://localhost:19091")
    options = parser.parse_args()
    raise SystemExit(
        {"pilot": pilot, "run": main_round, "export": export_observability}[options.command](
            options
        )
    )
