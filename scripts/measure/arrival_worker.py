"""부팅한 발생기 Agent에서 해시가 고정된 유한 도착률 작업만 실행합니다 (#485).

상위: loadgen 부팅 systemd 서비스·S3 작업 요청. 하위: 공식 Vegeta·표준 라이브러리 수집기.
단계: 입력/바이너리 검증 -> 유한 실행/heartbeat/stop -> 압축 원본과 최종 상태 업로드.
임의 명령을 실행하지 않고 이미 본 jobId는 재실행하지 않습니다. Python3.9 표준 라이브러리 전용입니다.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

from arrival_assets import LINUX_BINARY_SHA, VERSION
from arrival_collect import atomic_json, consume

# 발생기는 arrival_profile을 받지 않으므로 같은 상한을 여기에도 둔다(#502).
MAX_RATE = 1600
ROUND_MAX_REQUESTS = 1_500_000


def validate_job(job: dict) -> None:
    if not re.fullmatch(r"[a-zA-Z0-9-]{1,100}", job.get("jobId", "")):
        raise ValueError("jobId 형식 오류")
    for key, maximum in (("rate", MAX_RATE), ("durationSec", 1200)):
        if type(job.get(key)) is not int or not 1 <= job[key] <= maximum:
            raise ValueError(f"{key} 범위 오류")
    bound = math.ceil(job["rate"] * job["durationSec"]) + 1
    if job.get("maxRequests") != bound or bound > ROUND_MAX_REQUESTS:
        raise ValueError("요청 상한 오류")
    if (
        not 0
        <= job.get("windowStartSec", 0)
        < job.get("windowEndSec", job["durationSec"])
        <= job["durationSec"]
    ):
        raise ValueError("집계 구간 오류")
    if job.get("binarySha256") != LINUX_BINARY_SHA:
        raise ValueError("고정 공식 바이너리와 다르다")
    if not re.fullmatch(r"[a-f0-9]{64}", job.get("targetsSha256", "")):
        raise ValueError("대상 입력 해시 오류")
    if job.get("binaryKey") != f"measure/arrival/assets/{LINUX_BINARY_SHA}/vegeta":
        raise ValueError("바이너리 경로 오류")
    if job.get("targetsKey") != f"measure/arrival/targets/{job['targetsSha256']}.jsonl":
        raise ValueError("대상 입력 경로 오류")


def aws(region: str, arguments: list[str], *, check=True):
    result = subprocess.run(
        [
            "aws",
            *arguments,
            "--region",
            region,
            "--cli-connect-timeout",
            "5",
            "--cli-read-timeout",
            "10",
        ],
        capture_output=True,
        text=True,
        timeout=35,
    )
    if check and result.returncode:
        raise RuntimeError(result.stderr[:1000])
    return result


def verified_file(bucket: str, region: str, key: str, path: Path, expected: str) -> None:
    if not path.exists() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
        aws(region, ["s3", "cp", f"s3://{bucket}/{key}", str(path), "--only-show-errors"])
    if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
        raise ValueError(f"파일 해시가 다르다:{path.name}")


def run_job(job: dict, binary: Path, targets: Path, out: Path, callback=None) -> dict:
    """검증된 작업을 실행하고 원본을 보존합니다. callback은 주기 업로드/stop 판정입니다."""
    out.mkdir(parents=True, exist_ok=True)
    atomic_json(out / "config.json", job)
    atomic_json(
        out / "status.json",
        {
            "state": "running",
            "epoch": time.time(),
            "version": VERSION,
            "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "python": sys.version,
        },
    )
    workers = math.ceil(job["rate"] * 30 * 1.25)
    command = [
        str(binary),
        "attack",
        "-format=json",
        "-targets",
        str(targets),
        f"-rate={job['rate']}/1s",
        f"-duration={job['durationSec']}s",
        "-timeout=30s",
        "-workers=10",
        f"-max-workers={workers}",
        f"-max-connections={workers}",
        f"-connections={workers}",
        "-max-body=65536",
        "-http2=false",
        "-redirects=0",
        "-name",
        job["jobId"],
    ]
    stopped = threading.Event()
    stop_reason = []
    tee_errors = []
    with (
        (out / "attack.stderr").open("wb") as attack_err,
        (out / "encode.stderr").open("wb") as encode_err,
    ):
        attack = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=attack_err)
        decoder = subprocess.Popen(
            [str(binary), "encode", "-to=json"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=encode_err,
            text=False,
        )

        def archive():
            try:
                with (out / "results.bin.gz").open("wb") as raw:
                    while True:
                        chunk = attack.stdout.read(65536)
                        if not chunk:
                            break
                        raw.write(gzip.compress(chunk))
                        raw.flush()
                        decoder.stdin.write(chunk)
                        decoder.stdin.flush()
            except (OSError, ValueError) as error:
                tee_errors.append(type(error).__name__)
            finally:
                decoder.stdin.close()

        tee = threading.Thread(target=archive, daemon=True)
        tee.start()
        started = time.monotonic()

        def supervise():
            while not stopped.wait(5):
                reason = None
                if time.monotonic() - started > job["durationSec"] + 90:
                    reason = "deadline"
                elif callback:
                    try:
                        reason = callback()
                    except (RuntimeError, subprocess.TimeoutExpired):
                        pass  # 로컬 원본은 남긴다. 외부 감시기가 S3 heartbeat 단절로 중단한다.
                if reason and not stop_reason:
                    stop_reason.append(reason)
                    if attack.poll() is None:
                        attack.send_signal(signal.SIGINT) if os.name != "nt" else attack.terminate()

        guard = threading.Thread(target=supervise, daemon=True)
        guard.start()
        try:
            result = consume((line.decode("utf8") for line in decoder.stdout), job, out)
            attack_exit = attack.wait(timeout=35)
            tee.join(timeout=35)
            decoder_exit = decoder.wait(timeout=35)
        finally:
            stopped.set()
            guard.join(timeout=80)
            if guard.is_alive():
                stop_reason.append("uploader-not-stopped")
            for process in (attack, decoder):
                if process.poll() is None:
                    process.kill()
        result.update(
            attackExit=attack_exit,
            decoderExit=decoder_exit,
            stopped=stop_reason,
            teeErrors=tee_errors,
        )
        valid = (
            result["sourceValid"]
            and not stop_reason
            and not tee_errors
            and attack_exit == 0
            and decoder_exit == 0
        )
        result["sourceValid"] = valid
        atomic_json(out / "summary.json", result)
        atomic_json(
            out / "status.json",
            {
                "state": "aborted" if stop_reason else "complete" if valid else "invalid",
                "epoch": time.time(),
                "version": VERSION,
                "binarySha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                "stopReason": stop_reason,
                "python": sys.version,
                "codeSha256": {
                    name: hashlib.sha256((Path(__file__).parent / name).read_bytes()).hexdigest()
                    for name in ("arrival_worker.py", "arrival_collect.py", "arrival_assets.py")
                },
            },
        )
        return result


def job_callback(bucket: str, region: str, out: Path, destination: str, job_id: str):
    """한 작업의 업로드와 stop 경로를 다른 작업과 섞이지 않도록 고정합니다."""
    last_upload = [0.0]

    def callback():
        if time.monotonic() - last_upload[0] >= 20:
            aws(
                region,
                [
                    "s3",
                    "sync",
                    str(out),
                    destination,
                    "--exclude",
                    "*.pending",
                    "--only-show-errors",
                ],
            )
            last_upload[0] = time.monotonic()
        stop = aws(
            region,
            ["s3api", "head-object", "--bucket", bucket, "--key", f"measure/arrival/stop/{job_id}"],
            check=False,
        )
        return "external" if stop.returncode == 0 else None

    return callback


def serve(bucket: str, region: str, instance: str, root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    ready = {
        "epoch": time.time(),
        "instanceId": instance,
        "version": VERSION,
        "binarySha256": LINUX_BINARY_SHA,
        "python": sys.version,
        "codeSha256": {
            name: hashlib.sha256((Path(__file__).parent / name).read_bytes()).hexdigest()
            for name in ("arrival_worker.py", "arrival_collect.py", "arrival_assets.py")
        },
    }
    atomic_json(root / "ready.json", ready)
    aws(
        region,
        [
            "s3",
            "cp",
            str(root / "ready.json"),
            f"s3://{bucket}/measure/arrival/ready/{instance}.json",
            "--only-show-errors",
        ],
    )
    request_path = root / "request.json"
    while True:
        try:
            received = aws(
                region,
                [
                    "s3",
                    "cp",
                    f"s3://{bucket}/measure/arrival/request/{instance}.json",
                    str(request_path),
                    "--only-show-errors",
                ],
                check=False,
            )
            if received.returncode:
                time.sleep(5)
                continue
            job = json.loads(request_path.read_text())
            validate_job(job)
            out = root / "jobs" / job["jobId"]
            if out.exists():
                time.sleep(5)
                continue
            out.mkdir(parents=True)
            destination = f"s3://{bucket}/measure/arrival/result/{job['jobId']}"
            try:
                binary = root / "vegeta"
                targets = out / "targets.jsonl"
                verified_file(bucket, region, job["binaryKey"], binary, LINUX_BINARY_SHA)
                binary.chmod(0o755)
                verified_file(bucket, region, job["targetsKey"], targets, job["targetsSha256"])
                run_job(
                    job,
                    binary,
                    targets,
                    out,
                    job_callback(bucket, region, out, destination, job["jobId"]),
                )
            except Exception as error:
                atomic_json(
                    out / "status.json",
                    {
                        "state": "failed",
                        "epoch": time.time(),
                        "error": f"{type(error).__name__}:{error}",
                    },
                )
            aws(region, ["s3", "cp", str(out), destination, "--recursive", "--only-show-errors"])
            done = {
                "jobId": job["jobId"],
                "status": json.loads((out / "status.json").read_text()),
                "files": {
                    p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in out.iterdir()
                    if p.is_file() and p.suffix != ".pending"
                },
            }
            atomic_json(out / "done.json", done)
            aws(
                region,
                [
                    "s3",
                    "cp",
                    str(out / "done.json"),
                    f"{destination}/done.json",
                    "--only-show-errors",
                ],
            )
        except Exception as error:
            print(f"worker: {type(error).__name__}:{error}", flush=True)
            time.sleep(5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", required=True)
    parser.add_argument("--instance-id", required=True)
    parser.add_argument("--root", type=Path, default=Path("/opt/loadgen/arrival-work"))
    options = parser.parse_args()
    serve(options.bucket, options.region, options.instance_id, options.root)
