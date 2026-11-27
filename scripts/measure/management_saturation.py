"""분리 관측 포트의 유한 포화 검증을 예약하고 원본·수집 연속성을 확인합니다.

상위: verify-management-saturation.ps1. 하위: 기존 connection_smoke·고정 manifest·Prometheus.
단계: 준비 요청 상한 기록 -> 관측 target 준비 -> 원본/포화/응답 검증 -> 증거 JSON.
본회차나 처리량 시험이 아니며 추천 요청은 최대900건, 장부 경계는1000건입니다.
"""

from __future__ import annotations

import argparse
import json
import math
import time
from datetime import UTC, datetime
from pathlib import Path

import diag_manifest as dm
import diag_obs_export as obs


def read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def reserve(args) -> None:
    """기존 본회차와 별개인 준비1회를 전체 스모크 한도 안에서 기록합니다."""
    entries = dm.read_ledger(dm.DEFAULT_LEDGER)
    problems = dm.budget_problems(entries, issue=474, smoke=True, round_key=args.key)
    if not 1 <= args.requests <= 900:
        problems.append("포화 준비 요청은900건 이하여야 한다")
    if problems:
        raise ValueError(str(problems))
    if args.record:
        entry = {
            "recordedAt": datetime.now(UTC).isoformat(),
            "issue": 474,
            "roundKey": args.key,
            "smoke": True,
            "maxRequests": 1000,
            "engine": "finite-management-saturation",
            "serviceRequests": args.requests,
            "note": "Single finite connection probe; no nGrinder VU loop or main round.",
        }
        with dm.DEFAULT_LEDGER.open("a", encoding="utf8", newline="\n") as stream:
            stream.write(json.dumps(entry) + "\n")
    print(json.dumps({"requests": args.requests, "upper": 1000, "recorded": args.record}))


def ready(args) -> None:
    """실제 target 세 개가 올라온 뒤에만 포화 요청을 허용합니다."""
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            targets = obs.fetch_targets(args.prom_url)
            if all(
                any(t["job"] == job and t["health"] == "up" for t in targets)
                for job in ("app", "ai", "prometheus")
            ):
                print("all3 targets up before saturation")
                return
        except (RuntimeError, OSError, ValueError):
            pass
        time.sleep(3)
    raise RuntimeError("포화 전 관측 target이90초 내 준비되지 않았다")


def verify(args) -> None:
    """부하 중 요청 풀100개 점유와 관측 응답·시계열 유지가 함께 있었는지 확인합니다."""
    source = args.host_dir / f"{args.label}-connection-smoke.json"
    proof = read(source)
    if not proof["passed"] or proof["plannedRequests"] != args.requests:
        raise ValueError("고정 요청 묶음의 응답 검증 실패")
    metrics = proof["metrics"]
    saturated = [m for m in metrics if m.get("tomcatBusy", 0) >= 100]
    if len(saturated) < 3 or any("error" in m for m in metrics):
        raise ValueError("포화 중 관측 표본3개 이상/수집 오류 없음 조건 실패")
    maximum = max(m["apiMetricsLatencyMs"] for m in saturated)
    if maximum >= 4000:
        raise ValueError("포화 중 관측 응답이4초 이상 걸렸다")
    start, end = proof["started"], proof["finished"]
    record = {
        "window": {"startEpochSec": start, "endEpochSec": end},
        "targets": obs.fetch_targets(args.prom_url),
        "queries": obs.fetch_queries(
            args.prom_url, start=math.floor(start) - 15, end=math.ceil(end) + 15, step=1
        ),
    }
    problems = obs.arrival_observation_problems(record)
    for series in record["queries"]["up"]["series"]:
        if series.get("metric", {}).get("job") == "app":
            during = [float(v) for t, v in series["values"] if start <= float(t) < end]
            if not during or any(v != 1 for v in during):
                problems.append("짧은 포화 구간에서도 app scrape는 모두 성공해야 한다")
    if problems:
        raise ValueError(str(problems))
    result = {
        "purpose": "isolated-management-saturation-proof",
        "passed": True,
        "serviceRequests": args.requests,
        "requestUpper": 1000,
        "saturatedSamples": len(saturated),
        "maxBusinessBusy": max(m["tomcatBusy"] for m in metrics),
        "maxSaturatedManagementLatencyMs": maximum,
        "sourceSha256": dm.sha256_file(source),
        "observationProblems": problems,
        "observability": record,
        "mainRoundsExecuted": 0,
        "limitation": (
            "Finite probe shares app CPU; no throughput or 870-second sustained-performance claim."
        ),
    }
    args.output.write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf8", newline="\n"
    )
    print(json.dumps({k: v for k, v in result.items() if k != "observability"}))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("reserve", "ready", "verify"))
    parser.add_argument("--key")
    parser.add_argument("--requests", type=int, default=900)
    parser.add_argument("--record", action="store_true")
    parser.add_argument("--prom-url", default="http://localhost:19091")
    parser.add_argument("--host-dir", type=Path)
    parser.add_argument("--label")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    {"reserve": reserve, "ready": ready, "verify": verify}[args.command](args)


if __name__ == "__main__":
    main()
