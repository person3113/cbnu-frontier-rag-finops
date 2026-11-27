"""실제 Linux 앱→AI 경로에 최대1600건을 한 번만 보내 연결·응답을 검사합니다 (#483).

상위: ai-capacity-agent.sh의 선택적 hold 준비 단계. 하위: HTTP API와 설정/동시 처리 지표.
단계: 모드 확인 -> 고정 요청 묶음 -> 원본 JSON. 성능 회차가 아니며 재시도·추가 부하는 없습니다.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
from collections import Counter
from pathlib import Path
from time import perf_counter, process_time, time

import httpx
from prometheus_client.parser import text_string_to_metric_families

MAX_REQUESTS = 1600


def samples(text: str, name: str) -> list:
    return [
        s
        for family in text_string_to_metric_families(text)
        for s in family.samples
        if s.name == name
    ]


def assert_mode(ai: str, api: str) -> None:
    """고정 지연/서킷 설정이 맞아야 요청을 허용합니다."""
    mode = samples(ai, "recommendation_ai_fixed_delay_config_info")
    circuit = samples(api, "recommendation_ai_circuit_config_info")
    if not any(
        s.labels == {"enabled": "true", "latency_ms": "1100"} and s.value == 1 for s in mode
    ):
        raise ValueError("AI 고정 지연1100ms 설정이 아니다")
    if not any(s.labels.get("enabled") == "false" and s.value == 1 for s in circuit):
        raise ValueError("AI 호출 서킷이 꺼져 있지 않다")


async def probe(args: argparse.Namespace, result: dict) -> dict:
    records, metrics = result["records"], result["metrics"]
    done = asyncio.Event()
    out = Path(args.out_dir)
    async with httpx.AsyncClient(
        timeout=10, transport=httpx.AsyncHTTPTransport(retries=0)
    ) as control:

        async def snapshot(phase: str) -> tuple[str, str, float]:
            ai = await control.get(f"{args.ai_base}/internal/metrics")
            metric_started = perf_counter()
            api = await control.get(
                f"{getattr(args, 'api_metrics_base', None) or args.api_base}/actuator/prometheus"
            )
            ai.raise_for_status()
            api.raise_for_status()
            if phase:
                (out / f"{args.label}-connection-{phase}-ai.prom").write_text(
                    ai.text, encoding="utf-8"
                )
                (out / f"{args.label}-connection-{phase}-api.prom").write_text(
                    api.text, encoding="utf-8"
                )
            return ai.text, api.text, (perf_counter() - metric_started) * 1000

        ai, api, _ = await snapshot("before")
        assert_mode(ai, api)

        async def observe() -> None:
            for _ in range(getattr(args, "metric_samples", 60)):
                try:
                    ai, api, latency = await snapshot("")
                    metrics.append(
                        {
                            "epoch": time(),
                            "aiInflight": sum(
                                s.value for s in samples(ai, "recommendation_inflight")
                            ),
                            "tomcatThreads": sum(
                                s.value
                                for s in samples(api, "tomcat_threads_current_threads")
                                if s.labels.get("name", "").endswith("-8080")
                                or not s.labels.get("name")
                            ),
                            "tomcatBusy": sum(
                                s.value
                                for s in samples(api, "tomcat_threads_busy_threads")
                                if s.labels.get("name", "").endswith("-8080")
                                or not s.labels.get("name")
                            ),
                            "apiMetricsLatencyMs": latency,
                        }
                    )
                except httpx.HTTPError as exc:
                    metrics.append({"epoch": time(), "error": type(exc).__name__})
                if done.is_set():
                    return
                await asyncio.sleep(0.25)

        async with httpx.AsyncClient(
            timeout=30,
            limits=httpx.Limits(max_connections=args.requests, max_keepalive_connections=0),
            transport=httpx.AsyncHTTPTransport(
                retries=0,
                limits=httpx.Limits(max_connections=args.requests, max_keepalive_connections=0),
            ),
        ) as client:

            async def request(number: int) -> None:
                if getattr(args, "rate_rps", 0) > 0:
                    await asyncio.sleep(number / args.rate_rps)
                started = time()
                row = {"number": number, "started": started}
                try:
                    response = await client.post(
                        f"{args.api_base}/api/v1/recommendations", json={"query": args.query}
                    )
                    row.update(status=response.status_code, body=response.json())
                except (httpx.HTTPError, ValueError) as exc:
                    row.update(status=0, error=f"{type(exc).__name__}: {str(exc)[:300]}")
                row.update(finished=time(), latencyMs=round((time() - started) * 1000, 3))
                records.append(row)

            observer = asyncio.create_task(observe())
            await asyncio.gather(*(request(n) for n in range(args.requests)))
            done.set()
            await observer
        ai, api, _ = await snapshot("after")
        assert_mode(ai, api)
    counts = Counter(
        (r.get("body", {}).get("outcome") if r["status"] == 200 else f"HTTP_{r['status']}")
        for r in records
    )
    return {
        "passed": counts.get("ANSWERED", 0) == args.requests,
        "plannedRequests": args.requests,
        "completedRequests": len(records),
        "counts": dict(counts),
        "metrics": metrics,
        "records": records,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-base", default="http://api:8080")
    parser.add_argument("--api-metrics-base", help="관측 포트 분리 시 사용한다. 기본은 api-base다.")
    parser.add_argument("--ai-base", required=True)
    parser.add_argument("--requests", type=int, default=1600)
    parser.add_argument(
        "--rate-rps", type=float, default=0, help="0이면 동시 시도, 양수면 초당 시작 상한(최대244)"
    )
    parser.add_argument("--metric-samples", type=int, default=60)
    parser.add_argument("--label", required=True)
    parser.add_argument("--query", default="충북에서 아이와 갈 만한 곳 추천")
    parser.add_argument("--out-dir", default="/out")
    args = parser.parse_args(argv)
    if not 1 <= args.requests <= MAX_REQUESTS:
        parser.error("연결 프로브는1~1600건이며 재시도하지 않는다")
    if not 0 <= args.rate_rps <= 244 or not 1 <= args.metric_samples <= 60:
        parser.error("유입률은0~244, 관측 표본 상한은1~60이다")
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    started, cpu = time(), process_time()
    result = {"records": [], "metrics": []}
    try:
        result.update(asyncio.run(asyncio.wait_for(probe(args, result), timeout=100)))
    except (httpx.HTTPError, ValueError, TimeoutError) as exc:
        result.update(
            passed=False, plannedRequests=args.requests, error=f"{type(exc).__name__}: {exc}"
        )
    result.update(
        requestedRateRps=args.rate_rps,
        metricSamplesCap=args.metric_samples,
        started=started,
        finished=time(),
        generatorCpuSeconds=process_time() - cpu,
        platform=platform.platform(),
    )
    (out / f"{args.label}-connection-smoke.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        json.dumps(
            {k: v for k, v in result.items() if k not in {"records", "metrics"}}, ensure_ascii=False
        )
    )
    return 0 if result["passed"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
