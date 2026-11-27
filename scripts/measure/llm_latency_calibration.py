"""
이 스크립트는 측정 계층에서 **부하 회차가 쓸 LLM 스텁 지연값**을 실호출로 캘리브레이션합니다.

상위(호출자): 사람이 직접 실행한다 (#207). 부하 회차 스크립트는 이것을 호출하지 않는다
하위(협력 모듈): app.llm.factory(어댑터 생성) · app.llm.budget(호출 상한) ·
                app.rag.prompt(부하 회차와 같은 프롬프트) · app.rag.fixtures(근거 항목)
워크플로우 단계: 질의 세트 로드 -> [프로바이더 실호출 N회] -> 지연 분포 집계 -> 원본 CSV

BUSINESS: 부하 회차의 LLM은 스텁이다(ADR-004 — 실호출 1회차가 약 399,000원이라 K-5가 한 번에
          깨진다). 그런데 스텁 지연을 임의의 숫자로 넣으면 **큐 비교 결과가 그 숫자의 함수가
          된다.** 짧으면 스레드가 안 막혀 arm A와 C의 차이가 안 보이고, 길면 무엇을 넣어도
          큐가 적체된다. `SPEC.md`가 이 값만은 실측을 요구한 이유다.

BUSINESS: **호출 상한이 코드에 박혀 있다**(`MAX_CALLS_CEILING`). 인자로 이 값을 올릴 수 없다 —
          상한 없이 도는 스크립트를 만들지 않는다는 조항(`AGENTS.md` 3절)이 가장 먼저 지켜져야
          할 자리가 측정 코드 자신이다.

NOTE: **프로바이더를 인자로 고정해 라우터를 거치지 않습니다.** 라우터를 쓰면 무료 티어가
      429를 낼 때 유료 폴백으로 넘어가고, 그러면 한 CSV 안에 두 프로바이더의 지연이 섞여
      "이 스텁이 무엇을 흉내 낸 값인가"를 나중에 말할 수 없게 됩니다.

NOTE: 지연은 `LLMResult.latency_ms`를 그대로 씁니다. 이 값은 `LLMProvider.generate`가
      `_invoke` 구간만 재는 값이라 **검색 · 프롬프트 조립 · 응답 파싱 시간이 섞이지 않습니다.**
      스텁이 대체하는 것은 프로바이더 호출 하나뿐이므로 그 구간과 같아야 합니다.

실행 방법 (`.env`에 `GEMINI_API_KEY`가 있어야 한다 — 키는 사람이 넣고 커밋하지 않는다):

    apps/ai/.venv/Scripts/python.exe scripts/measure/llm_latency_calibration.py --max-calls 120
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import statistics
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from app.config import get_settings
from app.llm import CallBudget, build_provider
from app.llm.errors import CallBudgetExceeded, LLMCallError
from app.rag.fixtures import DEFAULT_FIXTURES
from app.rag.prompt import PROMPT_VERSION, RECOMMENDATION_PROMPT, format_evidence

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(#207 완료 조건 1번). 무료 티어
#           `gemini-3.5-flash-lite`의 일일 한도가 500콜(`CONVENTIONS.md` 1절)이라,
#           이 한 번의 측정이 하루치를 다 태우면 같은 날 다른 검증이 전부 막힌다.
MAX_CALLS_CEILING = 300

# 무료 티어의 분당 한도. 넘기면 429가 나고 그 호출의 지연은 프로바이더 처리 시간이 아니라
# 레이트리밋 거절 시간이라 표본으로 쓸 수 없다.
DEFAULT_RPM = 15

# 부하 회차가 이 프로바이더로만 돈다. 유료 폴백은 이 측정에서 끈다.
CALIBRATION_PROVIDER = "gemini"

# BUSINESS: 첫 호출은 SDK 초기화 · TLS 핸드셰이크가 지연에 섞여 스모크에서 6.2초가 나왔다
#           (정상 대역의 5배). 부하 회차는 클라이언트가 상주한 상태로 도므로 그 값은
#           스텁이 흉내 낼 대상이 아니다. **버리지 않고 CSV에는 남기되** 분위수에서만 뺀다.
DEFAULT_WARMUP_CALLS = 2

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_QUERIES = _REPO_ROOT / "scripts" / "measure" / "queries" / "calibration-queries.txt"
_DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"

# CSV 열 이름. 리포트가 이 이름으로 집계하므로 순서를 바꿔도 이름은 바꾸지 않는다.
_CSV_FIELDS = (
    "seq",
    "started_at",
    "provider",
    "model",
    "query_index",
    "outcome",
    "latency_ms",
    "input_tokens",
    "output_tokens",
    "prompt_version",
    "warmup",
)


@dataclass(frozen=True)
class CallRecord:
    """호출 1건의 원본 행. 실패한 호출도 남긴다 — 표본 수와 실패율이 해석 조건이다.

    Attributes:
        warmup: 콜드스타트 구간의 호출인가. `True`면 분위수 집계에서 빠진다.
    """

    seq: int
    started_at: str
    provider: str
    model: str
    query_index: int
    outcome: str
    latency_ms: int | None
    input_tokens: int | None
    output_tokens: int | None
    warmup: bool


def load_queries(path: Path) -> list[str]:
    """질의 세트 파일을 읽습니다 — 한 줄에 질의 하나입니다.

    Args:
        path: UTF-8 질의 파일 경로.

    Returns:
        질의 목록. 순서가 곧 호출 순서다.

    Raises:
        ValueError: 질의가 하나도 없다.
    """
    queries = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
    queries = [q for q in queries if q]
    if not queries:
        raise ValueError(f"질의 세트가 비어 있다: {path}")
    return queries


def build_prompt(query: str, *, max_items: int) -> str:
    """부하 회차와 **같은 모양의** 프롬프트를 만듭니다.

    근거 블록을 빼고 질의만 보내면 입력 토큰이 실제의 몇 분의 일이 되고, 그러면 여기서 잰
    지연이 부하 회차가 흉내 낼 대상과 다른 값이 된다.

    Args:
        query: 질의 한 줄.
        max_items: 근거로 실을 항목 수. 온라인 경로의 `RECOMMEND_MAX_ITEMS`와 같은 값이다.

    Returns:
        프로바이더에 그대로 보낼 프롬프트 문자열.
    """
    evidence = format_evidence(DEFAULT_FIXTURES[:max_items])
    return RECOMMENDATION_PROMPT.format(evidence=evidence, query=query)


def percentile(values: list[int], q: float) -> int:
    """정렬된 표본의 `q` 분위수를 **nearest-rank**로 구합니다.

    보간하지 않는 이유는 표본이 수십~수백 건이라서다. 보간하면 실제로 관측되지 않은 값이
    확정값의 근거가 되고, 그 값을 "실측"이라고 부를 수 없게 된다.

    Args:
        values: 표본. 비어 있으면 안 된다.
        q: 0과 1 사이의 분위.

    Returns:
        표본 중 하나의 값.
    """
    ordered = sorted(values)
    rank = max(1, min(len(ordered), int(-(-q * len(ordered) // 1))))
    return ordered[rank - 1]


async def run_calibration(
    *,
    queries: list[str],
    max_calls: int,
    rpm: int,
    max_items: int,
    warmup_calls: int,
) -> list[CallRecord]:
    """질의 세트를 순환하며 `max_calls`회 실호출하고 원본 행을 모읍니다.

    **동시성 1의 순차 호출이다.** 부하 회차와 달리 여기서 재는 것은 프로바이더 한 건의
    처리 시간이라, 동시에 던지면 프로바이더 쪽 큐 대기가 지연에 섞인다.

    Args:
        queries: 질의 목록. `max_calls`가 길이보다 크면 처음부터 다시 돈다.
        max_calls: 이번 실행의 호출 수. `MAX_CALLS_CEILING` 이하여야 한다.
        rpm: 분당 호출 상한. 무료 티어 한도를 넘지 않게 호출 사이를 벌린다.
        max_items: 프롬프트에 실을 근거 항목 수.
        warmup_calls: 앞에서 몇 건을 콜드스타트로 볼 것인가. 상한에서 같이 깎인다.

    Returns:
        호출 순서대로의 원본 행. 실패한 호출도 포함한다.
    """
    provider = build_provider(CALIBRATION_PROVIDER)
    budget = CallBudget(max_calls=max_calls)
    interval_seconds = 60.0 / rpm
    records: list[CallRecord] = []

    for seq in range(1, max_calls + 1):
        query_index = (seq - 1) % len(queries)
        is_warmup = seq <= warmup_calls
        prompt = build_prompt(queries[query_index], max_items=max_items)
        started_at = datetime.now(UTC).isoformat(timespec="seconds")
        window_started = time.perf_counter()

        try:
            result = await provider.generate(prompt, budget=budget)
        except CallBudgetExceeded:
            # 상한이 먼저 닿았다. 루프 조건과 중복이지만 여기서도 멈춘다 —
            # 상한 검사가 한 군데에만 있으면 루프를 고칠 때 조용히 사라진다.
            print(f"[calib] 호출 상한 소진: {budget.used}/{budget.max_calls}", file=sys.stderr)
            break
        except LLMCallError as exc:
            records.append(
                CallRecord(
                    seq=seq,
                    started_at=started_at,
                    provider=provider.name,
                    model=provider.model,
                    query_index=query_index,
                    outcome=exc.outcome.value,
                    latency_ms=None,
                    input_tokens=None,
                    output_tokens=None,
                    warmup=is_warmup,
                )
            )
            print(f"[calib] {seq}/{max_calls} 실패({exc.outcome.value}): {exc}", file=sys.stderr)
        else:
            records.append(
                CallRecord(
                    seq=seq,
                    started_at=started_at,
                    provider=provider.name,
                    model=result.usage.model,
                    query_index=query_index,
                    outcome="success",
                    latency_ms=result.latency_ms,
                    input_tokens=result.usage.input_tokens,
                    output_tokens=result.usage.output_tokens,
                    warmup=is_warmup,
                )
            )
            print(
                f"[calib] {seq}/{max_calls} {result.latency_ms}ms "
                f"in={result.usage.input_tokens} out={result.usage.output_tokens}"
                f"{' (warmup)' if is_warmup else ''}",
                flush=True,
            )

        # 마지막 호출 뒤에는 기다리지 않는다. 호출에 쓴 시간만큼 빼서 실제 간격을 맞춘다.
        if seq < max_calls:
            elapsed = time.perf_counter() - window_started
            await asyncio.sleep(max(0.0, interval_seconds - elapsed))

    return records


def write_csv(records: list[CallRecord], path: Path) -> None:
    """원본 행을 CSV로 씁니다 — `_docs/reports/raw/`에 그대로 커밋할 파일입니다."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=_CSV_FIELDS)
        writer.writeheader()
        for record in records:
            writer.writerow(
                {
                    "seq": record.seq,
                    "started_at": record.started_at,
                    "provider": record.provider,
                    "model": record.model,
                    "query_index": record.query_index,
                    "outcome": record.outcome,
                    "latency_ms": "" if record.latency_ms is None else record.latency_ms,
                    "input_tokens": "" if record.input_tokens is None else record.input_tokens,
                    "output_tokens": "" if record.output_tokens is None else record.output_tokens,
                    "prompt_version": PROMPT_VERSION,
                    "warmup": "1" if record.warmup else "0",
                }
            )


def print_summary(records: list[CallRecord]) -> None:
    """분위수와 토큰 통계를 표준출력에 찍습니다 — 리포트 본문에 그대로 옮길 값입니다.

    **워밍업 호출은 분위수에서 뺍니다.** CSV에는 남아 있으므로 나중에 포함해 다시 계산할 수
    있지만, 확정값의 근거는 클라이언트가 상주한 뒤의 분포여야 한다.
    """
    warmups = [r for r in records if r.warmup]
    measured = [r for r in records if not r.warmup]
    successes = [r for r in measured if r.outcome == "success" and r.latency_ms is not None]
    if not successes:
        print("[calib] 성공 표본이 없다. 확정값을 낼 수 없다.", file=sys.stderr)
        return

    latencies = [r.latency_ms for r in successes if r.latency_ms is not None]
    inputs = [r.input_tokens for r in successes if r.input_tokens is not None]
    outputs = [r.output_tokens for r in successes if r.output_tokens is not None]

    print("\n--- 요약 ---")
    print(f"provider        : {successes[0].provider}")
    print(f"model           : {successes[0].model}")
    print(f"표본(성공/측정) : {len(successes)}/{len(measured)}")
    print(f"워밍업 제외     : {len(warmups)}건 (CSV에는 `warmup=1`로 남아 있다)")
    print(f"min             : {min(latencies)} ms")
    print(f"p50             : {percentile(latencies, 0.50)} ms")
    print(f"p95             : {percentile(latencies, 0.95)} ms")
    print(f"p99             : {percentile(latencies, 0.99)} ms")
    print(f"max             : {max(latencies)} ms")
    print(f"mean            : {round(statistics.fmean(latencies))} ms")
    if len(latencies) > 1:
        print(f"stdev           : {round(statistics.stdev(latencies))} ms")
    if inputs:
        print(f"input tokens    : mean {round(statistics.fmean(inputs))} / max {max(inputs)}")
    if outputs:
        print(f"output tokens   : mean {round(statistics.fmean(outputs))} / max {max(outputs)}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="LLM 스텁 지연 캘리브레이션 (#207)")
    parser.add_argument(
        "--max-calls",
        type=int,
        default=MAX_CALLS_CEILING,
        help=f"이번 실행의 호출 수. {MAX_CALLS_CEILING}을 넘길 수 없다",
    )
    parser.add_argument(
        "--rpm", type=int, default=DEFAULT_RPM, help=f"분당 호출 상한 (기본 {DEFAULT_RPM})"
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=DEFAULT_WARMUP_CALLS,
        help=f"분위수에서 뺄 앞쪽 콜드스타트 호출 수 (기본 {DEFAULT_WARMUP_CALLS})",
    )
    parser.add_argument("--queries", type=Path, default=_DEFAULT_QUERIES, help="질의 세트 파일")
    parser.add_argument("--out", type=Path, default=None, help="원본 CSV 경로")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.max_calls < 1 or args.max_calls > MAX_CALLS_CEILING:
        print(
            f"--max-calls 는 1 이상 {MAX_CALLS_CEILING} 이하여야 한다 (받은 값: {args.max_calls})",
            file=sys.stderr,
        )
        return 2
    if args.rpm < 1:
        print("--rpm 은 1 이상이어야 한다", file=sys.stderr)
        return 2
    if not 0 <= args.warmup < args.max_calls:
        print("--warmup 은 0 이상이고 --max-calls 보다 작아야 한다", file=sys.stderr)
        return 2

    settings = get_settings()
    if settings.gemini_api_key is None:
        print("GEMINI_API_KEY 가 없다. `.env`에 키를 넣고 다시 돌린다", file=sys.stderr)
        return 2

    queries = load_queries(args.queries)
    out_path = args.out or (
        _DEFAULT_OUT_DIR / f"{datetime.now().strftime('%y%m%d')}-llm-latency-calibration.csv"
    )

    print(
        f"[calib] provider={CALIBRATION_PROVIDER} model={settings.llm_gemini_model} "
        f"calls={args.max_calls}(warmup {args.warmup}) rpm={args.rpm} "
        f"queries={len(queries)} prompt={PROMPT_VERSION}"
    )
    print(f"[calib] 예상 소요: 약 {args.max_calls * 60 / args.rpm / 60:.1f}분")

    records = asyncio.run(
        run_calibration(
            queries=queries,
            max_calls=args.max_calls,
            rpm=args.rpm,
            max_items=settings.recommend_max_items,
            warmup_calls=args.warmup,
        )
    )

    write_csv(records, out_path)
    print(f"\n[calib] 원본 CSV: {out_path}")
    print_summary(records)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
