"""
이 스크립트는 측정 계층에서 **프롬프트가 `S-02`를 지키는지 회귀로 판정**합니다 (#199).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.rag.chain(추천 1건) · app.rag.grounding(판정) ·
                app.rag.fixtures(근거) · app.llm(프로바이더 · 호출 상한)
워크플로우 단계: 고정 질의 세트 -> [체인 실행 -> S-02 판정] -> 원본 CSV -> 회차 리포트

BUSINESS: **문구를 고치는 순간 이게 없으면 더 나빠졌는지 알 수 없다**(#199). 지시문을 줄이는
          것과 이 회귀 세트가 같은 Issue인 이유이고, 줄인 뒤 이 스크립트가 전부 통과하는 것이
          `p2`를 내보내는 조건이었다.

BUSINESS: **상한을 주지 않으면 실행되지 않는다.** `--max-calls`는 필수이고 `MAX_CALLS_CEILING`
          (200콜 · 무료 티어 500 RPD의 40%)을 넘길 수 없다 (`AGENTS.md` 3절).
          판정 자체는 문자열 대조라 **호출을 쓰지 않는다** — 쓰면 회차 비용이 두 배가 된다.

NOTE: 프로바이더를 `gemini`로 고정합니다. 라우터를 거치면 429에서 유료 폴백으로 넘어가
      회차 비용이 0원이 아니게 되고, 한 회차의 답변이 두 모델에서 섞여 나옵니다.

NOTE: 검색은 아직 고정 fixture입니다(#26 이전). **그래서 여기서 재는 것은 검색 품질이 아니라
      "주어진 근거 밖으로 나갔는가" 하나입니다** — 근거가 질문과 어긋나 있어도 프롬프트가
      제 일을 했으면 통과입니다.

실행 방법 (저장소 루트에서. `.env`에 GEMINI_API_KEY 가 있어야 한다):

    apps/ai/.venv/Scripts/python.exe scripts/measure/prompt_regression.py --max-calls 30
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from app.config import get_settings
from app.llm import CallBudget, LLMProvider, ProviderRouter, build_provider
from app.rag.chain import RecommendationChain, RecommendationOutcome
from app.rag.fixtures import DEFAULT_FIXTURES, FixtureRetriever
from app.rag.grounding import CaseResult, evaluate
from app.rag.prompt import PROMPT_VERSION

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(#199 예상 비용). 무료 티어
#           `gemini-3.5-flash-lite`의 일일 한도가 500콜(`CONVENTIONS.md` 1절)이라 그 40%다.
#           한 회차가 하루치를 태우면 같은 날 다른 검증이 전부 막힌다.
MAX_CALLS_CEILING = 200

# 무료 티어 `gemini-3.5-flash-lite`의 분당 한도. 이 값을 넘겨 던지면 429가 실패로 기록돼
# 판정 결과가 프롬프트 품질이 아니라 한도 초과를 재게 된다.
DEFAULT_RPM = 15

# 판정에 쓰는 프로바이더. 라우터를 쓰지 않으므로 여기서 유료 경로로 새지 않는다.
REGRESSION_PROVIDER = "gemini"

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
_DEFAULT_QUERIES = _REPO_ROOT / "scripts" / "measure" / "queries" / "grounding-queries.json"

# LLM을 호출하지 않는 질의 종류. 검색이 비어 체인이 `S-03`에서 끊는 경로다.
NO_EVIDENCE_KIND = "no_evidence"

# 거절 문구로 끝나야 하는 질의 종류. 근거는 있지만 질문이 도메인 밖이다.
OUT_OF_DOMAIN_KIND = "out_of_domain"

_CSV_FIELDS = (
    "case_id",
    "kind",
    "attempt",
    "prompt_version",
    "outcome",
    "passed",
    "refused",
    "ungrounded_names",
    "restated_spans",
    "max_overlap",
    "input_tokens",
    "output_tokens",
    "reasons",
    "answer",
)


@dataclass(frozen=True)
class RegressionCase:
    """고정 질의 세트의 한 줄.

    Attributes:
        kind: `normal` · `no_evidence` · `out_of_domain`. 기대 동작이 이 값으로 갈린다.
    """

    case_id: str
    kind: str
    query: str

    @property
    def calls_llm(self) -> bool:
        """이 질의가 프로바이더 호출을 쓰는가 — 상한 계산의 근거다."""
        return self.kind != NO_EVIDENCE_KIND


@dataclass(frozen=True)
class RegressionRow:
    """판정 1건의 원본 행. 회차 리포트의 한 줄이 된다."""

    case: RegressionCase
    attempt: int
    outcome: str
    answer: str
    result: CaseResult | None
    passed: bool
    reasons: tuple[str, ...]
    input_tokens: int | None
    output_tokens: int | None


class _SharedBudgetRouter(ProviderRouter):
    """모든 회차가 **하나의 상한**을 나눠 쓰게 하는 라우터.

    기본 라우터는 요청마다 새 상한을 만든다(`new_budget`). 온라인 경로에서는 그게 맞지만,
    회귀 회차에서는 상한이 회차 전체에 걸려야 한다 — 질의마다 새 상한이면 `--max-calls`가
    "질의 하나당 상한"이 되어 실제로 나가는 호출 수를 아무도 못 센다.
    """

    def __init__(self, provider: LLMProvider, *, budget: CallBudget) -> None:
        super().__init__([provider], failure_threshold=3, reset_seconds=30.0)
        self._budget = budget

    def new_budget(self) -> CallBudget:
        return self._budget


def load_cases(path: Path) -> list[RegressionCase]:
    """고정 질의 세트를 읽습니다 — 회차의 첫 단계입니다.

    Raises:
        ValueError: 질의가 없거나 세 종류(`normal` · `no_evidence` · `out_of_domain`) 중
            하나라도 빠져 있다. **셋이 다 있어야 회귀 세트다** — 정상만 돌면 환각을 못 잡고,
            도메인 밖만 돌면 거절만 하는 프롬프트가 만점을 받는다.
    """
    payload = json.loads(path.read_text(encoding="utf-8"))
    cases = [
        RegressionCase(case_id=item["id"], kind=item["kind"], query=item["query"])
        for item in payload["cases"]
    ]
    if not cases:
        raise ValueError(f"질의 세트가 비어 있다: {path}")

    kinds = {case.kind for case in cases}
    missing = {"normal", NO_EVIDENCE_KIND, OUT_OF_DOMAIN_KIND} - kinds
    if missing:
        raise ValueError(f"질의 세트에 빠진 종류가 있다: {sorted(missing)}")
    return cases


async def run_case(
    case: RegressionCase,
    *,
    provider: LLMProvider,
    budget: CallBudget,
    attempt: int,
) -> RegressionRow:
    """질의 1건을 체인에 태우고 판정합니다 — 회차의 실행 단계입니다.

    `no_evidence` 질의는 **검색이 빈 상태로** 돌린다. 검색이 아직 고정 fixture라 질문 내용으로
    빈 결과를 만들 수 없고(`FixtureRetriever`는 질문을 보지 않는다), 그렇다고 이 경로를 빼면
    "근거가 없으면 호출하지 않는다"가 회차에서 한 번도 확인되지 않는다.

    Returns:
        판정 결과가 담긴 행. 호출이 나가지 않은 질의는 `result`가 `None`이다.
    """
    documents = () if case.kind == NO_EVIDENCE_KIND else DEFAULT_FIXTURES
    chain = RecommendationChain(
        FixtureRetriever(documents=documents),
        _SharedBudgetRouter(provider, budget=budget),
        max_items=get_settings().recommend_max_items,
    )

    used_before = budget.used
    recommendation = await chain.run(
        case.query, expires_at=datetime.now(UTC) + timedelta(seconds=60)
    )
    assert recommendation is not None, "만료를 주지 않았는데 None이 돌아왔다"

    if case.kind == NO_EVIDENCE_KIND:
        # `S-03`의 판정은 문자열이 아니라 **호출이 나갔는가**다. 답변 내용을 볼 것도 없이
        # 호출이 한 건이라도 나갔으면 그 자체가 위반이다.
        reasons: list[str] = []
        if recommendation.outcome is not RecommendationOutcome.NO_EVIDENCE:
            reasons.append(f"근거가 없는데 outcome={recommendation.outcome}")
        if budget.used != used_before:
            reasons.append(f"근거가 없는데 LLM 호출이 {budget.used - used_before}건 나갔다")
        if recommendation.answer is not None:
            reasons.append("근거가 없는데 답변이 만들어졌다")
        return RegressionRow(
            case=case,
            attempt=attempt,
            outcome=recommendation.outcome.value,
            answer="",
            result=None,
            passed=not reasons,
            reasons=tuple(reasons),
            input_tokens=None,
            output_tokens=None,
        )

    if recommendation.outcome is not RecommendationOutcome.ANSWERED:
        # 저하는 프롬프트 결함이 아니라 프로바이더 장애다. 판정으로 세지 않고 사유만 남긴다.
        return RegressionRow(
            case=case,
            attempt=attempt,
            outcome=recommendation.outcome.value,
            answer="",
            result=None,
            passed=False,
            reasons=(f"답변이 나오지 않았다: {recommendation.degraded_reason}",),
            input_tokens=recommendation.meta.input_tokens,
            output_tokens=recommendation.meta.output_tokens,
        )

    result = evaluate(
        recommendation.answer or "",
        recommendation.items,
        expect_refusal=case.kind == OUT_OF_DOMAIN_KIND,
    )
    return RegressionRow(
        case=case,
        attempt=attempt,
        outcome=recommendation.outcome.value,
        answer=recommendation.answer or "",
        result=result,
        passed=result.passed,
        reasons=result.reasons,
        input_tokens=recommendation.meta.input_tokens,
        output_tokens=recommendation.meta.output_tokens,
    )


async def run_regression(
    cases: list[RegressionCase],
    *,
    budget: CallBudget,
    repeat: int,
    rpm: int,
) -> list[RegressionRow]:
    """고정 질의 세트를 `repeat`회차만큼 돌립니다.

    **호출 사이를 벌린다.** 무료 티어 분당 한도를 넘기면 429가 저하로 기록돼, 판정 결과가
    프롬프트 품질이 아니라 한도 초과를 재게 된다.

    Returns:
        질의 × 회차 순서대로의 행. 상한이 닿으면 그 지점에서 멈춘다.
    """
    provider = build_provider(REGRESSION_PROVIDER)
    interval_seconds = 60.0 / rpm
    rows: list[RegressionRow] = []

    for attempt in range(1, repeat + 1):
        for case in cases:
            if case.calls_llm and budget.remaining == 0:
                print(f"[regress] 상한 소진 — {case.case_id}에서 멈춘다", file=sys.stderr)
                return rows

            row = await run_case(case, provider=provider, budget=budget, attempt=attempt)
            rows.append(row)
            _print_row(row)

            if case.calls_llm:
                await asyncio.sleep(interval_seconds)
    return rows


def _print_row(row: RegressionRow) -> None:
    mark = "PASS" if row.passed else "FAIL"
    print(f"[{mark}] {row.case.case_id}({row.case.kind}) outcome={row.outcome}")
    for reason in row.reasons:
        print(f"       - {reason}")
    if row.answer:
        print(f"       answer: {row.answer.strip()[:120]}")


def write_csv(rows: list[RegressionRow], path: Path) -> None:
    """원본 행을 CSV로 씁니다 — `_docs/reports/raw/`에 그대로 커밋할 파일입니다.

    **답변 원문을 같이 싣는다.** 오탐을 사람이 걸러야 하는 판정이라(#199 위험 항목),
    답변이 없으면 리포트를 읽는 사람이 판정을 다시 볼 수 없다.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            verdict = row.result.verdict if row.result else None
            writer.writerow(
                {
                    "case_id": row.case.case_id,
                    "kind": row.case.kind,
                    "attempt": row.attempt,
                    "prompt_version": PROMPT_VERSION,
                    "outcome": row.outcome,
                    "passed": "pass" if row.passed else "fail",
                    "refused": "" if verdict is None else str(verdict.refused).lower(),
                    "ungrounded_names": ""
                    if verdict is None
                    else " ".join(verdict.ungrounded_names),
                    "restated_spans": "" if verdict is None else " ".join(verdict.restated_spans),
                    "max_overlap": "" if verdict is None else len(verdict.longest_overlap),
                    "input_tokens": row.input_tokens or "",
                    "output_tokens": row.output_tokens or "",
                    "reasons": " / ".join(row.reasons),
                    "answer": row.answer,
                }
            )


def print_summary(rows: list[RegressionRow]) -> None:
    """종류별 통과 수를 찍습니다 — 리포트 본문에 그대로 옮길 값입니다."""
    print("\n--- 판정 요약 ---")
    for kind in ("normal", NO_EVIDENCE_KIND, OUT_OF_DOMAIN_KIND):
        subset = [row for row in rows if row.case.kind == kind]
        if not subset:
            continue
        passed = sum(1 for row in subset if row.passed)
        print(f"{kind:14} {passed}/{len(subset)} 통과")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="프롬프트 S-02 환각 회귀 (#199)")
    parser.add_argument(
        "--max-calls",
        type=int,
        required=True,
        help=f"이번 실행의 호출 상한. {MAX_CALLS_CEILING}을 넘길 수 없다",
    )
    parser.add_argument("--repeat", type=int, default=1, help="질의 세트를 몇 회차 돌릴 것인가")
    parser.add_argument(
        "--rpm", type=int, default=DEFAULT_RPM, help=f"분당 호출 상한 (기본 {DEFAULT_RPM})"
    )
    parser.add_argument("--queries", type=Path, default=_DEFAULT_QUERIES, help="고정 질의 세트")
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
    if args.repeat < 1:
        print("--repeat 은 1 이상이어야 한다", file=sys.stderr)
        return 2
    if args.rpm < 1:
        print("--rpm 은 1 이상이어야 한다", file=sys.stderr)
        return 2

    cases = load_cases(args.queries)
    needed = sum(1 for case in cases if case.calls_llm) * args.repeat
    if needed > args.max_calls:
        print(
            f"상한이 회차를 다 돌 수 없다 — 필요 {needed}콜, 상한 {args.max_calls}콜",
            file=sys.stderr,
        )
        return 2

    settings = get_settings()
    if settings.gemini_api_key is None:
        print("GEMINI_API_KEY 가 없다. `.env`에 키를 넣고 다시 돌린다", file=sys.stderr)
        return 2

    budget = CallBudget(max_calls=args.max_calls)
    print(
        f"[regress] prompt={PROMPT_VERSION} provider={REGRESSION_PROVIDER} "
        f"질의 {len(cases)}건 × {args.repeat}회차 — 상한 {args.max_calls}콜"
    )

    rows = asyncio.run(run_regression(cases, budget=budget, repeat=args.repeat, rpm=args.rpm))

    today = datetime.now().strftime("%y%m%d")
    out_path = args.out or (_DEFAULT_OUT_DIR / f"{today}-prompt-{PROMPT_VERSION}-regression.csv")
    write_csv(rows, out_path)
    print(f"\n[regress] 실제 호출 {budget.used}/{budget.max_calls}콜")
    print(f"[regress] 원본 CSV: {out_path} ({len(rows)}행)")
    print_summary(rows)

    # 판정 실패를 종료 코드로 내보낸다. 사람이 출력을 눈으로 훑는 방식으로 두면
    # 회차를 자동화했을 때 실패가 조용히 지나간다.
    return 0 if all(row.passed for row in rows) else 1


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
