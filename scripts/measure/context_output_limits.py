"""
이 스크립트는 측정 계층에서 **근거 항목 수와 답변 출력 상한을 실측으로 재판정**합니다 (#200).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.rag.search(Chroma 실검색) · app.rag.chain(추천 1건) ·
                app.rag.prompt(토큰 분해) · app.llm(프로바이더 · 호출 상한)
워크플로우 단계: 질의 세트 -> [항목 수별 실검색 -> 출력 상한별 생성] -> 원본 CSV -> 회차 리포트

BUSINESS: `SPEC.md` `S-01`이 **출력 400토큰 · 근거 5건**을 기준값으로 고정하면서 둘 다
          "조정은 #28에서 실측으로"라고 적어 뒀다. **둘 다 K-3(평균 2초)과 K-5(비용)에
          동시에 걸리는 값**이라 많이 넣을수록 정확하지만 비싸고 느리다. 이 스크립트가
          그 두 축을 같은 회차에서 재서 "정해 둔 값"을 **"재보고 유지한 값"**으로 바꾼다.

BUSINESS: **상한을 주지 않으면 실행되지 않는다.** `--max-calls`는 필수이고
          `MAX_CALLS_CEILING`(300콜 · #200 예상 비용)을 넘길 수 없다 (`AGENTS.md` 3절).
          프로바이더를 `gemini`로 고정해 유료 경로로 새지 않는다 — 실지출 0원이다.

NOTE: **근거는 fixture가 아니라 Chroma 실검색 결과다**(#200 완료 조건 3번). 고정 fixture는
      항목 본문이 100자 남짓이라 실제 청크(최대 500자)와 몇 배가 차이 나고, 그 상태로 재면
      "컨텍스트 길이 조절"이 아니라 fixture 길이를 재게 된다.

NOTE: 검색은 항목 수 arm마다 **실제로 다시 돈다.** 한 번 받아 슬라이스하면 후보 풀
      (`limit × RETRIEVAL_CANDIDATE_MULTIPLIER`)이 arm마다 달라지는 효과가 빠져,
      검색 지연이 항목 수에 어떻게 반응하는지가 측정에서 사라진다.

NOTE: **생성은 그 검색 결과를 `FixtureRetriever`에 담아 체인에 태운다.** 체인이 Chroma를
      다시 부르게 두면 출력 상한 arm 3개가 서로 다른 근거로 답하게 되어, 출력 축 비교가
      근거 차이에 오염된다.

NOTE: 여기서 재는 응답시간은 **arm 사이의 상대 비교**다. K-3(평균 2초) 절대값 판정은
      부하 측정 회차(#119 · #35)가 한다 — 측정 환경이 최종 배포 환경과 다르다.

실행 방법 (저장소 루트에서. `.env`에 GEMINI_API_KEY 가 있어야 하고 Chroma가 떠 있어야 한다):

    CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe \
        scripts/measure/context_output_limits.py --max-calls 120
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import statistics
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter

_REPO_ROOT = Path(__file__).resolve().parents[2]
_AI_ROOT = _REPO_ROOT / "apps" / "ai"
if str(_AI_ROOT) not in sys.path:
    sys.path.insert(0, str(_AI_ROOT))

from app.config import get_settings  # noqa: E402
from app.embedding import get_embedding_provider  # noqa: E402
from app.llm import CallBudget, LLMProvider, ProviderRouter  # noqa: E402
from app.llm.gemini import GeminiProvider  # noqa: E402
from app.rag.chain import RecommendationChain, RecommendationOutcome  # noqa: E402
from app.rag.documents import RetrievedDocument  # noqa: E402
from app.rag.fixtures import FixtureRetriever  # noqa: E402
from app.rag.prompt import (  # noqa: E402
    PROMPT_VERSION,
    REFUSAL_PHRASE,
    decompose_prompt,
)
from app.rag.search import ChromaDocumentRetriever  # noqa: E402
from app.rag.tokens import CharacterClassCounter  # noqa: E402

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(#200 예상 비용). 무료 티어
#           `gemini-3.5-flash-lite`의 일일 한도가 500콜(`CONVENTIONS.md` 1절)이라 그 60%다.
#           하루에 못 끝나면 질의 수를 줄여 이틀로 나눈다 — 상한을 올리지 않는다.
MAX_CALLS_CEILING = 300

# BUSINESS: 근거 항목 수 arm. 가운데가 `S-01`의 현행 기준값(5건)이고 양옆이 후보다.
#           2건 이하는 근거가 하나만 빗나가도 답이 무너져 후보로 두지 않았고, 9건 이상은
#           계약 4절의 입력 배정(2,000토큰)을 항목당 실측만으로도 넘겨서 뺐다.
ITEM_ARMS = (3, 5, 7)

# BUSINESS: 출력 상한 arm. 가운데가 현행 기준값(400토큰)이다. 프롬프트가 답변을 "3~5문장"으로
#           제약하므로(`app/rag/prompt.py`), 이 축이 재는 것은 **그 분량이 상한에 잘리는가**다.
OUTPUT_ARMS = (200, 400, 600)

# 프로바이더를 고정한다. 라우터를 쓰면 429에서 유료 폴백으로 넘어가 회차 비용이 0원이 아니게
# 되고, 한 회차의 답변이 두 모델에서 섞여 나와 arm 비교가 성립하지 않는다.
MEASURE_PROVIDER = "gemini"

# 무료 티어 `gemini-3.5-flash-lite`의 분당 한도. 넘겨 던지면 429가 저하로 기록돼, 잘림 판정과
# 지연이 상한 효과가 아니라 레이트리밋을 재게 된다.
DEFAULT_RPM = 15

# 기본 질의 수. arm 9개가 곱해지므로 10질의면 90콜이고 상한(300) 안이다.
DEFAULT_QUERY_COUNT = 10

# 한국어 문장이 정상 종결됐다고 볼 끝 문자. 잘림 판정의 **보조** 신호다 — 주 신호는
# `output_tokens == 상한`이고, 이쪽은 상한 바로 아래에서 끊긴 경우를 잡는다.
_SENTENCE_ENDINGS = (".", "!", "?", "다", "요", "…")

_DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
_DEFAULT_QUERIES = _REPO_ROOT / "scripts" / "measure" / "queries" / "calibration-queries.txt"

# CSV 열 이름. 리포트가 이 이름으로 집계하므로 순서를 바꿔도 이름은 바꾸지 않는다.
# `sufficiency`는 **빈 칸으로 나간다** — 근거 충분성은 사람이 답변을 읽고 채우는 열이다
# (#200 위험 항목: LLM-as-judge를 쓰면 회차 호출량이 두 배가 된다).
_CSV_FIELDS = (
    "query_index",
    "query",
    "items_requested",
    "items_used",
    "max_output",
    "outcome",
    "search_latency_ms",
    "llm_latency_ms",
    "total_ms",
    "input_tokens",
    "output_tokens",
    "local_evidence_tokens",
    "evidence_chars",
    "truncated",
    "ends_cleanly",
    "refused",
    "answer_chars",
    "sufficiency",
    "answer",
)


@dataclass(frozen=True)
class ArmRow:
    """arm 1건(질의 × 항목 수 × 출력 상한)의 원본 행.

    Attributes:
        items_used: 검색이 실제로 돌려준 항목 수. `items_requested`보다 **작을 수 있다** —
            거리 하한(`RETRIEVAL_MAX_DISTANCE`)에 걸려 후보가 모자란 질의가 있고,
            그 경우 항목 수 축의 비교 대상이 되지 못하므로 집계에서 구분해야 한다.
        truncated: 출력이 상한에 잘렸는가. 판정 근거는 `_is_truncated`에 있다.
        refused: 답변이 `S-03`의 거절 문구였는가. **근거가 있는데도 거절한 것**이라
            분량 통계에서는 빼고 따로 센다 — 18자짜리 거절이 평균에 섞이면 그 arm의
            답변이 짧아진 것처럼 보인다.
        sufficiency: 근거 충분성. **스크립트는 채우지 않는다** — 사람이 CSV에서 채운다.
    """

    query_index: int
    query: str
    items_requested: int
    items_used: int
    max_output: int
    outcome: str
    search_latency_ms: int
    llm_latency_ms: int | None
    total_ms: int
    input_tokens: int | None
    output_tokens: int | None
    local_evidence_tokens: int
    evidence_chars: int
    truncated: bool
    ends_cleanly: bool
    refused: bool
    answer: str

    @property
    def answered(self) -> bool:
        """집계에 넣을 행인가 — 저하·근거 없음은 arm 비교의 표본이 아니다."""
        return self.outcome == RecommendationOutcome.ANSWERED.value

    @property
    def scored(self) -> bool:
        """분량·잘림 통계의 표본인가 — 거절은 분량을 재는 대상이 아니다."""
        return self.answered and not self.refused


class _SharedBudgetRouter(ProviderRouter):
    """모든 arm이 **하나의 상한**을 나눠 쓰게 하는 라우터.

    기본 라우터는 요청마다 새 상한을 만든다(`new_budget`). 온라인 경로에서는 그게 맞지만
    측정 회차에서는 상한이 회차 전체에 걸려야 한다 — arm마다 새 상한이면 `--max-calls`가
    "arm 하나당 상한"이 되어 실제로 나가는 호출 수를 아무도 못 센다.

    NOTE: `scripts/measure/prompt_regression.py`에도 같은 클래스가 있다. 측정 스크립트끼리
          import하면 한쪽을 지울 때 다른 쪽이 조용히 깨지므로 각자 갖는다.
    """

    def __init__(self, provider: LLMProvider, *, budget: CallBudget) -> None:
        super().__init__([provider], failure_threshold=3, reset_seconds=30.0)
        self._budget = budget

    def new_budget(self) -> CallBudget:
        return self._budget


def load_queries(path: Path, *, count: int) -> list[str]:
    """질의 세트를 앞에서부터 `count`개 읽습니다 — #198 · #207과 **같은 파일**입니다.

    질의를 새로 만들지 않는 이유는 회차 사이의 비교 때문이다. #198이 낸 토큰 분해와 이 회차의
    입력 토큰이 같은 질의에서 나와야 "항목 수를 바꿨더니 이만큼 늘었다"가 성립한다.

    Raises:
        ValueError: 질의가 하나도 없거나 `count`에 모자란다.
    """
    lines = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
    queries = [line for line in lines if line and not line.startswith("#")]
    if len(queries) < count:
        raise ValueError(f"질의가 모자란다 — 필요 {count}개, 보유 {len(queries)}개: {path}")
    return queries[:count]


def _is_truncated(answer: str, output_tokens: int | None, *, cap: int) -> tuple[bool, bool]:
    """답변이 상한에 잘렸는지 판정합니다 — 출력 축의 유일한 판정입니다.

    프로바이더의 `finish_reason`을 쓰지 않는 이유는 어댑터가 그 값을 올리지 않기 때문이고,
    올리려면 `LLMUsage`와 응답 `meta`(계약 8절)가 같이 늘어난다. **측정 하나를 위해 온라인
    경로의 계약을 넓히지 않는다** — 보고된 출력 토큰만으로 같은 판정이 선다.

    Args:
        answer: 생성된 답변 원문.
        output_tokens: 프로바이더가 보고한 출력 토큰. 없으면 토큰 신호를 쓸 수 없다.
        cap: 이 arm의 출력 상한.

    Returns:
        `(잘렸는가, 문장이 정상 종결됐는가)`. 두 값을 같이 돌려주는 이유는 상한 **바로 아래**에서
        끊긴 경우를 토큰만으로는 못 가르기 때문이다 — 그 구간은 사람이 CSV를 보고 판단한다.
    """
    stripped = answer.strip().rstrip("\"'」』)")
    ends_cleanly = bool(stripped) and stripped.endswith(_SENTENCE_ENDINGS)
    hit_cap = output_tokens is not None and output_tokens >= cap
    return hit_cap or not ends_cleanly, ends_cleanly


async def run_arm(
    query: str,
    query_index: int,
    documents: tuple[RetrievedDocument, ...],
    *,
    items_requested: int,
    search_latency_ms: int,
    provider: LLMProvider,
    budget: CallBudget,
    cap: int,
) -> ArmRow:
    """arm 1건을 체인에 태우고 측정값을 모읍니다 — 회차의 실행 단계입니다.

    검색 결과를 `FixtureRetriever`로 감싸는 이유는 모듈 상단 NOTE에 있다. 체인 자체는
    온라인 경로와 **같은 코드**를 지난다 — 프롬프트 조립도 응답 조립도 여기서 갈라지지 않는다.

    Returns:
        측정 1건. 저하·근거 없음이면 토큰과 지연이 비어 있다.
    """
    chain = RecommendationChain(
        FixtureRetriever(documents=documents),
        _SharedBudgetRouter(provider, budget=budget),
        max_items=items_requested,
    )

    started = perf_counter()
    recommendation = await chain.run(query, expires_at=datetime.now(UTC) + timedelta(seconds=60))
    total_ms = int((perf_counter() - started) * 1000) + search_latency_ms
    assert recommendation is not None, "만료를 주지 않았는데 None이 돌아왔다"

    answer = recommendation.answer or ""
    refused = answer.strip() == REFUSAL_PHRASE
    truncated, ends_cleanly = _is_truncated(answer, recommendation.meta.output_tokens, cap=cap)
    breakdown = decompose_prompt(query, documents, counter=CharacterClassCounter())

    return ArmRow(
        query_index=query_index,
        query=query,
        items_requested=items_requested,
        items_used=len(documents),
        max_output=cap,
        outcome=recommendation.outcome.value,
        # 체인이 본 검색 지연은 fixture의 것(0 ms)이라 쓰지 않는다. 실검색에서 잰 값을 싣는다.
        search_latency_ms=search_latency_ms,
        llm_latency_ms=recommendation.meta.llm_latency_ms,
        total_ms=total_ms,
        input_tokens=recommendation.meta.input_tokens,
        output_tokens=recommendation.meta.output_tokens,
        local_evidence_tokens=breakdown.evidence_tokens,
        evidence_chars=sum(item.chars for item in breakdown.evidence_items),
        truncated=truncated if answer and not refused else False,
        ends_cleanly=ends_cleanly,
        refused=refused,
        answer=answer,
    )


async def run_sweep(
    queries: list[str],
    *,
    budget: CallBudget,
    rpm: int,
) -> list[ArmRow]:
    """질의 × 항목 수 × 출력 상한 격자를 전부 돕니다.

    **출력 상한별 프로바이더를 미리 만든다.** 어댑터가 `max_output_tokens`를 생성 시점에
    받으므로(`app/llm/gemini.py`) arm마다 새로 만들어야 하는데, 질의 루프 안에서 만들면
    같은 arm이 매번 다른 SDK 클라이언트를 쓰게 되어 연결 재사용이 arm 비교에 섞인다.

    Returns:
        격자 순서대로의 행. 상한이 닿으면 그 지점에서 멈춘다.
    """
    settings = get_settings()
    # 온라인 경로에서는 FastAPI lifespan이 모델을 올린다(`app/main.py`). 스크립트에는 그
    # lifespan이 없으므로 여기서 같은 일을 직접 한다 — 안 하면 첫 검색이 설정 오류로 죽는다.
    provider = get_embedding_provider()
    await provider.startup()

    retriever = ChromaDocumentRetriever(
        provider,
        max_distance=settings.retrieval_max_distance,
        candidate_multiplier=settings.retrieval_candidate_multiplier,
    )
    providers = {
        cap: GeminiProvider(
            api_key=settings.gemini_api_key.get_secret_value() if settings.gemini_api_key else None,
            model=settings.llm_gemini_model,
            timeout_seconds=settings.llm_timeout_seconds,
            max_output_tokens=cap,
        )
        for cap in OUTPUT_ARMS
    }

    interval_seconds = 60.0 / rpm
    rows: list[ArmRow] = []

    # 첫 검색은 모델을 메모리에 올리느라 뒤따르는 검색보다 한 자릿수 느리다 (스모크 회차에서
    # 2,327 ms 대 123 ms). 그 한 건이 어느 arm에 떨어지느냐로 축 A의 검색 지연 순서가
    # 뒤집히므로, 표본에 넣지 않는 한 번을 먼저 태워 적재 비용을 회차 밖으로 밀어낸다.
    warmup_started = perf_counter()
    await retriever.search(queries[0], limit=max(ITEM_ARMS))
    print(f"[limits] 워밍업 검색 {int((perf_counter() - warmup_started) * 1000)} ms (표본 아님)")

    try:
        for query_index, query in enumerate(queries):
            for items_requested in ITEM_ARMS:
                search_started = perf_counter()
                documents = tuple(await retriever.search(query, limit=items_requested))
                search_latency_ms = int((perf_counter() - search_started) * 1000)

                if not documents:
                    # 근거가 없으면 LLM을 호출하지 않는다(`S-03`). 그 질의는 두 축 모두의
                    # 표본이 되지 못하므로 호출을 쓰지 않고 넘긴다.
                    print(f"[limits] q{query_index} items={items_requested} 근거 0건 — 건너뛴다")
                    continue

                for cap in OUTPUT_ARMS:
                    if budget.remaining == 0:
                        print("[limits] 상한 소진 — 여기서 멈춘다", file=sys.stderr)
                        return rows

                    row = await run_arm(
                        query,
                        query_index,
                        documents,
                        items_requested=items_requested,
                        search_latency_ms=search_latency_ms,
                        provider=providers[cap],
                        budget=budget,
                        cap=cap,
                    )
                    rows.append(row)
                    _print_row(row)
                    await asyncio.sleep(interval_seconds)
    finally:
        # 상한 소진으로 중간에 빠져나가도 스레드 풀은 닫아야 한다. 안 닫으면 회차가 끝나도
        # 프로세스가 남아, 이어서 돌릴 회차가 모델을 두 벌 올리게 된다.
        await provider.shutdown()

    return rows


def _print_row(row: ArmRow) -> None:
    mark = "CUT " if row.truncated else "    "
    print(
        f"[{mark}] q{row.query_index} items={row.items_requested}"
        f"(used {row.items_used}) cap={row.max_output} "
        f"in={row.input_tokens} out={row.output_tokens} "
        f"llm={row.llm_latency_ms}ms search={row.search_latency_ms}ms "
        f"outcome={row.outcome}"
    )


# ---- 출력 ----


def write_csv(rows: list[ArmRow], path: Path) -> None:
    """원본 행을 CSV로 씁니다 — `_docs/reports/raw/`에 그대로 커밋할 파일입니다.

    **답변 원문을 같이 싣는다.** 근거 충분성 판정이 사람의 몫이라(#200 위험 항목),
    답변이 없으면 리포트를 읽는 사람이 판정을 다시 볼 수 없다.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    "query_index": row.query_index,
                    "query": row.query,
                    "items_requested": row.items_requested,
                    "items_used": row.items_used,
                    "max_output": row.max_output,
                    "outcome": row.outcome,
                    "search_latency_ms": row.search_latency_ms,
                    "llm_latency_ms": row.llm_latency_ms or "",
                    "total_ms": row.total_ms,
                    "input_tokens": row.input_tokens or "",
                    "output_tokens": row.output_tokens or "",
                    "local_evidence_tokens": row.local_evidence_tokens,
                    "evidence_chars": row.evidence_chars,
                    "truncated": str(row.truncated).lower(),
                    "ends_cleanly": str(row.ends_cleanly).lower(),
                    "refused": str(row.refused).lower(),
                    "answer_chars": len(row.answer),
                    "sufficiency": "",
                    "answer": row.answer,
                }
            )


def _mean(values: list[int]) -> float:
    return statistics.fmean(values) if values else 0.0


def print_item_axis(rows: list[ArmRow]) -> None:
    """근거 항목 수 축을 집계합니다 — #200 완료 조건 1번의 표입니다."""
    answered = [row for row in rows if row.answered]
    print("\n--- 축 A: 근거 항목 수 (출력 상한 전 arm 합산) ---")
    print(
        f"{'요청':>4} {'표본':>5} {'실제항목':>8} {'입력토큰':>9} {'근거자수':>9} "
        f"{'검색ms':>8} {'LLM ms':>8} {'합계ms':>8} {'거절':>5}"
    )
    for items in ITEM_ARMS:
        subset = [row for row in answered if row.items_requested == items]
        if not subset:
            continue
        inputs = [row.input_tokens for row in subset if row.input_tokens is not None]
        print(
            f"{items:4d} {len(subset):5d} "
            f"{_mean([row.items_used for row in subset]):8.1f} "
            f"{_mean(inputs):9.0f} "
            f"{_mean([row.evidence_chars for row in subset]):9.0f} "
            f"{_mean([row.search_latency_ms for row in subset]):8.0f} "
            f"{_mean([row.llm_latency_ms or 0 for row in subset]):8.0f} "
            f"{_mean([row.total_ms for row in subset]):8.0f} "
            f"{sum(1 for row in subset if row.refused):5d}"
        )


def print_output_axis(rows: list[ArmRow]) -> None:
    """출력 상한 축을 집계합니다 — #200 완료 조건 2번의 표입니다."""
    # 거절(18자)을 분량 평균에 섞으면 그 arm의 답변이 짧아진 것처럼 보인다. 표본 수는
    # 거절을 합쳐서 찍고, 평균·최대·잘림만 거절을 뺀 `scored` 위에서 낸다.
    scored = [row for row in rows if row.scored]
    refusals = [row for row in rows if row.answered and row.refused]
    print("\n--- 축 B: 답변 출력 상한 (근거 항목 수 전 arm 합산) ---")
    print(
        f"{'상한':>5} {'표본':>5} {'거절':>5} {'출력토큰평균':>13} {'최대':>6} {'잘림':>6} "
        f"{'미종결':>7} {'답변자수':>9} {'LLM ms':>8}"
    )
    for cap in OUTPUT_ARMS:
        subset = [row for row in scored if row.max_output == cap]
        refused = sum(1 for row in refusals if row.max_output == cap)
        if not subset:
            continue
        outputs = [row.output_tokens for row in subset if row.output_tokens is not None]
        print(
            f"{cap:5d} {len(subset) + refused:5d} {refused:5d} "
            f"{_mean(outputs):13.0f} {max(outputs, default=0):6d} "
            f"{sum(1 for row in subset if row.truncated):6d} "
            f"{sum(1 for row in subset if not row.ends_cleanly):7d} "
            f"{_mean([len(row.answer) for row in subset]):9.0f} "
            f"{_mean([row.llm_latency_ms or 0 for row in subset]):8.0f}"
        )


def print_contract_check(rows: list[ArmRow]) -> None:
    """계약 4절의 `근거 5건 = 2,000토큰(항목당 400)` 가정을 실측과 맞댑니다.

    항목당 몫을 **기울기로** 낸다. 입력 토큰에는 지시문과 질문이 같이 들어 있어, 5건 arm의
    입력을 5로 나누면 그 고정분이 항목 몫으로 섞여 들어간다. `(7건 - 3건) ÷ 4`는 그 고정분이
    상쇄돼 항목 하나가 실제로 더하는 몫만 남는다.
    """
    answered = [row for row in rows if row.answered and row.input_tokens is not None]
    by_arm = {
        items: [row.input_tokens or 0 for row in answered if row.items_requested == items]
        for items in ITEM_ARMS
    }
    if not all(by_arm.values()):
        print("\n[limits] 항목 수 arm이 다 차지 않아 계약 4절 대조를 낼 수 없다")
        return

    low, high = ITEM_ARMS[0], ITEM_ARMS[-1]
    slope = (_mean(by_arm[high]) - _mean(by_arm[low])) / (high - low)
    baseline = _mean(by_arm[5]) if by_arm.get(5) else 0.0

    print("\n--- 계약 4절 대조: 근거 5건 = 2,000토큰(항목당 400) ---")
    print(f"항목당 실측(기울기) : {slope:.0f}토큰  (계약 가정 400)")
    print(f"근거 5건 실측 몫    : {slope * 5:.0f}토큰  (계약 배정 2,000)")
    print(f"입력 전체 평균(5건) : {baseline:.0f}토큰  (계약 환산 2,500)")


# ---- 진입점 ----


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="근거 항목 수 · 출력 상한 실측 (#200)")
    parser.add_argument(
        "--max-calls",
        type=int,
        required=True,
        help=f"이번 실행의 호출 상한. {MAX_CALLS_CEILING}을 넘길 수 없다",
    )
    parser.add_argument(
        "--query-count",
        type=int,
        default=DEFAULT_QUERY_COUNT,
        help=f"질의 세트 앞에서부터 몇 개를 쓸 것인가 (기본 {DEFAULT_QUERY_COUNT})",
    )
    parser.add_argument(
        "--rpm", type=int, default=DEFAULT_RPM, help=f"분당 호출 상한 (기본 {DEFAULT_RPM})"
    )
    parser.add_argument("--queries", type=Path, default=_DEFAULT_QUERIES, help="질의 세트 파일")
    parser.add_argument("--out", type=Path, default=None, help="원본 CSV 경로")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if not 1 <= args.max_calls <= MAX_CALLS_CEILING:
        print(
            f"--max-calls 는 1 이상 {MAX_CALLS_CEILING} 이하여야 한다 (받은 값: {args.max_calls})",
            file=sys.stderr,
        )
        return 2
    if args.query_count < 1:
        print("--query-count 는 1 이상이어야 한다", file=sys.stderr)
        return 2
    if args.rpm < 1:
        print("--rpm 은 1 이상이어야 한다", file=sys.stderr)
        return 2

    needed = args.query_count * len(ITEM_ARMS) * len(OUTPUT_ARMS)
    if needed > args.max_calls:
        print(
            f"상한이 격자를 다 돌 수 없다 — 필요 {needed}콜, 상한 {args.max_calls}콜",
            file=sys.stderr,
        )
        return 2

    settings = get_settings()
    if settings.gemini_api_key is None:
        print("GEMINI_API_KEY 가 없다. `.env`에 키를 넣고 다시 돌린다", file=sys.stderr)
        return 2

    queries = load_queries(args.queries, count=args.query_count)
    budget = CallBudget(max_calls=args.max_calls)
    print(
        f"[limits] prompt={PROMPT_VERSION} provider={MEASURE_PROVIDER} "
        f"model={settings.llm_gemini_model} 질의 {len(queries)}개 × "
        f"항목 {ITEM_ARMS} × 출력 {OUTPUT_ARMS} = {needed}콜 (상한 {args.max_calls})"
    )
    print(
        f"[limits] 검색 거리 하한 {settings.retrieval_max_distance} · "
        f"임베딩 {settings.embedding_model}"
    )

    rows = asyncio.run(run_sweep(queries, budget=budget, rpm=args.rpm))

    out_path = args.out or (
        _DEFAULT_OUT_DIR / f"{datetime.now().strftime('%y%m%d')}-context-output-limits.csv"
    )
    write_csv(rows, out_path)
    print(f"\n[limits] 실제 호출 {budget.used}/{budget.max_calls}콜")
    print(f"[limits] 원본 CSV: {out_path} ({len(rows)}행)")

    print_item_axis(rows)
    print_output_axis(rows)
    print_contract_check(rows)

    # 저하가 섞이면 arm 평균이 그만큼 비어 버린다. 종료 코드로 내보내 회차를 다시 돌게 한다.
    degraded = [row for row in rows if not row.answered]
    if degraded:
        print(f"\n[limits] 답변이 나오지 않은 arm {len(degraded)}건 — 표에서 빠졌다")
    return 0 if rows and not degraded else 1


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
