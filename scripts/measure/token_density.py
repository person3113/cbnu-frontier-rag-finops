"""
이 스크립트는 측정 계층에서 **프롬프트의 토큰 구성과 한국어 토큰 밀도**를 실측합니다.

상위(호출자): 사람이 직접 실행한다 (#198). 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): app.rag.prompt(구성 요소별 분해) · app.rag.tokens(로컬 추정기) ·
                app.llm.GeminiTokenCounter(프로바이더 실측) · app.llm.budget(호출 상한)
워크플로우 단계: 근거 표본 로드 -> [프롬프트 분해 · 밀도 측정] -> 오차 집계 -> 원본 CSV

BUSINESS: **최적화 전후를 비교할 자가 없다는 것이 이 스크립트가 있는 이유다**(부모 epic #28).
          `CONVENTIONS.md` 1절의 입력 2,500토큰도, contracts/recommend-api.md 4절의
          `지시문 300 / 근거 2,000 / 질문 200`도, 한국어 밀도 `1자 ≈ 1.5토큰`도 **전부 추정**이다.
          #199 · #200이 얼마나 줄였는지 말하려면 줄이기 전의 숫자가 먼저 있어야 한다.

BUSINESS: **상한을 주지 않으면 실행되지 않는다.** `--max-calls`(실호출) 또는 `--no-llm`(무호출)
          둘 중 하나를 반드시 골라야 하고, `--max-calls`는 `MAX_CALLS_CEILING`을 넘길 수 없다.
          상한 없이 도는 스크립트를 만들지 않는다는 조항(`AGENTS.md` 3절)이 가장 먼저 지켜져야
          할 자리가 측정 코드 자신이다.

NOTE: **무호출 모드가 빈손이 아니다.** 토큰 분해를 로컬 추정기로 내고, 그에 더해 #207이 이미
      받아 둔 캘리브레이션 CSV(`input_tokens` 119건)를 같은 프롬프트로 재조립해 **오차표까지**
      낸다. 프로바이더가 보고한 값을 다시 사 오지 않고도 추정치를 대조할 수 있는 이유다.
      단 **CSV의 `prompt_version`이 현재 템플릿과 같은 행만** 쓴다(#382). #207은 `p1`로 받았으므로
      `p2` 이후에는 재조립 행이 0건이고, 오차표는 실호출 모드에서만 나온다.

NOTE: 밀도는 `gemini-3.5-flash-lite`의 토크나이저 기준이다. 모델을 바꾸면 다시 재야 한다 —
      그래서 CSV와 리포트에 모델 ID를 같이 남긴다.

NOTE: **`--evidence-source chroma`는 근거 몫을 실제 적재 청크로 다시 잰다**(#270). #198의
      근거 p99(약 2,770토큰)는 `overview` 원문이 통째로 실리던 때 값이고, 청킹(#135) 이후의
      "5건 × 최장 366토큰 = 1,830" 계산은 상한이지 분포가 아니다. 이 모드는 컬렉션 전량을
      항목 모양으로 감싸 **로컬 추정기로만** 센다 — 2만 청크를 `count_tokens`로 재면 상한
      50콜을 수백 배 넘기 때문이다.

실행 방법 (저장소 루트에서):

    # 무호출 — 0원, 0콜
    apps/ai/.venv/Scripts/python.exe scripts/measure/token_density.py --no-llm

    # 실호출 — 무료 티어 count_tokens, `.env`에 GEMINI_API_KEY 가 있어야 한다
    apps/ai/.venv/Scripts/python.exe scripts/measure/token_density.py --max-calls 50

    # 근거 몫을 실제 적재 청크로 — 0콜, Chroma가 떠 있어야 한다 (#270)
    CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe scripts/measure/token_density.py \
        --no-llm --evidence-source chroma
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import random
import statistics
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from app.api.schemas import MAX_QUERY_LENGTH
from app.config import get_settings
from app.llm import CallBudget, GeminiTokenCounter
from app.llm.errors import CallBudgetExceeded, LLMCallError
from app.rag.documents import ContentType, RetrievedDocument
from app.rag.fixtures import DEFAULT_FIXTURES
from app.rag.prompt import (
    PROMPT_VERSION,
    RECOMMENDATION_PROMPT,
    PromptBreakdown,
    PromptComponent,
    decompose_prompt,
    format_evidence,
    instruction_text,
)
from app.rag.tokens import (
    ASSUMED_KOREAN_TOKENS_PER_CHAR,
    CharacterClassCounter,
    count_characters,
)
from app.store import get_rag_documents

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(#198 예상 비용). 무료 티어
#           `gemini-3.5-flash-lite`의 일일 한도가 500콜(`CONVENTIONS.md` 1절)이라
#           그 10%를 넘기지 않는다. 한 번의 측정이 하루치를 태우면 같은 날 다른 검증이 막힌다.
MAX_CALLS_CEILING = 50

# 분해에 쓸 대표 프롬프트 수. 실호출 모드에서 프롬프트 1건이 `구성 요소 수 + 1`콜을 먹는다
# (근거 5건 + 지시문 + 질문 + 통짜). 상한 50이면 분해 2건에 16콜이고 나머지가 밀도 표본이다.
DEFAULT_PROMPT_SAMPLES = 2

# contracts/recommend-api.md 4절이 질문에 배정한 토큰 몫. 실측이 이 값을 넘으면 계약이 말한
# "상한을 다시 볼 조건"이 발동한다 — 그 판정을 사람의 눈대중이 아니라 스크립트가 찍는다.
CONTRACT_QUERY_TOKENS = 200

# contracts/recommend-api.md 4절이 근거 5건에 배정한 토큰 몫. `--evidence-source chroma`의
# 판정선이다 — 근거 조합 p99가 이 값을 넘으면 배정이 아니라 건수나 청크 상한을 움직인다(#270).
CONTRACT_EVIDENCE_TOKENS = 2_000

# 근거 조합 분포를 낼 무작위 추출 횟수. p99의 꼬리에 표본이 200건 남는 크기다 — 그보다
# 적으면 재실행마다 p99가 흔들려 판정이 시드의 함수가 된다.
EVIDENCE_SET_DRAWS = 20_000

# 컬렉션을 한 번에 읽을 청크 수. 전량을 한 요청으로 받으면 응답 한 건이 수십 MB가 된다.
_CHROMA_PAGE_SIZE = 1_000

# 밀도 표본을 뽑을 때의 시드. 고정하는 이유는 **재실행이 같은 표본을 봐야** 수집이 진행된 뒤
# 다시 쟀을 때의 차이가 표본 교체가 아니라 데이터 변화로 해석되기 때문이다.
DEFAULT_SEED = 198

_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_DATA_DIR = _REPO_ROOT / "data" / "raw" / "tour" / "tour-detail"
_DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
_DEFAULT_QUERIES = _REPO_ROOT / "scripts" / "measure" / "queries" / "calibration-queries.txt"
_CALIBRATION_CSV = _DEFAULT_OUT_DIR / "260911-llm-latency-calibration.csv"

# CSV 열 이름. 리포트가 이 이름으로 집계하므로 순서를 바꿔도 이름은 바꾸지 않는다.
_CSV_FIELDS = (
    "kind",
    "sample_id",
    "chars",
    "korean_chars",
    "local_tokens",
    "provider_tokens",
    "note",
)


@dataclass(frozen=True)
class SampleRow:
    """측정 1건의 원본 행.

    Attributes:
        kind: `component`(프롬프트 구성 요소) · `query_ceiling`(계약 상한 길이 질문) ·
            `overview`(밀도 표본) · `replay`(#207 CSV 재조립) ·
            `chunk`(적재 청크 1건을 근거 항목으로 감싼 몫, #270).
            집계 단위가 이 값으로 갈린다.
        provider_tokens: 프로바이더가 보고한 토큰. 무호출 구간이면 `None`.
        note: 실패 사유나 해석 조건. 비어 있으면 정상 표본이다.
    """

    kind: str
    sample_id: str
    chars: int
    korean_chars: int
    local_tokens: int
    provider_tokens: int | None
    note: str = ""


# ---- 표본 로드 ----


def load_queries(path: Path) -> list[str]:
    """질의 세트를 읽습니다 — #207과 **같은 파일**을 씁니다.

    질의를 새로 만들지 않는 이유는 재조립(`replay`) 때문이다. #207의 CSV는 `query_index`만
    남기고 질의 원문을 남기지 않아, 같은 목록이어야 그 행의 프롬프트를 되살릴 수 있다.

    Raises:
        ValueError: 질의가 하나도 없다.
    """
    queries = [line.strip() for line in path.read_text(encoding="utf-8").splitlines()]
    queries = [query for query in queries if query]
    if not queries:
        raise ValueError(f"질의 세트가 비어 있다: {path}")
    return queries


def ceiling_query(queries: list[str]) -> str:
    """계약 상한(`MAX_QUERY_LENGTH`) **딱 길이의** 질문을 만듭니다 — 4절 판정의 표본입니다.

    계약 4절의 "상한을 다시 볼 조건"은 *질문 몫이 200토큰을 넘는가*다. 평균 길이 질의로는
    그 판정이 안 되고(실제 질의는 20~30자다), 한글만 채운 인공 문자열로 재면 공백과 조사가
    빠져 토크나이저가 실제보다 잘게 쪼갠다. 그래서 **실제 질의를 이어 붙여** 상한까지 채운다.

    Returns:
        `MAX_QUERY_LENGTH`자 문자열.
    """
    joined = " ".join(queries)
    while len(joined) < MAX_QUERY_LENGTH:
        joined = f"{joined} {joined}"
    return joined[:MAX_QUERY_LENGTH]


def load_overviews(data_dir: Path) -> list[tuple[str, str]]:
    """수집본에서 `overview` 본문을 모읍니다 — 한국어 밀도의 표본입니다.

    **`overview`가 비어 있는 항목은 버린다.** 상세 설명이 없는 항목은 근거 블록에 실려도
    본문 몫이 0이라, 밀도의 분모에 들어가면 값을 아래로 끌어내린다.

    Args:
        data_dir: `detail-*.json` 샤드가 있는 디렉터리.

    Returns:
        `(contentid, overview)` 목록.

    Raises:
        FileNotFoundError: 샤드가 하나도 없다.
    """
    shards = sorted(data_dir.glob("detail-*.json"))
    if not shards:
        raise FileNotFoundError(f"수집본 샤드가 없다: {data_dir}")

    overviews: list[tuple[str, str]] = []
    for shard in shards:
        payload = json.loads(shard.read_text(encoding="utf-8"))
        for item in payload.get("items", []):
            overview = (item.get("overview") or "").strip()
            if overview:
                overviews.append((str(item.get("contentid", "")), overview))
    return overviews


def as_documents(overviews: list[tuple[str, str]], *, count: int) -> tuple[RetrievedDocument, ...]:
    """`overview` 표본을 근거 항목으로 감쌉니다 — **온라인 경로와 같은 모양**입니다.

    고정 fixture(`DEFAULT_FIXTURES`)로 분해하면 항목당 본문이 100자 남짓이라, 실제 수집본이
    들어왔을 때의 근거 몫과 몇 배가 차이 난다. 계약 4절이 잡은 `항목당 400토큰`을 대조하려면
    실제 본문으로 재야 한다.
    """
    return tuple(
        RetrievedDocument(
            content_id=content_id,
            content_type=ContentType.TOURIST_SPOT,
            title=f"표본 {index}",
            description=overview,
        )
        for index, (content_id, overview) in enumerate(overviews[:count], start=1)
    )


# ---- 적재 청크로 본 근거 몫 (#270) ----


@dataclass(frozen=True)
class EvidenceShare:
    """근거 몫 분포 한 회차의 집계.

    Attributes:
        item_quantiles: 항목 1건의 토큰 분위(`p50` · `p95` · `p99` · `max`).
        set_quantiles: 서로 다른 콘텐츠 `max_items`건을 무작위로 묶은 근거 블록 합계의 분위.
        worst_set: 콘텐츠별 최장 청크를 긴 순으로 `max_items`건 — **분포가 아니라 상한**이다.
        worst_set_ids: `worst_set`을 이룬 청크 ID. 리포트에서 어떤 항목인지 되짚는 용도다.
    """

    item_quantiles: dict[str, int]
    set_quantiles: dict[str, int]
    worst_set: int
    worst_set_ids: tuple[str, ...]


def load_ingested_chunks(collection) -> list[tuple[str, RetrievedDocument]]:
    """`rag_documents` 전량을 읽어 **검색 경로와 같은 항목 모양**으로 감쌉니다.

    `app.rag.search`는 청크 하나를 대표로 골라 `description`에 본문 그대로 싣고, 근거 블록은
    `format_evidence`가 `번호. 제목\\n본문`으로 조립한다. 여기서도 같은 두 필드만 채우면
    검색이 어느 청크를 골랐든 그 항목이 프롬프트에서 차지하는 몫과 같은 값이 나온다.

    Args:
        collection: Chroma 컬렉션. `get(limit=, offset=, include=)`만 쓴다.

    Returns:
        `(chunkId, 항목)` 목록. 본문이 빈 청크는 적재 단계에서 걸러지므로 따로 거르지 않는다.
    """
    chunks: list[tuple[str, RetrievedDocument]] = []
    offset = 0
    while True:
        page = collection.get(
            limit=_CHROMA_PAGE_SIZE, offset=offset, include=["documents", "metadatas"]
        )
        ids = page.get("ids") or []
        if not ids:
            return chunks
        for chunk_id, document, metadata in zip(
            ids, page["documents"], page["metadatas"], strict=True
        ):
            chunks.append(
                (
                    chunk_id,
                    RetrievedDocument(
                        content_id=str(metadata["contentId"]),
                        content_type=ContentType(metadata["contentType"]),
                        title=metadata["title"],
                        description=document,
                    ),
                )
            )
        offset += len(ids)


def chunk_rows(
    chunks: list[tuple[str, RetrievedDocument]], counter: CharacterClassCounter
) -> list[SampleRow]:
    """청크마다 **근거 항목 1건의 몫**을 셉니다 — 호출 0건입니다.

    본문만 세지 않고 `format_evidence`로 조립한 문자열을 센다. 번호와 제목 줄도 프롬프트에
    실리는 몫이라, 본문만 세면 항목당 제목 길이만큼 배정 대조가 느슨해진다.
    """
    rows: list[SampleRow] = []
    for chunk_id, document in chunks:
        text = format_evidence((document,))
        korean, _ = count_characters(text)
        rows.append(
            SampleRow(
                kind="chunk",
                sample_id=chunk_id,
                chars=len(text),
                korean_chars=korean,
                local_tokens=counter.count(text),
                provider_tokens=None,
                note=f"contentId={document.content_id}",
            )
        )
    return rows


def evidence_share(
    rows: list[SampleRow], *, max_items: int, draws: int, seed: int
) -> EvidenceShare:
    """청크 몫으로 **근거 블록 합계의 분포**를 냅니다.

    BUSINESS: #198은 근거 5건의 p99를 `항목 p99 × 5`로 냈다 — 긴 항목 5건이 한 요청에 몰리는
              경로다. 그건 상한 쪽 계산이라 판정의 근거로는 너무 비관적이고, `5 × 최장`은 더
              그렇다. 그래서 **서로 다른 콘텐츠 `max_items`건을 무작위로 묶어** 합계의 분위를
              낸다. 검색 경로가 콘텐츠당 청크 하나만 싣기 때문에(`_collapse_by_content`)
              같은 콘텐츠의 청크 둘이 한 조합에 들어가면 실제로 나올 수 없는 조합이 된다.

    NOTE: **무작위 조합은 검색 분포가 아니다.** 실제 검색은 질문과 가까운 청크를 고르고, 그게
          긴 청크 쪽으로 치우칠 수 있다. 그 치우침을 모르는 채로 판정하지 않도록 최악 조합
          (`worst_set`)을 같이 낸다 — 최악 조합이 배정 안이면 치우침이 어느 쪽이든 판정이
          뒤집히지 않는다.

    Args:
        rows: `chunk_rows`의 결과. `note`에 `contentId=`가 있어야 한다.
        max_items: 한 요청에 실리는 근거 항목 수 (`recommend_max_items`).
        draws: 무작위 조합 수.
        seed: 추출 시드. 재실행이 같은 조합을 보게 고정한다.

    Raises:
        ValueError: 서로 다른 콘텐츠가 `max_items`건보다 적어 조합을 만들 수 없다.
    """
    content_ids = [row.note.removeprefix("contentId=") for row in rows]
    tokens = [row.local_tokens for row in rows]
    if len(set(content_ids)) < max_items:
        raise ValueError(f"콘텐츠가 {max_items}건보다 적어 근거 조합을 만들 수 없다")

    rng = random.Random(seed)
    set_totals: list[int] = []
    while len(set_totals) < draws:
        picked = rng.sample(range(len(rows)), max_items)
        if len({content_ids[index] for index in picked}) < max_items:
            # 같은 콘텐츠가 둘 — 검색이 만들 수 없는 조합이라 버리고 다시 뽑는다.
            continue
        set_totals.append(sum(tokens[index] for index in picked))

    longest: dict[str, int] = {}
    for index, content_id in enumerate(content_ids):
        if content_id not in longest or tokens[index] > tokens[longest[content_id]]:
            longest[content_id] = index
    worst = sorted(longest.values(), key=lambda index: tokens[index], reverse=True)[:max_items]

    return EvidenceShare(
        item_quantiles=_quantiles(tokens),
        set_quantiles=_quantiles(set_totals),
        worst_set=sum(tokens[index] for index in worst),
        worst_set_ids=tuple(rows[index].sample_id for index in worst),
    )


def _quantiles(values: list[int]) -> dict[str, int]:
    """`p50` · `p95` · `p99` · `max`를 냅니다 — 분위 방식은 `inclusive`(표본 양 끝 포함)입니다."""
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {
        "p50": round(cuts[49]),
        "p95": round(cuts[94]),
        "p99": round(cuts[98]),
        "max": max(values),
    }


# ---- 무호출 구간 ----


def local_breakdowns(
    queries: list[str],
    overviews: list[tuple[str, str]],
    *,
    max_items: int,
    prompt_samples: int,
) -> list[tuple[str, PromptBreakdown]]:
    """대표 프롬프트를 **로컬 추정기로** 분해합니다 — 호출 0건입니다."""
    counter = CharacterClassCounter()
    results: list[tuple[str, PromptBreakdown]] = []
    for index in range(prompt_samples):
        query = queries[index % len(queries)]
        documents = as_documents(overviews[index * max_items :], count=max_items)
        results.append((f"prompt{index + 1}", decompose_prompt(query, documents, counter=counter)))
    return results


def replay_calibration(
    csv_path: Path,
    queries: list[str],
    *,
    max_items: int,
    prompt_version: str = PROMPT_VERSION,
) -> tuple[list[SampleRow], int]:
    """#207이 받아 둔 `input_tokens`와 로컬 추정치를 대조합니다 — **호출 0건**입니다.

    그 회차의 프롬프트는 `DEFAULT_FIXTURES` 5건 + 질의 한 줄로 결정론적으로 조립됐으므로,
    `query_index`만 있으면 같은 문자열을 되살릴 수 있다. 프로바이더가 보고한 값을 다시 사 올
    필요가 없는 이유다.

    BUSINESS: **재조립은 현재 템플릿으로만 할 수 있다.** 그래서 CSV 행의 `prompt_version`이
              현재 버전과 다르면 그 행은 **다른 프롬프트끼리의 비교**가 되어 제외한다(#382).
              #199가 `p1` → `p2`로 바꾼 뒤 이 오차가 +1.1%에서 −7.1%로 옮겨간 것이 추정기
              탓처럼 보였던 사건이다. 과거 템플릿을 코드에 보관해 재현하지는 않는다 —
              오차표 하나를 위해 템플릿 두 벌을 유지하는 비용이 더 크다.

    Args:
        csv_path: #207의 원본 CSV. 없으면 빈 목록을 돌려준다.
        queries: 그 회차와 같은 질의 세트.
        max_items: 그 회차가 근거로 실은 항목 수.
        prompt_version: 재조립에 쓰는 템플릿의 버전. 테스트가 불일치를 만들 때만 바꾼다.

    Returns:
        (재조립 행, 버전 불일치로 제외한 행 수). 실패 행(429 등)은 `input_tokens`가 비어
        있어 어느 쪽에도 세지 않는다.
    """
    if not csv_path.exists():
        return [], 0

    counter = CharacterClassCounter()
    rows: list[SampleRow] = []
    mismatched = 0
    with csv_path.open(encoding="utf-8", newline="") as handle:
        for record in csv.DictReader(handle):
            if record["outcome"] != "success" or not record["input_tokens"]:
                continue
            if record["prompt_version"] != prompt_version:
                mismatched += 1
                continue
            query = queries[int(record["query_index"]) % len(queries)]
            breakdown = decompose_prompt(query, DEFAULT_FIXTURES[:max_items], counter=counter)
            rows.append(
                SampleRow(
                    kind="replay",
                    sample_id=f"seq{record['seq']}",
                    chars=breakdown.whole_chars,
                    korean_chars=sum(c.korean_chars for c in breakdown.components),
                    local_tokens=breakdown.whole_tokens,
                    provider_tokens=int(record["input_tokens"]),
                    note=f"model={record['model']} prompt={record['prompt_version']}",
                )
            )
    return rows, mismatched


# ---- 실호출 구간 ----


async def measure_with_provider(
    counter: GeminiTokenCounter,
    queries: list[str],
    overviews: list[tuple[str, str]],
    *,
    budget: CallBudget,
    max_items: int,
    prompt_samples: int,
) -> list[SampleRow]:
    """상한 안에서 프로바이더에게 토큰 수를 물어봅니다.

    **분해를 먼저 태운다.** 상한이 중간에 닿으면 밀도 표본이 줄 뿐이지만, 순서를 뒤집으면
    계약 4절 표와 맞댈 분해 자체가 없는 회차가 나올 수 있다.

    Args:
        counter: 프로바이더 토큰 카운터.
        queries: 질의 세트.
        overviews: 밀도 표본. 앞에서부터 근거로도 쓰이고 밀도 표본으로도 쓰인다.
        budget: 이번 실행의 호출 상한. 소진되면 그 지점에서 멈춘다.
        max_items: 프롬프트에 실을 근거 항목 수.
        prompt_samples: 분해할 대표 프롬프트 수.

    Returns:
        `component` · `overview` 행. 상한 소진으로 못 잰 표본은 아예 들어가지 않는다.
    """
    local = CharacterClassCounter()
    rows: list[SampleRow] = []

    for index in range(prompt_samples):
        query = queries[index % len(queries)]
        documents = as_documents(overviews[index * max_items :], count=max_items)
        breakdown = decompose_prompt(query, documents, counter=local)
        texts = _component_texts(query, documents)

        for component in (*breakdown.components, _whole(breakdown)):
            text = texts[component.name]
            measured = await _count(counter, text, budget=budget)
            if measured is None:
                print("[token] 상한 소진 — 분해를 중단한다", file=sys.stderr)
                return rows
            rows.append(
                SampleRow(
                    kind="component",
                    sample_id=f"prompt{index + 1}/{component.name}",
                    chars=component.chars,
                    korean_chars=component.korean_chars,
                    local_tokens=component.tokens,
                    provider_tokens=measured,
                )
            )

    # BUSINESS: 계약 4절의 "상한을 다시 볼 조건"을 판정하는 **단 하나의 표본**이다. 밀도
    #           표본보다 먼저 재는 이유는, 상한이 중간에 닿아 이 행이 빠지면 회차 전체가
    #           그 판정을 못 하게 되기 때문이다.
    ceiling = ceiling_query(queries)
    measured = await _count(counter, ceiling, budget=budget)
    if measured is not None:
        korean, _ = count_characters(ceiling)
        rows.append(
            SampleRow(
                kind="query_ceiling",
                sample_id=f"{MAX_QUERY_LENGTH}chars",
                chars=len(ceiling),
                korean_chars=korean,
                local_tokens=local.count(ceiling),
                provider_tokens=measured,
                note="contracts/recommend-api.md 4절 maxQueryLength",
            )
        )

    # 남은 상한은 전부 밀도 표본에 쓴다. 분해에 쓴 본문과 겹치지 않게 뒤에서부터 뽑는다.
    for content_id, overview in overviews[prompt_samples * max_items :]:
        measured = await _count(counter, overview, budget=budget)
        if measured is None:
            break
        korean, _ = count_characters(overview)
        rows.append(
            SampleRow(
                kind="overview",
                sample_id=content_id,
                chars=len(overview),
                korean_chars=korean,
                local_tokens=local.count(overview),
                provider_tokens=measured,
            )
        )

    return rows


async def _count(counter: GeminiTokenCounter, text: str, *, budget: CallBudget) -> int | None:
    """토큰 수를 한 건 받습니다. **상한이 닿으면 `None`** — 예외로 루프를 끊지 않습니다."""
    try:
        return await counter.count(text, budget=budget)
    except CallBudgetExceeded:
        return None
    except LLMCallError as exc:
        print(f"[token] 실패({exc.outcome.value}): {exc}", file=sys.stderr)
        return None


def _component_texts(query: str, documents: tuple[RetrievedDocument, ...]) -> dict[str, str]:
    """구성 요소 이름 -> 원문. 분해 결과에는 문자 수만 남아 실호출에 쓸 원문이 필요하다.

    이름은 `decompose_prompt`가 붙인 것과 **같아야 한다** — 갈리면 실측 행이 자기 구성 요소의
    로컬 추정치와 다른 줄에 붙는다.
    """
    evidence = format_evidence(documents)
    texts = {
        "instruction": instruction_text(),
        "query": query,
        "whole": RECOMMENDATION_PROMPT.format(evidence=evidence, query=query),
    }
    for index, text in enumerate(evidence.split("\n\n"), start=1):
        texts[f"evidence[{index}]"] = text
    return texts


def _whole(breakdown: PromptBreakdown) -> PromptComponent:
    """통짜 프롬프트를 구성 요소 한 줄처럼 다룹니다 — 분해 합과 나란히 놓기 위해서입니다."""
    return PromptComponent(
        name="whole",
        chars=breakdown.whole_chars,
        korean_chars=sum(c.korean_chars for c in breakdown.components),
        tokens=breakdown.whole_tokens,
    )


# ---- 출력 ----


def write_csv(rows: list[SampleRow], path: Path) -> None:
    """원본 행을 CSV로 씁니다 — `_docs/reports/raw/`에 그대로 커밋할 파일입니다."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    "kind": row.kind,
                    "sample_id": row.sample_id,
                    "chars": row.chars,
                    "korean_chars": row.korean_chars,
                    "local_tokens": row.local_tokens,
                    "provider_tokens": "" if row.provider_tokens is None else row.provider_tokens,
                    "note": row.note,
                }
            )


def print_breakdown(label: str, breakdown: PromptBreakdown) -> None:
    """구성 요소별 분해를 계약 4절 표와 같은 축으로 찍습니다."""
    print(f"\n--- 분해 {label} (로컬 추정) ---")
    print(f"{'구성':22} {'자수':>7} {'한글':>7} {'토큰':>7}")
    for component in breakdown.components:
        print(
            f"{component.name:22} {component.chars:7d} "
            f"{component.korean_chars:7d} {component.tokens:7d}"
        )
    print(f"{'근거 합계':22} {'':>7} {'':>7} {breakdown.evidence_tokens:7d}")
    print(f"{'구성 요소 합':22} {'':>7} {'':>7} {breakdown.component_token_sum:7d}")
    print(f"{'통짜':22} {breakdown.whole_chars:7d} {'':>7} {breakdown.whole_tokens:7d}")


def print_density(rows: list[SampleRow]) -> None:
    """밀도와 오차를 집계해 찍습니다 — 리포트 본문에 그대로 옮길 값입니다."""
    measured = [row for row in rows if row.provider_tokens is not None]
    if not measured:
        print("\n[token] 프로바이더 실측 표본이 없다. 오차를 낼 수 없다.")
        return

    print("\n--- 추정 vs 실측 ---")
    for kind in ("component", "query_ceiling", "overview", "replay"):
        subset = [row for row in measured if row.kind == kind]
        if not subset:
            continue
        errors = [
            (row.local_tokens - (row.provider_tokens or 0)) / (row.provider_tokens or 1)
            for row in subset
        ]
        print(
            f"{kind:10} n={len(subset):4d}  "
            f"평균 오차 {statistics.fmean(errors) * 100:+6.1f}%  "
            f"최대 {max(errors, key=abs) * 100:+6.1f}%"
        )

    ceilings = [row for row in measured if row.kind == "query_ceiling"]
    if ceilings:
        tokens = ceilings[0].provider_tokens or 0
        verdict = (
            "초과 — 근거 청크나 항목 수를 먼저 줄인다"
            if tokens > CONTRACT_QUERY_TOKENS
            else "이내 — 상한 유지"
        )
        print(f"\n--- 계약 4절 판정: 질문 {MAX_QUERY_LENGTH}자의 토큰 몫 ---")
        print(f"실측           : {tokens}토큰 (로컬 추정 {ceilings[0].local_tokens})")
        print(f"계약 4절 몫    : {CONTRACT_QUERY_TOKENS}토큰")
        print(f"판정           : {verdict}")

    overviews = [row for row in measured if row.kind == "overview" and row.korean_chars > 0]
    if overviews:
        densities = [(row.provider_tokens or 0) / row.korean_chars for row in overviews]
        lengths = [row.chars for row in overviews]
        print("\n--- 한국어 토큰 밀도 (overview 본문) ---")
        print(f"표본           : {len(overviews)}건")
        print(f"본문 길이      : 평균 {round(statistics.fmean(lengths))}자 / 최대 {max(lengths)}자")
        print(f"한글 1자당 토큰: 평균 {statistics.fmean(densities):.3f}")
        print(f"                중앙값 {statistics.median(densities):.3f}")
        print(f"                최소 {min(densities):.3f} / 최대 {max(densities):.3f}")
        conservatism = ASSUMED_KOREAN_TOKENS_PER_CHAR / statistics.fmean(densities)
        print(f"계약 4절 가정값: {ASSUMED_KOREAN_TOKENS_PER_CHAR}")
        print(f"가정 대비      : {conservatism:.2f}배 보수적")


def print_evidence_share(share: EvidenceShare, *, chunk_count: int, max_items: int) -> None:
    """근거 몫 분포와 계약 4절 판정을 찍습니다 (#270) — 리포트에 그대로 옮길 값입니다."""
    item = share.item_quantiles
    path_p99 = item["p99"] * max_items
    print(f"\n--- 근거 몫 (적재 청크 {chunk_count}건 · 로컬 추정) ---")
    print(f"{'':16} {'p50':>6} {'p95':>6} {'p99':>6} {'최대':>6}")
    print(f"{'항목 1건':16} " + " ".join(f"{item[key]:6d}" for key in ("p50", "p95", "p99", "max")))
    print(
        f"{f'근거 {max_items}건 조합':16} "
        + " ".join(f"{share.set_quantiles[key]:6d}" for key in ("p50", "p95", "p99", "max"))
    )
    print(f"조합 표본       : {EVIDENCE_SET_DRAWS}건 (서로 다른 콘텐츠만)")
    print(f"항목 p99 × {max_items}   : {path_p99}  (#198과 같은 셈법)")
    print(f"최악 조합       : {share.worst_set}  ({', '.join(share.worst_set_ids)})")

    p99 = share.set_quantiles["p99"]
    if p99 > CONTRACT_EVIDENCE_TOKENS:
        verdict = "초과 — 배정이 아니라 근거 건수나 청크 상한 중 하나를 움직인다"
    elif share.worst_set > CONTRACT_EVIDENCE_TOKENS:
        verdict = "p99 이내 · 최악 조합 초과 — 배정 유지, 꼬리는 리포트에 남긴다"
    else:
        verdict = "이내 — 최악 조합까지 배정 안, 배정 유지"
    print(f"\n--- 계약 4절 판정: 근거 {max_items}건의 토큰 몫 ---")
    print(f"조합 p99       : {p99}토큰 · 최악 조합 {share.worst_set}토큰")
    print(f"계약 4절 몫    : {CONTRACT_EVIDENCE_TOKENS}토큰")
    print(f"판정           : {verdict}")


# ---- 진입점 ----


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="프롬프트 토큰 분해 · 한국어 밀도 실측 (#198)")
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help=f"실호출 모드의 호출 수. {MAX_CALLS_CEILING}을 넘길 수 없다",
    )
    parser.add_argument(
        "--no-llm",
        action="store_true",
        help="LLM을 한 번도 호출하지 않는다. 로컬 추정과 #207 CSV 재조립만 한다",
    )
    parser.add_argument(
        "--prompt-samples",
        type=int,
        default=DEFAULT_PROMPT_SAMPLES,
        help=f"분해할 대표 프롬프트 수 (기본 {DEFAULT_PROMPT_SAMPLES})",
    )
    parser.add_argument(
        "--evidence-source",
        choices=("overview", "chroma"),
        default="overview",
        help="근거 몫 표본. chroma면 적재된 rag_documents 전량을 로컬 추정기로 센다 (#270)",
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="표본 추출 시드")
    parser.add_argument("--data-dir", type=Path, default=_DEFAULT_DATA_DIR, help="수집본 디렉터리")
    parser.add_argument("--queries", type=Path, default=_DEFAULT_QUERIES, help="질의 세트 파일")
    parser.add_argument("--out", type=Path, default=None, help="원본 CSV 경로")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    # BUSINESS: 상한을 주지 않으면 실행되지 않는다(#198 완료 조건 3번). 기본값을 두지 않는
    #           이유는, 기본값이 있으면 "상한을 의식하지 않고 돌리는 것"이 가능해지기 때문이다.
    if args.no_llm == (args.max_calls is not None):
        print(
            "--max-calls 와 --no-llm 중 **정확히 하나**를 지정해야 한다.\n"
            f"  무호출: --no-llm          (0콜 · 0원)\n"
            f"  실호출: --max-calls N     (1 이상 {MAX_CALLS_CEILING} 이하)",
            file=sys.stderr,
        )
        return 2
    if args.max_calls is not None and not 1 <= args.max_calls <= MAX_CALLS_CEILING:
        print(
            f"--max-calls 는 1 이상 {MAX_CALLS_CEILING} 이하여야 한다 (받은 값: {args.max_calls})",
            file=sys.stderr,
        )
        return 2
    if args.prompt_samples < 1:
        print("--prompt-samples 는 1 이상이어야 한다", file=sys.stderr)
        return 2

    settings = get_settings()
    max_items = settings.recommend_max_items

    queries = load_queries(args.queries)
    overviews = load_overviews(args.data_dir)
    random.Random(args.seed).shuffle(overviews)
    print(
        f"[token] overview 보유 {len(overviews)}건 · 질의 {len(queries)}개 · "
        f"근거 {max_items}건 · prompt={PROMPT_VERSION}"
    )

    rows: list[SampleRow] = []

    for label, breakdown in local_breakdowns(
        queries, overviews, max_items=max_items, prompt_samples=args.prompt_samples
    ):
        print_breakdown(label, breakdown)

    replayed, mismatched = replay_calibration(_CALIBRATION_CSV, queries, max_items=max_items)
    rows.extend(replayed)
    print(f"\n[token] #207 CSV 재조립 {len(replayed)}건 (호출 0)")
    if mismatched:
        print(
            f"[token] 프롬프트 버전 불일치로 제외 {mismatched}건 "
            f"(CSV prompt != 현재 {PROMPT_VERSION}, 다른 프롬프트끼리는 대조하지 않는다)"
        )

    if args.max_calls is not None:
        if settings.gemini_api_key is None:
            print("GEMINI_API_KEY 가 없다. `.env`에 키를 넣고 다시 돌린다", file=sys.stderr)
            return 2
        counter = GeminiTokenCounter(
            api_key=settings.gemini_api_key.get_secret_value(),
            model=settings.llm_gemini_model,
        )
        budget = CallBudget(max_calls=args.max_calls)
        print(f"[token] 실호출 모드 — model={counter.model} 상한 {args.max_calls}콜")
        rows.extend(
            asyncio.run(
                measure_with_provider(
                    counter,
                    queries,
                    overviews,
                    budget=budget,
                    max_items=max_items,
                    prompt_samples=args.prompt_samples,
                )
            )
        )
        print(f"[token] 실제 호출 {budget.used}/{budget.max_calls}콜")
    else:
        print("[token] 무호출 모드 — 실제 호출 0콜")

    share: EvidenceShare | None = None
    if args.evidence_source == "chroma":
        chunks = load_ingested_chunks(get_rag_documents())
        chunked = chunk_rows(chunks, CharacterClassCounter())
        rows.extend(chunked)
        share = evidence_share(
            chunked, max_items=max_items, draws=EVIDENCE_SET_DRAWS, seed=args.seed
        )
        print(f"\n[token] 적재 청크 {len(chunked)}건을 근거 항목으로 셌다 (호출 0)")

    out_path = args.out or (
        _DEFAULT_OUT_DIR / f"{datetime.now().strftime('%y%m%d')}-token-density.csv"
    )
    write_csv(rows, out_path)
    print(f"\n[token] 원본 CSV: {out_path} ({len(rows)}행)")
    print_density(rows)
    if share is not None:
        print_evidence_share(share, chunk_count=len(chunks), max_items=max_items)
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#385).
    # 요약 출력이 CSV 쓰기보다 앞이라, 여기서 죽으면 결과가 통째로 사라진다.
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
