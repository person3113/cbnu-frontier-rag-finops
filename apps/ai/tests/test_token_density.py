"""
이 모듈은 토큰 계측 하네스의 **분해 정확성과 호출 상한 집행**을 테스트로 고정합니다 (#198).

대상: app/rag/tokens.py · app/rag/prompt.py의 분해 함수 · scripts/measure/token_density.py
워크플로우 단계: [계측 하네스 검증] -> 측정 회차 실행 -> 리포트 · 계약 4절 갱신

BUSINESS: **상한 없이 도는 측정 스크립트를 만들지 않는다**(`AGENTS.md` 3절). 그 조항이
          지켜지는지는 코드를 읽어서가 아니라 **인자를 주지 않고 돌려 봐서** 확인해야 한다 —
          기본값이 조용히 생기는 순간 조항은 주석으로만 남는다.

BUSINESS: **무호출 모드가 실제로 0콜인지도 테스트가 본다.** "LLM을 호출하지 않는다"를
          사람이 눈으로 확인하는 방식으로 두면, 나중에 누가 분해 경로에 실측을 한 줄
          끼워도 아무도 모른다. 여기서는 카운터를 터지는 것으로 갈아 끼워 확인한다.
"""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

from app.api.schemas import MAX_QUERY_LENGTH
from app.rag.fixtures import DEFAULT_FIXTURES
from app.rag.prompt import RECOMMENDATION_PROMPT, decompose_prompt, format_evidence
from app.rag.tokens import (
    ASSUMED_KOREAN_TOKENS_PER_CHAR,
    CharacterClassCounter,
    count_characters,
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "measure" / "token_density.py"


def _load_script():
    """측정 스크립트를 모듈로 올립니다 — `scripts/`는 패키지가 아니라 import 경로가 없습니다."""
    spec = importlib.util.spec_from_file_location("token_density", _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def script():
    return _load_script()


@pytest.fixture
def data_dir(tmp_path) -> Path:
    """`overview` 수집본을 대신할 최소 샤드를 만듭니다.

    실제 수집본(`data/raw/`)은 **저장소에 커밋되지 않는다**(`.gitignore`). 그것에 기대면
    수집본을 가진 로컬에서만 통과하고 CI에서는 통째로 실패한다 — 무호출 모드가 0콜인지는
    표본의 내용과 무관하므로, 여기서는 형태만 맞는 샤드를 만들어 준다.
    """
    shard = tmp_path / "shards"
    shard.mkdir()
    (shard / "detail-000000.json").write_text(
        json.dumps(
            {
                "items": [
                    {
                        "contentid": f"9{index:05d}",
                        "overview": (
                            f"표본 {index}번 항목의 상세 설명이다. 실내 전시와 체험 공간이 "
                            "있어 날씨와 무관하게 관람할 수 있고 주차 공간이 넓다."
                        ),
                    }
                    for index in range(12)
                ]
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return shard


# ---- 로컬 추정기 ----


def test_character_classes_partition_the_text() -> None:
    """한글 수와 나머지 수의 합이 전체 길이다 — 밀도의 분모가 새지 않는다."""
    text = "대전 국립중앙과학관 (Daejeon) 481"
    korean, other = count_characters(text)

    assert korean + other == len(text)
    assert korean == len("대전국립중앙과학관")


def test_counter_accepts_the_contract_assumption_as_a_coefficient() -> None:
    """계약 4절의 가정값으로도 셀 수 있다 — **가정과 실측을 같은 코드로** 재기 위해서다."""
    text = "가" * 100
    assumed = CharacterClassCounter(korean_tokens_per_char=ASSUMED_KOREAN_TOKENS_PER_CHAR)

    assert assumed.count(text) == 150
    # 실측 계수가 가정값보다 작다는 것이 #198의 결론이다. 뒤집히면 리포트가 낡았다는 뜻이다.
    assert CharacterClassCounter().count(text) < assumed.count(text)


def test_empty_text_costs_nothing() -> None:
    assert CharacterClassCounter().count("") == 0


# ---- 프롬프트 분해 ----


def test_breakdown_covers_every_evidence_item() -> None:
    """근거 항목 수만큼 행이 나온다 — 계약 4절의 `근거 항목 5건`과 1:1로 맞댈 수 있어야 한다."""
    breakdown = decompose_prompt(
        "대전 실내 여행지", DEFAULT_FIXTURES[:5], counter=CharacterClassCounter()
    )

    assert len(breakdown.evidence_items) == 5
    assert breakdown.evidence_tokens == sum(item.tokens for item in breakdown.evidence_items)


def test_breakdown_chars_account_for_the_whole_prompt() -> None:
    """구성 요소의 자수 합이 통짜 프롬프트의 자수와 같다.

    분해가 프롬프트의 일부를 빠뜨리면 "지시문이 300토큰이 아니다" 같은 결론이 빠뜨린 몫
    때문에 나온 것인지 알 수 없다. 자수는 토크나이저와 무관하게 정확히 맞아야 한다.
    """
    query = "대전 실내 여행지"
    documents = DEFAULT_FIXTURES[:5]
    breakdown = decompose_prompt(query, documents, counter=CharacterClassCounter())

    # 근거 항목 사이의 구분자(빈 줄)는 어느 구성 요소에도 속하지 않는다. 항목 수 - 1개다.
    separators = 2 * (len(documents) - 1)
    assert sum(c.chars for c in breakdown.components) + separators == breakdown.whole_chars


def test_breakdown_uses_the_live_template() -> None:
    """지시문은 템플릿에서 뽑아낸 것이지 복사본이 아니다."""
    breakdown = decompose_prompt("질문", DEFAULT_FIXTURES[:1], counter=CharacterClassCounter())
    evidence = format_evidence(DEFAULT_FIXTURES[:1])

    assert breakdown.instruction.chars == len(RECOMMENDATION_PROMPT.format(evidence="", query=""))
    assert breakdown.whole_chars == len(
        RECOMMENDATION_PROMPT.format(evidence=evidence, query="질문")
    )


# ---- 스크립트의 호출 상한 ----


def test_script_refuses_to_run_without_a_call_ceiling(script) -> None:
    """인자 없이 돌면 **실행되지 않는다.** 상한 없는 측정을 만들지 않는다는 조항의 집행 지점."""
    assert script.main([]) == 2


def test_script_refuses_both_modes_at_once(script) -> None:
    """`--no-llm`과 `--max-calls`를 같이 주면 거부한다 — 어느 쪽으로 돌았는지 남지 않는다."""
    assert script.main(["--no-llm", "--max-calls", "10"]) == 2


def test_script_refuses_a_ceiling_above_the_hard_limit(script) -> None:
    """인자로 하드 상한을 올릴 수 없다."""
    assert script.main(["--max-calls", str(script.MAX_CALLS_CEILING + 1)]) == 2
    assert script.main(["--max-calls", "0"]) == 2


def test_no_llm_mode_never_builds_a_provider(script, monkeypatch, tmp_path, data_dir) -> None:
    """무호출 모드는 프로바이더 카운터를 **생성조차 하지 않는다.**

    생성만 해도 SDK 클라이언트가 붙고, 그러면 "0콜"이 코드의 성질이 아니라 실행 경로의
    우연이 된다. 터지는 것으로 갈아 끼워 그 경로를 아예 밟지 않는지 본다.
    """

    def explode(*args, **kwargs):
        raise AssertionError("무호출 모드가 프로바이더를 만들었다")

    monkeypatch.setattr(script, "GeminiTokenCounter", explode)

    out = tmp_path / "token-density.csv"
    assert script.main(["--no-llm", "--out", str(out), "--data-dir", str(data_dir)]) == 0
    assert out.exists()


def test_no_llm_mode_writes_only_unmeasured_or_replayed_rows(script, tmp_path, data_dir) -> None:
    """무호출 모드의 CSV에는 이번 실행이 호출해서 받은 행이 없다.

    #207 CSV를 재조립한 `replay` 행은 `provider_tokens`를 갖지만 그것은 **과거 회차가**
    받아 둔 값이다. 이번 실행이 부른 `component` · `overview` 행은 하나도 없어야 한다.
    """
    import csv

    out = tmp_path / "token-density.csv"
    assert script.main(["--no-llm", "--out", str(out), "--data-dir", str(data_dir)]) == 0

    with out.open(encoding="utf-8", newline="") as handle:
        kinds = {row["kind"] for row in csv.DictReader(handle)}

    assert kinds <= {"replay"}


def _calibration_csv(path: Path, versions: list[str]) -> Path:
    """#207 CSV와 같은 열을 가진 최소 파일을 만듭니다 — 행마다 `prompt_version`만 다르게."""
    header = (
        "seq,started_at,provider,model,query_index,outcome,latency_ms,"
        "input_tokens,output_tokens,prompt_version,warmup\n"
    )
    lines = [
        f"{seq},2026-09-11T06:13:52+00:00,gemini,m,0,success,1000,500,100,{version},0\n"
        for seq, version in enumerate(versions, start=1)
    ]
    path.write_text(header + "".join(lines), encoding="utf-8")
    return path


def test_replay_skips_rows_from_another_prompt_version(script, tmp_path) -> None:
    """`replay`는 현재 템플릿과 **같은 버전으로 받은 행만** 재조립한다(#382).

    `p1`로 받은 토큰을 `p2` 템플릿 문자열의 추정치와 맞대면 추정기 오차가 아니라 프롬프트
    차이를 잰다. #199 이후 −7.1%로 나왔던 그 숫자가 다시 오차표에 섞이지 않는지 본다.
    """
    csv_path = _calibration_csv(tmp_path / "calibration.csv", ["p1", "p2", "p1"])

    rows, mismatched = script.replay_calibration(
        csv_path, ["서울 야경 명소"], max_items=5, prompt_version="p2"
    )

    assert [row.sample_id for row in rows] == ["seq2"]
    assert mismatched == 2


def test_ceiling_query_is_exactly_the_contract_limit(script) -> None:
    """계약 4절 판정에 쓰는 질문은 `maxQueryLength`와 **정확히 같은 길이**여야 한다.

    짧으면 판정이 느슨해지고, 길면 계약이 허용하지 않는 입력을 근거로 상한을 논하게 된다.
    """
    queries = script.load_queries(script._DEFAULT_QUERIES)

    assert len(script.ceiling_query(queries)) == MAX_QUERY_LENGTH


# ---- 적재 청크로 본 근거 몫 (#270) ----


class _FakeCollection:
    """`get(limit=, offset=)`만 흉내 내는 컬렉션 — 페이지 경계를 넘는지 보려고 둡니다."""

    def __init__(self, records: list[tuple[str, str, str]]) -> None:
        self._records = records
        self.calls = 0

    def get(self, *, limit: int, offset: int, include: list[str]) -> dict:
        self.calls += 1
        page = self._records[offset : offset + limit]
        return {
            "ids": [chunk_id for chunk_id, _, _ in page],
            "documents": [text for _, _, text in page],
            "metadatas": [
                {"contentId": content_id, "contentType": "TOURIST_SPOT", "title": "제목"}
                for _, content_id, _ in page
            ],
        }


def _records(count: int) -> list[tuple[str, str, str]]:
    """콘텐츠당 청크 2건씩. 뒤쪽 청크일수록 본문이 길어 최악 조합이 어느 쪽인지 정해진다.

    길이 간격을 5자로 두는 이유는 추정기의 반올림이다. 1자 간격이면 이웃 청크가 같은 토큰
    수로 떨어져, 동률일 때 먼저 온 청크를 대표로 두는 규칙과 섞여 기대가 흔들린다.
    """
    return [
        (f"{index // 2}#{index % 2}", str(index // 2), "가" * (10 + 5 * index))
        for index in range(count)
    ]


def test_ingested_chunks_are_read_across_pages(script, monkeypatch) -> None:
    """컬렉션을 페이지로 끝까지 읽는다 — 첫 페이지만 세면 분포가 앞쪽 콘텐츠로 치우친다."""
    monkeypatch.setattr(script, "_CHROMA_PAGE_SIZE", 3)
    collection = _FakeCollection(_records(7))

    chunks = script.load_ingested_chunks(collection)

    assert [chunk_id for chunk_id, _ in chunks] == [f"{i // 2}#{i % 2}" for i in range(7)]
    assert collection.calls == 4  # 3 + 3 + 1 + 빈 페이지


def test_chunk_row_counts_the_item_as_the_prompt_carries_it(script) -> None:
    """항목 몫은 본문만이 아니라 `번호. 제목` 줄까지 포함한다 — 프롬프트에 실리는 그대로다."""
    chunks = script.load_ingested_chunks(_FakeCollection(_records(1)))

    (row,) = script.chunk_rows(chunks, CharacterClassCounter())

    assert row.chars == len(format_evidence((chunks[0][1],)))
    assert row.provider_tokens is None


def test_evidence_sets_never_repeat_a_content(script) -> None:
    """최악 조합은 콘텐츠당 최장 청크 하나만 쓴다 — 검색이 콘텐츠당 하나만 싣기 때문이다."""
    chunks = script.load_ingested_chunks(_FakeCollection(_records(12)))
    rows = script.chunk_rows(chunks, CharacterClassCounter())

    share = script.evidence_share(rows, max_items=5, draws=200, seed=1)

    content_ids = [chunk_id.split("#")[0] for chunk_id in share.worst_set_ids]
    assert len(set(content_ids)) == 5
    assert all(chunk_id.endswith("#1") for chunk_id in share.worst_set_ids)
    assert share.set_quantiles["max"] <= share.worst_set


def test_evidence_share_refuses_too_few_contents(script) -> None:
    rows = script.chunk_rows(
        script.load_ingested_chunks(_FakeCollection(_records(4))), CharacterClassCounter()
    )

    with pytest.raises(ValueError):
        script.evidence_share(rows, max_items=5, draws=10, seed=1)


def test_chroma_source_stays_at_zero_calls(script, monkeypatch, tmp_path, data_dir) -> None:
    """`--evidence-source chroma`도 무호출이다 — 청크 행에 프로바이더 값이 없다."""
    import csv

    def explode(*args, **kwargs):
        raise AssertionError("무호출 모드가 프로바이더를 만들었다")

    monkeypatch.setattr(script, "GeminiTokenCounter", explode)
    monkeypatch.setattr(script, "get_rag_documents", lambda: _FakeCollection(_records(12)))

    out = tmp_path / "token-density.csv"
    argv = ["--no-llm", "--evidence-source", "chroma"]
    argv += ["--out", str(out), "--data-dir", str(data_dir)]
    assert script.main(argv) == 0

    with out.open(encoding="utf-8", newline="") as handle:
        chunk_rows = [row for row in csv.DictReader(handle) if row["kind"] == "chunk"]

    assert len(chunk_rows) == 12
    assert all(row["provider_tokens"] == "" for row in chunk_rows)
