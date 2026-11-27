"""
이 모듈은 청킹 규칙(#135)이 **응답에 그대로 나갈 텍스트를 어디서 자르는지**를 고정합니다.

대상: batch.chunk(문장 경계 분할 · 메타데이터 보존 · 산출물 분리)
워크플로우 단계: 정제(#55) -> [청킹 계층 검증] -> 임베딩·적재(#136)

NOTE: 길이 상한 단언이 문자 기준입니다. 토큰 기준 대조는 실제 토크나이저가 있어야 하므로
      `-m model`로 갈라 뒀습니다(CONVENTIONS.md 6절) — 기본 `pytest`가 모델 470 MB를
      내려받으면 네트워크 없는 환경에서 통째로 실패합니다.

NOTE: **청크 수 자체는 여기서 단언하지 않습니다.** 수집 진척에 따라 매일 바뀌는 값이고,
      증빙은 `_docs/reports/raw/260917-chunking.md`와 `stats.json`입니다.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from batch.chunk import (
    CHUNK_STATS_NAME,
    CULTURE_CHUNK_NAME,
    MAX_CHUNK_CHARS,
    OVERLAP_CHARS,
    TOUR_CHUNK_NAME,
    chunk_corpus,
    chunk_records,
    split_text,
)
from batch.refine import CULTURE_OUTPUT_NAME, TOUR_OUTPUT_NAME, write_jsonl


def _tour_record(description: str, **overrides: object) -> dict:
    record = {
        "contentId": "1001011",
        "contentType": "TOURIST_SPOT",
        "title": "전혁림미술관",
        "description": description,
        "address": "경상남도 통영시 중앙로 27 (도천동)",
        "sido": "경상남도",
        "category": "관광지",
        "eventPeriod": None,
    }
    record.update(overrides)
    return record


def _sentences(count: int, *, length: int = 60) -> str:
    """길이가 고정된 문장 `count`개를 한 문단으로 잇습니다."""
    return " ".join("가" * (length - 1) + "." for _ in range(count))


# ---- 분할 규칙 ----


def test_short_text_is_not_split() -> None:
    """상한 안의 텍스트는 자르지 않는다. 짧은 문서는 청크 하나다."""
    text = "통영 출신 화가의 작품을 볼 수 있는 미술관이다."

    assert split_text(text) == [text]


def test_no_chunk_exceeds_max_chars() -> None:
    """어떤 청크도 문자 상한을 넘지 않는다 — `maxSequenceLength` 512와의 정합이 이 단언이다."""
    chunks = split_text(_sentences(40))

    assert chunks
    assert all(len(chunk) <= MAX_CHUNK_CHARS for chunk in chunks)


def test_splits_on_sentence_boundary() -> None:
    """문장 중간에서 끊지 않는다. 청크 경계가 곧 응답 `description`의 경계다."""
    chunks = split_text(_sentences(20))

    assert len(chunks) > 1
    assert all(chunk.endswith(".") for chunk in chunks)


def test_long_sentence_is_hard_split() -> None:
    """상한보다 긴 문장 하나는 공백에서 끊는다. 이때만 문장 중간에서 잘린다."""
    word = "가" * 30
    chunks = split_text(" ".join(word for _ in range(40)))

    assert all(len(chunk) <= MAX_CHUNK_CHARS for chunk in chunks)
    assert all(word in chunk for chunk in chunks)


def test_sentence_without_whitespace_is_cut_at_limit() -> None:
    """공백도 문장부호도 없는 긴 덩어리는 상한에서 그냥 자른다. 무한 루프가 아니라 잘림이다."""
    chunks = split_text("가" * (MAX_CHUNK_CHARS * 2 + 7))

    assert len(chunks) == 3
    assert all(len(chunk) <= MAX_CHUNK_CHARS for chunk in chunks)


def test_chunks_overlap_on_whole_sentences() -> None:
    """앞 청크의 꼬리 문장이 다음 청크 머리에 겹친다. 조각난 문장은 겹치지 않는다."""
    chunks = split_text(_sentences(20))

    tail = chunks[0].split(" ")[-1]
    assert chunks[1].startswith(tail)
    assert len(tail) <= OVERLAP_CHARS


def test_overlap_is_skipped_when_it_leaves_no_room() -> None:
    """겹치기가 자리를 다 먹으면 포기한다 — 같은 청크를 무한히 닫는 자리를 막는다."""
    long_sentence = "나" * (MAX_CHUNK_CHARS - 6) + "."
    chunks = split_text("짧은 문장이다. " + long_sentence + " 끝 문장이다.")

    assert all(len(chunk) <= MAX_CHUNK_CHARS for chunk in chunks)
    # 긴 문장이 겹친 꼬리에 밀려 다시 쪼개지지 않고, 제 청크를 통째로 차지한다.
    assert chunks == ["짧은 문장이다.", long_sentence, "끝 문장이다."]


def test_empty_description_yields_no_chunk() -> None:
    """빈 텍스트는 청크를 만들지 않는다. 벡터로 만들 것이 없다."""
    assert split_text("   ") == []


# ---- 레코드 변환 ----


def test_metadata_matches_item_minimum_set() -> None:
    """청크 메타데이터는 `recommend-api.md` 6절 `Item`의 최소 집합에 필터용 `sido`를 더한 것이다."""
    chunks, _ = chunk_records([_tour_record("한 문장짜리 설명이다.")])

    chunk = chunks[0]
    assert chunk["contentId"] == "1001011"
    assert chunk["contentType"] == "TOURIST_SPOT"
    assert chunk["title"] == "전혁림미술관"
    assert chunk["address"] == "경상남도 통영시 중앙로 27 (도천동)"
    assert chunk["eventPeriod"] is None
    assert chunk["text"] == "한 문장짜리 설명이다."
    # `sido`는 응답으로 나가지 않고 지역 필터만 읽는다(#272). `category`는 거를 질의가 없다.
    assert chunk["sido"] == "경상남도"
    assert "category" not in chunk


def test_chunks_regroup_by_content_id() -> None:
    """한 콘텐츠가 여러 청크로 갈려도 `contentId`로 되묶인다 — 항목 5건은 콘텐츠 5건이다."""
    records = [
        _tour_record(_sentences(20), contentId="A"),
        _tour_record(_sentences(20), contentId="B"),
    ]

    chunks, stats = chunk_records(records)

    assert len({chunk["contentId"] for chunk in chunks}) == 2
    assert len(chunks) > 2
    assert stats.input_documents == 2
    assert stats.output_chunks == len(chunks)


def test_chunk_id_is_unique_and_ordered() -> None:
    """`chunkId`는 `contentId#순번`이고, 순번이 원문 순서를 유지한다."""
    chunks, _ = chunk_records([_tour_record(_sentences(20))])

    assert [chunk["chunkId"] for chunk in chunks] == [
        f"1001011#{index}" for index in range(len(chunks))
    ]
    assert all(chunk["chunkCount"] == len(chunks) for chunk in chunks)


def test_event_period_is_preserved() -> None:
    """행사 기간은 청크에 그대로 실린다. 응답 항목이 그대로 쓰는 값이다."""
    period = {"startDate": "2026-09-01", "endDate": "2026-12-31"}
    record = _tour_record(
        "서울 종로구에서 열리는 연극이다.",
        contentId="culture:393376",
        contentType="CULTURAL_EVENT",
        eventPeriod=period,
    )

    chunks, _ = chunk_records([record])

    assert chunks[0]["eventPeriod"] == period


# ---- 산출물 ----


def test_chunk_corpus_writes_beside_refined(tmp_path: Path) -> None:
    """청크는 정제본을 덮어쓰지 않고 다른 디렉터리에 나간다."""
    refined = tmp_path / "refined"
    output = tmp_path / "chunks"
    write_jsonl(refined / TOUR_OUTPUT_NAME, [_tour_record("한 문장짜리 설명이다.")])
    write_jsonl(refined / CULTURE_OUTPUT_NAME, [])

    result = chunk_corpus(refined_dir=refined, output_dir=output)

    assert result.total_chunks == 1
    assert (output / TOUR_CHUNK_NAME).exists()
    assert (output / CULTURE_CHUNK_NAME).exists()
    # 정제본은 그대로다 — 규칙이 바뀌면 청킹만 다시 돈다.
    assert len((refined / TOUR_OUTPUT_NAME).read_text(encoding="utf-8").splitlines()) == 1


def test_chunk_corpus_rewrites_instead_of_appending(tmp_path: Path) -> None:
    """재실행하면 통째로 다시 쓴다. 옛 규칙으로 만든 줄이 섞이지 않는다."""
    refined = tmp_path / "refined"
    output = tmp_path / "chunks"
    write_jsonl(refined / TOUR_OUTPUT_NAME, [_tour_record("한 문장짜리 설명이다.")])
    write_jsonl(refined / CULTURE_OUTPUT_NAME, [])

    chunk_corpus(refined_dir=refined, output_dir=output)
    chunk_corpus(refined_dir=refined, output_dir=output)

    assert len((output / TOUR_CHUNK_NAME).read_text(encoding="utf-8").splitlines()) == 1


def test_stats_records_the_rule(tmp_path: Path) -> None:
    """`stats.json`이 적용된 규칙을 함께 남긴다 — 규칙 없이는 산출물을 재현할 수 없다."""
    refined = tmp_path / "refined"
    output = tmp_path / "chunks"
    write_jsonl(refined / TOUR_OUTPUT_NAME, [_tour_record(_sentences(20))])
    write_jsonl(refined / CULTURE_OUTPUT_NAME, [])

    chunk_corpus(refined_dir=refined, output_dir=output)

    stats = json.loads((output / CHUNK_STATS_NAME).read_text(encoding="utf-8"))
    assert stats["rule"]["maxChunkChars"] == MAX_CHUNK_CHARS
    assert stats["rule"]["overlapChars"] == OVERLAP_CHARS
    assert stats["totals"]["documents"] == 1
    assert stats["sources"]["tourist-spots"]["split_documents"] == 1


def test_missing_refined_corpus_raises(tmp_path: Path) -> None:
    """정제본이 없으면 빈 산출물을 쓰지 않고 멈춘다."""
    with pytest.raises(FileNotFoundError):
        chunk_corpus(refined_dir=tmp_path / "nowhere", output_dir=tmp_path / "chunks")


# ---- 실모델 대조 ----


@pytest.mark.model
@pytest.mark.skipif(
    os.getenv("RUN_LOCAL_EMBEDDING") != "1",
    reason="실제 토크나이저를 내려받는다. RUN_LOCAL_EMBEDDING=1 일 때만 돈다",
)
def test_max_chars_stays_within_max_sequence_length() -> None:
    """문자 상한 500자가 토큰 상한 512 안에 들어가는지 **실제 토크나이저로** 대조한다.

    이 단언이 `contracts/embedding.md` 1.1절의 근거다. 모델이나 토크나이저를 바꾸면
    여기가 먼저 깨진다 — 그때 문자 상한을 다시 잡는다.
    """
    from transformers import AutoTokenizer

    from app.config import get_settings
    from app.embedding import DOCUMENT_PREFIX

    settings = get_settings()
    tokenizer = AutoTokenizer.from_pretrained(
        settings.embedding_model, revision=settings.embedding_revision
    )

    # 한 글자가 한 토큰 이상으로 늘어나는 최악에 가까운 입력들. 실제 정제본은 이보다 덜 쪼개진다.
    worst_cases = [
        "가" * MAX_CHUNK_CHARS,
        "a " * (MAX_CHUNK_CHARS // 2),
        "※" * MAX_CHUNK_CHARS,
    ]
    for text in worst_cases:
        encoded = tokenizer(DOCUMENT_PREFIX + text)["input_ids"]
        assert len(encoded) <= 512, f"{len(encoded)} tokens for {text[:10]!r}"
