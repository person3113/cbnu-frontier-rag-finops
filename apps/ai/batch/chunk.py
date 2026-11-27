"""
이 모듈은 정제본을 **임베딩 입력 한 건 = 청크 한 줄**로 자릅니다.

상위(호출자): 사람 또는 스케줄러 — `python -m batch.chunk`
하위(협력 모듈): batch.refine(정제본 생산) · batch.state(원자적 쓰기)
워크플로우 단계: 수집(#53·#54·#56) -> 정제(#55) -> [청킹 = 문장 경계 분할] -> 임베딩·적재(#136)

BUSINESS: **청크 경계가 곧 사용자에게 보이는 텍스트 경계다.** `S-02`가 항목 상세를 원문
          그대로 싣게 했고(`contracts/recommend-api.md` 6절), 그 원문이 바로 검색된 청크다.
          문장 중간에서 자르면 응답 `items[].description`이 문장 중간에서 끊겨 나간다.
          그래서 길이보다 **문장 경계를 먼저** 본다.

NOTE: 길이 상한을 토큰이 아니라 **문자로 잰다.** 토큰으로 재려면 실제 토크나이저(모델 470 MB)가
      있어야 하는데, 그러면 매 PR 검증이 모델을 내려받고 네트워크 없는 환경에서 통째로
      실패한다(CONVENTIONS.md 6절). 문자 상한 500자는 토큰 상한 512를 **어떤 비율에서도**
      넘지 않는 값이고(`contracts/embedding.md` 1.1절), 실측 대조는 `-m model` 테스트가 한다.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

from app.config import Settings, get_settings
from batch.refine import (
    CULTURE_OUTPUT_NAME,
    STATS_OUTPUT_NAME,
    TOUR_OUTPUT_NAME,
    write_jsonl,
)
from batch.state import KST, write_json

# 청크 한 건의 문자 상한. `contracts/embedding.md` 1.1절이 근거다 — E5 토크나이저는
# 한 글자를 1토큰보다 많게 쪼개지 않으므로 500자는 프리픽스·특수토큰을 뺀 예산 508토큰
# 안에 항상 들어간다. 실측 최악 비율은 0.765토큰/자(2026-09-17, 관광지 800건 표본)다.
MAX_CHUNK_CHARS = 500

# 앞 청크의 꼬리를 다음 청크 머리에 겹쳐 싣는 문자 예산. **문장 단위로만 겹친다** —
# 잘린 문장을 겹쳐 실으면 그 조각이 그대로 응답 `description`으로 나갈 수 있다.
OVERLAP_CHARS = 100

# 청크 산출물 파일 이름. 소스별로 갈라 두는 이유는 정제본과 같다 — `description`의 성격이
# 다르고(`contracts/refined-corpus.md` 2절), 길이 분포도 다르다.
TOUR_CHUNK_NAME = TOUR_OUTPUT_NAME
CULTURE_CHUNK_NAME = CULTURE_OUTPUT_NAME
CHUNK_STATS_NAME = STATS_OUTPUT_NAME

# 문장 끝으로 인정하는 자리. 마침표·물음표·느낌표 뒤에 공백이 오는 경우만 센다 —
# 공백을 요구하지 않으면 `3.5킬로미터`나 `www.example.com`이 문장 경계가 된다.
# NOTE: 전각 마침표(`．`)가 들어 있는 건 실측이다. 관광지 `overview`에 그걸로 끝나는 문장이
#       섞여 있고, 빼 두면 그 문단이 통째로 한 문장이 돼 공백에서 잘린다.
_SENTENCE_BOUNDARY = re.compile(r"(?<=[.!?。！？．])\s+")

# 문단 경계. 정규화가 블록 태그를 줄바꿈으로 바꿔 놨으므로(`refined-corpus.md` 3절)
# 줄바꿈은 원문에 있던 문단 구분이다. 문장보다 먼저 자를 자리다.
_PARAGRAPH_BOUNDARY = re.compile(r"\n+")


@dataclass
class ChunkStats:
    """소스 하나의 청킹 결과. 그대로 `stats.json`에 실린다.

    Attributes:
        input_documents: 정제본에서 읽은 콘텐츠 건수.
        output_chunks: 만들어진 청크 수. **K-4는 이 값이 아니라 `input_documents`로 센다.**
        split_documents: 두 조각 이상으로 갈린 콘텐츠 건수.
        max_chunks_per_document: 한 콘텐츠가 갈린 최대 조각 수.
        chunk_length: 청크 길이 통계(자).
        chunks_per_document: 조각 수별 콘텐츠 건수.
    """

    input_documents: int = 0
    output_chunks: int = 0
    split_documents: int = 0
    max_chunks_per_document: int = 0
    chunk_length: dict[str, float] = field(default_factory=dict)
    chunks_per_document: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class ChunkResult:
    """청킹 1회 실행의 요약. 표준출력에 찍히고 `stats.json`으로도 남는다."""

    chunked_at: str
    tour: ChunkStats
    culture: ChunkStats
    output_dir: Path

    @property
    def total_documents(self) -> int:
        return self.tour.input_documents + self.culture.input_documents

    @property
    def total_chunks(self) -> int:
        return self.tour.output_chunks + self.culture.output_chunks


# ---- 분할 ----


def split_text(
    text: str, *, max_chars: int = MAX_CHUNK_CHARS, overlap: int = OVERLAP_CHARS
) -> list[str]:
    """텍스트를 상한 안의 조각들로 자릅니다 — 파이프라인의 청킹 단계 본체입니다.

    Args:
        text: 정제본의 `description`.
        max_chars: 조각 하나의 문자 상한.
        overlap: 앞 조각의 꼬리를 겹쳐 실을 문자 예산.

    Returns:
        조각 목록. 상한 안에 들어가는 짧은 텍스트는 자르지 않고 **한 조각 그대로** 돌려준다.

    NOTE: 자르는 순서가 문단 -> 문장 -> 공백이다. 마지막 공백 분할은 한 문장이 상한보다
          긴 예외를 위한 것이고(실측 최장 문장 이하지만 원본이 바뀌면 생긴다), 그때만
          문장 중간에서 끊긴다.
    """
    text = text.strip()
    if not text:
        return []
    if len(text) <= max_chars:
        return [text]

    chunks: list[str] = []
    current: list[str] = []
    current_len = 0

    for sentence in _sentences(text, max_chars=max_chars):
        addition = len(sentence) + (1 if current else 0)
        if current and current_len + addition > max_chars:
            chunks.append(" ".join(current))
            current, current_len = _overlap_tail(
                current, overlap=overlap, room=max_chars - len(sentence)
            )
            addition = len(sentence) + (1 if current else 0)
        current.append(sentence)
        current_len += addition

    if current:
        chunks.append(" ".join(current))
    return chunks


def _sentences(text: str, *, max_chars: int) -> list[str]:
    """문단 -> 문장 순으로 쪼갠 조각들을 돌려줍니다. 상한보다 긴 문장은 공백에서 더 쪼갭니다."""
    pieces: list[str] = []
    for paragraph in _PARAGRAPH_BOUNDARY.split(text):
        for sentence in _SENTENCE_BOUNDARY.split(paragraph):
            sentence = sentence.strip()
            if not sentence:
                continue
            pieces.extend(
                [sentence] if len(sentence) <= max_chars else _hard_split(sentence, max_chars)
            )
    return pieces


def _hard_split(sentence: str, max_chars: int) -> list[str]:
    """상한보다 긴 문장 하나를 공백에서 끊습니다. 공백이 없으면 상한에서 그냥 자릅니다."""
    parts: list[str] = []
    rest = sentence
    while len(rest) > max_chars:
        cut = rest.rfind(" ", 0, max_chars + 1)
        if cut <= 0:
            cut = max_chars
        parts.append(rest[:cut].strip())
        rest = rest[cut:].strip()
    if rest:
        parts.append(rest)
    return parts


def _overlap_tail(sentences: list[str], *, overlap: int, room: int) -> tuple[list[str], int]:
    """방금 닫은 조각의 꼬리 문장들을 다음 조각의 머리로 넘깁니다.

    Args:
        sentences: 방금 닫은 조각을 이루던 문장들.
        overlap: 겹쳐 실을 문자 예산.
        room: 다음 문장을 넣고도 남는 자리. 이걸 넘으면 겹치기를 포기한다.

    Returns:
        (넘길 문장들, 그 길이).

    NOTE: `room`을 보는 이유는 **무한 루프 방지**다. 겹친 꼬리가 자리를 다 먹으면 다음
          문장이 영원히 안 들어가고 같은 조각을 계속 닫게 된다.
    """
    budget = min(overlap, max(room, 0))
    tail: list[str] = []
    length = 0
    for sentence in reversed(sentences):
        addition = len(sentence) + (1 if tail else 0)
        if length + addition > budget:
            break
        tail.insert(0, sentence)
        length += addition
    return tail, length


# ---- 레코드 변환 ----


def chunk_records(records: list[dict]) -> tuple[list[dict], ChunkStats]:
    """정제본 레코드들을 청크 레코드로 펼칩니다.

    Args:
        records: 정제본 JSONL 한 파일치.

    Returns:
        (청크 레코드 목록, 통계).

    NOTE: 메타데이터는 `contracts/recommend-api.md` 6절 `Item`의 최소 집합에 **`sido` 하나를
          더한 것**이다. `sido`는 응답으로 나가지 않고 검색의 지역 필터(`where`)로만 쓴다(#272).
          `category`는 거를 질의가 없어 옮기지 않는다.
    """
    chunks: list[dict] = []
    per_document: Counter[int] = Counter()

    for record in records:
        texts = split_text(record["description"])
        if not texts:
            continue
        per_document[len(texts)] += 1
        content_id = record["contentId"]
        for index, text in enumerate(texts):
            chunks.append(
                {
                    "chunkId": f"{content_id}#{index}",
                    "contentId": content_id,
                    "chunkIndex": index,
                    "chunkCount": len(texts),
                    "contentType": record["contentType"],
                    "title": record["title"],
                    "text": text,
                    "address": record.get("address"),
                    "sido": record.get("sido"),
                    "eventPeriod": record.get("eventPeriod"),
                }
            )

    return chunks, _summarize(chunks, input_documents=len(records), per_document=per_document)


def _summarize(
    chunks: list[dict], *, input_documents: int, per_document: Counter[int]
) -> ChunkStats:
    """청크 목록에서 증빙 통계를 뽑습니다. 사람이 읽는 회차 문서가 이 값을 옮겨 적는다."""
    lengths = [len(chunk["text"]) for chunk in chunks]
    return ChunkStats(
        input_documents=input_documents,
        output_chunks=len(chunks),
        split_documents=sum(count for size, count in per_document.items() if size > 1),
        max_chunks_per_document=max(per_document, default=0),
        chunk_length=_length_stats(lengths),
        chunks_per_document={str(size): per_document[size] for size in sorted(per_document)},
    )


def _length_stats(lengths: list[int]) -> dict[str, float]:
    if not lengths:
        return {}
    return {
        "min": min(lengths),
        "median": round(statistics.median(lengths), 1),
        "mean": round(statistics.fmean(lengths), 1),
        "max": max(lengths),
    }


# ---- 입출력 ----


def read_jsonl(path: Path) -> list[dict]:
    """정제본 JSONL 한 파일을 읽습니다. 없으면 빈 목록입니다.

    NOTE: 없는 파일을 오류로 올리지 않는 이유는 문화행사 스냅샷이 없을 수 있어서다 —
          정제가 그 경우에도 빈 파일을 쓰지만, 정제를 한 번도 안 돌린 경우와 구분하는 일은
          `chunk_corpus`가 두 파일 다 비었을 때 한다.
    """
    if not path.exists():
        return []
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def chunk_corpus(*, refined_dir: Path, output_dir: Path) -> ChunkResult:
    """정제본을 읽어 청크 산출물과 통계를 새로 씁니다.

    **정제본을 덮어쓰지 않고 다른 디렉터리에 낸다.** 청크 규칙이 바뀌면 다시 도는 것이
    정상 경로이므로(#135 완료 조건), 이어붙이기를 하지 않고 통째로 다시 쓴다.

    Args:
        refined_dir: 정제본 디렉터리 (`data/refined`).
        output_dir: 청크가 나갈 디렉터리 (`data/chunks`).

    Returns:
        소스별 건수·조각 수·길이 통계를 담은 요약.

    Raises:
        FileNotFoundError: 정제본이 한 줄도 없다. 자를 것이 없으면 시작하지 않는다.
    """
    tour_records = read_jsonl(refined_dir / TOUR_OUTPUT_NAME)
    culture_records = read_jsonl(refined_dir / CULTURE_OUTPUT_NAME)
    if not tour_records and not culture_records:
        raise FileNotFoundError(
            f"정제본이 없다 ({refined_dir}). `python -m batch.refine`을 먼저 돌린다 (#55)."
        )

    tour_chunks, tour_stats = chunk_records(tour_records)
    culture_chunks, culture_stats = chunk_records(culture_records)

    write_jsonl(output_dir / TOUR_CHUNK_NAME, tour_chunks)
    write_jsonl(output_dir / CULTURE_CHUNK_NAME, culture_chunks)

    result = ChunkResult(
        chunked_at=datetime.now(KST).isoformat(timespec="seconds"),
        tour=tour_stats,
        culture=culture_stats,
        output_dir=output_dir,
    )
    write_json(output_dir / CHUNK_STATS_NAME, _stats_payload(result))
    return result


def _stats_payload(result: ChunkResult) -> dict:
    """`stats.json`의 내용. 회차 증빙 문서가 이 값을 그대로 옮겨 적는다."""
    return {
        "chunkedAt": result.chunked_at,
        "rule": {
            "maxChunkChars": MAX_CHUNK_CHARS,
            "overlapChars": OVERLAP_CHARS,
            "boundary": "paragraph>sentence>whitespace",
        },
        "totals": {
            "documents": result.total_documents,
            "chunks": result.total_chunks,
        },
        "sources": {
            "tourist-spots": asdict(result.tour),
            "cultural-events": asdict(result.culture),
        },
    }


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m batch.chunk",
        description="정제본을 임베딩 입력 청크로 자른다. 정제본은 건드리지 않는다.",
    )
    parser.add_argument("--refined-dir", type=Path, default=settings.refined_output_path)
    parser.add_argument("--output-dir", type=Path, default=settings.chunk_output_path)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI 진입점.

    Returns:
        종료 코드. 청크 수는 K-4 지표가 아니므로 **건수로 실패를 내지 않는다** —
        K-4는 정제본 건수(`batch.refine`)로 센다.
    """
    settings = get_settings()
    args = _parse_args(argv, settings)

    result = chunk_corpus(refined_dir=args.refined_dir, output_dir=args.output_dir)

    print(
        f"documents={result.total_documents} chunks={result.total_chunks} "
        f"max_chars={MAX_CHUNK_CHARS} overlap={OVERLAP_CHARS} out={result.output_dir}"
    )
    print(
        f"tour_split={result.tour.split_documents}/{result.tour.input_documents} "
        f"culture_split={result.culture.split_documents}/{result.culture.input_documents}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
