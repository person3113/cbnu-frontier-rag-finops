"""
이 모듈은 오프라인 적재 파이프라인의 **1단계 후반(상세 수집)** 진입점입니다.

상위(호출자): 사람 또는 스케줄러 — `python -m batch.collect_tour_detail --max-calls 500`
하위(협력 모듈): batch.targets(대상·순서) · batch.tourapi(상세 1콜) · batch.state(진행 지점·한도)
워크플로우 단계: 목록 수집(#53) -> [상세 수집 = RAG 텍스트 확보] -> 정제(#55) -> 임베딩·적재(#26)

BUSINESS: `overview`는 목록 응답에 없다. **`S-01`이 임베딩할 대상과 `S-02`가 원문 그대로
          싣는 설명문이 전부 여기서 나오므로, 이 배치가 코어 플로우의 실질 게이트다.**
          1건당 1콜이라 개발계정 일 1,000콜에서 21,103건에 21일이 걸린다(ADR-016) —
          요구는 "빨리 받는다"가 아니라 **"며칠에 걸쳐 끊겼다 이어받아도 처음부터 다시
          돌지 않는다"**이고, 그 구조는 목록 수집(#53)에서 그대로 가져온다.

NOTE: 목록과 달리 진행률 출력이 있습니다. 21일짜리 작업이라 **도는 중에 어디쯤인지 보이지
      않으면 멈춘 것과 구분되지 않기 때문**입니다.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path

import httpx

from app.config import Settings, get_settings
from batch.collect_tour import DEFAULT_JOB as LIST_JOB
from batch.state import KST, DailyQuota, DetailCheckpoint, write_json
from batch.targets import RECOMMEND_CONTENT_TYPE_IDS, load_or_build
from batch.tourapi import TourApiClient

# 공통정보 조회. `overview`를 주는 유일한 오퍼레이션이다.
DEFAULT_ENDPOINT = "detailCommon2"
DEFAULT_JOB = "tour-detail"

# NOTE: 한 파일에 몇 건을 담을지다. 1건 1파일이면 21,103개가 되어 S3 스냅샷(#76)의 객체 수가
#       그만큼 늘고, 반대로 통짜 한 파일이면 이어받기 단위와 어긋난다. 목록의 페이지 파일과
#       같은 크기(100건)로 맞춰 계약을 하나로 둔다.
DEFAULT_SHARD_SIZE = 100

# 진행률을 몇 건마다 찍을지. 100건이면 개발계정 하루치가 10줄이라 로그가 읽힌다.
DEFAULT_PROGRESS_EVERY = 100


class StopReason(StrEnum):
    """상세 수집 루프가 멈춘 이유. 셋 다 정상 종료이고 종료 코드는 0이다."""

    COMPLETED = "completed"
    MAX_CALLS_REACHED = "max_calls_reached"
    DAILY_QUOTA_EXHAUSTED = "daily_quota_exhausted"


@dataclass(frozen=True)
class DetailCollectResult:
    """상세 수집 1회 실행의 요약. 그대로 표준출력에 찍혀 활동 증빙이 된다."""

    stop_reason: StopReason
    calls_used: int
    items_collected: int
    with_overview: int
    not_found: int
    next_index: int
    target_count: int
    quota_remaining: int


def collect_details(
    *,
    client: TourApiClient,
    output_dir: Path,
    max_calls: int,
    daily_limit: int,
    job: str = DEFAULT_JOB,
    list_job: str = LIST_JOB,
    endpoint: str = DEFAULT_ENDPOINT,
    content_type_ids: tuple[str, ...] = RECOMMEND_CONTENT_TYPE_IDS,
    shard_size: int = DEFAULT_SHARD_SIZE,
    progress_every: int = DEFAULT_PROGRESS_EVERY,
    on_progress: Callable[[str], None] | None = print,
) -> DetailCollectResult:
    """대상 목록의 마지막 지점부터 상세를 이어 받습니다.

    호출 상한은 **인자로만** 정해진다. 상한 없는 루프 하나가 일일 한도를 통째로 태우기
    때문이다(`CONVENTIONS.md` 1절).

    Args:
        client: TourAPI 클라이언트.
        output_dir: 수집 산출물과 상태 파일이 쌓이는 디렉터리. 커밋되지 않는다.
        max_calls: 이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.
        daily_limit: 인증키의 하루 한도. 개발계정 1,000콜.
        job: 상세 수집 대상 식별자. 하위 디렉터리 이름이 된다.
        list_job: 대상을 뽑아 올 목록 수집 디렉터리 이름 (#53의 산출물).
        endpoint: 상세 조회 오퍼레이션 이름.
        content_type_ids: 대상으로 남길 관광타입. 기본값은 추천 도메인 5종(ADR-016).
        shard_size: 결과 파일 하나에 담을 건수.
        progress_every: 진행률을 찍을 간격(건).
        on_progress: 진행률 한 줄을 받는 함수. 테스트가 출력을 가로채는 자리다.

    Returns:
        멈춘 이유와 소진량. **어떤 이유로 멈추든 예외를 올리지 않는다.**

    Raises:
        FileNotFoundError: 목록 수집 결과가 없다.
        ValueError: 저장된 대상 집합과 이번 실행의 대상 집합이 다르다.
        batch.tourapi.TourApiError: 재시도 상한까지 실패했다. 한도 소진은 여기 해당하지 않는다.
    """
    job_dir = output_dir / job
    checkpoint_path = job_dir / "checkpoint.json"
    quota_path = output_dir / "quota.json"

    targets = load_or_build(
        job_dir / "targets.json",
        list_dir=output_dir / list_job,
        content_type_ids=content_type_ids,
    )
    checkpoint = DetailCheckpoint.load_or_create(
        checkpoint_path,
        job=job,
        fingerprint=targets.fingerprint,
        target_count=len(targets),
    )
    quota = DailyQuota.load_or_create(quota_path, limit=daily_limit)

    calls_used = 0
    collected_before = checkpoint.collected
    overview_before = checkpoint.with_overview
    not_found_before = checkpoint.not_found
    shard = Shard(job_dir, shard_size)

    while not checkpoint.completed and calls_used < max_calls:
        if quota.remaining == 0:
            break

        content_id = targets.content_ids[checkpoint.next_index]

        # 호출 직전에 장부부터 쓴다 — 응답을 못 받고 죽어도 그 1콜은 이미 나갔다.
        quota.consume(quota_path)
        calls_used += 1

        detail = client.fetch_detail(endpoint=endpoint, content_id=content_id)

        if detail.quota_exceeded:
            # 우리 장부보다 실제 소진이 앞섰다. 이 건은 받지 못했으므로 진행 지점은 그대로
            # 두고, 다음 실행이 같은 대상부터 다시 시작한다.
            quota.mark_exhausted(quota_path)
            break

        if detail.item is None:
            checkpoint.not_found += 1
        else:
            shard.append(checkpoint.next_index, detail.item)
            checkpoint.collected += 1
            if _has_overview(detail.item):
                checkpoint.with_overview += 1

        checkpoint.next_index += 1
        checkpoint.completed = checkpoint.next_index >= len(targets)
        checkpoint.save(checkpoint_path)

        if on_progress is not None and calls_used % progress_every == 0:
            on_progress(_progress_line(checkpoint, quota))

    if checkpoint.completed:
        reason = StopReason.COMPLETED
    elif quota.remaining == 0:
        reason = StopReason.DAILY_QUOTA_EXHAUSTED
    else:
        reason = StopReason.MAX_CALLS_REACHED

    return DetailCollectResult(
        stop_reason=reason,
        calls_used=calls_used,
        items_collected=checkpoint.collected - collected_before,
        with_overview=checkpoint.with_overview - overview_before,
        not_found=checkpoint.not_found - not_found_before,
        next_index=checkpoint.next_index,
        target_count=len(targets),
        quota_remaining=quota.remaining,
    )


def _has_overview(item: dict) -> bool:
    """`overview`가 실제 설명문인지 봅니다. 공백만 든 값은 없는 것과 같습니다."""
    return bool(str(item.get("overview") or "").strip())


def _progress_line(checkpoint: DetailCheckpoint, quota: DailyQuota) -> str:
    percent = checkpoint.next_index / checkpoint.target_count * 100
    return (
        f"progress {checkpoint.next_index}/{checkpoint.target_count} ({percent:.1f}%) "
        f"with_overview={checkpoint.with_overview} not_found={checkpoint.not_found} "
        f"quota_remaining={quota.remaining}"
    )


class Shard:
    """수집 결과를 `shard_size` 건씩 묶어 파일로 남깁니다.

    상세 수집(#54)과 여행코스 수집(#280)이 같은 산출물 구조를 쓰므로 파일명 접두사만
    다르게 준다 — `detail-NNNNNN.json` · `course-NNNNNN.json`.

    NOTE: **한 건 받을 때마다 샤드 전체를 다시 씁니다.** 낭비처럼 보이지만, 샤드가 다 찰
          때까지 안 쓰면 중단 시 최대 99콜이 날아갑니다. 콜이 이 배치의 유일한 희소 자원이고
          (하루 1,000개), 파일 쓰기 시간은 API 왕복에 비해 무시할 만합니다.
    """

    def __init__(self, job_dir: Path, shard_size: int, *, prefix: str = "detail") -> None:
        self._job_dir = job_dir
        self._shard_size = shard_size
        self._prefix = prefix
        self._index: int | None = None
        self._items: list[dict] = []

    def append(self, target_index: int, item: dict) -> None:
        shard_index = target_index // self._shard_size
        if shard_index != self._index:
            self._index = shard_index
            # 재개하면 이 샤드가 반쯤 차 있다. 덮어쓰면 앞부분을 다시 받아야 한다.
            self._items = load_shard_items(self._path(shard_index))
        self._items.append(item)
        write_json(
            self._path(shard_index),
            {
                "shardNo": shard_index,
                "fetchedAt": datetime.now(KST).isoformat(timespec="seconds"),
                "items": self._items,
            },
        )

    def _path(self, shard_index: int) -> Path:
        return self._job_dir / f"{self._prefix}-{shard_index:06d}.json"


def load_shard_items(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return json.loads(path.read_text(encoding="utf-8"))["items"]


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m batch.collect_tour_detail",
        description="TourAPI 상세(overview)를 이어받아 수집한다. 한도 소진은 정상 종료다.",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=settings.tour_api_daily_call_limit,
        help="이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.",
    )
    parser.add_argument("--job", default=DEFAULT_JOB, help="상세 수집 대상 식별자")
    parser.add_argument("--list-job", default=LIST_JOB, help="대상을 뽑아 올 목록 디렉터리")
    parser.add_argument("--endpoint", default=DEFAULT_ENDPOINT, help="상세 조회 오퍼레이션")
    parser.add_argument(
        "--content-type-ids",
        default=",".join(RECOMMEND_CONTENT_TYPE_IDS),
        help="대상 관광타입(쉼표 구분). 처음 한 번만 쓰이고 이후는 targets.json이 원본이다.",
    )
    parser.add_argument("--shard-size", type=int, default=DEFAULT_SHARD_SIZE)
    parser.add_argument("--progress-every", type=int, default=DEFAULT_PROGRESS_EVERY)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--daily-limit", type=int, default=settings.tour_api_daily_call_limit)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI 진입점. 한도 소진·상한 도달·완료 **셋 다 종료 코드 0**입니다.

    Returns:
        종료 코드. 인증키가 없을 때만 0이 아니고, API 실패는 예외로 올라갑니다.
    """
    settings = get_settings()
    args = _parse_args(argv, settings)

    if settings.data_go_kr_service_key is None:
        print(
            "DATA_GO_KR_SERVICE_KEY가 없다. 저장소 루트 .env에 넣는다 (#51, 커밋 금지).",
            file=sys.stderr,
        )
        return 2

    output_dir = args.output_dir or settings.tour_api_output_path
    content_type_ids = tuple(t.strip() for t in args.content_type_ids.split(",") if t.strip())

    with httpx.Client(timeout=settings.tour_api_timeout_seconds) as http:
        client = TourApiClient(
            service_key=settings.data_go_kr_service_key.get_secret_value(),
            base_url=settings.tour_api_base_url,
            client=http,
            max_retries=settings.tour_api_max_retries,
        )
        result = collect_details(
            client=client,
            output_dir=output_dir,
            max_calls=args.max_calls,
            daily_limit=args.daily_limit,
            job=args.job,
            list_job=args.list_job,
            endpoint=args.endpoint,
            content_type_ids=content_type_ids,
            shard_size=args.shard_size,
            progress_every=args.progress_every,
        )

    print(
        f"stop_reason={result.stop_reason} calls_used={result.calls_used} "
        f"items={result.items_collected} with_overview={result.with_overview} "
        f"not_found={result.not_found} "
        f"next_index={result.next_index}/{result.target_count} "
        f"quota_remaining={result.quota_remaining}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
