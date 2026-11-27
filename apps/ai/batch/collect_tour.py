"""
이 모듈은 오프라인 적재 파이프라인의 **1단계(수집)** 진입점입니다.

상위(호출자): 사람 또는 스케줄러 — `python -m batch.collect_tour --max-calls 300`
하위(협력 모듈): batch.tourapi(목록 조회 1콜) · batch.state(진행 지점·일일 한도) · app.config
워크플로우 단계: [목록 수집] -> 정제(#55) -> 청크 -> 임베딩 -> Chroma 적재(#26)

BUSINESS: 개발계정 일 1,000콜에서 K-4(10,000건)를 채워야 하므로(ADR-005) 이 배치의 요구는
          "빨리 받는다"가 아니라 **"끊겼다 이어받아도 처음부터 다시 돌지 않는다"**이다.
          한도 소진은 실패가 아니라 **정상 종료**이고, 다음 실행이 그 지점부터 잇는다.

NOTE: 상세 조회(`overview`)는 여기 없습니다. 콘텐츠 1건당 1콜이라 한도 설계가 달라 별도 Issue입니다.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from urllib.parse import urlencode

import httpx

from app.config import Settings, get_settings
from batch.state import KST, Checkpoint, DailyQuota
from batch.tourapi import TourApiClient

# 목록 조회 오퍼레이션. 지역 기반 목록이 전체를 페이지로 훑는 가장 단순한 경로다.
DEFAULT_ENDPOINT = "areaBasedList2"
DEFAULT_JOB = "tour-area-list"

# BUSINESS: 제목순으로 고정한다. 수정일순은 수집이 며칠에 걸치는 동안 순서가 바뀌어
#           **이어받은 페이지가 이미 받은 구간을 가리키거나 건너뛴다.** 정렬이 흔들리면
#           중단·재개 자체가 성립하지 않는다.
DEFAULT_ARRANGE = "A"


class StopReason(StrEnum):
    """수집 루프가 멈춘 이유. 셋 다 정상 종료이고 종료 코드는 0이다."""

    COMPLETED = "completed"
    MAX_CALLS_REACHED = "max_calls_reached"
    DAILY_QUOTA_EXHAUSTED = "daily_quota_exhausted"


@dataclass(frozen=True)
class CollectResult:
    """수집 1회 실행의 요약. 그대로 표준출력에 찍혀 활동 증빙이 된다."""

    stop_reason: StopReason
    calls_used: int
    items_collected: int
    next_page: int
    total_count: int | None
    quota_remaining: int


def collect(
    *,
    client: TourApiClient,
    output_dir: Path,
    max_calls: int,
    daily_limit: int,
    job: str = DEFAULT_JOB,
    endpoint: str = DEFAULT_ENDPOINT,
    page_size: int = 100,
    params: dict[str, str] | None = None,
) -> CollectResult:
    """마지막으로 받은 지점부터 목록을 이어 받습니다.

    호출 상한은 **인자로만** 정해진다. 기본값을 두지 않는 이유는 상한 없는 루프 하나가
    일일 한도를 통째로 태우기 때문이다(`CONVENTIONS.md` 1절).

    Args:
        client: 목록 조회 클라이언트.
        output_dir: 페이지 원본과 상태 파일이 쌓이는 디렉터리. 커밋되지 않는다.
        max_calls: 이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.
        daily_limit: 인증키의 하루 한도. 개발계정 1,000콜.
        job: 수집 대상 식별자. 하위 디렉터리와 상태 파일 이름이 된다.
        endpoint: 목록 조회 오퍼레이션 이름.
        page_size: `numOfRows`. 진행 지점에 함께 저장되고, 바꾸면 이어받지 않는다.
        params: 수집 대상을 좁히는 추가 파라미터.

    Returns:
        멈춘 이유와 소진량. **어떤 이유로 멈추든 예외를 올리지 않는다.**

    Raises:
        ValueError: 저장된 수집 조건과 이번 실행 조건이 다르다.
        batch.tourapi.TourApiError: 재시도 상한까지 실패했다. 한도 소진은 여기 해당하지 않는다.
    """
    params = dict(params or {})
    job_dir = output_dir / job
    checkpoint_path = job_dir / "checkpoint.json"
    quota_path = output_dir / "quota.json"

    fingerprint = f"{endpoint}?{urlencode(sorted(params.items()))}"
    checkpoint = Checkpoint.load_or_create(
        checkpoint_path, job=job, fingerprint=fingerprint, page_size=page_size
    )
    quota = DailyQuota.load_or_create(quota_path, limit=daily_limit)

    calls_used = 0
    collected_before = checkpoint.collected

    while not checkpoint.completed and calls_used < max_calls:
        if quota.remaining == 0:
            return _result(
                StopReason.DAILY_QUOTA_EXHAUSTED, calls_used, checkpoint, quota, collected_before
            )

        # 호출 직전에 장부부터 쓴다 — 응답을 못 받고 죽어도 그 1콜은 이미 나갔다.
        quota.consume(quota_path)
        calls_used += 1

        page = client.fetch_list_page(
            endpoint=endpoint,
            page_no=checkpoint.next_page,
            page_size=page_size,
            params=params,
        )

        if page.quota_exceeded:
            # 우리 장부보다 실제 소진이 앞섰다. 이 페이지는 받지 못했으므로 진행 지점은
            # 그대로 두고, 다음 실행이 같은 페이지부터 다시 시작한다.
            quota.mark_exhausted(quota_path)
            return _result(
                StopReason.DAILY_QUOTA_EXHAUSTED, calls_used, checkpoint, quota, collected_before
            )

        _write_page(job_dir, page.page_no, page.total_count, page.items)

        checkpoint.total_count = page.total_count
        checkpoint.collected += len(page.items)
        checkpoint.next_page = page.page_no + 1
        checkpoint.completed = not page.items or _is_last_page(
            page.page_no, page.total_count, page_size
        )
        checkpoint.save(checkpoint_path)

    reason = StopReason.COMPLETED if checkpoint.completed else StopReason.MAX_CALLS_REACHED
    return _result(reason, calls_used, checkpoint, quota, collected_before)


def _is_last_page(page_no: int, total_count: int, page_size: int) -> bool:
    return total_count > 0 and page_no >= math.ceil(total_count / page_size)


def _write_page(job_dir: Path, page_no: int, total_count: int, items: list[dict]) -> None:
    """받은 페이지를 원본 그대로 남깁니다.

    NOTE: 페이지마다 파일을 나누는 이유는 이어받기 단위와 같게 두기 위해서입니다. 한 파일에
          이어 붙이면 중간에 끊긴 실행이 파일을 반쯤 쓴 상태로 남기고, 그 파일이 유효한지를
          다음 실행이 알 수 없습니다. 정제(#55)는 이 디렉터리를 통째로 읽습니다.
    """
    job_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "pageNo": page_no,
        "totalCount": total_count,
        "fetchedAt": datetime.now(KST).isoformat(timespec="seconds"),
        "items": items,
    }
    path = job_dir / f"page-{page_no:06d}.json"
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _result(
    reason: StopReason,
    calls_used: int,
    checkpoint: Checkpoint,
    quota: DailyQuota,
    collected_before: int,
) -> CollectResult:
    return CollectResult(
        stop_reason=reason,
        calls_used=calls_used,
        items_collected=checkpoint.collected - collected_before,
        next_page=checkpoint.next_page,
        total_count=checkpoint.total_count,
        quota_remaining=quota.remaining,
    )


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m batch.collect_tour",
        description="TourAPI 목록을 이어받아 수집한다. 한도 소진은 정상 종료다.",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=settings.tour_api_daily_call_limit,
        help="이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.",
    )
    parser.add_argument("--job", default=DEFAULT_JOB, help="수집 대상 식별자 (디렉터리 이름)")
    parser.add_argument("--endpoint", default=DEFAULT_ENDPOINT, help="목록 조회 오퍼레이션")
    parser.add_argument("--page-size", type=int, default=settings.tour_api_page_size)
    parser.add_argument("--area-code", default=None, help="지역 코드. 비우면 전국")
    parser.add_argument("--content-type-id", default=None, help="관광타입 ID. 비우면 전체")
    parser.add_argument("--arrange", default=DEFAULT_ARRANGE)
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

    params = {"arrange": args.arrange}
    if args.area_code:
        params["areaCode"] = args.area_code
    if args.content_type_id:
        params["contentTypeId"] = args.content_type_id

    output_dir = args.output_dir or settings.tour_api_output_path
    with httpx.Client(timeout=settings.tour_api_timeout_seconds) as http:
        client = TourApiClient(
            service_key=settings.data_go_kr_service_key.get_secret_value(),
            base_url=settings.tour_api_base_url,
            client=http,
            max_retries=settings.tour_api_max_retries,
        )
        result = collect(
            client=client,
            output_dir=output_dir,
            max_calls=args.max_calls,
            daily_limit=args.daily_limit,
            job=args.job,
            endpoint=args.endpoint,
            page_size=args.page_size,
            params=params,
        )

    print(
        f"stop_reason={result.stop_reason} calls_used={result.calls_used} "
        f"items={result.items_collected} next_page={result.next_page} "
        f"total_count={result.total_count} quota_remaining={result.quota_remaining}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
