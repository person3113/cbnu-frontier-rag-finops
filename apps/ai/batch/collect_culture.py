"""
이 모듈은 오프라인 적재 파이프라인의 **1단계 보조 소스(문화행사 수집)** 진입점입니다.

상위(호출자): 사람 또는 스케줄러 — `python -m batch.collect_culture --max-calls 10`
하위(협력 모듈): batch.cultureapi(목록 1콜) · batch.state(일일 한도) · app.config
워크플로우 단계: [문화행사 수집] -> 정제(#55) -> 청크 -> 임베딩 -> Chroma 적재(#26)

BUSINESS: `S-01`이 "관광지**와 문화행사**"를 추천한다고 정했고, 관광지는 TourAPI가 채운다.
          이 배치가 채우는 건 그 나머지 절반이다(ADR-005의 보조 소스).

NOTE: **TourAPI 수집(#53 · #54)과 달리 이어받기(checkpoint)가 없습니다.** 이유는 규모입니다 —
      1콜에 1,000건이라 전량이 2콜이고, 중단 지점을 기억할 이유가 없습니다. 대신 한 실행이
      **그날의 스냅샷 파일 하나**를 만듭니다. 행사는 상시 갱신돼 낡으므로, 이어받아 완성하는
      것보다 **언제 찍은 사진인지가 남는 편**이 정제(#55)에 쓸모 있습니다 (ADR-017).
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path

import httpx

from app.config import Settings, get_settings
from batch.cultureapi import CultureApiClient
from batch.state import KST, DailyQuota, write_json

# 기간별 문화정보목록조회. 진행 중·예정 행사를 한 오퍼레이션으로 훑는 가장 단순한 경로다.
DEFAULT_ENDPOINT = "period2"
DEFAULT_JOB = "culture-event-list"

# BUSINESS: 앞으로 1년이다. `from`·`to`는 **행사 기간과 겹치는지**로 걸리므로(2026-09-07 실측),
#           오늘부터 1년이면 지금 진행 중인 장기 전시와 예정 행사가 함께 들어온다.
#           지난 행사 85,000여 건은 추천 대상이 아니라 일부러 뺀다 — 행사는 낡는다.
DEFAULT_HORIZON_DAYS = 365


class StopReason(StrEnum):
    """수집 루프가 멈춘 이유. 셋 다 정상 종료이고 종료 코드는 0이다."""

    COMPLETED = "completed"
    MAX_CALLS_REACHED = "max_calls_reached"
    DAILY_QUOTA_EXHAUSTED = "daily_quota_exhausted"


@dataclass(frozen=True)
class CultureCollectResult:
    """수집 1회 실행의 요약. 그대로 표준출력에 찍혀 활동 증빙이 된다."""

    stop_reason: StopReason
    calls_used: int
    items_collected: int
    total_count: int
    pages_fetched: int
    quota_remaining: int
    snapshot_path: Path


def collect_events(
    *,
    client: CultureApiClient,
    output_dir: Path,
    max_calls: int,
    daily_limit: int,
    date_from: str,
    date_to: str,
    job: str = DEFAULT_JOB,
    endpoint: str = DEFAULT_ENDPOINT,
    page_size: int = 1000,
    snapshot_date: str | None = None,
) -> CultureCollectResult:
    """기간과 겹치는 문화행사 전량을 받아 **스냅샷 파일 하나**로 남깁니다.

    호출 상한은 **인자로만** 정해진다. 기본값을 두지 않는 이유는 상한 없는 루프 하나가
    일일 한도를 통째로 태우기 때문이다(`CONVENTIONS.md` 1절).

    Args:
        client: 행사 목록 조회 클라이언트.
        output_dir: 스냅샷과 일일 장부가 쌓이는 디렉터리. 커밋되지 않는다.
        max_calls: 이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.
        daily_limit: 이 서비스의 하루 한도. 개발계정 10,000콜.
        date_from: 조회 기간 시작 `YYYYMMDD`.
        date_to: 조회 기간 종료 `YYYYMMDD`.
        job: 수집 대상 식별자. 하위 디렉터리 이름이 된다.
        endpoint: 목록 조회 오퍼레이션 이름.
        page_size: `numOfrows`.
        snapshot_date: 스냅샷 파일 이름에 쓸 `YYYY-MM-DD`. 비우면 오늘(KST)이다.

    Returns:
        멈춘 이유와 소진량. **어떤 이유로 멈추든 예외를 올리지 않는다.**
        한 콜도 쓰지 못한 실행은 `snapshot_path`가 가리키는 파일을 만들지 않는다.

    Raises:
        batch.cultureapi.CultureApiError: 재시도 상한까지 실패했다. 한도 소진은 여기
            해당하지 않는다.
    """
    job_dir = output_dir / job
    quota_path = output_dir / "quota.json"
    quota = DailyQuota.load_or_create(quota_path, limit=daily_limit)

    params = {"from": date_from, "to": date_to}
    items: list[dict] = []
    total_count = 0
    calls_used = 0
    page_no = 1
    reason = StopReason.MAX_CALLS_REACHED

    while calls_used < max_calls:
        if quota.remaining == 0:
            reason = StopReason.DAILY_QUOTA_EXHAUSTED
            break

        # 호출 직전에 장부부터 쓴다 — 응답을 못 받고 죽어도 그 1콜은 이미 나갔다.
        quota.consume(quota_path)
        calls_used += 1

        page = client.fetch_event_page(
            endpoint=endpoint, page_no=page_no, page_size=page_size, params=params
        )

        if page.quota_exceeded:
            # 우리 장부보다 실제 소진이 앞섰다. 받은 데까지를 스냅샷으로 남기고 끝낸다.
            quota.mark_exhausted(quota_path)
            reason = StopReason.DAILY_QUOTA_EXHAUSTED
            break

        total_count = page.total_count
        items.extend(page.items)
        page_no += 1

        if not page.items or len(items) >= total_count:
            reason = StopReason.COMPLETED
            break

    stamp = snapshot_date or f"{datetime.now(KST):%Y-%m-%d}"
    snapshot_path = job_dir / f"snapshot-{stamp}.json"

    # 한 콜도 못 쓴 실행(잔량 0 · `--max-calls 0`)은 파일을 건드리지 않는다. 빈 스냅샷을
    # 쓰면 같은 날 먼저 받아 둔 온전한 스냅샷을 덮어쓴다.
    if calls_used > 0:
        write_json(
            snapshot_path,
            {
                "job": job,
                "endpoint": endpoint,
                "from": date_from,
                "to": date_to,
                "totalCount": total_count,
                "pageSize": page_size,
                "pagesFetched": page_no - 1,
                "completed": reason is StopReason.COMPLETED,
                "fetchedAt": datetime.now(KST).isoformat(timespec="seconds"),
                "items": items,
            },
        )

    return CultureCollectResult(
        stop_reason=reason,
        calls_used=calls_used,
        items_collected=len(items),
        total_count=total_count,
        pages_fetched=page_no - 1,
        quota_remaining=quota.remaining,
        snapshot_path=snapshot_path,
    )


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    today = datetime.now(KST)
    parser = argparse.ArgumentParser(
        prog="python -m batch.collect_culture",
        description="문화정보 행사 목록을 스냅샷 하나로 수집한다. 한도 소진은 정상 종료다.",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=settings.culture_api_daily_call_limit,
        help="이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.",
    )
    parser.add_argument("--job", default=DEFAULT_JOB, help="수집 대상 식별자 (디렉터리 이름)")
    parser.add_argument("--endpoint", default=DEFAULT_ENDPOINT, help="목록 조회 오퍼레이션")
    parser.add_argument("--page-size", type=int, default=settings.culture_api_page_size)
    parser.add_argument(
        "--from",
        dest="date_from",
        default=f"{today:%Y%m%d}",
        help="조회 기간 시작 YYYYMMDD. 기본값은 오늘(KST)",
    )
    parser.add_argument(
        "--to",
        dest="date_to",
        default=f"{today + timedelta(days=DEFAULT_HORIZON_DAYS):%Y%m%d}",
        help="조회 기간 종료 YYYYMMDD. 기본값은 오늘 + 365일",
    )
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--daily-limit", type=int, default=settings.culture_api_daily_call_limit)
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

    output_dir = args.output_dir or settings.culture_api_output_path
    with httpx.Client(timeout=settings.culture_api_timeout_seconds) as http:
        client = CultureApiClient(
            service_key=settings.data_go_kr_service_key.get_secret_value(),
            base_url=settings.culture_api_base_url,
            client=http,
            max_retries=settings.culture_api_max_retries,
        )
        result = collect_events(
            client=client,
            output_dir=output_dir,
            max_calls=args.max_calls,
            daily_limit=args.daily_limit,
            date_from=args.date_from,
            date_to=args.date_to,
            job=args.job,
            endpoint=args.endpoint,
            page_size=args.page_size,
        )

    print(
        f"stop_reason={result.stop_reason} calls_used={result.calls_used} "
        f"items={result.items_collected}/{result.total_count} "
        f"pages={result.pages_fetched} quota_remaining={result.quota_remaining} "
        f"snapshot={result.snapshot_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
