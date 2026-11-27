"""
이 모듈은 오프라인 적재 파이프라인 1단계의 **여행코스 보강 수집** 진입점입니다.
2026-09-21~23에 일일 파이프라인의 임시 단계로 돌아 1,069건을 다 받았습니다(#284).

상위(호출자): 사람이 직접 실행한다 — 일일 파이프라인에서는 #284에서 뺐다
하위(협력 모듈): batch.targets(대상·순서) · batch.tourapi(`detailInfo2` 1콜) ·
                batch.state(진행 지점·한도) · batch.collect_tour_detail(샤드 쓰기)
워크플로우 단계: 목록 수집(#53) -> [여행코스 구성 장소 수집] -> 상세 수집(#54) -> 정제(#55)

BUSINESS: 여행코스의 `overview`는 홍보 문구다 — "오감을 자극하는 감각적인 체험여행". 구체적인
          지명이 없어 어떤 넓은 질의와도 적당히 가깝고, 코퍼스의 7.3%인데 검색 결과의 33%를
          먹는다(#275 실측). 코스가 **실제로 어디를 도는지**는 `detailCommon2`에 없고
          `detailInfo2`에 있다. 그 목록을 받아 두면 #278이 `description`을 교체하고
          #272가 구성 장소의 `contentId`로 `sido`를 역산한다 (ADR-027).

BUSINESS: **일일 한도 1,000콜을 상세 수집(#54)과 나눠 쓴다.** 나눌 수 있는 이유는
          `quota.json`이 출력 디렉터리 하나에 붙은 공유 장부이기 때문이다 — 이 배치가 먼저
          쓰면 뒤따르는 상세 수집이 남은 잔량만큼만 돌고 `daily_quota_exhausted`로 **정상
          종료**한다(종료 코드 0). 파이프라인의 뒤 단계는 그대로 이어진다.

NOTE: **상설 단계가 아니다.** 1,069건을 다 받아 파이프라인에서 뺐다(#284). 코스 목록은
      자주 바뀌는 데이터가 아니라 매일 다시 받을 이유가 없다. `completed`인 채로 다시 돌리면
      호출 없이 끝난다.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import httpx

from app.config import Settings, get_settings
from batch.collect_tour import DEFAULT_JOB as LIST_JOB
from batch.collect_tour_detail import DEFAULT_SHARD_SIZE, Shard, StopReason
from batch.state import CourseCheckpoint, DailyQuota
from batch.targets import load_or_build
from batch.tourapi import TourApiClient

# 반복정보 조회. 여행코스에서는 **구성 장소 목록**을 주고, 코스 1건에 장소 수만큼 행이 온다.
DEFAULT_ENDPOINT = "detailInfo2"
DEFAULT_JOB = "tour-course"

# 여행코스. 이 배치의 대상은 이 관광타입 하나뿐이다 (ADR-016의 5종 중 하나).
COURSE_CONTENT_TYPE_ID = "25"

# 진행률을 몇 건마다 찍을지. 대상이 1,059건이라 상세(100건)보다 촘촘하게 본다.
DEFAULT_PROGRESS_EVERY = 50


@dataclass(frozen=True)
class CourseCollectResult:
    """여행코스 수집 1회 실행의 요약. 그대로 표준출력에 찍혀 활동 증빙이 된다."""

    stop_reason: StopReason
    calls_used: int
    courses_collected: int
    place_rows: int
    empty: int
    next_index: int
    target_count: int
    quota_remaining: int


def collect_courses(
    *,
    client: TourApiClient,
    output_dir: Path,
    max_calls: int,
    daily_limit: int,
    job: str = DEFAULT_JOB,
    list_job: str = LIST_JOB,
    endpoint: str = DEFAULT_ENDPOINT,
    content_type_id: str = COURSE_CONTENT_TYPE_ID,
    shard_size: int = DEFAULT_SHARD_SIZE,
    progress_every: int = DEFAULT_PROGRESS_EVERY,
    on_progress: Callable[[str], None] | None = print,
) -> CourseCollectResult:
    """여행코스 대상 목록의 마지막 지점부터 구성 장소를 이어 받습니다.

    이어받기·장부·샤드는 상세 수집(#54)의 것을 그대로 쓴다. 다른 것은 셋뿐이다 —
    오퍼레이션이 `detailInfo2`이고, 대상이 관광타입 `25` 하나이고, **응답이 여러 행이다.**

    호출 상한은 **인자로만** 정해진다. 상한 없는 루프 하나가 일일 한도를 통째로 태우기
    때문이다(`CONVENTIONS.md` 1절).

    Args:
        client: TourAPI 클라이언트.
        output_dir: 수집 산출물과 상태 파일이 쌓이는 디렉터리. **상세 수집과 같은 곳이어야
            한다** — 그래야 `quota.json`을 공유해 하루 합계가 1,000콜을 넘지 않는다.
        max_calls: 이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다.
        daily_limit: 인증키의 하루 한도. 개발계정 1,000콜.
        job: 수집 대상 식별자. 하위 디렉터리 이름이 된다.
        list_job: 대상을 뽑아 올 목록 수집 디렉터리 이름 (#53의 산출물).
        endpoint: 반복정보 조회 오퍼레이션 이름.
        content_type_id: 대상 관광타입. 기본값은 여행코스.
        shard_size: 결과 파일 하나에 담을 코스 수.
        progress_every: 진행률을 찍을 간격(콜).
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
        content_type_ids=(content_type_id,),
    )
    checkpoint = CourseCheckpoint.load_or_create(
        checkpoint_path,
        job=job,
        fingerprint=targets.fingerprint,
        target_count=len(targets),
    )
    quota = DailyQuota.load_or_create(quota_path, limit=daily_limit)

    calls_used = 0
    collected_before = checkpoint.collected
    rows_before = checkpoint.place_rows
    empty_before = checkpoint.empty
    shard = Shard(job_dir, shard_size, prefix="course")

    while not checkpoint.completed and calls_used < max_calls:
        if quota.remaining == 0:
            break

        content_id = targets.content_ids[checkpoint.next_index]

        # 호출 직전에 장부부터 쓴다 — 응답을 못 받고 죽어도 그 1콜은 이미 나갔다.
        quota.consume(quota_path)
        calls_used += 1

        detail = client.fetch_detail(
            endpoint=endpoint,
            content_id=content_id,
            params={"contentTypeId": content_type_id},
        )

        if detail.quota_exceeded:
            # 우리 장부보다 실제 소진이 앞섰다. 이 건은 받지 못했으므로 진행 지점은 그대로
            # 두고, 다음 실행이 같은 대상부터 다시 시작한다.
            quota.mark_exhausted(quota_path)
            break

        if not detail.items:
            # 구성 장소가 한 행도 없다. `description` 조합의 재료가 없다는 뜻이라 파일로
            # 남기지 않고 건수만 센다 — 이 비율이 ADR-027의 폴백 판정이다.
            checkpoint.empty += 1
        else:
            shard.append(checkpoint.next_index, _record(content_id, detail.items))
            checkpoint.collected += 1
            checkpoint.place_rows += len(detail.items)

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

    return CourseCollectResult(
        stop_reason=reason,
        calls_used=calls_used,
        courses_collected=checkpoint.collected - collected_before,
        place_rows=checkpoint.place_rows - rows_before,
        empty=checkpoint.empty - empty_before,
        next_index=checkpoint.next_index,
        target_count=len(targets),
        quota_remaining=quota.remaining,
    )


def _record(content_id: str, rows: list[dict]) -> dict:
    """코스 1건을 산출물 한 항목으로 묶습니다.

    NOTE: `contentId`를 밖에 한 번 더 두는 이유는 **응답 행의 필드명을 아직 실측하지
          않았기** 때문이다(ADR-027이 `Proposed`인 이유). 행 안의 키가 무엇이든 어느 코스의
          것인지는 이 값으로 확정된다. 행 자체는 **가공하지 않는다** — 정제는 #278이다.
    """
    return {"contentId": content_id, "places": rows}


def _progress_line(checkpoint: CourseCheckpoint, quota: DailyQuota) -> str:
    percent = checkpoint.next_index / checkpoint.target_count * 100
    return (
        f"progress {checkpoint.next_index}/{checkpoint.target_count} ({percent:.1f}%) "
        f"courses={checkpoint.collected} places={checkpoint.place_rows} "
        f"empty={checkpoint.empty} quota_remaining={quota.remaining}"
    )


# ---- CLI ----


def _parse_args(argv: list[str] | None, settings: Settings) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m batch.collect_tour_course",
        description=(
            "여행코스의 구성 장소(detailInfo2)를 이어받아 수집한다. 한도 소진은 정상 종료다. "
            "일일 한도를 상세 수집(#54)과 공유하므로 이 배치를 먼저 돌린다."
        ),
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        required=True,
        help=(
            "이번 실행이 쓸 최대 호출 수. 일일 잔량이 더 적으면 잔량이 우선한다. "
            "스키마를 실측하기 전에는 1로 준다 (ADR-027의 0단계)."
        ),
    )
    parser.add_argument("--job", default=DEFAULT_JOB, help="수집 대상 식별자")
    parser.add_argument("--list-job", default=LIST_JOB, help="대상을 뽑아 올 목록 디렉터리")
    parser.add_argument("--endpoint", default=DEFAULT_ENDPOINT, help="반복정보 조회 오퍼레이션")
    parser.add_argument(
        "--content-type-id",
        default=COURSE_CONTENT_TYPE_ID,
        help="대상 관광타입. 처음 한 번만 쓰이고 이후는 targets.json이 원본이다.",
    )
    parser.add_argument("--shard-size", type=int, default=DEFAULT_SHARD_SIZE)
    parser.add_argument("--progress-every", type=int, default=DEFAULT_PROGRESS_EVERY)
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--daily-limit", type=int, default=settings.tour_api_daily_call_limit)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI 진입점. 한도 소진·상한 도달·완료 **셋 다 종료 코드 0**입니다.

    NOTE: `--max-calls`에 기본값을 두지 않은 것이 상세 수집과 다른 점이다. 스키마를 실측하기
          전 첫 회차가 **1콜이어야** 하므로(ADR-027 0단계), 빠뜨리면 하루치를 태우는 쪽이
          아니라 멈추는 쪽으로 기울인다.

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

    with httpx.Client(timeout=settings.tour_api_timeout_seconds) as http:
        client = TourApiClient(
            service_key=settings.data_go_kr_service_key.get_secret_value(),
            base_url=settings.tour_api_base_url,
            client=http,
            max_retries=settings.tour_api_max_retries,
        )
        result = collect_courses(
            client=client,
            output_dir=output_dir,
            max_calls=args.max_calls,
            daily_limit=args.daily_limit,
            job=args.job,
            list_job=args.list_job,
            endpoint=args.endpoint,
            content_type_id=args.content_type_id,
            shard_size=args.shard_size,
            progress_every=args.progress_every,
        )

    print(
        f"stop_reason={result.stop_reason} calls_used={result.calls_used} "
        f"courses={result.courses_collected} places={result.place_rows} "
        f"empty={result.empty} "
        f"next_index={result.next_index}/{result.target_count} "
        f"quota_remaining={result.quota_remaining}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
