"""
이 모듈은 **여행코스 구성 장소 수집**(#280)의 다중 행 처리·한도 공유·중단 재개를 고정합니다.

대상: batch.tourapi(`detailInfo2` 1콜) · batch.collect_tour_course(코스 루프)
워크플로우 단계: 목록 수집(#53) -> [여행코스 보강 수집 검증] -> 상세 수집(#54) -> 정제(#55)

NOTE: 실호출은 없습니다. `httpx.MockTransport`로 응답을 만듭니다 — 이 배치의 대상이 일일
      한도를 상세 수집과 나눠 쓰는 1,059콜이라, 검증 한 번이 그 하루치를 갉아먹으면 안 됩니다.

NOTE: **가장 중요한 회귀가 "첫 장소만 남는다"입니다.** 기존 `fetch_detail`은 `items[0]`
      한 행만 돌려줬고, 그대로 쓰면 코스가 어디를 도는지가 통째로 사라집니다(ADR-027).
      그래서 행 수를 세는 단언이 이 파일의 중심입니다.
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from batch.collect_tour_course import collect_courses
from batch.collect_tour_detail import StopReason, collect_details
from batch.tourapi import TourApiClient

LIST_JOB = "tour-area-list"
COURSE_JOB = "tour-course"


def _write_list_pages(output_dir: Path, items: list[dict]) -> None:
    """목록 수집(#53)의 산출물을 흉내 냅니다. 코스 수집도 대상을 이 파일들에서만 얻습니다."""
    job_dir = output_dir / LIST_JOB
    job_dir.mkdir(parents=True, exist_ok=True)
    (job_dir / "page-000001.json").write_text(
        json.dumps({"pageNo": 1, "totalCount": len(items), "items": items}, ensure_ascii=False),
        encoding="utf-8",
    )


def _list_items(per_type: dict[str, int]) -> list[dict]:
    return [
        {"contentid": f"{type_id}{index:03d}", "contenttypeid": type_id, "title": "제목"}
        for type_id, count in per_type.items()
        for index in range(count)
    ]


class _Recorder:
    """요청 URL과 `contentId`를 순서대로 기록하는 가짜 전송."""

    def __init__(self, handler) -> None:
        self.content_ids: list[str] = []
        self.requests: list[httpx.Request] = []
        self._handler = handler

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        content_id = request.url.params["contentId"]
        self.content_ids.append(content_id)
        return self._handler(content_id, len(self.content_ids))


def _places(content_id: str, count: int) -> httpx.Response:
    """구성 장소 `count`행을 주는 `detailInfo2` 응답."""
    rows = [
        {
            "contentid": content_id,
            "subcontentid": f"9{index:05d}",
            "subname": f"장소{index}",
            "subnum": str(index + 1),
        }
        for index in range(count)
    ]
    return httpx.Response(
        200,
        json={
            "response": {
                "header": {"resultCode": "0000", "resultMsg": "OK"},
                "body": {
                    "items": {"item": rows},
                    "numOfRows": count,
                    "pageNo": 1,
                    "totalCount": count,
                },
            }
        },
    )


def _three_places(content_id: str, _call_no: int) -> httpx.Response:
    return _places(content_id, 3)


def _client(recorder: _Recorder) -> TourApiClient:
    return TourApiClient(
        service_key="decoded-key",
        base_url="https://apis.example.test/B551011/KorService2",
        client=httpx.Client(transport=httpx.MockTransport(recorder)),
        max_retries=3,
        sleep=lambda _seconds: None,
    )


def _run(
    tmp_path: Path,
    recorder: _Recorder,
    *,
    max_calls: int,
    daily_limit: int = 1000,
    shard_size: int = 4,
):
    return collect_courses(
        client=_client(recorder),
        output_dir=tmp_path,
        max_calls=max_calls,
        daily_limit=daily_limit,
        shard_size=shard_size,
        on_progress=None,
    )


def _shard_items(tmp_path: Path, shard_no: int = 0) -> list[dict]:
    path = tmp_path / COURSE_JOB / f"course-{shard_no:06d}.json"
    return json.loads(path.read_text(encoding="utf-8"))["items"]


# ---- 다중 행 (#280의 핵심) ----


def test_all_course_places_are_kept_not_just_the_first(tmp_path: Path) -> None:
    """첫 행만 남으면 코스가 어디를 도는지가 사라진다 — ADR-027이 고치려는 것 자체다."""
    _write_list_pages(tmp_path, _list_items({"25": 1}))

    result = _run(tmp_path, _Recorder(_three_places), max_calls=1)

    assert result.place_rows == 3
    assert [place["subname"] for place in _shard_items(tmp_path)[0]["places"]] == [
        "장소0",
        "장소1",
        "장소2",
    ]


def test_detail_common_path_still_reads_a_single_row(tmp_path: Path) -> None:
    """`detailCommon2` 경로는 그대로다. 다중 행 지원이 상세 수집을 건드리면 안 된다."""
    _write_list_pages(tmp_path, _list_items({"12": 1}))

    def _overview(content_id: str, _call_no: int) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "response": {
                    "header": {"resultCode": "0000", "resultMsg": "OK"},
                    "body": {
                        "items": {"item": [{"contentid": content_id, "overview": "설명문"}]},
                        "numOfRows": 1,
                        "pageNo": 1,
                        "totalCount": 1,
                    },
                }
            },
        )

    result = collect_details(
        client=_client(_Recorder(_overview)),
        output_dir=tmp_path,
        max_calls=1,
        daily_limit=1000,
        content_type_ids=("12",),
        shard_size=4,
        on_progress=None,
    )

    assert result.items_collected == 1
    assert result.with_overview == 1
    items = json.loads(
        (tmp_path / "tour-detail" / "detail-000000.json").read_text(encoding="utf-8")
    )["items"]
    assert items[0]["overview"] == "설명문"


def test_content_type_id_is_sent_with_the_request(tmp_path: Path) -> None:
    """`detailInfo2`는 관광타입으로 어떤 반복정보를 낼지 가른다. 빠지면 코스 장소가 안 온다."""
    _write_list_pages(tmp_path, _list_items({"25": 1}))
    recorder = _Recorder(_three_places)

    _run(tmp_path, recorder, max_calls=1)

    assert recorder.requests[0].url.params["contentTypeId"] == "25"
    assert recorder.requests[0].url.path.endswith("/detailInfo2")


# ---- 대상 ----


def test_only_travel_courses_are_targeted(tmp_path: Path) -> None:
    """코스 밖 타입이 섞이면 그만큼이 상세 수집에서 빼 온 콜을 낭비한다."""
    _write_list_pages(tmp_path, _list_items({"25": 2, "12": 5, "14": 3}))

    result = _run(tmp_path, _Recorder(_three_places), max_calls=10)

    assert result.target_count == 2
    assert result.stop_reason is StopReason.COMPLETED


# ---- 빈 응답 ----


def test_course_without_places_is_counted_not_written(tmp_path: Path) -> None:
    """구성 장소가 0행이면 조합할 재료가 없다. 그 비율이 ADR-027의 폴백 판정이다."""
    _write_list_pages(tmp_path, _list_items({"25": 1}))

    result = _run(tmp_path, _Recorder(lambda cid, _n: _places(cid, 0)), max_calls=1)

    assert result.empty == 1
    assert result.courses_collected == 0
    assert not (tmp_path / COURSE_JOB / "course-000000.json").exists()


# ---- 호출 상한 · 한도 공유 ----


def test_course_collect_never_exceeds_max_calls(tmp_path: Path) -> None:
    """0단계는 1콜이어야 한다. 상한이 안 걸리면 스키마 확인 전에 하루치가 나간다."""
    _write_list_pages(tmp_path, _list_items({"25": 10}))
    recorder = _Recorder(_three_places)

    result = _run(tmp_path, recorder, max_calls=1)

    assert len(recorder.content_ids) == 1
    assert result.stop_reason is StopReason.MAX_CALLS_REACHED


def test_quota_is_shared_with_detail_collection(tmp_path: Path) -> None:
    """같은 장부를 봐야 둘을 같은 날 돌려도 하루 합계가 한도를 넘지 않는다."""
    _write_list_pages(tmp_path, _list_items({"25": 5, "12": 5}))

    course = _run(tmp_path, _Recorder(_three_places), max_calls=2, daily_limit=3)
    detail = collect_details(
        client=_client(_Recorder(_three_places)),
        output_dir=tmp_path,
        max_calls=10,
        daily_limit=3,
        content_type_ids=("12",),
        shard_size=4,
        on_progress=None,
    )

    assert course.calls_used == 2
    # 잔량 1콜만 쓰고 멈춘다. 파이프라인은 이걸 실패가 아니라 정상 종료로 받는다.
    assert detail.calls_used == 1
    assert detail.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert json.loads((tmp_path / "quota.json").read_text(encoding="utf-8"))["used"] == 3


# ---- 중단 · 재개 ----


def test_rerun_resumes_from_the_next_course(tmp_path: Path) -> None:
    """이틀에 걸쳐 받는다. 재개가 깨지면 둘째 날이 첫날 것을 다시 받는다."""
    _write_list_pages(tmp_path, _list_items({"25": 5}))
    first = _Recorder(_three_places)
    _run(tmp_path, first, max_calls=2)

    resumed = _Recorder(_three_places)
    _run(tmp_path, resumed, max_calls=2)

    assert len(first.content_ids) == 2
    assert set(resumed.content_ids).isdisjoint(first.content_ids)


def test_resumed_run_appends_to_a_half_filled_shard(tmp_path: Path) -> None:
    """반쯤 찬 샤드를 덮어쓰면 앞부분을 다시 받아야 한다 — 그만큼이 날아간 콜이다."""
    _write_list_pages(tmp_path, _list_items({"25": 4}))
    _run(tmp_path, _Recorder(_three_places), max_calls=2, shard_size=4)

    _run(tmp_path, _Recorder(_three_places), max_calls=2, shard_size=4)

    assert len(_shard_items(tmp_path)) == 4


def test_completed_job_makes_no_further_calls(tmp_path: Path) -> None:
    """다 받은 뒤에도 파이프라인에 줄이 남아 있을 수 있다. 그날 1콜도 나가면 안 된다."""
    _write_list_pages(tmp_path, _list_items({"25": 2}))
    _run(tmp_path, _Recorder(_three_places), max_calls=10)

    again = _Recorder(_three_places)
    result = _run(tmp_path, again, max_calls=10)

    assert again.content_ids == []
    assert result.stop_reason is StopReason.COMPLETED


def test_target_set_change_refuses_to_resume(tmp_path: Path) -> None:
    """지문이 다르면 저장된 인덱스가 다른 코스를 가리킨다. 조용히 재개하면 안 된다."""
    _write_list_pages(tmp_path, _list_items({"25": 3}))
    _run(tmp_path, _Recorder(_three_places), max_calls=1)

    (tmp_path / COURSE_JOB / "targets.json").unlink()
    _write_list_pages(tmp_path, _list_items({"25": 5}))

    with pytest.raises(ValueError, match="저장된 대상 집합과 다르다"):
        _run(tmp_path, _Recorder(_three_places), max_calls=1)
