"""
이 모듈은 TourAPI 수집 배치의 **중단·재개와 호출 상한**을 고정합니다.

대상: batch.collect_tour(수집 루프) · batch.tourapi(재시도·응답 분류) · batch.state(영속화)
워크플로우 단계: [수집 계층 검증] -> 정제(#55) -> 임베딩·적재(#26)

NOTE: 실호출은 없습니다. `httpx.MockTransport`로 응답을 만들고, 재시도 대기도 주입한
      가짜 `sleep`으로 대체합니다 — 검증 한 번이 일일 1,000콜을 갉아먹으면 안 됩니다
      (`CONVENTIONS.md` 1절).

NOTE: 이어받기는 "다음 실행이 어느 페이지를 요청했는가"로만 검증합니다. 상태 파일의
      필드를 직접 읽어 확인하면 저장 포맷을 바꾸는 순간 테스트가 같이 죽고, 정작
      **처음부터 다시 도는 회귀는 못 잡습니다.**
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from batch.collect_tour import StopReason, collect
from batch.state import today_kst
from batch.tourapi import TourApiClient, TourApiError

TOTAL_COUNT = 25
PAGE_SIZE = 10


def _ok_body(page_no: int, item_count: int, total_count: int = TOTAL_COUNT) -> dict:
    items = [
        {"contentid": f"{page_no}-{i}", "title": f"관광지 {page_no}-{i}"} for i in range(item_count)
    ]
    return {
        "response": {
            "header": {"resultCode": "0000", "resultMsg": "OK"},
            "body": {
                "items": {"item": items},
                "numOfRows": PAGE_SIZE,
                "pageNo": page_no,
                "totalCount": total_count,
            },
        }
    }


class _Recorder:
    """요청된 `pageNo`를 순서대로 기록하는 가짜 전송."""

    def __init__(self, handler) -> None:
        self.pages: list[int] = []
        self._handler = handler

    def __call__(self, request: httpx.Request) -> httpx.Response:
        page_no = int(request.url.params["pageNo"])
        self.pages.append(page_no)
        return self._handler(page_no, len(self.pages))


def _client(recorder: _Recorder, *, max_retries: int = 3) -> TourApiClient:
    return TourApiClient(
        service_key="decoded-key",
        base_url="https://apis.example.test/B551011/KorService2",
        client=httpx.Client(transport=httpx.MockTransport(recorder)),
        max_retries=max_retries,
        sleep=lambda _seconds: None,
    )


def _paged(page_no: int, _attempt: int) -> httpx.Response:
    """전체 25건 · 페이지 10건 — 3페이지에서 끝난다."""
    remaining = max(TOTAL_COUNT - (page_no - 1) * PAGE_SIZE, 0)
    return httpx.Response(200, json=_ok_body(page_no, min(remaining, PAGE_SIZE)))


def _run(tmp_path: Path, recorder: _Recorder, *, max_calls: int, daily_limit: int = 1000):
    return collect(
        client=_client(recorder),
        output_dir=tmp_path,
        max_calls=max_calls,
        daily_limit=daily_limit,
        page_size=PAGE_SIZE,
        params={"arrange": "A"},
    )


# ---- 호출 상한 ----


def test_collect_never_exceeds_max_calls(tmp_path: Path) -> None:
    """상한이 곧 호출 수의 상한이다 — 상한 없는 루프 하나가 일일 한도를 통째로 태운다."""
    recorder = _Recorder(_paged)

    result = _run(tmp_path, recorder, max_calls=2)

    assert recorder.pages == [1, 2]
    assert result.calls_used == 2
    assert result.stop_reason is StopReason.MAX_CALLS_REACHED


# ---- 중단 · 재개 ----


def test_rerun_resumes_from_the_last_page(tmp_path: Path) -> None:
    """재실행은 마지막 지점부터 잇는다. 이게 깨지면 매일 1페이지부터 다시 돈다."""
    _run(tmp_path, _Recorder(_paged), max_calls=2)

    resumed = _Recorder(_paged)
    result = _run(tmp_path, resumed, max_calls=2)

    assert resumed.pages == [3], "이미 받은 1·2페이지를 다시 요청했다"
    assert result.stop_reason is StopReason.COMPLETED
    assert result.calls_used == 1


def test_completed_job_makes_no_further_calls(tmp_path: Path) -> None:
    """끝난 수집을 또 돌려도 호출이 나가지 않는다."""
    _run(tmp_path, _Recorder(_paged), max_calls=10)

    again = _Recorder(_paged)
    result = _run(tmp_path, again, max_calls=10)

    assert again.pages == []
    assert result.stop_reason is StopReason.COMPLETED


def test_collected_pages_are_saved_as_raw_files(tmp_path: Path) -> None:
    """받은 페이지는 원본 그대로 파일에 남는다 — 재수집은 복구 수단이 아니다(ADR-014)."""
    _run(tmp_path, _Recorder(_paged), max_calls=1)

    saved = json.loads((tmp_path / "tour-area-list" / "page-000001.json").read_text("utf-8"))
    assert saved["pageNo"] == 1
    assert saved["totalCount"] == TOTAL_COUNT
    assert len(saved["items"]) == PAGE_SIZE


def test_changed_collection_conditions_refuse_to_resume(tmp_path: Path) -> None:
    """조건이 바뀌면 페이지 번호가 다른 구간을 가리킨다 — 조용히 이어받지 않는다."""
    _run(tmp_path, _Recorder(_paged), max_calls=1)

    with pytest.raises(ValueError, match="저장된 수집 조건"):
        collect(
            client=_client(_Recorder(_paged)),
            output_dir=tmp_path,
            max_calls=1,
            daily_limit=1000,
            page_size=PAGE_SIZE,
            params={"arrange": "A", "areaCode": "33"},
        )


# ---- 일일 한도 ----


def test_daily_quota_is_shared_across_runs_on_the_same_day(tmp_path: Path) -> None:
    """장부가 프로세스 밖에 있어야 재실행이 한도를 다시 채우지 않는다."""
    _run(tmp_path, _Recorder(_paged), max_calls=2, daily_limit=2)

    blocked = _Recorder(_paged)
    result = _run(tmp_path, blocked, max_calls=2, daily_limit=2)

    assert blocked.pages == []
    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED


def test_quota_exhausted_response_ends_normally_and_keeps_the_page(tmp_path: Path) -> None:
    """한도 초과는 에러가 아니라 정상 종료다. 못 받은 페이지는 다음 실행이 다시 요청한다."""

    def quota_exceeded(page_no: int, _attempt: int) -> httpx.Response:
        if page_no == 1:
            return _paged(page_no, _attempt)
        return httpx.Response(
            200,
            json={"response": {"header": {"resultCode": "22", "resultMsg": "LIMITED"}}},
        )

    recorder = _Recorder(quota_exceeded)
    result = _run(tmp_path, recorder, max_calls=5)

    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert result.next_page == 2, "받지 못한 페이지가 진행 지점을 넘어갔다"
    # API가 소진을 알렸으므로 우리 장부도 0이 된다. 안 그러면 실패 호출을 잔량만큼 반복한다.
    assert result.quota_remaining == 0

    # 다음 날의 실행을 흉내 낸다 — 장부만 초기화하고 진행 지점은 그대로 둔다.
    (tmp_path / "quota.json").write_text(
        json.dumps({"limit": 1000, "date": today_kst(), "used": 0}), encoding="utf-8"
    )
    resumed = _Recorder(_paged)
    _run(tmp_path, resumed, max_calls=1)

    assert resumed.pages == [2], "한도 때문에 못 받은 페이지를 건너뛰었다"


def test_gateway_xml_quota_error_is_also_a_normal_stop(tmp_path: Path) -> None:
    """게이트웨이는 `_type=json`을 줘도 한도 초과를 XML로 낸다. 같은 정상 종료로 다룬다."""
    xml = (
        "<OpenAPI_ServiceResponse><cmmMsgHeader>"
        "<returnReasonCode>22</returnReasonCode>"
        "<errMsg>LIMITED_NUMBER_OF_SERVICE_REQUESTS_EXCEEDS_ERROR</errMsg>"
        "</cmmMsgHeader></OpenAPI_ServiceResponse>"
    )
    recorder = _Recorder(lambda _page, _attempt: httpx.Response(200, text=xml))

    result = _run(tmp_path, recorder, max_calls=5)

    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert result.calls_used == 1


# ---- 재시도 ----


def test_retries_are_bounded_and_then_fail(tmp_path: Path) -> None:
    """5xx는 재시도하되 상한이 있다. 무한 재시도는 한도를 조용히 태운다."""
    recorder = _Recorder(lambda _page, _attempt: httpx.Response(503))

    with pytest.raises(TourApiError, match="재시도 2회"):
        collect(
            client=_client(recorder, max_retries=2),
            output_dir=tmp_path,
            max_calls=1,
            daily_limit=1000,
            page_size=PAGE_SIZE,
        )

    assert len(recorder.pages) == 3, "최초 1회 + 재시도 2회여야 한다"


def test_persistent_429_is_quota_exhausted_not_a_failure(tmp_path: Path) -> None:
    """한도가 바닥나면 게이트웨이는 본문 없는 429만 준다(#123 실측).

    이걸 실패로 올리면 무인 스케줄이 그날 몫 중간에 죽고, 손실이 조용히 쌓인다.
    """
    recorder = _Recorder(lambda _page, _attempt: httpx.Response(429))

    result = collect(
        client=_client(recorder, max_retries=2),
        output_dir=tmp_path,
        max_calls=5,
        daily_limit=1000,
        page_size=PAGE_SIZE,
    )

    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert len(recorder.pages) == 3, "재시도 상한까지는 가 본다 — 스로틀링일 수 있다"


def test_transient_429_is_retried_and_then_succeeds(tmp_path: Path) -> None:
    """잠깐의 스로틀링을 한도 소진으로 오인하면 그날 수집이 통째로 멈춘다."""

    def throttled_once(page_no: int, attempt: int) -> httpx.Response:
        if attempt == 1:
            return httpx.Response(429)
        return _paged(page_no, attempt)

    recorder = _Recorder(throttled_once)
    result = _run(tmp_path, recorder, max_calls=1)

    assert recorder.pages == [1, 1]
    assert result.items_collected == PAGE_SIZE


def test_transient_5xx_is_retried_and_then_succeeds(tmp_path: Path) -> None:
    """한 번 흔들린 5xx는 재시도로 넘어간다."""

    def flaky(page_no: int, attempt: int) -> httpx.Response:
        if attempt == 1:
            return httpx.Response(503)
        return _paged(page_no, attempt)

    recorder = _Recorder(flaky)
    result = _run(tmp_path, recorder, max_calls=1)

    assert recorder.pages == [1, 1]
    assert result.items_collected == PAGE_SIZE


def test_unretryable_api_error_is_raised(tmp_path: Path) -> None:
    """인증키 미등록 같은 오류는 재시도해도 같다 — 조용히 정상 종료로 삼키지 않는다."""
    recorder = _Recorder(
        lambda _page, _attempt: httpx.Response(
            200,
            json={
                "response": {
                    "header": {"resultCode": "30", "resultMsg": "SERVICE_KEY_IS_NOT_REGISTERED"}
                }
            },
        )
    )

    with pytest.raises(TourApiError, match="resultCode=30"):
        _run(tmp_path, recorder, max_calls=1)


def test_empty_items_marks_the_job_complete(tmp_path: Path) -> None:
    """0건 페이지에서 TourAPI는 `items`를 빈 문자열로 준다. 여기서 끝났다고 본다."""
    recorder = _Recorder(
        lambda page_no, _attempt: httpx.Response(
            200,
            json={
                "response": {
                    "header": {"resultCode": "0000", "resultMsg": "OK"},
                    "body": {
                        "items": "",
                        "numOfRows": PAGE_SIZE,
                        "pageNo": page_no,
                        "totalCount": 0,
                    },
                }
            },
        )
    )

    result = _run(tmp_path, recorder, max_calls=5)

    assert result.stop_reason is StopReason.COMPLETED
    assert result.calls_used == 1
