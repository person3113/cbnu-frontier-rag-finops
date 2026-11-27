"""
이 모듈은 문화행사 수집(보조 소스)의 페이지 순회·호출 상한·일자 보존을 고정합니다.

대상: batch.collect_culture(스냅샷 루프) · batch.cultureapi(목록 1콜) · batch.state(일일 장부)
워크플로우 단계: [문화행사 수집 계층 검증] -> 정제(#55) -> 임베딩·적재(#26)

NOTE: 실호출은 없습니다. `httpx.MockTransport`로 XML 응답을 만듭니다 — 검증 한 번이
      일일 한도를 갉아먹으면 안 됩니다(`CONVENTIONS.md` 1절).

NOTE: **행사 일자(`startDate`·`endDate`)가 스냅샷에 남는지를 직접 검증합니다.** 관광지와 달리
      행사는 낡고, 그 판정의 유일한 근거가 이 두 필드입니다(#56 완료 조건).
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from batch.collect_culture import StopReason, collect_events
from batch.cultureapi import CultureApiClient, CultureApiError
from batch.state import today_kst

JOB = "culture-event-list"


def _event_xml(total_count: int, items: list[dict[str, str]]) -> str:
    body = "".join(
        "<item>" + "".join(f"<{k}>{v}</{k}>" for k, v in item.items()) + "</item>" for item in items
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<response><header><resultCode>00</resultCode><resultMsg>정상입니다.</resultMsg></header>"
        f"<body><totalCount>{total_count}</totalCount><items>{body}</items></body></response>"
    )


def _events(start: int, count: int) -> list[dict[str, str]]:
    return [
        {
            "seq": str(index),
            "title": f"행사 {index}",
            "startDate": "20260901",
            "endDate": "20261130",
            "place": "장소",
            "area": "대전",
            "sigungu": "유성구",
        }
        for index in range(start, start + count)
    ]


class _Pages:
    """페이지 번호별 응답을 돌려주는 가짜 전송. 요청된 `PageNo`를 순서대로 기록한다."""

    def __init__(self, total_count: int, per_page: list[list[dict[str, str]]]) -> None:
        self._total_count = total_count
        self._per_page = per_page
        self.page_nos: list[str] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        page_no = request.url.params["PageNo"]
        self.page_nos.append(page_no)
        index = int(page_no) - 1
        items = self._per_page[index] if index < len(self._per_page) else []
        return httpx.Response(200, text=_event_xml(self._total_count, items))


def _client(handler, **kwargs) -> CultureApiClient:
    return CultureApiClient(
        service_key="key",
        base_url="https://example.test/cultureinfo",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=lambda _: None,
        **kwargs,
    )


def _collect(client: CultureApiClient, output_dir: Path, **kwargs):
    defaults = {
        "max_calls": 10,
        "daily_limit": 10000,
        "date_from": "20260907",
        "date_to": "20270907",
        "page_size": 2,
    }
    return collect_events(client=client, output_dir=output_dir, **(defaults | kwargs))


def _snapshot(output_dir: Path) -> dict:
    path = output_dir / JOB / f"snapshot-{today_kst()}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def test_collects_every_page_into_one_snapshot(tmp_path: Path) -> None:
    """`totalCount`를 채울 때까지 페이지를 넘기고, 결과는 파일 하나에 모인다."""
    pages = _Pages(5, [_events(0, 2), _events(2, 2), _events(4, 1)])
    result = _collect(_client(pages), tmp_path)

    assert result.stop_reason is StopReason.COMPLETED
    assert pages.page_nos == ["1", "2", "3"]
    assert result.items_collected == 5

    snapshot = _snapshot(tmp_path)
    assert snapshot["completed"] is True
    assert snapshot["totalCount"] == 5
    assert len(snapshot["items"]) == 5


def test_preserves_event_period(tmp_path: Path) -> None:
    """행사 시작·종료 일자가 원본 그대로 남는다. 낡음 판정의 유일한 근거다 (#56)."""
    pages = _Pages(1, [_events(0, 1)])
    _collect(_client(pages), tmp_path)

    item = _snapshot(tmp_path)["items"][0]
    assert item["startDate"] == "20260901"
    assert item["endDate"] == "20261130"


def test_snapshot_records_query_period(tmp_path: Path) -> None:
    """어느 기간을 물어본 스냅샷인지가 남는다. 상시 갱신 소스라 질의 조건이 곧 해석 조건이다."""
    _collect(_client(_Pages(1, [_events(0, 1)])), tmp_path)

    snapshot = _snapshot(tmp_path)
    assert (snapshot["from"], snapshot["to"]) == ("20260907", "20270907")
    assert snapshot["fetchedAt"]


def test_stops_at_max_calls(tmp_path: Path) -> None:
    """상한에 닿으면 받은 데까지만 남기고 정상 종료한다."""
    pages = _Pages(100, [_events(0, 2), _events(2, 2), _events(4, 2)])
    result = _collect(_client(pages), tmp_path, max_calls=2)

    assert result.stop_reason is StopReason.MAX_CALLS_REACHED
    assert pages.page_nos == ["1", "2"]
    assert _snapshot(tmp_path)["completed"] is False


def test_daily_quota_exhausted_is_a_normal_stop(tmp_path: Path) -> None:
    """게이트웨이가 한도 초과를 알리면 실패가 아니라 정상 종료다. 장부는 소진으로 맞춘다."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params["PageNo"] == "1":
            return httpx.Response(200, text=_event_xml(100, _events(0, 2)))
        return httpx.Response(
            200,
            text="<OpenAPI_ServiceResponse><cmmMsgHeader>"
            "<returnReasonCode>22</returnReasonCode>"
            "</cmmMsgHeader></OpenAPI_ServiceResponse>",
        )

    result = _collect(_client(handler), tmp_path)

    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert result.quota_remaining == 0
    assert _snapshot(tmp_path)["items"]  # 한도를 만나기 전에 받은 건 남는다


def test_quota_is_shared_across_runs_on_the_same_day(tmp_path: Path) -> None:
    """장부가 파일에 남으므로, 같은 날 두 번째 실행은 남은 잔량만큼만 호출한다."""
    pages = _Pages(100, [_events(i, 2) for i in range(0, 20, 2)])
    client = _client(pages)

    _collect(client, tmp_path, max_calls=10, daily_limit=3)
    second = _collect(client, tmp_path, max_calls=10, daily_limit=3)

    assert len(pages.page_nos) == 3
    assert second.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert second.calls_used == 0


def test_zero_call_run_keeps_the_existing_snapshot(tmp_path: Path) -> None:
    """한 콜도 못 쓴 실행이 같은 날 받아 둔 스냅샷을 덮어쓰지 않는다."""
    _collect(_client(_Pages(1, [_events(0, 1)])), tmp_path)
    before = _snapshot(tmp_path)

    _collect(_client(_Pages(1, [_events(0, 1)])), tmp_path, max_calls=0)

    assert _snapshot(tmp_path) == before


def test_api_error_code_is_raised(tmp_path: Path) -> None:
    """한도 초과가 아닌 오류 코드는 삼키지 않는다. 키가 틀린 채로 며칠이 지나면 안 된다."""

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text='<?xml version="1.0"?><response><header><resultCode>30</resultCode>'
            "<resultMsg>SERVICE KEY IS NOT REGISTERED ERROR</resultMsg></header></response>",
        )

    with pytest.raises(CultureApiError, match="resultCode=30"):
        _collect(_client(handler), tmp_path)


def test_retries_only_on_retryable_status(tmp_path: Path) -> None:
    """503은 다시 보내면 풀릴 수 있고, 상한까지 갔는데도 안 되면 실패로 올린다."""
    attempts = {"count": 0}

    def handler(_: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        return httpx.Response(503, text="<error/>")

    with pytest.raises(CultureApiError, match="재시도"):
        _collect(_client(handler, max_retries=2), tmp_path)

    assert attempts["count"] == 3


# ---- 상세 조회 (#101) ----


def _detail_xml(items: list[dict[str, str]]) -> str:
    body = "".join(
        "<item>" + "".join(f"<{k}>{v}</{k}>" for k, v in item.items()) + "</item>" for item in items
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<response><header><resultCode>00</resultCode><resultMsg>정상입니다.</resultMsg></header>"
        f"<body><items>{body}</items></body></response>"
    )


def test_detail_keeps_empty_contents1_as_empty_string() -> None:
    """빈 `contents1`도 키가 남는다 — 결측률을 재려면 "비어 있음"이 값으로 보여야 한다."""
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params["seq"])
        return httpx.Response(
            200,
            text=_detail_xml(
                [{"seq": "393376", "contents1": "", "placeAddr": "서울 종로구 이화장길 26"}]
            ),
        )

    detail = _client(handler).fetch_event_detail(seq="393376")

    assert seen == ["393376"]
    assert detail.item == {"seq": "393376", "contents1": "", "placeAddr": "서울 종로구 이화장길 26"}
    assert not detail.quota_exceeded


def test_detail_without_item_is_none() -> None:
    """목록에는 있는데 상세가 항목을 주지 않으면 실패가 아니라 `None`이다."""
    detail = _client(lambda _: httpx.Response(200, text=_detail_xml([]))).fetch_event_detail(
        seq="1"
    )

    assert detail.item is None


def test_detail_quota_exceeded_is_a_value() -> None:
    """상세도 한도 초과를 예외가 아니라 반환값으로 알린다."""

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text="<OpenAPI_ServiceResponse><cmmMsgHeader>"
            "<returnReasonCode>22</returnReasonCode>"
            "</cmmMsgHeader></OpenAPI_ServiceResponse>",
        )

    detail = _client(handler).fetch_event_detail(seq="1")

    assert detail.quota_exceeded
    assert detail.item is None
