"""
이 모듈은 TourAPI **상세 수집**의 대상 선정·중단 재개·호출 상한을 고정합니다.

대상: batch.targets(대상·순서) · batch.collect_tour_detail(상세 루프) · batch.tourapi(상세 1콜)
워크플로우 단계: 목록 수집(#53) -> [상세 수집 계층 검증] -> 정제(#55) -> 임베딩·적재(#26)

NOTE: 실호출은 없습니다. `httpx.MockTransport`로 응답을 만듭니다 — 검증 한 번이 일일
      1,000콜을 갉아먹으면 안 되고(`CONVENTIONS.md` 1절), 상세는 1건이 1콜이라
      목록보다 더 그렇습니다.

NOTE: 이어받기는 "다음 실행이 어느 `contentId`를 요청했는가"로만 검증합니다. 상태 파일의
      필드를 직접 읽으면 저장 포맷을 바꾸는 순간 테스트가 같이 죽고, 정작 **처음부터 다시
      도는 회귀는 못 잡습니다.**
"""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from batch.collect_tour_detail import StopReason, collect_details
from batch.state import today_kst
from batch.targets import load_or_build
from batch.tourapi import TourApiClient

LIST_JOB = "tour-area-list"
TYPES = ("12", "14", "15")


def _write_list_pages(output_dir: Path, items: list[dict]) -> None:
    """목록 수집(#53)의 산출물을 흉내 냅니다. 상세는 이 파일들에서만 대상을 얻습니다."""
    job_dir = output_dir / LIST_JOB
    job_dir.mkdir(parents=True, exist_ok=True)
    for page_no, start in enumerate(range(0, len(items), 10), start=1):
        (job_dir / f"page-{page_no:06d}.json").write_text(
            json.dumps(
                {"pageNo": page_no, "totalCount": len(items), "items": items[start : start + 10]},
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )


def _list_items(per_type: dict[str, int]) -> list[dict]:
    return [
        {"contentid": f"{type_id}{index:03d}", "contenttypeid": type_id, "title": "제목"}
        for type_id, count in per_type.items()
        for index in range(count)
    ]


class _Recorder:
    """요청된 `contentId`를 순서대로 기록하는 가짜 전송."""

    def __init__(self, handler) -> None:
        self.content_ids: list[str] = []
        self._handler = handler

    def __call__(self, request: httpx.Request) -> httpx.Response:
        content_id = request.url.params["contentId"]
        self.content_ids.append(content_id)
        return self._handler(content_id, len(self.content_ids))


def _ok(content_id: str, *, overview: str = "설명문이다.") -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "response": {
                "header": {"resultCode": "0000", "resultMsg": "OK"},
                "body": {
                    "items": {
                        "item": [{"contentid": content_id, "title": "제목", "overview": overview}]
                    },
                    "numOfRows": 1,
                    "pageNo": 1,
                    "totalCount": 1,
                },
            }
        },
    )


def _always_ok(content_id: str, _call_no: int) -> httpx.Response:
    return _ok(content_id)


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
    return collect_details(
        client=_client(recorder),
        output_dir=tmp_path,
        max_calls=max_calls,
        daily_limit=daily_limit,
        content_type_ids=TYPES,
        shard_size=shard_size,
        on_progress=None,
    )


# ---- 대상 선정 (ADR-016) ----


def test_targets_drop_content_types_outside_the_recommend_domain(tmp_path: Path) -> None:
    """추천 도메인 밖 타입이 남으면 21일이어야 할 수집이 50일이 된다."""
    _write_list_pages(tmp_path, _list_items({"12": 3, "39": 5, "14": 2}))

    targets = load_or_build(
        tmp_path / "t.json", list_dir=tmp_path / LIST_JOB, content_type_ids=("12", "14")
    )

    assert len(targets) == 5
    assert all(not cid.startswith("39") for cid in targets.content_ids)


def test_targets_interleave_content_types(tmp_path: Path) -> None:
    """어느 지점에서 멈춰도 타입이 고루 섞여 있어야 한다 — 중단 지점이 곧 데이터셋 경계다."""
    _write_list_pages(tmp_path, _list_items({"12": 3, "14": 3, "15": 1}))

    targets = load_or_build(
        tmp_path / "t.json", list_dir=tmp_path / LIST_JOB, content_type_ids=TYPES
    )

    assert [cid[:2] for cid in targets.content_ids] == ["12", "14", "15", "12", "14", "12", "14"]


def test_targets_are_fixed_once_built(tmp_path: Path) -> None:
    """목록이 나중에 늘어도 순서가 흔들리면 안 된다. 인덱스가 다른 콘텐츠를 가리키게 된다."""
    _write_list_pages(tmp_path, _list_items({"12": 2}))
    first = load_or_build(tmp_path / "t.json", list_dir=tmp_path / LIST_JOB, content_type_ids=TYPES)

    _write_list_pages(tmp_path, _list_items({"12": 2, "14": 5}))
    second = load_or_build(
        tmp_path / "t.json", list_dir=tmp_path / LIST_JOB, content_type_ids=TYPES
    )

    assert second.content_ids == first.content_ids


def test_missing_list_result_is_refused(tmp_path: Path) -> None:
    """목록 없이 상세를 시작하면 받을 대상이 없다. 조용히 0건으로 끝나면 안 된다."""
    with pytest.raises(FileNotFoundError):
        load_or_build(tmp_path / "t.json", list_dir=tmp_path / LIST_JOB, content_type_ids=TYPES)


# ---- 호출 상한 ----


def test_detail_collect_never_exceeds_max_calls(tmp_path: Path) -> None:
    """상세는 1건이 1콜이라 상한이 없으면 한 번 실행에 하루치가 통째로 나간다."""
    _write_list_pages(tmp_path, _list_items({"12": 10}))
    recorder = _Recorder(_always_ok)

    result = _run(tmp_path, recorder, max_calls=3)

    assert len(recorder.content_ids) == 3
    assert result.stop_reason is StopReason.MAX_CALLS_REACHED


# ---- 중단 · 재개 ----


def test_rerun_resumes_from_the_next_target(tmp_path: Path) -> None:
    """21일짜리 수집이라 재개가 깨지면 매일 같은 앞부분만 다시 받는다."""
    _write_list_pages(tmp_path, _list_items({"12": 5}))
    first = _Recorder(_always_ok)
    _run(tmp_path, first, max_calls=2)

    resumed = _Recorder(_always_ok)
    _run(tmp_path, resumed, max_calls=2)

    assert len(first.content_ids) == 2
    assert set(resumed.content_ids).isdisjoint(first.content_ids)


def test_completed_job_makes_no_further_calls(tmp_path: Path) -> None:
    """끝난 수집을 다시 돌려도 콜이 나가면 안 된다 — 그 콜만큼 다음 날이 밀린다."""
    _write_list_pages(tmp_path, _list_items({"12": 2}))
    _run(tmp_path, _Recorder(_always_ok), max_calls=10)

    again = _Recorder(_always_ok)
    result = _run(tmp_path, again, max_calls=10)

    assert again.content_ids == []
    assert result.stop_reason is StopReason.COMPLETED


def test_changed_target_set_refuses_to_resume(tmp_path: Path) -> None:
    """대상이 바뀌면 저장된 인덱스가 다른 콘텐츠를 가리킨다. 조용히 이어받으면 안 된다."""
    _write_list_pages(tmp_path, _list_items({"12": 4, "14": 4}))
    _run(tmp_path, _Recorder(_always_ok), max_calls=2)
    (tmp_path / "tour-detail" / "targets.json").unlink()

    with pytest.raises(ValueError, match="대상 집합"):
        collect_details(
            client=_client(_Recorder(_always_ok)),
            output_dir=tmp_path,
            max_calls=2,
            daily_limit=1000,
            content_type_ids=("12",),
            on_progress=None,
        )


# ---- 일일 한도 ----


def test_daily_quota_is_shared_with_the_list_collection(tmp_path: Path) -> None:
    """한도는 오퍼레이션이 아니라 인증키에 붙는다. 장부가 갈리면 하루에 두 배를 쓴다."""
    _write_list_pages(tmp_path, _list_items({"12": 10}))
    (tmp_path / "quota.json").write_text(
        json.dumps({"limit": 5, "date": today_kst(), "used": 3}), encoding="utf-8"
    )

    result = _run(tmp_path, _Recorder(_always_ok), max_calls=10, daily_limit=5)

    assert result.calls_used == 2
    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED


def test_quota_exceeded_response_keeps_the_target(tmp_path: Path) -> None:
    """받지 못한 대상은 진행 지점을 넘기면 안 된다. 넘기면 그 콘텐츠가 통째로 빠진다."""
    _write_list_pages(tmp_path, _list_items({"12": 5}))

    def _exceeded_on_second(content_id: str, call_no: int) -> httpx.Response:
        if call_no == 2:
            return httpx.Response(
                200,
                json={"response": {"header": {"resultCode": "22", "resultMsg": "LIMITED"}}},
            )
        return _ok(content_id)

    first = _Recorder(_exceeded_on_second)
    result = _run(tmp_path, first, max_calls=5)
    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED

    (tmp_path / "quota.json").unlink()
    resumed = _Recorder(_always_ok)
    _run(tmp_path, resumed, max_calls=1)

    assert resumed.content_ids == [first.content_ids[1]]


def test_persistent_429_is_quota_exhausted_and_keeps_the_target(tmp_path: Path) -> None:
    """한도 소진이 **본문 없는 429**로 올 때도 정상 종료하고 대상을 잃지 않는다 (#123).

    예외로 새어 나가면 무인 스케줄(#99)이 그날 몫 중간에 죽는데, 다음 날 장부는 새로
    1,000을 주므로 못 받은 만큼이 조용히 사라진다.
    """
    _write_list_pages(tmp_path, _list_items({"12": 5}))

    def _throttled_from_the_second(content_id: str, _call_no: int) -> httpx.Response:
        if content_id == "12000":
            return _ok(content_id)
        return httpx.Response(429)

    first = _Recorder(_throttled_from_the_second)
    result = _run(tmp_path, first, max_calls=5)

    assert result.stop_reason is StopReason.DAILY_QUOTA_EXHAUSTED
    assert result.calls_used == 2, "장부는 재시도가 아니라 대상 건수로 센다"

    (tmp_path / "quota.json").unlink()
    resumed = _Recorder(_always_ok)
    _run(tmp_path, resumed, max_calls=1)

    assert resumed.content_ids == ["12001"], "429로 못 받은 대상부터 다시 시작해야 한다"


# ---- 결측 · 삭제된 콘텐츠 ----


def test_empty_overview_is_collected_but_counted_separately(tmp_path: Path) -> None:
    """K-4는 `overview` 보유 건수로 센다. 받은 건수로 세면 실제보다 부풀려진다."""
    _write_list_pages(tmp_path, _list_items({"12": 4}))

    def _half_empty(content_id: str, call_no: int) -> httpx.Response:
        return _ok(content_id, overview="" if call_no % 2 == 0 else "설명문이다.")

    result = _run(tmp_path, _Recorder(_half_empty), max_calls=4)

    assert result.items_collected == 4
    assert result.with_overview == 2


def test_deleted_content_advances_without_a_saved_item(tmp_path: Path) -> None:
    """목록 수집 이후 삭제된 콘텐츠가 있다. 1콜은 이미 나갔으므로 실패가 아니라 결과다."""
    _write_list_pages(tmp_path, _list_items({"12": 3}))

    def _missing_first(content_id: str, call_no: int) -> httpx.Response:
        if call_no == 1:
            return httpx.Response(
                200,
                json={
                    "response": {
                        "header": {"resultCode": "0000", "resultMsg": "OK"},
                        "body": {"items": "", "numOfRows": 0, "pageNo": 1, "totalCount": 0},
                    }
                },
            )
        return _ok(content_id)

    result = _run(tmp_path, _Recorder(_missing_first), max_calls=3)

    assert result.not_found == 1
    assert result.items_collected == 2
    assert result.next_index == 3


# ---- 산출물 ----


def test_details_are_saved_in_shards_that_survive_a_restart(tmp_path: Path) -> None:
    """샤드를 다 채운 뒤에 쓰면 중단 시 그만큼이 다시 나가는 콜이 된다."""
    _write_list_pages(tmp_path, _list_items({"12": 6}))
    _run(tmp_path, _Recorder(_always_ok), max_calls=2, shard_size=4)

    shard = json.loads(
        (tmp_path / "tour-detail" / "detail-000000.json").read_text(encoding="utf-8")
    )
    assert len(shard["items"]) == 2

    _run(tmp_path, _Recorder(_always_ok), max_calls=2, shard_size=4)
    shard = json.loads(
        (tmp_path / "tour-detail" / "detail-000000.json").read_text(encoding="utf-8")
    )
    assert len(shard["items"]) == 4
    assert len({item["contentid"] for item in shard["items"]}) == 4


def test_progress_is_reported_while_running(tmp_path: Path) -> None:
    """며칠짜리 작업이라 진행 중 상태가 안 보이면 멈춘 것과 구분되지 않는다."""
    _write_list_pages(tmp_path, _list_items({"12": 6}))
    lines: list[str] = []

    collect_details(
        client=_client(_Recorder(_always_ok)),
        output_dir=tmp_path,
        max_calls=4,
        daily_limit=1000,
        content_type_ids=TYPES,
        progress_every=2,
        on_progress=lines.append,
    )

    assert len(lines) == 2
    assert lines[-1].startswith("progress 4/6 (66.7%)")
