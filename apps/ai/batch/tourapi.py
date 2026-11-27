"""
이 모듈은 한국관광공사 TourAPI 4.0 **1콜**을 담당하는 클라이언트입니다 — 목록 조회와 상세 조회.

상위(호출자): batch.collect_tour(목록 수집 루프) · batch.collect_tour_detail(상세 수집 루프)
              · batch.collect_tour_course(여행코스 구성 장소 수집 루프)
하위(협력 모듈): httpx(HTTP) · app.config(인증키·기본 URL·타임아웃)
워크플로우 단계: 수집 루프 -> [1콜 요청 · 재시도 · 응답 분류] -> 페이지/상세 저장

BUSINESS: 개발계정은 하루 1,000콜이다(ADR-005). 목록은 1콜에 100건을 받아 전량이 498콜이지만,
          상세(`overview`)는 **콘텐츠 1건당 1콜**이라 같은 한도에서 21,103건에 21일이 걸린다.
          두 조회가 한 클라이언트에 있는 이유는 **같은 일일 장부를 나눠 쓰기 때문이다** —
          한도는 오퍼레이션이 아니라 인증키에 붙는다.

NOTE: 일일 한도 초과는 **예외가 아니라 반환값**이다. 호출자가 정상 종료해야 하는 상황이라
      실패와 같은 자리에서 처리되면 안 된다 — 다음 실행이 이어받는다. 게이트웨이가 이걸
      `resultCode=22`로도, **본문 없는 HTTP 429로도** 알려 오므로 분류가 두 갈래다(#123).
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

# data.go.kr 게이트웨이의 일일 트래픽 초과 코드. 정상 응답 본문(JSON)으로도, 게이트웨이가
# 만든 XML로도 같은 값이 온다.
QUOTA_EXCEEDED_CODE = "22"
_OK_CODE = "0000"

# 게이트웨이가 오류를 XML로 낼 때가 있다 — `_type=json`을 줘도 그렇다. 그 경우 본문이
# JSON이 아니라 파싱이 먼저 깨지므로, 코드만 문자열에서 직접 뽑는다.
_XML_REASON_CODE = re.compile(r"<returnReasonCode>\s*(\d+)\s*</returnReasonCode>")

# 재시도해서 풀릴 수 있는 상태 코드. 4xx는 요청 자체가 틀린 것이라 다시 보내도 같다.
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})

# BUSINESS: 429는 두 가지다 — 잠깐의 스로틀링이거나, 일일 한도가 바닥난 것이다. 응답 본문이
#           비어 있어 둘을 구별할 단서가 없으므로 **재시도가 가른다**: 몇 초 뒤에도 429면
#           한도 소진으로 본다. 스로틀링이면 그 사이에 풀린다.
_RATE_LIMIT_STATUS = 429


class TourApiError(Exception):
    """조회가 실패했다. 재시도 상한까지 갔거나, 재시도해도 소용없는 응답이다."""


class _RateLimitExhausted(Exception):
    """재시도를 다 쓰고도 429였다. 클라이언트 안에서만 쓰는 제어 흐름 신호다.

    밖으로는 예외가 아니라 `quota_exceeded`가 참인 반환값으로 나간다 — 모듈 최상단 NOTE.
    """


@dataclass(frozen=True)
class _Envelope:
    """정상 분류된 응답 봉투. 목록·상세가 공유하는 중간 표현이다."""

    total_count: int = 0
    items: list[dict[str, Any]] = field(default_factory=list)
    quota_exceeded: bool = False


@dataclass(frozen=True)
class ListPage:
    """목록 조회 1페이지의 결과.

    Attributes:
        page_no: 요청한 `pageNo`.
        total_count: API가 알려준 전체 건수. 끝 판정의 유일한 근거다.
        items: 원본 항목 배열. **가공하지 않는다** — 정제는 #55다.
        quota_exceeded: 일일 한도를 다 썼다. 이 값이 참이면 `items`는 비어 있다.
    """

    page_no: int
    total_count: int
    items: list[dict[str, Any]]
    quota_exceeded: bool = False


@dataclass(frozen=True)
class Detail:
    """상세 조회 1건의 결과. **1콜을 썼다는 사실 자체가 이 값의 의미다.**

    Attributes:
        content_id: 요청한 `contentId`.
        items: 원본 상세 항목 **전부**. **가공하지 않는다** — 정제는 #55다.
        found: 콘텐츠가 존재했다. 거짓이면 `items`는 비어 있다.
        quota_exceeded: 일일 한도를 다 썼다. 이 값이 참이면 `items`는 비어 있다.

    NOTE: `found`가 거짓인 것과 `quota_exceeded`가 참인 것은 **호출자에게 정반대 의미다.**
          전자는 그 1콜이 소비됐고 다음 대상으로 넘어가야 하는 정상 결과이고, 후자는
          그 대상을 아직 못 받았으니 진행 지점을 **그대로 둬야** 하는 상황이다.

    NOTE: 항목이 리스트인 이유는 **오퍼레이션마다 행 수가 다르기 때문이다.** `detailCommon2`는
          콘텐츠당 1행이지만 `detailInfo2`는 **여행코스의 구성 장소 수만큼** 행을 준다(#280).
          첫 행만 남기면 코스가 어디를 도는지가 통째로 사라진다. 1행만 쓰는 호출자를 위해
          `item`을 남겨 뒀다.
    """

    content_id: str
    items: list[dict[str, Any]] = field(default_factory=list)
    found: bool = True
    quota_exceeded: bool = False

    @property
    def item(self) -> dict[str, Any] | None:
        """첫 행. 콘텐츠당 1행인 오퍼레이션(`detailCommon2`)의 호출자가 쓴다."""
        return self.items[0] if self.items else None


class TourApiClient:
    """TourAPI 조회 클라이언트. 재시도 상한과 타임아웃을 갖는다.

    Args:
        service_key: 공공데이터포털 인증키의 **Decoding 값**. httpx가 쿼리를 직접
            인코딩하므로 Encoding 값을 주면 이중 인코딩돼 인증에 실패한다.
        base_url: 서비스 기본 URL (`.../B551011/KorService2`).
        client: HTTP 클라이언트. 테스트가 가짜 전송을 끼워 넣는 자리다.
        max_retries: 429·5xx에 대한 재시도 상한. 0이면 재시도하지 않는다.
        sleep: 재시도 대기 함수. 테스트에서 실제로 자지 않기 위해 주입한다.
    """

    def __init__(
        self,
        *,
        service_key: str,
        base_url: str,
        client: httpx.Client,
        max_retries: int = 3,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._service_key = service_key
        self._base_url = base_url.rstrip("/")
        self._client = client
        self._max_retries = max_retries
        self._sleep = sleep

    def fetch_list_page(
        self, *, endpoint: str, page_no: int, page_size: int, params: dict[str, str]
    ) -> ListPage:
        """목록 1페이지를 받아옵니다. **호출 1콜을 소비합니다.**

        Args:
            endpoint: 목록 조회 오퍼레이션 이름 (예: `areaBasedList2`).
            page_no: 요청할 페이지 번호. 1부터 시작한다.
            page_size: `numOfRows`.
            params: 수집 대상을 좁히는 추가 파라미터 (`areaCode` · `contentTypeId` 등).

        Returns:
            받은 페이지. 일일 한도가 소진된 경우 `quota_exceeded`가 참인 빈 페이지 —
            게이트웨이가 `resultCode=22`로 알려 오든 HTTP 429로 알려 오든 같다.

        Raises:
            TourApiError: 한도와 무관한 사유로 재시도 상한까지 실패했거나(5xx·타임아웃),
                재시도해도 소용없는 응답이다(인증키 오류 등).
        """
        query = {
            "serviceKey": self._service_key,
            "MobileOS": "ETC",
            "MobileApp": "frontier-rag",
            "_type": "json",
            "numOfRows": str(page_size),
            "pageNo": str(page_no),
            **params,
        }
        url = f"{self._base_url}/{endpoint}"

        try:
            response = self._get_with_retry(url, query)
        except _RateLimitExhausted:
            return ListPage(page_no=page_no, total_count=0, items=[], quota_exceeded=True)

        envelope = self._parse(response)
        if envelope.quota_exceeded:
            return ListPage(page_no=page_no, total_count=0, items=[], quota_exceeded=True)
        return ListPage(page_no=page_no, total_count=envelope.total_count, items=envelope.items)

    def fetch_detail(
        self, *, endpoint: str, content_id: str, params: dict[str, str] | None = None
    ) -> Detail:
        """콘텐츠 1건의 상세를 받아옵니다. **호출 1콜을 소비합니다.**

        상세 수집 루프의 유일한 네트워크 단계다. `overview`가 여기서만 나오므로
        (목록 응답에는 없다) RAG 텍스트의 확보 경로가 이 메서드 하나다.

        Args:
            endpoint: 상세 조회 오퍼레이션 이름 (예: `detailCommon2` · `detailInfo2`).
            content_id: 조회할 `contentId`.
            params: 오퍼레이션이 추가로 요구하는 파라미터. `detailInfo2`는 `contentTypeId`를
                같이 받아야 어떤 반복정보를 낼지 정한다(#280).

        Returns:
            받은 상세. **행이 여럿이면 여럿 그대로 담는다** — `detailInfo2`의 여행코스는
            구성 장소 수만큼 행이 온다. 콘텐츠가 없으면 `found`가 거짓, 일일 한도 소진이면
            `quota_exceeded`가 참인 값 — 한도 소진은 `resultCode=22`로도 HTTP 429로도 온다.

        Raises:
            TourApiError: 한도와 무관한 사유로 재시도 상한까지 실패했거나(5xx·타임아웃),
                재시도해도 소용없는 응답이다(인증키 오류 등).
        """
        query = {
            "serviceKey": self._service_key,
            "MobileOS": "ETC",
            "MobileApp": "frontier-rag",
            "_type": "json",
            "contentId": content_id,
            **(params or {}),
        }
        try:
            response = self._get_with_retry(f"{self._base_url}/{endpoint}", query)
        except _RateLimitExhausted:
            return Detail(content_id=content_id, quota_exceeded=True)

        envelope = self._parse(response)

        if envelope.quota_exceeded:
            return Detail(content_id=content_id, quota_exceeded=True)
        if not envelope.items:
            # 목록에는 있는데 상세가 비었다. 소스가 갱신되는 데이터라 목록 수집 시점 이후
            # 삭제된 콘텐츠가 있다. 1콜은 이미 나갔으므로 실패가 아니라 결과로 다룬다.
            return Detail(content_id=content_id, found=False)
        return Detail(content_id=content_id, items=envelope.items)

    # ---- HTTP ----

    def _get_with_retry(self, url: str, query: dict[str, str]) -> httpx.Response:
        """429·5xx에만 재시도합니다. 재시도 횟수는 상한이 있고, 대기는 지수 백오프입니다.

        Raises:
            _RateLimitExhausted: 재시도를 다 쓰고도 429였다. 호출자가 한도 소진으로 바꾼다.
            TourApiError: 그 밖의 사유로 재시도 상한까지 실패했다.
        """
        last_error = ""
        last_status = 0
        for attempt in range(self._max_retries + 1):
            try:
                response = self._client.get(url, params=query)
            except httpx.HTTPError as exc:
                # 타임아웃·연결 실패. 상대가 죽었을 수도, 잠깐 흔들린 것일 수도 있어 재시도한다.
                last_error = f"{type(exc).__name__}: {exc}"
                last_status = 0
            else:
                if response.status_code not in _RETRYABLE_STATUS:
                    return response
                last_error = f"HTTP {response.status_code}"
                last_status = response.status_code

            if attempt < self._max_retries:
                self._sleep(2**attempt)

        if last_status == _RATE_LIMIT_STATUS:
            raise _RateLimitExhausted(last_error)
        raise TourApiError(f"재시도 {self._max_retries}회 후에도 실패했다 ({last_error})")

    # ---- 응답 분류 ----

    def _parse(self, response: httpx.Response) -> _Envelope:
        """목록·상세가 **같은 응답 봉투를 쓰므로** 분류도 한 곳에서 합니다."""
        try:
            payload = response.json()
        except ValueError:
            # 게이트웨이가 XML 오류를 냈다. 일일 한도 초과인지만 가려내고 나머지는 실패다.
            text = response.text
            if _reason_code(text) == QUOTA_EXCEEDED_CODE:
                return _Envelope(quota_exceeded=True)
            raise TourApiError(
                f"JSON이 아닌 응답 (HTTP {response.status_code}): {text[:300]}"
            ) from None

        if response.status_code >= 400:
            raise TourApiError(f"HTTP {response.status_code}: {str(payload)[:300]}")

        body = payload.get("response", {})
        header = body.get("header", {})
        result_code = str(header.get("resultCode", ""))

        if result_code == QUOTA_EXCEEDED_CODE:
            return _Envelope(quota_exceeded=True)
        if result_code != _OK_CODE:
            raise TourApiError(
                f"TourAPI 오류 resultCode={result_code} msg={header.get('resultMsg')!r}"
            )

        return _Envelope(
            total_count=int(body.get("body", {}).get("totalCount") or 0),
            items=_items_of(body.get("body", {})),
        )


def _reason_code(text: str) -> str | None:
    match = _XML_REASON_CODE.search(text)
    return match.group(1) if match else None


def _items_of(body: dict[str, Any]) -> list[dict[str, Any]]:
    """`items`에서 항목 배열을 꺼냅니다.

    NOTE: 결과가 0건이면 TourAPI는 `items`를 객체가 아니라 **빈 문자열**로 준다.
          그대로 인덱싱하면 마지막 페이지 다음에서 타입 오류로 죽는다.
    """
    items = body.get("items")
    if not isinstance(items, dict):
        return []
    item = items.get("item") or []
    return item if isinstance(item, list) else [item]
