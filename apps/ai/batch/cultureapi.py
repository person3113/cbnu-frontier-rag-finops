"""
이 모듈은 한국문화정보원 **한눈에보는문화정보 1콜**을 담당하는 클라이언트입니다 — 목록 · 상세 조회.

상위(호출자): batch.collect_culture(행사 스냅샷 수집 루프) ·
             scripts/measure/culture_detail_coverage.py(상세 필드 보유율 측정, #101)
하위(협력 모듈): httpx(HTTP) · xml.etree(응답 파싱) · app.config(인증키·기본 URL·타임아웃)
워크플로우 단계: 스냅샷 수집 루프 -> [1콜 요청 · 재시도 · 응답 분류] -> 스냅샷 저장

BUSINESS: 보조 소스다(ADR-005). 주 소스인 TourAPI가 K-4를 단독으로 채우므로 여기서 받는
          공연·전시는 **`S-01`이 약속한 "문화행사" 쪽을 채우는 것**이 목적이다.
          일 10,000콜에 1콜당 1,000건이라 전량이 몇 콜이다 — TourAPI와 달리 한도가
          일정을 제약하지 않는다.

NOTE: **이 API는 JSON을 주지 않는다.** `_type=json`에 해당하는 파라미터가 없고 응답은 항상
      `application/xml`이다(2026-09-07 실측). TourAPI 클라이언트와 구조가 같은데도 파서를
      공유하지 않는 이유가 이것이다.

NOTE: 일일 한도 초과는 **예외가 아니라 반환값**이다. 호출자가 정상 종료해야 하는 상황이라
      실패와 같은 자리에서 처리되면 안 된다 — 재시도 대상도 아니다.
"""

from __future__ import annotations

import re
import time
import xml.etree.ElementTree as ElementTree
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import httpx

# data.go.kr 게이트웨이의 일일 트래픽 초과 코드. `batch/tourapi.py`와 같은 값인 이유는
# **두 API가 같은 게이트웨이 뒤에 있기 때문이다** — 서비스가 달라도 게이트웨이 오류는 같다.
# 상수를 공유하지 않는 건 두 소스의 수집기를 서로 묶지 않기 위해서다.
QUOTA_EXCEEDED_CODE = "22"

# 이 서비스의 정상 코드는 `00`이다. TourAPI(`0000`)와 자릿수가 다르므로 둘 다 받는다 —
# 같은 포털이 서비스마다 다른 폭을 쓴다.
_OK_CODES = frozenset({"00", "0000"})

# 게이트웨이가 인증·한도 오류를 낼 때 쓰는 봉투. 서비스 응답과 태그 이름이 다르다.
_GATEWAY_REASON_CODE = re.compile(r"<returnReasonCode>\s*(\d+)\s*</returnReasonCode>")

# 재시도해서 풀릴 수 있는 상태 코드. 4xx는 요청 자체가 틀린 것이라 다시 보내도 같다.
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class CultureApiError(Exception):
    """조회가 실패했다. 재시도 상한까지 갔거나, 재시도해도 소용없는 응답이다."""


@dataclass(frozen=True)
class EventPage:
    """행사 목록 1페이지의 결과.

    Attributes:
        page_no: 요청한 `PageNo`.
        total_count: API가 알려준 전체 건수. 끝 판정의 유일한 근거다.
        items: 원본 항목 배열. **가공하지 않는다** — 정제는 #55다.
        quota_exceeded: 일일 한도를 다 썼다. 이 값이 참이면 `items`는 비어 있다.
    """

    page_no: int
    total_count: int
    items: list[dict[str, Any]]
    quota_exceeded: bool = False


@dataclass(frozen=True)
class EventDetail:
    """행사 상세 1건의 결과.

    Attributes:
        seq: 요청한 행사 식별자.
        item: 원본 항목. 목록에 없는 `contents1` · `placeAddr` · `price` 등이 여기 온다.
            **API가 항목을 주지 않았으면 `None`이다** — 목록에는 있는데 상세가 비는 경우다.
        quota_exceeded: 일일 한도를 다 썼다. 이 값이 참이면 `item`은 `None`이다.
    """

    seq: str
    item: dict[str, str] | None
    quota_exceeded: bool = False


class CultureApiClient:
    """문화정보 행사 목록 조회 클라이언트. 재시도 상한과 타임아웃을 갖는다.

    Args:
        service_key: 공공데이터포털 인증키의 **Decoding 값**. httpx가 쿼리를 직접
            인코딩하므로 Encoding 값을 주면 이중 인코딩돼 인증에 실패한다.
        base_url: 서비스 기본 URL (`.../B553457/cultureinfo`).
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

    def fetch_event_page(
        self, *, endpoint: str, page_no: int, page_size: int, params: dict[str, str]
    ) -> EventPage:
        """행사 목록 1페이지를 받아옵니다. **호출 1콜을 소비합니다.**

        Args:
            endpoint: 목록 조회 오퍼레이션 이름 (예: `period2`).
            page_no: 요청할 페이지 번호. 1부터 시작한다.
            page_size: `numOfrows`. 1,000까지 실제로 받아 온다(2026-09-07 실측).
            params: 수집 대상을 좁히는 추가 파라미터 (`from` · `to` 등).

        Returns:
            받은 페이지. 일일 한도가 소진된 경우 `quota_exceeded`가 참인 빈 페이지.

        Raises:
            CultureApiError: 재시도 상한까지 실패했거나 재시도해도 소용없는 응답이다.
        """
        query = {
            "serviceKey": self._service_key,
            "PageNo": str(page_no),
            "numOfrows": str(page_size),
            **params,
        }
        response = self._get_with_retry(f"{self._base_url}/{endpoint}", query)
        root = self._parse_root(response)
        if root is None:
            return EventPage(page_no=page_no, total_count=0, items=[], quota_exceeded=True)
        return EventPage(
            page_no=page_no,
            total_count=int((root.findtext("./body/totalCount") or "0").strip() or 0),
            items=[_item_of(node) for node in root.iterfind("./body/items/item")],
        )

    def fetch_event_detail(self, *, seq: str, endpoint: str = "detail2") -> EventDetail:
        """행사 상세 1건을 받아옵니다. **호출 1콜을 소비합니다.**

        Args:
            seq: 목록 항목의 `seq`.
            endpoint: 상세 조회 오퍼레이션 이름.

        Returns:
            받은 상세. 일일 한도가 소진된 경우 `quota_exceeded`가 참이다.

        Raises:
            CultureApiError: 재시도 상한까지 실패했거나 재시도해도 소용없는 응답이다.
        """
        query = {"serviceKey": self._service_key, "seq": seq}
        response = self._get_with_retry(f"{self._base_url}/{endpoint}", query)
        root = self._parse_root(response)
        if root is None:
            return EventDetail(seq=seq, item=None, quota_exceeded=True)
        node = root.find("./body/items/item")
        return EventDetail(seq=seq, item=_item_of(node) if node is not None else None)

    # ---- HTTP ----

    def _get_with_retry(self, url: str, query: dict[str, str]) -> httpx.Response:
        """429·5xx에만 재시도합니다. 재시도 횟수는 상한이 있고, 대기는 지수 백오프입니다."""
        last_error = ""
        for attempt in range(self._max_retries + 1):
            try:
                response = self._client.get(url, params=query)
            except httpx.HTTPError as exc:
                # 타임아웃·연결 실패. 실측 중에도 한 번 났다 — 상대가 죽었을 수도, 잠깐
                # 흔들린 것일 수도 있어 재시도한다.
                last_error = f"{type(exc).__name__}: {exc}"
            else:
                if response.status_code not in _RETRYABLE_STATUS:
                    return response
                last_error = f"HTTP {response.status_code}"

            if attempt < self._max_retries:
                self._sleep(2**attempt)

        raise CultureApiError(f"재시도 {self._max_retries}회 후에도 실패했다 ({last_error})")

    # ---- 응답 분류 ----

    def _parse_root(self, response: httpx.Response) -> ElementTree.Element | None:
        """XML 응답을 분류합니다. 한도 초과만 실패에서 갈라내 `None`으로 돌려줍니다.

        NOTE: 목록과 상세가 같은 봉투(`header` · `body/items/item`)를 쓰므로 분류는 여기
              한 곳이다. 한도 초과를 예외가 아닌 `None`으로 두는 이유는 모듈 상단 NOTE와 같다.
        """
        text = response.text
        if _gateway_reason_code(text) == QUOTA_EXCEEDED_CODE:
            return None

        try:
            root = ElementTree.fromstring(text)
        except ElementTree.ParseError:
            raise CultureApiError(
                f"XML이 아닌 응답 (HTTP {response.status_code}): {text[:300]}"
            ) from None

        if response.status_code >= 400:
            raise CultureApiError(f"HTTP {response.status_code}: {text[:300]}")

        result_code = (root.findtext("./header/resultCode") or "").strip()
        if result_code == QUOTA_EXCEEDED_CODE:
            return None
        if result_code not in _OK_CODES:
            result_msg = (root.findtext("./header/resultMsg") or "").strip()
            raise CultureApiError(f"문화정보 API 오류 resultCode={result_code} msg={result_msg!r}")
        return root


def _gateway_reason_code(text: str) -> str | None:
    return match.group(1) if (match := _GATEWAY_REASON_CODE.search(text)) else None


def _item_of(node: ElementTree.Element) -> dict[str, str]:
    """`<item>` 하나를 평평한 딕셔너리로 옮깁니다.

    NOTE: 자식이 전부 잎 노드라 재귀하지 않습니다. 값이 빈 태그(`<contents1/>`)면 `None`이
          오므로 빈 문자열로 맞춥니다 — **비어 있다는 사실 자체가 정제(#55)의 입력**이라
          키를 지우지는 않습니다.
    """
    return {child.tag: (child.text or "").strip() for child in node}
