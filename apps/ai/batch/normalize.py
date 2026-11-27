"""
이 모듈은 수집 원본의 **텍스트와 시도 표기를 하나의 형태로 맞춥니다.**

상위(호출자): batch.refine(정제본 변환)
하위(협력 모듈): app.region(표준 시도 표 — 검색의 질의 지역 필터와 같은 표를 쓴다)
워크플로우 단계: 수집(#53·#54·#56) -> [정규화] -> 정제본 레코드 조립 -> 청킹(#135) -> 적재(#26)

BUSINESS: `S-02`가 항목 상세를 **원문 그대로** 응답에 싣게 했으므로(ADR-006), 여기서 남긴
          텍스트가 곧 사용자가 읽는 문장이다. `<br>`이나 `&amp;`가 남으면 응답에 그대로
          나가고, 반대로 과하게 깎으면 검색에 필요한 정보가 사라진다. **지우는 것은 표현이고
          남기는 것은 내용**이라는 선을 이 모듈 하나가 긋는다.

NOTE: 시도 정규화가 여기 있는 이유는 두 소스의 표기가 다르기 때문이다 — TourAPI는 법정동
      코드(`lDongRegnCd`), 문화정보는 한글 축약명(`area`). 결합 키가 아니라 필터·표시용이고
      (ADR-017), 맞출 수 없는 표기는 **추측하지 않고 미상으로 남긴다.**
"""

from __future__ import annotations

import html
import re

from app.region import SIDO_BY_ALIAS, SIDO_NAMES

# 법정동 시도 코드 앞 2자리 -> 표준 시도명. TourAPI `lDongRegnCd`가 이 값이다.
# NOTE: 개편 전후 코드가 섞여 들어온다 — 강원은 `42`/`51`, 전북은 `45`/`52`가 같은 시도다.
#       둘 다 현재 이름 하나로 모은다.
_SIDO_BY_CODE = {
    "11": "서울특별시",
    "12": "전남광주통합특별시",
    "26": "부산광역시",
    "27": "대구광역시",
    "28": "인천광역시",
    "29": "광주광역시",
    "30": "대전광역시",
    "31": "울산광역시",
    "36": "세종특별자치시",
    "41": "경기도",
    "42": "강원특별자치도",
    "43": "충청북도",
    "44": "충청남도",
    "45": "전북특별자치도",
    "46": "전라남도",
    "47": "경상북도",
    "48": "경상남도",
    "50": "제주특별자치도",
    "51": "강원특별자치도",
    "52": "전북특별자치도",
}

# 줄바꿈으로 살릴 태그. 문단 구분은 내용이라 공백으로 뭉개면 문장 경계가 사라진다.
_BLOCK_TAG = re.compile(r"</?\s*(?:br|p|div|li|tr)\b[^>]*>", re.IGNORECASE)
_ANY_TAG = re.compile(r"<[^>]{0,200}>")

# 폭이 0이거나 눈에 보이지 않는 문자. 임베딩 입력에서 토큰만 늘린다.
_INVISIBLE = re.compile(r"[​-‏‪-‮﻿\xad]")

# 줄 안의 연속 공백. `\n`은 문단 구분이라 여기 넣지 않는다.
_INLINE_SPACE = re.compile(r"[^\S\n]+")
_BLANK_LINES = re.compile(r"\n{3,}")


def normalize_text(raw: str | None) -> str:
    """서술형 텍스트를 임베딩·응답에 바로 쓸 수 있는 형태로 폅니다.

    지우는 것은 **표현**(HTML 태그·엔티티·보이지 않는 문자·중복 공백)이고, 남기는 것은
    **내용**(문장·문단 구분)이다. 문단은 빈 줄 하나까지만 남긴다.

    Args:
        raw: 원본 텍스트. `None`이나 공백뿐인 값도 받는다.

    Returns:
        정규화된 텍스트. 내용이 없으면 빈 문자열.

    NOTE: 엔티티를 먼저 풀고 태그를 지우는 순서다. TourAPI `overview`에는 `&lt;br&gt;`처럼
          **엔티티로 한 번 더 감싼 태그**가 들어 있어, 순서를 뒤집으면 `<br>`이 본문에 남는다.
    """
    if not raw:
        return ""

    text = html.unescape(str(raw))
    text = _BLOCK_TAG.sub("\n", text)
    text = _ANY_TAG.sub("", text)
    text = _INVISIBLE.sub("", text)
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = _INLINE_SPACE.sub(" ", text)
    text = "\n".join(line.strip() for line in text.split("\n"))
    text = _BLANK_LINES.sub("\n\n", text)
    return text.strip()


def normalize_sido(*, code: str | None = None, name: str | None = None) -> str | None:
    """시도 표기를 표준 이름 하나로 맞춥니다.

    Args:
        code: 법정동 시도 코드. TourAPI `lDongRegnCd`. 5자리로 와도 앞 2자리만 본다.
        name: 시도 이름이나 주소 앞 토큰. 문화정보 `area`, TourAPI `addr1`.

    Returns:
        표준 시도명. 코드와 이름 둘 다 맞출 수 없으면 `None`(미상).

    NOTE: 코드를 먼저 본다. 이름은 오타·축약·통합 표기가 섞이지만 코드는 갈리지 않는다.
          **맞출 수 없으면 추측하지 않고 미상으로 둔다**(ADR-017) — 틀린 지역이 붙은
          항목은 지역 필터에서 없는 것보다 나쁘다.
    """
    by_code = _SIDO_BY_CODE.get(str(code or "").strip()[:2])
    if by_code:
        return by_code

    token = str(name or "").strip().split(" ")[0]
    if not token:
        return None
    if token in SIDO_NAMES:
        return token
    return SIDO_BY_ALIAS.get(token)
