"""
이 모듈은 캐시 계층에서 질의 정규화 규칙 `v1`과 그 버전 문자열을 혼자 소유합니다.

상위(호출자): app.cache.keys(L0 해시 입력) · app.cache.lookup(L1 임베딩 입력, #140)
하위(협력 모듈): 없음 — 표준 라이브러리만 씁니다
워크플로우 단계: cache/lookup 수신 -> [질의 정규화] -> L0 해시 조회 -> L1 시맨틱 판정

NOTE: **규칙을 바꾸면 `QUERY_NORMALIZER_VERSION`을 올립니다.** 이 값이 해시 입력에 들어 있어
      (`app/cache/keys.py`) 올리는 순간 이전 L0 엔트리가 통째로 무효가 되고, 그것이
      contracts/embedding.md 3절이 요구하는 동작입니다. 규칙만 바꾸고 버전을 그대로 두면
      **새 규칙으로 만든 해시가 옛 규칙으로 심은 엔트리를 히트시킵니다.**

NOTE: **v1은 표기 차이만 지웁니다.** 문장부호 · 조사 · 어미 · 불용어는 건드리지 않습니다.
      정규화를 넓히면 뜻이 다른 두 질의가 같은 해시로 접히는데, **오히트는 미스보다
      나쁩니다**(#71). 의미가 가까운 질의를 잡는 건 L0가 아니라 L1의 일입니다(ADR-012).
"""

from __future__ import annotations

import re
import unicodedata

# contracts/embedding.md 3절. 이 값은 L0 해시의 버전 가드이자 `semantic_cache` 엔트리
# 메타데이터의 필드다(4절) — 두 곳이 같은 상수를 보게 여기 한 번만 둔다.
QUERY_NORMALIZER_VERSION = "v1"

# `\s`는 파이썬 str 패턴에서 유니코드 공백류 전체를 잡는다. 줄바꿈·탭이 질의에 섞여 들어오는
# 경로(복사·붙여넣기)가 실제로 있어서, 공백의 "종류"까지 하나로 접는다.
_WHITESPACE_RUN = re.compile(r"\s+")


def normalize_query(query: str) -> str:
    """질의를 `v1` 규칙으로 정규화합니다 — 캐시 판정의 첫 단계입니다.

    `v1`이 하는 것은 셋뿐이다.

    1. 유니코드 NFKC 정규화 — 조합형/완성형 한글과 전각 영숫자를 한 표기로 모은다.
    2. 공백 접기 — 모든 공백류를 `U+0020` 하나로 바꾸고 앞뒤를 잘라낸다.
    3. 케이스 폴딩 — 한글에는 영향이 없고, 질의에 섞인 영문 토큰(`KTX` · `ktx`)만 모은다.

    Args:
        query: 사용자가 보낸 원문. 길이 상한은 HTTP 경계가 이미 걸었다.

    Returns:
        정규화된 질의. L0 해시의 입력이자 L1 임베딩의 입력이다(계약 2·3절).

    NOTE: 세 규칙 전부 **표기를 바꾼 것을 되돌리는** 연산이고, 뜻을 바꾸는 연산은 하나도
          없다. 그래서 "정규화 결과가 같다"가 "같은 질문이다"와 어긋나지 않는다.
    """
    folded = unicodedata.normalize("NFKC", query)
    return _WHITESPACE_RUN.sub(" ", folded).strip().casefold()
