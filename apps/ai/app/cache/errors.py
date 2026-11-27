"""
이 모듈은 캐시 조회 계층이 호출자에게 돌려주는 실패 어휘를 정의합니다.

상위(호출자): app.cache.redis_store(발생) · app.cache.lookup(수신)
하위(협력 모듈): 없음 — 예외 타입만 둡니다
워크플로우 단계: L0 조회 -> [실패 분류] -> fail-open miss 판정 · `lookupTimedOut` 표기

NOTE: **타임아웃을 따로 나눕니다.** 둘 다 miss로 흡수되지만 응답의 `lookupTimedOut`이
      갈립니다 — 그 값이 없으면 히트율 하락이 질의 분포 탓인지 포화 탓인지 구분할 수
      없습니다(contracts/cache-lookup.md 5절).

NOTE: `app/store/errors.py` · `app/embedding/errors.py`와 같은 이유로 타입을 나눕니다.
      캐시 장애가 서비스 장애가 되면 안 되므로 여기 있는 것은 전부 흡수 대상입니다.
"""

from __future__ import annotations


class CacheLookupError(Exception):
    """캐시 조회 계층의 공통 실패 — 호출자는 전부 miss로 흡수한다(ADR-012 5절)."""


class CacheTimeoutError(CacheLookupError):
    """내부 데드라인 안에 Redis가 답하지 않았다 — 응답에 `lookupTimedOut: true`로 실린다.

    NOTE: 이건 `S-04` 저하 응답이 아니다. 판정을 못 낸 것이지 요청이 잘못된 게 아니라,
          계약은 `200` + `miss`를 요구한다(contracts/cache-lookup.md 6절).
    """


class CacheUnavailableError(CacheLookupError):
    """Redis에 닿지 못했거나 값이 읽히지 않았다 — 온디맨드 재기동 직후의 정상 상태다.

    NOTE: 캐시가 비어 있는 것과 구분하지 않아도 되는 이유는 둘 다 miss이기 때문이다.
          구분이 필요한 곳은 메트릭이고, 그쪽은 타임아웃만 따로 센다.
    """
