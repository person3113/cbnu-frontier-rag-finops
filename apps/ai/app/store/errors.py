"""
이 모듈은 벡터 저장소 계층이 호출자에게 돌려주는 실패 어휘를 정의합니다.

상위(호출자): app.store.chroma(발생) · app.cache · app.rag · batch(수신)
하위(협력 모듈): 없음 — 예외 타입만 둡니다
워크플로우 단계: 컬렉션 요청 -> [실패 분류] -> 호출자의 fail-open 판단

NOTE: `app/embedding/errors.py`와 같은 이유로 타입을 나눕니다. 설정 실수(모르는 컬렉션)는
      기동 시점에 드러나야 하고, 연결 실패는 큐 앞 lookup이 miss로 흡수해야 하는
      런타임 사건입니다(ADR-012 5절 fail-open). 하나로 합치면 호출자가 구분할 수 없습니다.
"""

from __future__ import annotations


class StoreError(Exception):
    """벡터 저장소 계층의 공통 실패."""


class StoreConfigurationError(StoreError):
    """이 계층이 소유하지 않은 컬렉션을 요구했다.

    NOTE: 컬렉션을 여기 밖에서 만들기 시작하면 `hnsw:space` 명시가 한 곳에서 새고,
          증상은 "검색이 잘 안 맞는다" 하나로만 보인다 (contracts/embedding.md 4절).
    """


class StoreUnavailableError(StoreError):
    """Chroma 서버에 닿지 못했다 — 온디맨드 재기동 직후나 컨테이너 정지 상태다.

    NOTE: 큐 앞 lookup은 이걸 miss로 흡수하고 정상 경로로 간다(ADR-012 5절).
          적재 배치는 흡수하지 않는다 — 넣을 곳이 없는데 계속 도는 건 의미가 없다.
    """
