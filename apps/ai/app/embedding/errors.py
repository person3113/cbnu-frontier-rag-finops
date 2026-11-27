"""
이 모듈은 임베딩 계층이 호출자에게 돌려주는 실패 어휘를 정의합니다.

상위(호출자): app.embedding.base(발생) · app.cache · app.rag · batch(수신)
하위(협력 모듈): 없음 — 예외 타입만 둡니다
워크플로우 단계: 임베딩 요청 -> [실패 분류] -> 호출자의 fail-open 판단

NOTE: 타임아웃을 별도 타입으로 나눈 이유는 **호출자가 다르게 처리해야 하기 때문**입니다.
      큐 앞 lookup은 타임아웃을 miss로 흡수하고 계속 갑니다(ADR-012 5절 fail-open, #71).
      반대로 계약 위반(차원·정규화)은 흡수하면 안 됩니다 — 유사도가 깨진 채로 서비스가
      계속 도는 상태라 조용히 틀린 답을 내게 됩니다(ADR-013 결정 3번).
"""

from __future__ import annotations


class EmbeddingError(Exception):
    """임베딩 계층의 공통 실패."""


class EmbeddingConfigurationError(EmbeddingError):
    """설정이나 생명주기가 잘못됐다 — 모르는 백엔드거나, 로드 전에 호출됐다."""


class EmbeddingContractError(EmbeddingError):
    """모델 출력이 `contracts/embedding.md` 1절과 다르다 (차원 · 정규화 불가).

    NOTE: 리비전이나 모델을 바꿔 끼웠을 때 여기서 걸린다. 이 검사가 없으면 384가 아닌
          벡터가 Chroma에 그대로 들어가고, 증상은 "검색이 잘 안 맞는다" 하나로만 보인다.
    """


class EmbeddingTimeoutError(EmbeddingError):
    """동시성 상한에서 대기하다 제한 시간을 넘겼다 — 무한 대기 대신 실패로 끝낸다.

    NOTE: 이건 `S-04` 저하 응답이 아니다. 큐 앞 lookup은 이걸 **miss로 흡수**하고
          정상 경로로 계속 간다(ADR-013 결정 5번 "포화하면 캐시가 조용히 꺼진다").
    """
