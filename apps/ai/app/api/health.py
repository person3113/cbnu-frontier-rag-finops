"""
이 모듈은 API 레이어에서 컨테이너 생존 확인 엔드포인트 하나를 담당합니다.

상위(호출자): Docker healthcheck, compose 기동 순서, 이후 Nginx 업스트림 확인(#18)
하위(협력 모듈): app.config (기동한 환경을 응답에 담는다)
워크플로우 단계: [컨테이너 기동 확인] -> 캐시 조회 -> RAG 검색 -> LLM 호출

NOTE: 의존 컴포넌트(Chroma · Redis · 임베딩 모델)의 상태를 여기서 확인하지 않습니다.
      캐시 계층은 fail-open이라(ARCHITECTURE.md 5절) 의존이 죽어도 서버는 살아 있는 게
      정상이고, 그걸 unhealthy로 보면 compose가 멀쩡한 컨테이너를 재기동합니다.
      모델 로드 완료 여부를 보는 readiness는 #26에서 별도 경로로 나눕니다.
"""

from fastapi import APIRouter

from app.config import get_settings

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> dict[str, str]:
    """서버가 요청을 받을 수 있는 상태인지 응답합니다.

    Returns:
        `status`와 기동 환경(`env`).
    """
    return {"status": "ok", "env": get_settings().app_env}
