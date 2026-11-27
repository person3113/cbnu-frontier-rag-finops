"""
이 모듈은 Observability 레이어에서 메트릭 노출 경로 하나를 담당합니다.

상위(호출자): app.main (라우터 등록)
하위(협력 모듈): prometheus_client 기본 레지스트리, app.observability.metrics(이름 상수)
워크플로우 단계: 각 계층이 계측 -> 기본 레지스트리에 누적 -> [/internal/metrics로 스크레이프]

NOTE: 지금은 프로세스 기본 지표만 나옵니다. 계층별 계측기가 붙는 순간 같은 경로로 함께
      노출되므로, 뒤 Issue가 노출 방식을 다시 정할 필요가 없습니다.
"""

from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

router = APIRouter(tags=["observability"])


@router.get("/internal/metrics")
def metrics() -> Response:
    """Prometheus 텍스트 형식으로 메트릭을 노출합니다.

    Returns:
        Prometheus 스크레이프가 그대로 읽는 `text/plain` 응답.
    """
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
