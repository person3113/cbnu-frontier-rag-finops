"""
이 모듈은 응답 조립 지점의 계측기(Prometheus)를 만들고 값을 채웁니다.

상위(호출자): app.rag.chain(추천 1건이 끝날 때마다), app.api.recommend(처리 중 요청 수)
하위(협력 모듈): prometheus_client 기본 레지스트리, app.observability.metrics(이름 상수)
워크플로우 단계: 응답 조립 -> [계측] -> /internal/metrics 노출 -> 장애 격리 · FinOps 리포트

NOTE: 저하 응답 수를 **여기서만** 셉니다(ARCHITECTURE.md 8절 "응답 조립 지점").
      프로바이더 라우터에서 같이 세면 한 사건이 두 번 잡히고, 사유 셋 중 둘은 애초에
      AI 서버에 도달하지 못한 요청이라 이 표에 들어올 수도 없습니다.

NOTE: 저하는 `K-1`(에러율 <1%)과 섞지 않습니다. 저하는 요청이 성공으로 끝난 것이고,
      섞으면 **장애 격리가 동작한 것이 지표상 실패로 집계됩니다**(ADR-007).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from prometheus_client import Counter, Gauge, Histogram, Info

from app.observability import metrics as metric_names

_CONFIG_INFO = Info(
    metric_names.RETRIEVAL_CONFIG,
    "이 프로세스가 적용한 검색 설정 (회차 스냅샷의 입력)",
)

_OUTCOME_COUNTER = Counter(
    metric_names.RECOMMENDATION_OUTCOME,
    "추천 응답 수 (결과별)",
    [metric_names.LABEL_OUTCOME],
)

# 버킷은 K-3(평균 2초)를 가운데 두고 잡는다. 기본 버킷은 상단이 10초까지 성겨서
# 2초 부근의 분포가 한 칸에 뭉친다.
_DURATION_HISTOGRAM = Histogram(
    metric_names.RECOMMENDATION_DURATION,
    "추천 1건의 처리 시간 (초)",
    buckets=(0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0),
)

_INFLIGHT_GAUGE = Gauge(
    metric_names.RECOMMENDATION_INFLIGHT,
    "처리 중인 추천 요청 수 (체인 실행 구간)",
)

_DEGRADED_COUNTER = Counter(
    metric_names.DEGRADED,
    "저하 응답 수 (사유별)",
    [metric_names.LABEL_REASON],
)


def record_recommendation(outcome: str, *, duration_seconds: float) -> None:
    """추천 1건의 결과와 처리 시간을 기록합니다 — 만료 폐기는 여기 오지 않습니다.

    Args:
        outcome: `ANSWERED` · `NO_EVIDENCE` · `DEGRADED`
            (contracts/recommend-api.md 7절의 값).
        duration_seconds: 만료 판정 이후부터 응답 조립까지의 시간.
    """
    _OUTCOME_COUNTER.labels(**{metric_names.LABEL_OUTCOME: outcome}).inc()
    _DURATION_HISTOGRAM.observe(duration_seconds)


@contextmanager
def track_inflight() -> Iterator[None]:
    """감싼 구간 동안 처리 중인 추천 수를 1 올리고, 빠져나갈 때 내립니다(#415).

    NOTE: 구간은 체인 실행(만료 판정 · 검색 · 생성) 하나다. 스키마 검증에서 끊긴 `400`과
          응답 뒤의 캐시 저장(#141)은 들어가지 않는다 — 앞은 AI 일을 시작하지 않았고, 뒤는
          응답 지연(K-3)이 아니라 별도 지표(`recommendation_cache_write`)가 센다.
    NOTE: 정상 · `204`(만료 폐기) · 예외 · 태스크 취소 어느 쪽으로 끝나도 `finally`에서
          내린다. 안 내리면 부하 뒤 0이 아닌 값이 남아 누수처럼 읽힌다.
    NOTE: 메인 서버가 대기 시간을 넘겨 포기해도 체인이 아직 돌고 있으면 그대로 센다 —
          AI가 실제로 들고 있는 일의 양이 이 값이다.
    """
    _INFLIGHT_GAUGE.inc()
    try:
        yield
    finally:
        _INFLIGHT_GAUGE.dec()


def record_degraded(reason: str) -> None:
    """저하 응답 1건을 사유와 함께 기록합니다.

    Args:
        reason: `contracts/queue.md` 4절의 사유 값. AI 서버가 낼 수 있는 값은
            `AI_PATH_FAILED` 하나뿐이고, 나머지 둘은 Spring이 센다.
    """
    _DEGRADED_COUNTER.labels(**{metric_names.LABEL_REASON: reason}).inc()


def record_retrieval_config(max_distance: float) -> None:
    """기동 시 적용된 검색 설정을 한 번 기록합니다 — 측정 회차 스냅샷의 입력입니다(#334).

    Args:
        max_distance: 근거로 인정하는 코사인 거리 상한(`RETRIEVAL_MAX_DISTANCE`). 운영값은
            0.38이고 큐 회차는 2.0이다(contracts/load-test.md 3절).

    NOTE: 값 자체는 항상 1이고 정보는 라벨에 있다. 그래서 여러 번 불러도 마지막 설정으로
          덮일 뿐 누적되지 않는다.
    """
    _CONFIG_INFO.info({"max_distance": str(max_distance)})
