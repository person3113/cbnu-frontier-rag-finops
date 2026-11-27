"""
이 모듈은 임베딩 계층의 계측기(Prometheus 히스토그램 · 설정 스냅샷)를 만들고 값을 채웁니다.

상위(호출자): app.embedding.base(모든 임베딩이 여기를 지난다) · app.main(기동 시 적용된
             arm 설정 1회, #177)
하위(협력 모듈): prometheus_client 기본 레지스트리, app.observability.metrics(이름 상수)
워크플로우 단계: 임베딩 -> [계측] -> /internal/metrics 노출 -> #70 실측 · FinOps 리포트

NOTE: 이름은 `app/observability/metrics.py`에서만 가져옵니다. 계층마다 다른 문자열을 쓰면
      ARCHITECTURE.md 8절의 "질의 임베딩 p50/p95"가 한 표에 들어가지 않습니다.

NOTE: `kind` 라벨로 `query`와 `passage`를 나눕니다. 합치면 오프라인 적재의 배치 호출
      (수십~수백 건을 한 번에 넣는다)이 온라인 질의 1건의 분포를 통째로 끌고 갑니다.
      8절이 재라고 한 건 **질의** 쪽이고, 그건 `kind="query"`에서 1콜 = 1질의입니다.
"""

from __future__ import annotations

from prometheus_client import Histogram, Info

from app.observability import metrics as metric_names

# 버킷 상단이 성기면 수십 ms 대의 분포가 한 칸에 뭉친다. 기본 버킷은 0.005 다음이 0.01,
# 그다음이 0.025라 시작은 촘촘하지만, 여기서 보려는 건 2 vCPU에서의 단건 지연(산정 수십 ms)과
# 포화 시의 꼬리라 상단을 타임아웃 근처까지만 잡는다 (ADR-013 배경).
_DURATION_HISTOGRAM = Histogram(
    metric_names.EMBEDDING_DURATION,
    "임베딩 호출 1건의 소요 시간 (초)",
    [metric_names.LABEL_KIND],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

_CONFIG_INFO = Info(
    metric_names.EMBEDDING_CONFIG,
    "이 프로세스가 적용한 임베딩 arm 설정 (회차 스냅샷의 입력)",
)


def record_embedding(kind: str, *, duration_seconds: float) -> None:
    """임베딩 호출 1건의 소요 시간을 기록합니다.

    Args:
        kind: `query` 또는 `passage`. 프리픽스와 같은 값이라 호출 성격이 곧 라벨이 된다.
        duration_seconds: 프리픽스 부착부터 백엔드 반환까지. 정규화·차원 검사는 뒤에 온다.
    """
    _DURATION_HISTOGRAM.labels(**{metric_names.LABEL_KIND: kind}).observe(duration_seconds)


def record_embedding_config(backend: str, *, max_concurrency: int) -> None:
    """기동 시 적용된 임베딩 arm 설정을 한 번 기록합니다 — 측정 회차 스냅샷의 입력입니다.

    Args:
        backend: 기동에 적용된 임베딩 백엔드(`EMBEDDING_BACKEND`). `local`이 기본이고
            `stub`은 임베딩 계층을 고정하는 부하 테스트 arm이다(ADR-013 결정 5번).
        max_concurrency: 임베딩 동시성 상한(`EMBEDDING_MAX_CONCURRENCY`). #276이 2로 확정했지만
            회차마다 바꿔 끼우는 arm 노브라, 회차 간 비교가 "그때 이 값이 얼마였나"를 사후에 묻는다.

    NOTE: 값 자체는 항상 1이고 정보는 라벨에 있다. 그래서 여러 번 불러도 마지막 설정으로
          덮일 뿐 누적되지 않는다.
    """
    _CONFIG_INFO.info(
        {
            "backend": backend,
            "max_concurrency": str(max_concurrency),
        }
    )
