"""
이 모듈은 캐시 조회 계층의 계측기를 만들고 값을 채웁니다 — 히트율을 L0·L1·miss로 나누는 자리입니다.

상위(호출자): app.api.cache(조회 1건이 끝날 때마다) · app.cache.writer(저장 1건마다, #141) ·
            app.cache.lifecycle(상한 초과 축출, #144)
하위(협력 모듈): prometheus_client 기본 레지스트리, app.observability.metrics(이름 상수)
워크플로우 단계: 조회 판정 -> [계측] -> /internal/metrics 노출 -> FinOps 리포트 · #35 회차

NOTE: **`result` 라벨로 셋을 나눕니다.** 하나의 "히트율"로 합치면 L1의 기여분이 L0에
      가려지고, 캐시 계층을 둘로 나눈 근거가 측정에서 사라집니다(ADR-013).

NOTE: **타임아웃을 따로 셉니다.** 포화하면 fail-open으로 캐시가 조용히 꺼지므로, 이 값이
      없으면 히트율 하락이 질의 분포 탓인지 포화 탓인지 구분할 수 없습니다
      (contracts/embedding.md 7절). `result`가 둘 다 `miss`라 라벨로는 안 갈립니다.

NOTE: **top-1 거리를 미스까지 포함해 남깁니다**(#140). `T`(0.15)는 #32가 58개 질의로 정한
      값이고, **엔트리가 늘면 벽의 위치가 움직입니다** — 운영 분포로 그 값을 다시 보는
      근거가 이 히스토그램뿐입니다.
"""

from __future__ import annotations

from prometheus_client import Counter, Histogram, Info

from app.observability import metrics as metric_names

_LOOKUP_COUNTER = Counter(
    metric_names.CACHE_LOOKUP,
    "큐 앞 캐시 조회 판정 수 (l0-hit · l1-hit · miss)",
    [metric_names.LABEL_RESULT],
)

# 호출자 타임아웃 초기값이 300ms라(contracts/cache-lookup.md 5절) 상단을 그 근처에 둔다.
# 기본 버킷은 상단이 10초까지 올라가 이 구간의 분포가 앞쪽 한두 칸에 뭉친다.
_LOOKUP_DURATION = Histogram(
    metric_names.CACHE_LOOKUP_DURATION,
    "캐시 조회 1건의 소요 시간 (초)",
    [metric_names.LABEL_RESULT],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0),
)

_LOOKUP_TIMEOUT = Counter(
    metric_names.CACHE_LOOKUP_TIMEOUT,
    "내부 데드라인이 끊겨 miss로 떨어진 조회 수",
)

# 임계값 `T`(0.15, #32)를 격자로 훑을 수 있게 그 주변을 촘촘히 나눈다. 기본 버킷은 초 단위
# 지연용이라 거리 분포가 앞쪽 한 칸에 전부 뭉친다. 상단이 2.0인 이유는 코사인 거리의
# 이론 상한이 2라서다 — 정규화된 벡터끼리 정반대 방향일 때의 값이다.
_LOOKUP_DISTANCE = Histogram(
    metric_names.CACHE_LOOKUP_DISTANCE,
    "L1 조회 top-1의 코사인 거리 (미스 포함)",
    [metric_names.LABEL_RESULT],
    buckets=(0.05, 0.1, 0.125, 0.15, 0.175, 0.2, 0.25, 0.3, 0.4, 0.6, 1.0, 2.0),
)


def record_lookup(
    result: str,
    *,
    duration_seconds: float,
    timed_out: bool,
    cosine_distance: float | None = None,
) -> None:
    """조회 1건의 판정과 소요 시간을 기록합니다.

    Args:
        result: `CacheResult`의 값. 계약의 `cacheResult`와 같은 문자열이다.
        duration_seconds: 요청 수신부터 응답 직전까지. 응답의 `lookupLatencyMs`와 같은 구간이다.
        timed_out: 내부 데드라인이 끊겼는가. 응답의 `lookupTimedOut`과 같은 값이다.
        cosine_distance: L1까지 내려가 top-1을 본 경우의 거리. **미스여도 기록한다** —
            임계값 `T`를 다시 볼 근거가 이 분포다(contracts/embedding.md 7절). L0 히트나
            판정을 못 낸 조회에는 값이 없고, 그때는 관측을 남기지 않는다.
    """
    _LOOKUP_COUNTER.labels(**{metric_names.LABEL_RESULT: result}).inc()
    _LOOKUP_DURATION.labels(**{metric_names.LABEL_RESULT: result}).observe(duration_seconds)
    if timed_out:
        _LOOKUP_TIMEOUT.inc()
    if cosine_distance is not None:
        # `result` 라벨을 같이 붙인다. 히트한 거리와 미스한 거리를 한 히스토그램에 섞으면
        # "T를 얼마나 올릴 수 있나"를 되짚을 때 두 분포를 다시 나눌 수 없다.
        _LOOKUP_DISTANCE.labels(**{metric_names.LABEL_RESULT: result}).observe(cosine_distance)


_WRITE_COUNTER = Counter(
    metric_names.CACHE_WRITE,
    "miss 경로 캐시 저장 결과 (target: redis · semantic, result: stored · failed · skipped)",
    [metric_names.LABEL_TARGET, metric_names.LABEL_RESULT],
)

_WRITE_SKIPPED = Counter(
    metric_names.CACHE_WRITE_SKIPPED,
    "저장 대상이 아니어서 넣지 않은 응답 수 (outcome 라벨)",
    [metric_names.LABEL_OUTCOME],
)


def record_write(target: str, result: str) -> None:
    """저장 대상 하나의 결과를 기록합니다.

    Args:
        target: `redis`(본문 + L0, 한 트랜잭션) 또는 `semantic`(`semantic_cache` 엔트리).
        result: `stored` · `failed` · `skipped`. `skipped`는 앞 단계가 실패해 시도하지 않은
            경우다 — 본문 없이 벡터만 심으면 L1 히트가 전부 `body-missing`이 된다.
    """
    _WRITE_COUNTER.labels(
        **{metric_names.LABEL_TARGET: target, metric_names.LABEL_RESULT: result}
    ).inc()


def record_write_skipped(outcome: str) -> None:
    """저장 대상이 아닌 응답(`DEGRADED` · `NO_EVIDENCE`)을 기록합니다."""
    _WRITE_SKIPPED.labels(**{metric_names.LABEL_OUTCOME: outcome}).inc()


_WRITE_CONFIG_INFO = Info(
    metric_names.CACHE_WRITE_CONFIG,
    "이 프로세스가 적용한 miss 경로 캐시 저장 스위치 (회차 스냅샷의 입력)",
)


def record_write_config(enabled: bool) -> None:
    """기동 시 적용된 쓰기 스위치를 한 번 기록합니다 — 측정 회차 스냅샷의 입력입니다(#334).

    Args:
        enabled: `CACHE_WRITE_ENABLED`. 큐 회차는 `false`다(contracts/load-test.md 2절).
            Spring의 조회 스위치는 이 값을 끄지 않는다.

    NOTE: 라벨 값은 Spring의 `recommendation_cache_config_info{lookup_enabled}`와 같은 모양
          (`"true"` · `"false"`)으로 둔다. 가드가 두 서버의 스위치를 같은 문자열로 비교한다.
    """
    _WRITE_CONFIG_INFO.info({"enabled": "true" if enabled else "false"})


_EVICTION_COUNTER = Counter(
    metric_names.CACHE_EVICTION,
    "semantic_cache 상한 초과로 지운 엔트리 수 (reason: expired · capacity)",
    [metric_names.LABEL_REASON],
)


def record_eviction(reason: str, count: int) -> None:
    """축출 1회에서 지운 엔트리 수를 이유별로 더합니다 (#144).

    Args:
        reason: `expired`(이미 만료) 또는 `capacity`(살아 있지만 오래돼서 밀려남).
            `capacity`만 히트율을 깎는다 — 만료된 엔트리는 어차피 히트하지 않는다.
        count: 지운 수. 0이면 남기지 않는다.
    """
    if count:
        _EVICTION_COUNTER.labels(**{metric_names.LABEL_REASON: reason}).inc(count)
