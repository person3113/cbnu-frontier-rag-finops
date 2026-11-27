"""
이 모듈은 `POST /internal/cache/lookup`이 contracts/cache-lookup.md와 일치하는지 확인합니다.

대상: app.api.cache(엔드포인트) · app.api.schemas(계약 스키마) · app.api.errors(4xx)
워크플로우 단계: 판정 검증(test_cache_lookup) -> [HTTP 계약 검증] -> Spring 클라이언트(#142)

NOTE: **계약이 갈리는 방식은 조용합니다.** 필드 하나가 빠지거나 snake_case로 나가도 Python
      테스트는 전부 통과하고, Spring이 붙는 날에 드러납니다. 그래서 응답을 모델이 아니라
      **JSON 키로** 검증합니다.

NOTE: **없는 값은 필드를 빼지 않고 `null`을 싣습니다**(계약 4절). 존재 여부로 분기하면
      Java와 Python의 역직렬화 기본값이 갈려 같은 응답이 두 언어에서 다르게 읽힙니다 —
      그래서 키의 **존재**와 값의 `None`을 따로 확인합니다.
"""

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from app.api.cache import get_cache_lookup
from app.cache import CacheResult, LookupOutcome
from app.main import app

_CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31"
_RESPONSE_KEY = "sc-9f3c1a2e6b404f2e9d552c1f0b7a8e31"

_RESPONSE_FIELDS = frozenset(
    {
        "correlationId",
        "cacheResult",
        "responseKey",
        "embeddingLatencyMs",
        "lookupLatencyMs",
        "cosineDistance",
        "lookupTimedOut",
    }
)


class _StubLookup:
    """판정만 갈아 끼운다 — Redis도 임베딩도 이 테스트 경로에 없다."""

    def __init__(self, outcome: LookupOutcome) -> None:
        self._outcome = outcome

    async def find(self, query: str) -> LookupOutcome:
        return self._outcome


def _client(outcome: LookupOutcome) -> TestClient:
    app.dependency_overrides[get_cache_lookup] = lambda: _StubLookup(outcome)
    return TestClient(app)


@pytest.fixture(autouse=True)
def _clear_overrides():
    yield
    app.dependency_overrides.clear()


def _payload(**overrides) -> dict:
    body = {"correlationId": _CORRELATION_ID, "query": "가족이랑 주말에 갈 만한 대전 실내 여행지"}
    body.update(overrides)
    return body


# ---- 정상 판정 (계약 4절) ----


def test_l0_hit_carries_the_response_key_and_no_embedding_latency() -> None:
    """L0 히트는 `embeddingLatencyMs`가 `null`이다 — 임베딩을 만들지 않았다는 뜻이다."""
    outcome = LookupOutcome(CacheResult.L0_HIT, response_key=_RESPONSE_KEY)

    body = _client(outcome).post("/internal/cache/lookup", json=_payload()).json()

    assert body["cacheResult"] == "l0-hit"
    assert body["responseKey"] == _RESPONSE_KEY
    assert body["embeddingLatencyMs"] is None
    assert body["cosineDistance"] is None
    assert body["lookupTimedOut"] is False
    assert body["correlationId"] == _CORRELATION_ID


def test_l1_hit_carries_the_distance_and_the_embedding_latency() -> None:
    """L1 히트는 거리와 임베딩 시간이 **둘 다** 값이다 — 계약 4절 값 조합표의 두 번째 행이다."""
    outcome = LookupOutcome(
        CacheResult.L1_HIT,
        response_key=_RESPONSE_KEY,
        embedding_latency_ms=38,
        cosine_distance=0.072,
    )

    body = _client(outcome).post("/internal/cache/lookup", json=_payload()).json()

    assert body["cacheResult"] == "l1-hit"
    assert body["responseKey"] == _RESPONSE_KEY
    assert body["embeddingLatencyMs"] == 38
    assert body["cosineDistance"] == 0.072


def test_l1_miss_still_carries_the_distance() -> None:
    """미스여도 거리를 싣는다 — 임계값 `T` 재판정의 근거다(계약 4·7절)."""
    outcome = LookupOutcome(CacheResult.MISS, embedding_latency_ms=41, cosine_distance=0.31)

    body = _client(outcome).post("/internal/cache/lookup", json=_payload()).json()

    assert body["cacheResult"] == "miss"
    assert body["responseKey"] is None
    assert body["cosineDistance"] == 0.31


def test_miss_carries_a_null_response_key() -> None:
    body = (
        _client(LookupOutcome(CacheResult.MISS))
        .post("/internal/cache/lookup", json=_payload())
        .json()
    )

    assert body["cacheResult"] == "miss"
    assert body["responseKey"] is None


def test_response_carries_every_contract_field() -> None:
    """없는 값도 키는 남는다 — 존재 여부로 분기하면 두 언어가 다르게 읽는다."""
    body = (
        _client(LookupOutcome(CacheResult.MISS))
        .post("/internal/cache/lookup", json=_payload())
        .json()
    )

    assert set(body) == _RESPONSE_FIELDS
    assert isinstance(body["lookupLatencyMs"], int)


def test_internal_deadline_reports_miss_with_200() -> None:
    """판정 실패는 실패가 아니라 miss다 — `5xx`로 내보내면 `K-1`에 섞인다(계약 6절)."""
    outcome = LookupOutcome(CacheResult.MISS, timed_out=True)

    response = _client(outcome).post("/internal/cache/lookup", json=_payload())

    assert response.status_code == 200
    assert response.json()["lookupTimedOut"] is True


# ---- 계약 위반 (계약 6절) ----


def test_query_over_the_limit_is_rejected_with_the_shared_code() -> None:
    """길이 상한은 recommend 경계와 같은 값이다 — 갈리면 캐시 미스인 질문만 실패한다."""
    response = _client(LookupOutcome(CacheResult.MISS)).post(
        "/internal/cache/lookup", json=_payload(query="가" * 151)
    )

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "QUERY_TOO_LONG"


@pytest.mark.parametrize(
    "payload",
    [
        {"query": "청주 맛집"},
        {"correlationId": _CORRELATION_ID},
        {"correlationId": "not-a-uuid", "query": "청주 맛집"},
        {"correlationId": _CORRELATION_ID, "query": "   "},
    ],
)
def test_contract_violations_are_400(payload: dict) -> None:
    response = _client(LookupOutcome(CacheResult.MISS)).post("/internal/cache/lookup", json=payload)

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_REQUEST"


def test_error_body_carries_the_correlation_id() -> None:
    """`4xx`는 정상 응답 경로를 타지 않는다 — 이 값이 없으면 실패한 요청만 상관에서 빠진다."""
    response = _client(LookupOutcome(CacheResult.MISS)).post(
        "/internal/cache/lookup", json=_payload(query="가" * 151)
    )

    assert response.json()["error"]["correlationId"] == _CORRELATION_ID


# ---- 분리 집계 (contracts/embedding.md 7절) ----


def test_hit_and_miss_are_counted_under_separate_labels() -> None:
    """히트율이 L0 · L1 · miss로 나뉜다 — 합치면 시맨틱 캐시 기여분이 가려진다."""
    before = _counts()

    _client(LookupOutcome(CacheResult.L0_HIT, response_key=_RESPONSE_KEY)).post(
        "/internal/cache/lookup", json=_payload()
    )
    app.dependency_overrides.clear()
    _client(LookupOutcome(CacheResult.MISS, timed_out=True)).post(
        "/internal/cache/lookup", json=_payload()
    )

    after = _counts()

    assert after["l0-hit"] - before["l0-hit"] == 1
    assert after["miss"] - before["miss"] == 1
    # 타임아웃은 `result`가 miss라 라벨로는 안 갈린다. 포화 판정의 근거가 이 카운터다.
    assert after["timeout"] - before["timeout"] == 1


def test_the_top1_distance_is_observed_for_hits_and_misses() -> None:
    """L1까지 간 조회는 거리 분포에 남는다 — 히트든 미스든(contracts/embedding.md 7절).

    `T`(0.15)는 #32가 58개 질의로 정한 값이고 엔트리가 늘면 벽의 위치가 움직인다.
    운영 분포로 그 값을 다시 볼 근거가 이 히스토그램뿐이다.
    """
    before = _counts()

    _client(
        LookupOutcome(CacheResult.L1_HIT, response_key=_RESPONSE_KEY, cosine_distance=0.07)
    ).post("/internal/cache/lookup", json=_payload())
    app.dependency_overrides.clear()
    _client(LookupOutcome(CacheResult.MISS, cosine_distance=0.31)).post(
        "/internal/cache/lookup", json=_payload()
    )

    after = _counts()

    assert after["l1-hit"] - before["l1-hit"] == 1
    assert after["distance:l1-hit"] - before["distance:l1-hit"] == 1
    assert after["distance:miss"] - before["distance:miss"] == 1


def test_an_l0_hit_leaves_no_distance_observation() -> None:
    """L0 히트에는 거리가 없다 — 0으로 관측하면 분포의 왼쪽 끝이 히트로 채워진다."""
    before = _counts()

    _client(LookupOutcome(CacheResult.L0_HIT, response_key=_RESPONSE_KEY)).post(
        "/internal/cache/lookup", json=_payload()
    )

    after = _counts()

    assert after["distance:l0-hit"] == before["distance:l0-hit"]


def _counts() -> dict[str, float]:
    """노출된 카운터 값을 읽는다.

    같은 프로세스에서 도는 다른 테스트와 누적을 공유하므로 절대값이 아니라 차이로 본다.
    """

    def value(name: str, **labels: str) -> float:
        return REGISTRY.get_sample_value(name, labels or None) or 0.0

    return {
        "l0-hit": value("recommendation_cache_lookup_total", result="l0-hit"),
        "l1-hit": value("recommendation_cache_lookup_total", result="l1-hit"),
        "miss": value("recommendation_cache_lookup_total", result="miss"),
        "timeout": value("recommendation_cache_lookup_timeout_total"),
        "distance:l0-hit": value("recommendation_cache_lookup_distance_count", result="l0-hit"),
        "distance:l1-hit": value("recommendation_cache_lookup_distance_count", result="l1-hit"),
        "distance:miss": value("recommendation_cache_lookup_distance_count", result="miss"),
    }
