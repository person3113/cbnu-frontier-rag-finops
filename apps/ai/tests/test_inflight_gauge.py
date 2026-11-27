"""
이 모듈은 처리 중 추천 요청 수 게이지(`recommendation_inflight`, #415)가 오르내리는지 확인합니다.

대상: app.rag.instrumentation.track_inflight · app.api.recommend(감싼 구간)
워크플로우 단계: 체인 실행 -> [게이지 증감] -> /internal/metrics -> 관측 인스턴스 시계열(ADR-039)

NOTE: 이 게이지는 **부하 뒤 0으로 돌아오는 것**이 정상이다. 그래서 성공뿐 아니라 만료 폐기 ·
      예외 · 취소로 끝난 뒤에도 원래 값으로 돌아오는지를 본다. 기본 레지스트리를 다른 테스트와
      같이 쓰므로 절대값이 아니라 **시작 값과의 차이**로 판정한다.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from app.api.recommend import get_chain
from app.llm import ProviderRouter
from app.main import app
from app.rag import RecommendationChain
from app.rag.fixtures import FixtureRetriever
from app.rag.instrumentation import track_inflight


def _inflight() -> float:
    return REGISTRY.get_sample_value("recommendation_inflight") or 0.0


def _payload() -> dict:
    return {
        "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
        "query": "가족이랑 주말에 갈 만한 대전 실내 여행지",
        "expiresAt": (datetime.now(UTC) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
    }


class _Probe(RecommendationChain):
    """실행 중의 게이지 값을 기록하고, 정해 둔 방식으로 끝나는 체인."""

    def __init__(self, ending: str) -> None:
        super().__init__(
            FixtureRetriever(),
            ProviderRouter([], failure_threshold=1, reset_seconds=1.0),
            max_items=5,
        )
        self.ending = ending
        self.seen: float | None = None

    async def run(self, query, *, expires_at):
        self.seen = _inflight()
        if self.ending == "raise":
            raise RuntimeError("boom")
        return None  # 만료 폐기와 같은 경로 — 204


@pytest.mark.parametrize("ending", ["expired", "raise"])
def test_gauge_counts_the_request_while_the_chain_runs_and_returns_after(ending) -> None:
    probe = _Probe(ending)
    app.dependency_overrides[get_chain] = lambda: probe
    before = _inflight()
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.post("/internal/recommend", json=_payload())
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == (204 if ending == "expired" else 500)
    assert probe.seen == before + 1
    assert _inflight() == before


def test_contract_violation_is_not_counted() -> None:
    """스키마에서 끊긴 400은 AI 일을 시작하지 않았으므로 세지 않는다."""
    probe = _Probe("expired")
    app.dependency_overrides[get_chain] = lambda: probe
    before = _inflight()
    try:
        with TestClient(app) as client:
            response = client.post("/internal/recommend", json={"query": "x"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 400
    assert probe.seen is None
    assert _inflight() == before


def test_concurrent_requests_stack_and_cancellation_releases() -> None:
    """동시에 둘이 돌면 2가 되고, 한쪽이 취소돼도 값이 새지 않는다."""
    before = _inflight()

    async def scenario() -> list[float]:
        started = asyncio.Event()
        release = asyncio.Event()

        async def work() -> None:
            with track_inflight():
                started.set()
                await release.wait()

        first = asyncio.create_task(work())
        second = asyncio.create_task(work())
        await asyncio.sleep(0)
        await started.wait()
        await asyncio.sleep(0)
        during = _inflight()

        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        after_cancel = _inflight()

        release.set()
        await second
        return [during, after_cancel]

    during, after_cancel = asyncio.run(scenario())
    assert during == before + 2
    assert after_cancel == before + 1
    assert _inflight() == before
