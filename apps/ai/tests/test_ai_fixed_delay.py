"""AI 연산 없는 측정 모드의 경로 격리와 동시 대기를 검증합니다.

대상: app.main 수명주기 · 추천/캐시 HTTP 경계 · FixedDelayChain
워크플로우 단계: 연산 팩토리 차단 -> 앱 기동 -> 1,600 동시 요청 -> 계측 확인
"""

import asyncio
import importlib
from datetime import UTC, datetime, timedelta
from time import perf_counter

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.api.cache import get_cache_lookup
from app.api.fixed_delay import FixedDelayChain
from app.api.recommend import get_cache_writer, get_chain
from app.config import Settings
from app.main import app


@pytest.fixture
def fixed_mode(monkeypatch):
    settings = Settings(_env_file=None, ai_fixed_delay_enabled=True, cache_write_enabled=True)

    def forbidden(*args, **kwargs):
        pytest.fail("고정 지연 모드가 AI 연산 또는 캐시 팩토리를 호출했다")

    for module_name, factories in (
        ("app.main", ["get_embedding_provider"]),
        ("app.api.recommend", ["build_chain", "build_cache_writer"]),
        ("app.api.cache", ["build_cache_lookup"]),
    ):
        module = importlib.import_module(module_name)
        monkeypatch.setattr(module, "get_settings", lambda: settings)
        for factory in factories:
            monkeypatch.setattr(module, factory, forbidden)
    for factory in (get_chain, get_cache_writer, get_cache_lookup):
        factory.cache_clear()
    yield settings
    for factory in (get_chain, get_cache_writer, get_cache_lookup):
        factory.cache_clear()


def payload():
    return {
        "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
        "query": "대전 실내 여행지",
        "expiresAt": (datetime.now(UTC) + timedelta(seconds=30)).isoformat(),
    }


def test_default_off_and_positive_delay():
    settings = Settings(_env_file=None)
    assert settings.ai_fixed_delay_enabled is False
    assert settings.ai_fixed_delay_ms == 1100
    for invalid in (0, -1):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, ai_fixed_delay_ms=invalid)


def test_startup_cache_and_expiry_never_build_ai_dependencies(fixed_mode):
    with TestClient(app) as client:
        body = payload()
        body["expiresAt"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        assert client.post("/internal/recommend", json=body).status_code == 204
        response = client.post("/internal/cache/lookup", json=payload())
        assert response.status_code == 200
        assert response.json()["cacheResult"] == "miss"
        metrics = client.get("/internal/metrics").text
        assert (
            'recommendation_ai_fixed_delay_config_info{enabled="true",latency_ms="1100"}' in metrics
        )
        assert get_cache_writer() is None


def test_1600_concurrent_http_requests_keep_nonblocking_delay(fixed_mode):
    async def run():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                body = payload()

                async def request():
                    started = perf_counter()
                    response = await client.post("/internal/recommend", json=body)
                    assert response.status_code == 200
                    result = response.json()
                    assert result["outcome"] == "ANSWERED" and len(result["items"]) == 3
                    assert result["meta"]["model"] == "ai-fixed-delay"
                    assert result["meta"]["inputTokens"] is None
                    assert result["meta"]["retrievedCount"] == 0
                    return perf_counter() - started

                started = perf_counter()
                latencies = sorted(await asyncio.gather(*(request() for _ in range(1600))))
                total = perf_counter() - started
                p95 = latencies[1519]
                print(f"1600 requests: total={total:.3f}s p50={latencies[799]:.3f}s p95={p95:.3f}s")
                assert latencies[0] >= 1.1
                assert p95 < 2.5 and total < 4.5

    asyncio.run(run())


def test_cancellation_releases_wait():
    async def run():
        task = asyncio.create_task(
            FixedDelayChain(1100).run("질문", expires_at=datetime.now(UTC) + timedelta(seconds=30))
        )
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
