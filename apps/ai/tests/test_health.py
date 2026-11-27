"""
이 모듈은 AI 서버의 기동 골격이 실제로 서는지 확인하는 테스트입니다.

대상: app.main (라우터 조립) · app.api.health · app.observability.router
워크플로우 단계: [기동 검증] -> 이후 계층별 Issue가 각자 테스트를 붙인다

NOTE: 이 파일이 `cd apps/ai && ruff check . && pytest`(CONVENTIONS.md 6절)가
      실제로 무언가를 통과시킨다는 근거입니다. 비어 있으면 검증 명령이 형식만 남습니다.
"""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health_returns_ok() -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_metrics_endpoint_is_scrapeable() -> None:
    """계측기가 아직 없어도 노출 경로 자체는 지금부터 살아 있어야 한다."""
    response = client.get("/internal/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")


def test_no_secret_default_in_settings() -> None:
    """비밀값에 코드 기본값이 없다는 조건을 테스트로 고정한다.

    기본값이 생기면 `.env` 없이도 조용히 호출이 나가고, 그건 커밋된 비밀값과 같은 사고다.
    """
    from app.config import Settings

    settings = Settings(_env_file=None)

    assert settings.gemini_api_key is None
    assert settings.openai_api_key is None


def test_metrics_expose_the_llm_arm_the_process_booted_with() -> None:
    """부하 회차 스냅샷이 "무슨 arm으로 떴나"를 담는지 고정한다 (#175).

    호출 카운터로는 대신할 수 없다 — 부하 전 스냅샷은 첫 호출보다 먼저 뜬다.
    `with`로 여는 이유는 이 값이 lifespan에서 채워지기 때문이다.
    """
    from app.config import get_settings

    settings = get_settings()

    with TestClient(app) as started:
        body = started.get("/internal/metrics").text

    assert "recommendation_llm_config_info{" in body
    assert f'provider="{settings.llm_provider}"' in body
    assert f'stub_latency_ms="{settings.llm_stub_latency_ms}"' in body


def test_metrics_expose_the_embedding_arm_the_process_booted_with() -> None:
    """부하 회차 스냅샷이 임베딩 계층도 "무슨 arm으로 떴나"를 담는지 고정한다 (#177).

    #175와 정확히 같은 실패 방식이었다 — compose가 `EMBEDDING_BACKEND`를 컨테이너로 넘기지
    않아 `.env`에 `stub`을 적어도 조용히 무시되고 항상 `local`로 떴다.
    """
    from app.config import get_settings

    settings = get_settings()

    with TestClient(app) as started:
        body = started.get("/internal/metrics").text

    assert "recommendation_embedding_config_info{" in body
    assert f'backend="{settings.embedding_backend}"' in body
    assert f'max_concurrency="{settings.embedding_max_concurrency}"' in body


def test_metrics_expose_the_queue_round_switches_the_process_booted_with() -> None:
    """큐 회차의 두 AI 쪽 스위치를 부하 전 스냅샷이 지표로 확인할 수 있는지 고정한다 (#334).

    둘 다 #119에서 compose가 컨테이너로 넘기지 않아 `.env`가 조용히 무시됐다. 그전까지는
    거리 상한을 응답 한 건으로, 쓰기 스위치를 부하 **후** 쓰기 카운터로만 확인했다.
    """
    from app.config import get_settings

    settings = get_settings()

    with TestClient(app) as started:
        body = started.get("/internal/metrics").text

    assert (
        f'recommendation_retrieval_config_info{{max_distance="{settings.retrieval_max_distance}"}}'
        in body
    )
    enabled = "true" if settings.cache_write_enabled else "false"
    assert f'recommendation_cache_write_config_info{{enabled="{enabled}"}}' in body
