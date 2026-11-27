"""
이 모듈은 테스트 세션 전체의 기본 환경을 잡습니다.

대상: apps/ai/tests 전체
워크플로우 단계: [테스트 환경 고정] -> 각 테스트 모듈 수집 -> 실행

NOTE: 기본 임베딩 백엔드를 `stub`으로 내립니다. `with TestClient(app)`은 lifespan을 돌리는데
      (#134), 기본값 `local`이면 **매 PR 검증이 모델 470 MB를 내려받고** 네트워크가 없는
      환경에서는 `pytest`가 통째로 실패합니다. 실제 모델로 도는 확인은 `-m model`입니다
      (CONVENTIONS.md 6절).

NOTE: `setdefault`라서 밖에서 준 값이 이깁니다 — `EMBEDDING_BACKEND=local pytest`로
      실모델 경로를 그대로 돌릴 수 있습니다.
"""

import os

import pytest

# 개발 PC에는 있고 CI에는 없는 값. 테스트 결과가 이 값에 갈리면 안 된다.
_PROVIDER_KEY_ENV_VARS = ("GEMINI_API_KEY", "OPENAI_API_KEY")

os.environ.setdefault("EMBEDDING_BACKEND", "stub")

# miss 경로 저장(#141)을 끈다. 켜 두면 `/internal/recommend`를 부르는 테스트마다 스텁 답변이
# 개발용 Redis · Chroma에 실제로 심긴다. 저장 자체는 `test_cache_writer.py`가 대역으로 확인한다.
os.environ.setdefault("CACHE_WRITE_ENABLED", "false")

# 적재 완료 시 캐시 무효화(#144)를 끈다. 켜 두면 `ingest_corpus`를 부르는 테스트마다 개발용
# Redis · Chroma의 캐시가 실제로 지워진다. 무효화 자체는 test_cache_lifecycle.py가 대역으로 본다.
os.environ.setdefault("CACHE_INVALIDATION_ENABLED", "false")


@pytest.fixture(autouse=True)
def _isolate_provider_keys(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """프로세스 환경의 프로바이더 키를 지워서, 키 유무로 테스트 결과가 갈리지 않게 한다 (#421).

    `Settings(_env_file=None)`는 `.env` 파일만 막고 **OS 환경변수는 그대로 읽는다.** 개발 PC처럼
    `GEMINI_API_KEY`가 있는 환경에서는 "키가 없으면 ~" 테스트가 실패하고, 그때 진짜 Gemini를
    호출한다. `delenv`라서 값을 `""`로 비우는 것과 다르다 — 빈 문자열은 `None`이 아니라
    `SecretStr("")`로 바인딩돼 `test_no_secret_default_in_settings`가 여전히 깨진다.

    NOTE: `live` 마커 테스트는 키가 필요하므로 건드리지 않는다(`RUN_LIVE_LLM=1`일 때만 돈다).
    """
    if request.node.get_closest_marker("live"):
        return
    for name in _PROVIDER_KEY_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
