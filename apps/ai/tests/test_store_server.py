"""
이 모듈은 실제 Chroma 서버가 컬렉션 설정을 **되돌려 주는지**를 확인합니다.

대상: infra/compose로 띄운 Chroma 서버 + apps/ai/app/store
워크플로우 단계: [서버 계약 검증] -> 적재(#26) · 검색(#26) · 시맨틱 캐시(#31)

NOTE: 기본 `pytest`에 들어 있지 않습니다 — `chroma` 마커와 `RUN_CHROMA=1` 둘 다 있어야 돕니다.
      매 PR 검증이 Docker를 요구하면 컨테이너 없는 환경에서 `pytest`가 통째로 실패합니다
      (`live` · `model` 마커와 같은 이유, CONVENTIONS.md 6절).

NOTE: **"cosine으로 요청했다"와 "cosine으로 만들어졌다"는 다른 명제입니다.** 앞은
      `test_store.py`가 대역으로 보고, 뒤는 서버가 있어야만 볼 수 있어 여기서 되읽습니다.
      Chroma 기본값이 L2라, 뒤쪽이 비면 임계값 `T`(0.15, #32)의 의미가 조용히 달라집니다.

실행:
    cd apps/ai
    docker compose -f ../../infra/compose/docker-compose.yml \
                   -f ../../infra/compose/docker-compose.local.yml up -d chroma
    RUN_CHROMA=1 CHROMA_PORT=8001 pytest -m chroma -s
"""

from __future__ import annotations

import os

import pytest

from app.config import Settings
from app.store import (
    COLLECTION_NAMES,
    DISTANCE_METRIC,
    CollectionHandle,
    build_client,
    evaluation_collection_name,
    get_collection,
    recreate_collection,
)

pytestmark = [
    pytest.mark.chroma,
    pytest.mark.skipif(
        os.getenv("RUN_CHROMA") != "1",
        reason="실제 Chroma 서버가 필요하다 (RUN_CHROMA=1)",
    ),
]


@pytest.fixture(scope="module")
def client():
    """로컬 스택의 Chroma에 붙습니다. 접속 정보는 설정 한 곳에서 옵니다."""
    return build_client(Settings())


@pytest.mark.parametrize("name", COLLECTION_NAMES)
def test_the_server_reports_cosine_for_both_collections(client, name: str) -> None:
    """생성 후 설정을 되읽어 거리 지표가 `cosine`인지 단언한다 — 기본값은 L2다."""
    collection = get_collection(name, client)

    assert collection.configuration["hnsw"]["space"] == DISTANCE_METRIC


@pytest.mark.parametrize("name", COLLECTION_NAMES)
def test_a_restart_reuses_the_existing_collection(client, name: str) -> None:
    """온디맨드 재기동이 정상 경로다 — 같은 이름으로 다시 열면 같은 컬렉션이다 (ADR-003)."""
    first = get_collection(name, client)
    second = get_collection(name, client)

    assert first.id == second.id


def test_the_two_collections_stay_separate(client) -> None:
    """`rag_documents`와 `semantic_cache`는 서버에서도 다른 컬렉션이다 (ADR-012 결정 1번)."""
    ids = {get_collection(name, client).id for name in COLLECTION_NAMES}

    assert len(ids) == len(COLLECTION_NAMES)


def test_a_recreated_collection_fails_the_old_handle_once_then_reopens(client) -> None:
    """재생성 뒤 옛 컬렉션 id는 서버에서 실패한다 — 핸들은 한 번 버려지고 새 컬렉션을 연다 (#363).

    NOTE: 옛 id가 조용히 성공하면(빈 결과 등) 핸들이 버려지지 않고 AI 프로세스가 지워진
          컬렉션에 계속 쓴다. 그래서 대역이 아니라 서버로 확인한다.
    """
    name = evaluation_collection_name("recreate363")
    try:
        handle = CollectionHandle(lambda: get_collection(name, client))
        with handle.use() as collection:
            collection.upsert(ids=["sc-a"], embeddings=[[1.0, 0.0, 0.0]])
            old_id = collection.id

        fresh, count = recreate_collection(name, client)

        assert count == 1
        assert fresh.id != old_id
        assert fresh.configuration["hnsw"]["space"] == DISTANCE_METRIC
        # chromadb 1.5.9: `NotFoundError: Collection [<옛 id>] does not exist.` — query · upsert ·
        # count 모두 같다. 조회 · 저장 · 축출 셋 다 핸들을 버린다.
        with pytest.raises(Exception, match="does not exist"), handle.use() as collection:
            collection.query(query_embeddings=[[1.0, 0.0, 0.0]], n_results=1)
        with handle.use() as collection:
            assert collection.id == fresh.id
            assert collection.count() == 0
    finally:
        client.delete_collection(name)
