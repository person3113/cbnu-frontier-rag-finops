"""
이 모듈은 Chroma 클라이언트와 두 컬렉션의 정의를 혼자 소유합니다 — 거리 지표를 박는 자리입니다.

상위(호출자): app.rag(검색) · app.cache(시맨틱 캐시 조회·등록) · batch(적재)
하위(협력 모듈): chromadb(서버 모드 HTTP 클라이언트), app.config(접속 정보·영속 경로)
워크플로우 단계: 적재/질의 -> 임베딩 -> [컬렉션 확보] -> 벡터 적재 · 최근접 이웃 검색

NOTE: **`hnsw:space`를 컬렉션 생성 시 `cosine`으로 명시합니다.** Chroma 기본값은 L2고,
      명시하지 않으면 임계값 `T`(`0.15`, #32)의 의미가 통째로 달라집니다.
      거리 지표가 틀리면 증상이 "검색이 잘 안 맞는다" 하나로만 보이므로
      (contracts/embedding.md 4절 · ADR-012 결정 1번) 그 값을 여기 한 곳에 둡니다.

NOTE: **`rag_documents`와 `semantic_cache`를 합치지 않습니다** (ADR-012 결정 1번).
      수명 · 메타데이터 · 무효화 정책 · 검색 목적이 전부 다릅니다.

NOTE: **컬렉션이 없으면 만들고 있으면 재사용합니다.** 온디맨드 재기동이 정상 경로라
      (ADR-003) "처음 한 번만 만든다"는 절차를 둘 수 없습니다.

NOTE: **온라인 경로는 컬렉션 핸들을 요청마다 다시 열지 않습니다**(`CollectionHandle`, #337).
      `get_or_create_collection`은 Chroma로 가는 POST 한 번이라, 요청마다 부르면 검색 1건이
      HTTP 두 번이 되고 그 절반은 매번 같은 답을 받는다. #335 로컬 진단에서 이 한 번이
      Chroma CPU와 AI CPU를 요청당 각각 약 2.5ms · 5.5ms 먹고 있었다.

NOTE: 임베딩 함수를 Chroma에 붙이지 않습니다(`embedding_function=None`). 벡터를 만드는 자리는
      `app/embedding/`의 `EmbeddingProvider` 하나이고(ADR-013 결정 3번), Chroma가 자체 모델로
      한 번 더 만들 수 있게 두면 프리픽스·정규화가 어긋난 벡터가 조용히 섞입니다.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import lru_cache

import chromadb
from chromadb.api import ClientAPI
from chromadb.api.models.Collection import Collection

from app.config import Settings, get_settings
from app.store.errors import StoreConfigurationError, StoreUnavailableError

# contracts/embedding.md 4절. 이름을 호출자가 문자열로 적지 않는다 — 오타 하나가
# "빈 컬렉션이 조용히 새로 생긴다"로 나타나고, 그건 검색 결과 0건과 구분되지 않는다.
RAG_DOCUMENTS = "rag_documents"
SEMANTIC_CACHE = "semantic_cache"

# 이 계층이 소유하는 컬렉션의 전부다. 여기 없는 이름은 만들지 않는다.
COLLECTION_NAMES = (RAG_DOCUMENTS, SEMANTIC_CACHE)

# 평가 회차(#275)가 쓰는 컬렉션 이름의 접두사. **운영 컬렉션과 이름공간을 갈라 두는 것이
# 목적이다** — 모델 3종을 비교하려면 같은 코퍼스가 모델 수만큼 필요한데, `rag_documents`를
# 덮어 가며 재면 회차 하나가 끝날 때마다 기본 모델을 20분 걸려 되돌려 놓아야 하고, 되돌리기
# 전에 검색을 한 번 돌리면 그게 무슨 모델의 결과인지 아무도 모른다.
EVALUATION_PREFIX = "eval_"

# contracts/embedding.md 1·4절. 임베딩이 L2 정규화되어 들어오므로 cosine과 내적이 사실상
# 같아지지만, **그래도 명시한다** — 정규화가 한 번 빠진 날 기본값(L2)이 조용히 대신 돈다.
DISTANCE_METRIC = "cosine"

# chromadb 1.5의 컬렉션 설정 형식. 예전 `metadata={"hnsw:space": ...}` 형식은 폐기 경고를
# 내므로 쓰지 않는다. 값의 정본은 위 `DISTANCE_METRIC`이다.
_COLLECTION_CONFIGURATION = {"hnsw": {"space": DISTANCE_METRIC}}


def collection_configuration() -> dict[str, dict[str, str]]:
    """컬렉션 생성 설정을 돌려줍니다 — 거리 지표가 계약과 같은지 테스트가 여기를 봅니다."""
    return {"hnsw": dict(_COLLECTION_CONFIGURATION["hnsw"])}


def build_client(settings: Settings | None = None) -> ClientAPI:
    """Chroma 서버 모드 클라이언트를 만듭니다 — 접속 정보는 `app/config.py` 한 곳에서 옵니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        서버에 연결된 `ClientAPI`.

    Raises:
        StoreUnavailableError: 서버에 닿지 못했다.

    NOTE: 임베드 모드를 쓰지 않는 이유는 ARCHITECTURE.md 1절에 있다 — 같은 저장소를
          온라인 경로와 적재 배치가 **동시에** 연다.
    """
    resolved = settings or get_settings()
    try:
        return chromadb.HttpClient(host=resolved.chroma_host, port=resolved.chroma_port)
    except Exception as exc:  # noqa: BLE001 - SDK가 연결 실패를 여러 타입으로 낸다
        raise StoreUnavailableError(
            f"cannot reach chroma at {resolved.chroma_host}:{resolved.chroma_port}"
        ) from exc


@lru_cache
def get_client() -> ClientAPI:
    """프로세스에 하나뿐인 클라이언트를 반환합니다 — 적재·검색·캐시가 같은 연결을 씁니다."""
    return build_client()


def get_collection(name: str, client: ClientAPI | None = None) -> Collection:
    """컬렉션을 `cosine`으로 확보합니다 — 없으면 만들고 있으면 그대로 씁니다.

    Args:
        name: `COLLECTION_NAMES` 중 하나.
        client: 주입할 클라이언트. 생략하면 프로세스 클라이언트를 쓴다.

    Returns:
        거리 지표가 `cosine`으로 고정된 컬렉션.

    Raises:
        StoreConfigurationError: 이 계층이 소유하지 않은 이름이다.
        StoreUnavailableError: 서버에 닿지 못했다.
    """
    if name not in COLLECTION_NAMES and not name.startswith(EVALUATION_PREFIX):
        raise StoreConfigurationError(
            f"unknown collection {name!r}; owned collections: {', '.join(COLLECTION_NAMES)} "
            f"(or a measurement collection named {EVALUATION_PREFIX}*)"
        )

    resolved = client or get_client()
    try:
        return resolved.get_or_create_collection(
            name=name,
            configuration=collection_configuration(),
            embedding_function=None,
        )
    except Exception as exc:  # noqa: BLE001 - SDK가 연결 실패를 여러 타입으로 낸다
        raise StoreUnavailableError(f"cannot open chroma collection {name!r}") from exc


def recreate_collection(name: str, client: ClientAPI | None = None) -> tuple[Collection, int]:
    """컬렉션을 지우고 같은 이름 · 같은 설정(`cosine`)으로 새로 만듭니다 — 비우는 유일한 방법입니다.

    Args:
        name: `COLLECTION_NAMES` 중 하나(또는 `eval_` 측정 컬렉션).
        client: 주입할 클라이언트. 생략하면 프로세스 클라이언트를 쓴다.

    Returns:
        새 컬렉션과, 지우기 직전 옛 컬렉션의 엔트리 수.

    Raises:
        StoreConfigurationError: 이 계층이 소유하지 않은 이름이다.
        StoreUnavailableError: 서버에 닿지 못했다.

    NOTE: **id로 전부 지우지 않는 이유는 chromadb 1.5.9 결함이다**(#360 · #363). 수백 건 이상
          id로 지운 컬렉션에 다시 넣으면 엔트리 100개째에서 일부 레코드가 `query()`에서 영구히
          빠진다(`get()`으로는 남는다, chroma-core/chroma#7758). 새로 만든 컬렉션에는 삭제 이력이
          없다.

    NOTE: **새 컬렉션은 id가 다르다.** 옛 컬렉션을 들고 있던 `CollectionHandle`은 다음 호출에서
          한 번 실패하고 버려진 뒤 새 컬렉션을 연다.
    """
    resolved = client or get_client()
    previous = get_collection(name, resolved)
    try:
        count = previous.count()
        resolved.delete_collection(name)
    except Exception as exc:  # noqa: BLE001 - SDK가 연결 실패를 여러 타입으로 낸다
        raise StoreUnavailableError(f"cannot drop chroma collection {name!r}") from exc
    return get_collection(name, resolved), count


class CollectionHandle:
    """컬렉션을 첫 성공 뒤 들고 있다가, **그 핸들로 한 호출이 실패하면 버립니다.**

    온라인 경로(RAG 검색 · 캐시 조회 · 캐시 저장)가 요청마다 컬렉션을 다시 여는 대신 쓴다.

    NOTE: 실패하면 버리는 이유는 **요청마다 열던 때의 복구 성질을 잃지 않기 위해서**다.
          `get_or_create`를 매번 부르던 코드는 Chroma 볼륨이 초기화돼 컬렉션이 새로 생겨도
          다음 요청이 새 컬렉션을 잡았다. 핸들을 끝까지 들고 있으면 옛 id로 계속 실패한다.

    NOTE: 주입된 컬렉션(테스트 대역)은 버리지 않는다. 대역이 던진 예외 뒤에 프로세스
          컬렉션을 열면 테스트가 실제 Chroma에 닿는다.

    NOTE: 락을 두지 않는다. 스레드 둘이 동시에 처음 열면 `get_or_create`가 두 번 나갈 뿐이고,
          둘 다 같은 컬렉션을 받는다.
    """

    def __init__(
        self, fetch: Callable[[], Collection], collection: Collection | None = None
    ) -> None:
        """
        Args:
            fetch: 컬렉션을 여는 함수. 보통 `get_rag_documents` · `get_semantic_cache`다.
            collection: 주입할 컬렉션. 있으면 `fetch`를 부르지 않고 버리지도 않는다.
        """
        self._fetch = fetch
        self._pinned = collection
        self._cached: Collection | None = None

    def get(self) -> Collection:
        """들고 있는 컬렉션을 돌려줍니다. 없으면 이때 엽니다."""
        if self._pinned is not None:
            return self._pinned
        if self._cached is None:
            self._cached = self._fetch()
        return self._cached

    @contextmanager
    def use(self) -> Iterator[Collection]:
        """컬렉션을 빌려 씁니다 — 블록 안에서 예외가 나면 핸들을 버리고 그대로 올립니다."""
        collection = self.get()
        try:
            yield collection
        except Exception:
            self._cached = None
            raise


def get_rag_documents(client: ClientAPI | None = None) -> Collection:
    """공공데이터 청크 벡터가 사는 컬렉션입니다 — 적재 배치가 쓰고, RAG 검색이 읽습니다."""
    return get_collection(RAG_DOCUMENTS, client)


def get_semantic_cache(client: ClientAPI | None = None) -> Collection:
    """과거 질의 벡터가 사는 컬렉션입니다 — 큐 앞 lookup(#31)이 top-1을 여기서 찾습니다."""
    return get_collection(SEMANTIC_CACHE, client)


def evaluation_collection_name(label: str) -> str:
    """평가 회차용 컬렉션 이름을 만듭니다 — 접두사를 호출자가 문자열로 적지 않게 합니다.

    Args:
        label: 회차 안에서 이 컬렉션을 구분하는 이름. 보통 비교 대상 모델의 별명이다.

    Returns:
        `eval_` 접두사가 붙은 컬렉션 이름.

    NOTE: **온라인 경로는 이 함수를 부르지 않는다.** 부르는 자리는 `scripts/measure/` 하나이고,
          여기 두는 이유는 거리 지표(`cosine`)를 붙이는 코드가 하나여야 하기 때문이다 —
          측정용이라고 밖에서 따로 만들면 기본값 L2로 만든 컬렉션에서 잰 정확도가 나온다.
    """
    return f"{EVALUATION_PREFIX}{label}"
