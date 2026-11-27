"""
이 모듈은 임베딩 계층의 계약을 정의합니다 — 프리픽스 · 차원 · 정규화 · 동시성 상한이 여기 있습니다.

상위(호출자): app.main(lifespan 1회 로드) · app.cache · app.rag · batch(적재)
하위(협력 모듈): app.embedding.local · stub(백엔드), app.embedding.instrumentation(계측)
워크플로우 단계: 질의/문서 -> [프리픽스 · 추론 · L2 정규화] -> Chroma 적재 · 검색 · 캐시 판정

NOTE: **적재 배치 · RAG 검색 · 캐시 조회가 모두 이 클래스 하나를 지납니다.** 경로마다 따로
      구현하면 프리픽스·풀링·정규화가 어긋나고, 그건 **유사도가 깨졌다는 신호 없이 깨집니다**
      (ADR-013 결정 3번). 그래서 정규화와 차원 검사를 백엔드가 아니라 여기서 합니다 —
      백엔드를 바꿔 끼워도 계약이 따라오지 않는 자리가 없게 하려는 것입니다.

NOTE: 추론은 **이벤트 루프에서 돌지 않습니다.** 동시성을 제한한 스레드 워커로 넘기고,
      상한에서 밀리면 무한 대기가 아니라 `EmbeddingTimeoutError`로 끝냅니다. 큐 앞 lookup은
      그 실패를 miss로 흡수합니다(ADR-013 결정 5번, #71).

NOTE: **질의 임베딩은 같은 문자열이면 짧은 시간 동안 다시 돌리지 않습니다**(#352). 캐시 미스
      한 건이 조회(L1) · 검색 · 저장에서 같은 질의를 세 번 임베딩했고(#145 실측 요청당 2.31회),
      그게 로컬 모델 구성의 처리 상한을 약 13 TPS로 묶었습니다. 조회와 저장은 **같은 정규화
      문자열**이라 반드시 공유하고, 검색은 원문이 이미 정규화 형태일 때만 공유합니다.
      키가 입력 문자열 그 자체라 어느 경로의 벡터도 바뀌지 않습니다 — 순수한 메모이제이션입니다.
"""

from __future__ import annotations

import asyncio
import math
from abc import ABC, abstractmethod
from collections import OrderedDict
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, perf_counter
from typing import ClassVar

from app.embedding.errors import (
    EmbeddingConfigurationError,
    EmbeddingContractError,
    EmbeddingTimeoutError,
)
from app.embedding.instrumentation import record_embedding

# contracts/embedding.md 2절. E5 계열은 이 프리픽스를 붙여 학습됐고, 안 붙이거나 섞어 쓰면
# 성능이 조용히 떨어진다. **호출자가 문자열을 조립하지 않는다** — 붙이는 자리는 여기 하나다.
DOCUMENT_PREFIX = "passage: "
QUERY_PREFIX = "query: "

# 계측 라벨이자 프리픽스의 이름. `semantic_cache`는 저장·조회 모두 query 쪽이다(계약 2절).
KIND_QUERY = "query"
KIND_PASSAGE = "passage"


class EmbeddingBackend(ABC):
    """모델을 실제로 돌리는 어댑터의 계약 — 구현체는 `app/embedding/` 안에만 둡니다.

    백엔드는 **프리픽스도 정규화도 하지 않는다.** 받은 문자열을 그대로 벡터로 만들고,
    계약 집행은 `EmbeddingProvider`가 한다. 그래야 백엔드를 바꿔도 계약이 안 흔들린다.
    """

    name: ClassVar[str]

    @abstractmethod
    def load(self) -> None:
        """모델을 메모리에 올립니다. **프로세스당 1회만** 불립니다 (계약 1절)."""
        raise NotImplementedError

    @abstractmethod
    def encode(self, texts: list[str]) -> list[list[float]]:
        """프리픽스가 이미 붙은 문자열들을 벡터로 만듭니다. 블로킹 호출입니다."""
        raise NotImplementedError

    def close(self) -> None:
        """모델 자원을 놓습니다. 놓을 게 없는 백엔드(스텁)를 위해 기본 구현을 비워 둡니다."""
        return None


class EmbeddingProvider:
    """임베딩의 유일한 진입점. 프리픽스 · 차원 · 정규화 · 동시성 상한을 집행합니다.

    프로세스당 하나만 만든다(`app.embedding.factory.get_embedding_provider`).
    온라인 경로는 `startup()` 이후의 async 메서드를, 오프라인 적재 배치는 `load()` 이후의
    `embed_documents_blocking()`을 쓴다.
    """

    def __init__(
        self,
        backend: EmbeddingBackend,
        *,
        dimension: int,
        max_concurrency: int,
        timeout_seconds: float,
        query_memo_size: int = 0,
        query_memo_ttl_seconds: float = 0.0,
    ) -> None:
        self._backend = backend
        self._dimension = dimension
        self._max_concurrency = max_concurrency
        self._timeout_seconds = timeout_seconds
        # 기본값이 0(꺼짐)인 이유: 직접 조립하는 테스트 · 배치가 "호출 = 추론"을 그대로 보게 둔다.
        # 온라인 경로는 팩토리가 설정값으로 켠다.
        self._query_memo = _QueryMemo(query_memo_size, query_memo_ttl_seconds)
        self._executor: ThreadPoolExecutor | None = None
        self._semaphore: asyncio.Semaphore | None = None
        self._loaded = False

    @property
    def backend_name(self) -> str:
        """어떤 백엔드가 물려 있는지. 부하 테스트 arm(`stub`)을 회차 기록에 남길 때 쓴다."""
        return self._backend.name

    @property
    def dimension(self) -> int:
        """출력 차원. Chroma 컬렉션 생성과 같은 값이어야 한다 (계약 1·4절)."""
        return self._dimension

    def load(self) -> None:
        """모델을 1회 로드합니다 — 이벤트 루프가 없는 오프라인 배치의 진입점입니다.

        두 번째 호출부터는 아무 일도 하지 않는다. "요청마다 로드하는 경로가 없다"는
        계약 1절의 조건이 여기서 성립한다.
        """
        if self._loaded:
            return
        self._backend.load()
        self._loaded = True

    async def startup(self) -> None:
        """FastAPI lifespan에서 1회 불립니다 — 모델 로드와 워커 준비를 함께 합니다.

        NOTE: 로드도 스레드로 넘긴다. 기동 중이라 막을 요청은 없지만, 이벤트 루프에서
              추론 계열 작업을 돌리는 코드를 이 모듈에 한 줄도 남기지 않기 위해서다.
        """
        await asyncio.to_thread(self.load)
        self._executor = ThreadPoolExecutor(
            max_workers=self._max_concurrency, thread_name_prefix="embedding"
        )
        self._semaphore = asyncio.Semaphore(self._max_concurrency)

    async def shutdown(self) -> None:
        """워커를 정리하고 모델을 놓습니다. lifespan 종료 시 1회 불립니다."""
        if self._executor is not None:
            self._executor.shutdown(wait=False, cancel_futures=True)
            self._executor = None
        self._semaphore = None
        self._query_memo.clear()
        self._backend.close()
        self._loaded = False

    async def embed_query(self, text: str) -> list[float]:
        """질의 1건을 벡터로 만듭니다 — 캐시 조회(L1)와 RAG 검색이 쓰는 경로입니다.

        Returns:
            `dimension` 길이의 L2 정규화 벡터.

        Raises:
            EmbeddingTimeoutError: 동시성 상한에서 밀려 제한 시간을 넘겼다.
            EmbeddingContractError: 모델 출력이 계약(차원 · 정규화)과 다르다.
            EmbeddingConfigurationError: `startup()` 전에 불렸다.

        NOTE: 메모에 있으면 추론도, 세마포어 대기도 없이 돌려준다. 그래서 메모 히트는
              `recommendation_embedding_duration_seconds`에 잡히지 않는다 — 그 카운트가
              **실제 추론 횟수**여야 요청당 임베딩 비용을 읽을 수 있다(#352 완료 조건).
        """
        cached = self._query_memo.get(text)
        if cached is not None:
            return cached
        vectors = await self._embed((text,), QUERY_PREFIX, KIND_QUERY)
        self._query_memo.put(text, vectors[0])
        return vectors[0]

    async def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        """문서 청크들을 벡터로 만듭니다 — `rag_documents` 적재 경로입니다.

        Raises:
            EmbeddingTimeoutError · EmbeddingContractError · EmbeddingConfigurationError:
                `embed_query`와 같다.
        """
        return await self._embed(texts, DOCUMENT_PREFIX, KIND_PASSAGE)

    def embed_documents_blocking(self, texts: Sequence[str]) -> list[list[float]]:
        """오프라인 적재 배치 전용 동기 경로입니다 — `load()` 뒤에 부릅니다.

        이벤트 루프가 없는 프로세스(`python -m batch.*`)에는 넘길 워커도, 흡수할 타임아웃도
        없다. 그래서 상한 없이 그냥 돈다 — **온라인 경로에서는 부르지 않는다.**
        """
        return self._encode(texts, DOCUMENT_PREFIX, KIND_PASSAGE)

    async def _embed(self, texts: Sequence[str], prefix: str, kind: str) -> list[list[float]]:
        """동시성 상한이 걸린 워커로 추론을 넘깁니다 — 온라인 경로의 공통 골격입니다."""
        if self._executor is None or self._semaphore is None:
            raise EmbeddingConfigurationError(
                "embedding provider is not started; call startup() in the app lifespan"
            )

        executor = self._executor
        semaphore = self._semaphore
        loop = asyncio.get_running_loop()

        async def run() -> list[list[float]]:
            # 대기와 추론을 같은 타임아웃 안에 둔다. 상한이 꽉 차면 여기서 밀리는데,
            # 그 대기가 무한이면 큐 앞 lookup이 fail-open으로 빠지지 못하고 같이 멈춘다.
            async with semaphore:
                return await loop.run_in_executor(executor, self._encode, texts, prefix, kind)

        try:
            return await asyncio.wait_for(run(), timeout=self._timeout_seconds)
        except TimeoutError as exc:
            raise EmbeddingTimeoutError(
                f"embedding timed out after {self._timeout_seconds}s "
                f"(kind={kind}, concurrency={self._max_concurrency})"
            ) from exc

    def _encode(self, texts: Sequence[str], prefix: str, kind: str) -> list[list[float]]:
        """프리픽스를 붙여 백엔드를 부르고, 결과를 계약대로 검사·정규화합니다."""
        if not self._loaded:
            raise EmbeddingConfigurationError(
                "embedding model is not loaded; call load() or startup() first"
            )
        if not texts:
            return []

        started = perf_counter()
        raw = self._backend.encode([prefix + text for text in texts])
        record_embedding(kind, duration_seconds=perf_counter() - started)

        if len(raw) != len(texts):
            raise EmbeddingContractError(
                f"backend returned {len(raw)} vectors for {len(texts)} inputs"
            )
        return [self._to_unit_vector(vector) for vector in raw]

    def _to_unit_vector(self, vector: Sequence[float]) -> list[float]:
        """차원을 확인하고 L2 정규화합니다 — 계약 1절을 집행하는 유일한 지점입니다.

        Raises:
            EmbeddingContractError: 차원이 다르거나 영벡터라 정규화할 수 없다.

        NOTE: 백엔드에 정규화를 맡기지 않는다. `sentence-transformers`도 옵션으로 해 주지만,
              그 옵션을 끄고 넣은 벡터가 언제 섞였는지는 나중에 알 수 없다. 여기서 한 번 더
              나누는 비용(384회 나눗셈)이 그 위험보다 싸다.
        """
        if len(vector) != self._dimension:
            raise EmbeddingContractError(
                f"expected {self._dimension}-dim vector, got {len(vector)} "
                "(contracts/embedding.md 1절 — 모델이나 리비전이 바뀌었는지 확인한다)"
            )
        norm = math.sqrt(sum(value * value for value in vector))
        if norm == 0.0:
            raise EmbeddingContractError("cannot L2-normalize a zero vector")
        return [value / norm for value in vector]


class _QueryMemo:
    """질의 문자열 -> 단위벡터를 짧게 기억하는 LRU입니다 — 프로세스 안에만 삽니다.

    NOTE: **TTL이 짧아도 되는 이유:** 기억할 대상은 "같은 요청의 조회 -> 검색 -> 저장" 사이뿐이다.
          그 간격은 큐 대기 + LLM 호출이라 수 초~수십 초다. 서로 다른 요청이 같은 질의를 다시
          보내는 경우는 이미 L0(정확 일치)가 임베딩 없이 받는다.
    NOTE: 이벤트 루프 한 스레드에서만 불린다(`embed_query`는 async다). 그래서 잠금이 없다.
    NOTE: 벡터를 복사해서 넘긴다. 호출자가 리스트를 고치면 다른 요청의 벡터가 조용히 바뀐다.
    """

    def __init__(self, max_entries: int, ttl_seconds: float) -> None:
        self._max_entries = max_entries
        self._ttl_seconds = ttl_seconds
        self._entries: OrderedDict[str, tuple[float, list[float]]] = OrderedDict()

    @property
    def enabled(self) -> bool:
        """크기와 TTL 중 하나라도 0이면 꺼진다 — 재측정의 대조군 스위치다."""
        return self._max_entries > 0 and self._ttl_seconds > 0.0

    def get(self, text: str) -> list[float] | None:
        """살아 있는 벡터의 사본을 돌려줍니다. 없거나 만료됐으면 `None`입니다."""
        if not self.enabled:
            return None
        entry = self._entries.get(text)
        if entry is None:
            return None
        expires_at, vector = entry
        if expires_at <= monotonic():
            del self._entries[text]
            return None
        self._entries.move_to_end(text)
        return list(vector)

    def put(self, text: str, vector: list[float]) -> None:
        """벡터를 넣고, 상한을 넘은 만큼 가장 오래 안 쓴 것부터 버립니다."""
        if not self.enabled:
            return
        self._entries[text] = (monotonic() + self._ttl_seconds, list(vector))
        self._entries.move_to_end(text)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def clear(self) -> None:
        """전부 버립니다 — `shutdown()`이 부른다. 모델이 바뀐 뒤 옛 벡터가 남지 않게."""
        self._entries.clear()
