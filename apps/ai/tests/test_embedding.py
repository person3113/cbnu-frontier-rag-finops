"""
이 모듈은 임베딩 계약(`contracts/embedding.md` 1·2절)이 코드에서 지켜지는지 확인합니다.

대상: app.embedding.base(프리픽스 · 차원 · L2 정규화 · 동시성 상한) · app.embedding.factory
워크플로우 단계: [계약 검증] -> Chroma 적재·검색(#26) -> 캐시 판정(#31 · #32)

NOTE: 여기 있는 테스트는 **모델을 내려받지 않습니다.** 계약을 집행하는 주체가 백엔드가 아니라
      `EmbeddingProvider`라서 차원·정규화·프리픽스는 가짜 백엔드로 그대로 검증됩니다.
      실제 모델로 도는 확인은 `test_embedding_model.py`에 있고 기본 실행에서 빠집니다.
"""

from __future__ import annotations

import asyncio
import math
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import ClassVar, TypeVar

import pytest

from app.config import Settings
from app.embedding import (
    DOCUMENT_PREFIX,
    QUERY_PREFIX,
    EmbeddingBackend,
    EmbeddingConfigurationError,
    EmbeddingContractError,
    EmbeddingProvider,
    EmbeddingTimeoutError,
    build_provider,
)

_DIMENSION = 384

T = TypeVar("T")


class RecordingBackend(EmbeddingBackend):
    """받은 문자열을 그대로 기록하는 백엔드 — 프리픽스가 붙어 왔는지 보려고 쓴다."""

    name: ClassVar[str] = "recording"

    def __init__(self, *, dimension: int = _DIMENSION) -> None:
        self._dimension = dimension
        self.seen: list[str] = []
        self.load_count = 0

    def load(self) -> None:
        self.load_count += 1

    def encode(self, texts: list[str]) -> list[list[float]]:
        self.seen.extend(texts)
        # 일부러 단위벡터가 아닌 값을 돌려준다 — 백엔드가 이미 정규화해 주면
        # "정규화 주체가 provider"라는 조건을 이 테스트가 확인하지 못한다.
        return [[float(index + 1)] * self._dimension for index in range(len(texts))]


class BlockingBackend(EmbeddingBackend):
    """풀어 줄 때까지 워커 스레드를 잡고 있는 백엔드 — 동시성 상한 포화를 만든다."""

    name: ClassVar[str] = "blocking"

    def __init__(self) -> None:
        self.release = threading.Event()

    def load(self) -> None:
        pass

    def encode(self, texts: list[str]) -> list[list[float]]:
        # 테스트가 끝까지 매달리지 않도록 상한을 둔다. 정상 경로에서는 그 전에 풀린다.
        self.release.wait(timeout=5.0)
        return [[1.0] * _DIMENSION for _ in texts]


def _provider(
    backend: EmbeddingBackend,
    *,
    max_concurrency: int = 1,
    timeout_seconds: float = 5.0,
    query_memo_size: int = 0,
    query_memo_ttl_seconds: float = 0.0,
) -> EmbeddingProvider:
    return EmbeddingProvider(
        backend,
        dimension=_DIMENSION,
        max_concurrency=max_concurrency,
        timeout_seconds=timeout_seconds,
        query_memo_size=query_memo_size,
        query_memo_ttl_seconds=query_memo_ttl_seconds,
    )


def _run(provider: EmbeddingProvider, call: Callable[[], Awaitable[T]]) -> T:
    """lifespan과 같은 순서(`startup` -> 호출 -> `shutdown`)로 한 번 돌립니다."""

    async def main() -> T:
        await provider.startup()
        try:
            return await call()
        finally:
            await provider.shutdown()

    return asyncio.run(main())


def test_query_vector_is_384_dim_and_l2_normalized() -> None:
    """계약 1절 — 출력은 384차원이고 L2 정규화돼 있다."""
    provider = _provider(RecordingBackend())

    vector = _run(provider, lambda: provider.embed_query("충북 가볼 만한 곳"))

    assert len(vector) == _DIMENSION
    assert math.isclose(math.sqrt(sum(value * value for value in vector)), 1.0, rel_tol=1e-9)


def test_provider_applies_prefixes_so_callers_do_not() -> None:
    """계약 2절 — 프리픽스는 provider가 붙인다. 호출자는 문자열을 조립하지 않는다."""
    backend = RecordingBackend()
    provider = _provider(backend)

    _run(provider, lambda: provider.embed_query("청주 산성"))
    _run(provider, lambda: provider.embed_documents(["상당산성은 조선 시대 산성이다"]))

    assert backend.seen == [
        f"{QUERY_PREFIX}청주 산성",
        f"{DOCUMENT_PREFIX}상당산성은 조선 시대 산성이다",
    ]


def test_wrong_dimension_is_rejected_instead_of_silently_stored() -> None:
    """차원이 다르면 계약 위반으로 끝난다 — 모델이나 리비전이 바뀐 걸 여기서 잡는다."""
    provider = _provider(RecordingBackend(dimension=768))

    with pytest.raises(EmbeddingContractError):
        _run(provider, lambda: provider.embed_query("차원이 다른 모델"))


def test_calling_before_startup_fails_loudly() -> None:
    """`startup()` 전 호출은 실패한다 — 요청 경로에서 모델을 로드하지 않는다는 조건이다."""
    provider = _provider(RecordingBackend())

    with pytest.raises(EmbeddingConfigurationError):
        asyncio.run(provider.embed_query("아직 안 떴다"))


def test_model_is_loaded_only_once_per_process() -> None:
    """`load()`를 여러 번 불러도 백엔드 로드는 1회다 (계약 1절)."""
    backend = RecordingBackend()
    provider = _provider(backend)

    provider.load()
    provider.load()

    async def two_calls() -> None:
        await provider.startup()
        try:
            await provider.embed_query("첫 번째")
            await provider.embed_query("두 번째")
        finally:
            await provider.shutdown()

    asyncio.run(two_calls())

    assert backend.load_count == 1


def test_saturated_concurrency_times_out_instead_of_waiting_forever() -> None:
    """상한이 꽉 차면 무한 대기가 아니라 타임아웃으로 끝나고 호출자가 실패를 받는다.

    큐 앞 lookup은 이 실패를 miss로 흡수한다(#71). 흡수하려면 **끝나긴 해야** 한다.
    """
    backend = BlockingBackend()
    provider = _provider(backend, max_concurrency=1, timeout_seconds=0.2)

    async def two_at_once() -> list[object]:
        await provider.startup()
        try:
            return await asyncio.gather(
                provider.embed_query("첫 번째"),
                provider.embed_query("두 번째"),
                return_exceptions=True,
            )
        finally:
            backend.release.set()
            await provider.shutdown()

    results = asyncio.run(two_at_once())

    assert any(isinstance(result, EmbeddingTimeoutError) for result in results)


def test_factory_builds_the_configured_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    """설정 한 줄로 백엔드가 갈린다 — 부하 테스트의 임베딩 스텁 arm이 여기서 나온다.

    기본값이 `local`이라는 것까지 같이 본다. 스텁이 기본이 되면 부하 회차가 임베딩 CPU를
    빼고 돌면서 그 사실이 아무 데도 안 남는다.
    """
    monkeypatch.delenv("EMBEDDING_BACKEND", raising=False)
    settings = Settings(_env_file=None)

    assert build_provider(settings=settings).backend_name == "local"
    assert build_provider("stub", settings=settings).backend_name == "stub"


def test_config_matches_the_written_contract() -> None:
    """설정의 모델·리비전이 `contracts/embedding.md`에 적힌 값과 같다.

    둘이 갈리면 계약서는 A 모델을 말하는데 서비스는 B 모델로 벡터를 만드는 상태가 되고,
    그건 `semantic_cache`의 버전 가드가 잡지 못한다 — 가드가 보는 값이 계약서가 아니라
    설정이기 때문이다 (계약 4절).
    """
    settings = Settings(_env_file=None)
    contract = (
        Path(__file__).resolve().parents[3] / "_docs" / "updatable" / "contracts" / "embedding.md"
    ).read_text(encoding="utf-8")

    assert settings.embedding_model in contract
    assert settings.embedding_revision in contract


def test_stub_backend_is_deterministic_and_meets_the_contract() -> None:
    """스텁 arm도 같은 계약을 지킨다 — 회차마다 벡터가 흔들리면 비교가 성립하지 않는다."""
    provider = build_provider("stub")

    first = _run(provider, lambda: provider.embed_query("같은 질의"))
    second = _run(provider, lambda: provider.embed_query("같은 질의"))

    assert first == second
    assert len(first) == _DIMENSION


def _embed_all(provider: EmbeddingProvider, texts: list[str]) -> list[list[float]]:
    """한 lifespan 안에서 질의들을 순서대로 임베딩합니다 — 메모는 lifespan 안에서만 산다."""

    async def calls() -> list[list[float]]:
        return [await provider.embed_query(text) for text in texts]

    return _run(provider, calls)


def test_same_query_is_embedded_once_while_memoized() -> None:
    """#352 — 조회와 저장이 같은 정규화 문자열을 넘기면 추론은 한 번이다."""
    backend = RecordingBackend()
    provider = _provider(backend, query_memo_size=8, query_memo_ttl_seconds=60.0)

    first, second = _embed_all(provider, ["청주 가볼 만한 곳", "청주 가볼 만한 곳"])

    assert backend.seen == [f"{QUERY_PREFIX}청주 가볼 만한 곳"]
    assert first == second


def test_memo_keys_on_the_exact_string_so_no_vector_changes() -> None:
    """정규화가 다른 문자열은 공유하지 않는다 — 검색이 받는 벡터가 원문의 벡터 그대로여야 한다."""
    backend = RecordingBackend()
    provider = _provider(backend, query_memo_size=8, query_memo_ttl_seconds=60.0)

    _embed_all(provider, ["KTX 역 근처", "ktx 역 근처"])

    assert len(backend.seen) == 2


def test_memo_is_off_unless_configured() -> None:
    """직접 조립한 provider는 "호출 = 추론"이다 — 배치와 기존 계약 테스트가 그걸 전제한다."""
    backend = RecordingBackend()
    provider = _provider(backend)

    _embed_all(provider, ["같은 질의", "같은 질의"])

    assert len(backend.seen) == 2


def test_expired_entry_is_embedded_again(monkeypatch: pytest.MonkeyPatch) -> None:
    """TTL이 지나면 다시 추론한다 — 메모가 조회 -> 저장 사이보다 오래 붙잡지 않는다."""
    clock = [1000.0]
    monkeypatch.setattr("app.embedding.base.monotonic", lambda: clock[0])
    backend = RecordingBackend()
    provider = _provider(backend, query_memo_size=8, query_memo_ttl_seconds=10.0)

    async def calls() -> None:
        await provider.embed_query("만료될 질의")
        clock[0] += 11.0
        await provider.embed_query("만료될 질의")

    _run(provider, calls)

    assert len(backend.seen) == 2


def test_least_recently_used_entry_is_evicted_over_capacity() -> None:
    """상한을 넘으면 가장 오래 안 쓴 것부터 버린다 — 상주 메모리가 크기로 묶인다."""
    backend = RecordingBackend()
    provider = _provider(backend, query_memo_size=2, query_memo_ttl_seconds=60.0)

    # a, b를 넣고 a를 다시 써서 b가 가장 오래 안 쓴 것이 된다. c가 들어오면 b가 나간다.
    _embed_all(provider, ["a", "b", "a", "c", "a", "b"])

    assert backend.seen == [f"{QUERY_PREFIX}{text}" for text in ("a", "b", "c", "b")]


def test_memoized_vector_is_a_copy() -> None:
    """호출자가 받은 리스트를 고쳐도 다음 요청의 벡터는 그대로다."""
    provider = _provider(RecordingBackend(), query_memo_size=8, query_memo_ttl_seconds=60.0)

    async def calls() -> tuple[list[float], list[float]]:
        first = await provider.embed_query("같은 질의")
        first[0] = 99.0
        return first, await provider.embed_query("같은 질의")

    _, second = _run(provider, calls)

    assert second[0] != 99.0


def test_factory_turns_the_memo_on_from_settings() -> None:
    """온라인 경로의 provider는 설정값으로 메모를 켠다 — 기본값이 꺼짐이 아니다."""
    settings = Settings(_env_file=None)
    provider = build_provider("stub", settings=settings)

    assert settings.embedding_query_memo_size > 0
    assert settings.embedding_query_memo_ttl_seconds > 0.0
    assert provider._query_memo.enabled
