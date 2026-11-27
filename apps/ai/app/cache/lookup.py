"""
이 모듈은 캐시 조회의 판정을 담당합니다 — L0 · L1의 순서와 fail-open이 여기 한 곳에 있습니다.

상위(호출자): app.api.cache(`POST /internal/cache/lookup`)
하위(협력 모듈): app.cache.keys(키 계산), app.cache.redis_store(Redis 읽기),
               app.cache.semantic(L1 시맨틱 판정), app.cache.errors
워크플로우 단계: 요청 수신 -> [L0 판정 -> L1 판정] -> hit면 responseKey · miss면 큐

NOTE: **L0는 임베딩을 만들지 않습니다**(ADR-013 결정 5번). 큐 앞은 요청 100%가 지나는
      자리라, 문자열이 같은 질의까지 임베딩하면 2 vCPU의 임베딩 처리량이 곧 서비스
      처리량 상한이 됩니다. **L1은 반대로 요청마다 임베딩을 만듭니다** — 그래서 L0가
      먼저 있고, L0 히트율이 낮으면 여기가 바로 포화합니다(ADR-013).

NOTE: **실패는 전부 miss입니다**(fail-open, ADR-012 5절). 캐시는 비용 절감 수단이지
      가용성 경로가 아니라, 캐시가 죽어도 서비스는 살아야 합니다. 다만 타임아웃만은
      `lookupTimedOut`으로 구분해 남깁니다 — 포화하면 캐시가 조용히 꺼지므로, 그 값이
      없으면 히트율 하락의 원인을 질의 분포와 포화로 나눌 수 없습니다.

NOTE: **내부 데드라인은 L0와 L1이 나눠 씁니다.** `CACHE_LOOKUP_TIMEOUT_SECONDS` 하나가
      조회 전체의 예산이고(contracts/cache-lookup.md 5절), L1에는 L0가 쓰고 남은 몫만
      갑니다. 계층마다 예산을 따로 주면 두 계층의 합이 호출자 타임아웃(300ms)을 넘어,
      AI 서버가 재는 `lookupTimedOut`이 정작 포화한 회차에서 비게 됩니다.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import StrEnum
from time import perf_counter

from app.cache.errors import CacheTimeoutError, CacheUnavailableError
from app.cache.keys import exact_cache_key, response_key_for
from app.cache.redis_store import ExactCacheStore, build_exact_cache_store
from app.cache.semantic import SemanticCacheLookup, build_semantic_cache_lookup
from app.config import Settings, get_settings

logger = logging.getLogger(__name__)


class CacheResult(StrEnum):
    """조회 판정. contracts/embedding.md 7절의 어휘를 그대로 쓴다.

    **합치지 않는다** — 셋을 하나의 "히트율"로 세면 시맨틱 캐시(L1)의 기여분이 L0에
    가려져, 캐시 계층을 하나 더 둔 근거가 측정에서 사라진다.
    """

    L0_HIT = "l0-hit"
    L1_HIT = "l1-hit"
    MISS = "miss"


@dataclass(frozen=True, slots=True)
class LookupOutcome:
    """조회 1건의 판정 결과 — HTTP 응답 필드와 1:1로 대응한다(계약 4절).

    `lookup_latency_ms`가 여기 없는 이유는 그것이 판정이 아니라 **요청 수신부터 응답
    직전까지**의 측정치이기 때문이다. 재는 자리는 HTTP 경계다.
    """

    result: CacheResult
    response_key: str | None = None
    embedding_latency_ms: int | None = None
    cosine_distance: float | None = None
    timed_out: bool = False


class CacheLookup:
    """큐 앞 캐시 조회의 판정자. 부수효과가 없고 외부 호출을 하지 않는다."""

    def __init__(
        self,
        store: ExactCacheStore,
        settings: Settings | None = None,
        *,
        semantic: SemanticCacheLookup | None = None,
    ) -> None:
        self._store = store
        self._settings = settings or get_settings()
        # `None`이면 L0만 판정한다. 운영 조립(`build_cache_lookup`)은 항상 물려 주고,
        # 이 자리가 열려 있는 이유는 L0 경계 테스트가 임베딩과 Chroma 없이 돌기 위해서다.
        self._semantic = semantic

    async def find(self, query: str) -> LookupOutcome:
        """질의 하나를 판정합니다 — 온라인 경로에서 큐 발행보다 먼저 오는 단계입니다.

        Args:
            query: 정규화 이전의 원문. 정규화와 키 계산은 `app.cache.keys`가 한다.

        Returns:
            `l0-hit` · `l1-hit`이면 `response_key`가 채워지고, 그 밖에는 `miss`다.
            어떤 실패도 예외로 올라가지 않는다.
        """
        started = perf_counter()
        key = exact_cache_key(query, self._settings)

        try:
            # 노드는 L0 키가 아니라 `responseKey`로 고른다 — 저장 경로가 본문과 L0를 그 값으로
            # 한 노드에 심었다(#143, contracts/embedding.md 8절).
            response_key = await self._store.find_response_key(
                key, routing_key=response_key_for(query, self._settings)
            )
        except CacheTimeoutError:
            # 판정을 못 낸 것이지 요청이 잘못된 게 아니다 — 계약은 200 + miss를 요구한다.
            # 예산을 다 썼으므로 L1으로 내려가지 않는다.
            logger.warning("L0 lookup timed out; falling back to miss")
            return LookupOutcome(CacheResult.MISS, timed_out=True)
        except CacheUnavailableError:
            # exception()으로 남긴다. fail-open이 조용하면 Redis가 내내 죽어 있던 회차를
            # "히트율이 좀 낮았다"로만 읽게 된다.
            # **L1도 건너뛴다.** 응답 본문이 그 Redis에 있어(계약 6절) 시맨틱 히트를 내도
            # 호출자가 본문을 못 찾고 miss로 재분류한다 — 임베딩 CPU만 태우는 경로다.
            logger.exception("L0 lookup failed; falling back to miss")
            return LookupOutcome(CacheResult.MISS)

        if response_key is not None:
            return LookupOutcome(CacheResult.L0_HIT, response_key=response_key)

        if self._semantic is None:
            return LookupOutcome(CacheResult.MISS)

        remaining = self._settings.cache_lookup_timeout_seconds - (perf_counter() - started)
        semantic = await self._semantic.find(query, deadline_seconds=remaining)
        return LookupOutcome(
            CacheResult.L1_HIT if semantic.hit else CacheResult.MISS,
            response_key=semantic.response_key,
            embedding_latency_ms=semantic.embedding_latency_ms,
            cosine_distance=semantic.cosine_distance,
            timed_out=semantic.timed_out,
        )


def build_cache_lookup(settings: Settings | None = None) -> CacheLookup:
    """프로세스 설정으로 판정자를 조립합니다 — HTTP 계층이 부르는 진입점입니다."""
    resolved = settings or get_settings()
    return CacheLookup(
        build_exact_cache_store(resolved),
        resolved,
        semantic=build_semantic_cache_lookup(resolved),
    )
