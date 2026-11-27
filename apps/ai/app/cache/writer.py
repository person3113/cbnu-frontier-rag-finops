"""
이 모듈은 miss 경로의 캐시 저장을 담당합니다 — 본문 · L0 · `semantic_cache`를 한 번에 심습니다.

상위(호출자): app.api.recommend(`POST /internal/recommend` 응답이 나간 뒤, 백그라운드)
하위(협력 모듈): app.cache.keys(키 · 가드) · app.cache.redis_store(Redis 쓰기) ·
               app.embedding(질의 벡터) · app.store(semantic_cache 컬렉션) ·
               app.cache.instrumentation(등록 결과 계측) · app.cache.lifecycle(상한 초과 축출, #144)
워크플로우 단계: 캐시 미스 -> 추천 체인 -> 응답 -> [저장 판정 -> Redis -> Chroma -> 상한 확인]
                -> 다음 조회 히트

NOTE: **쓰는 주체가 여기 하나입니다**(ADR-012). Java가 읽기에 더해 쓰기까지 하면 같은
      컬렉션의 벡터를 두 언어가 만들게 되고, 어긋나도 증상이 "캐시가 잘 안 맞는다" 하나로만
      보입니다. 키와 가드는 조회가 쓰는 `app.cache.keys`를 **그대로** 씁니다.

NOTE: **저장 대상은 `ANSWERED` 하나입니다.** 판정은 저장 **직전에** 응답의 `degradedReason`과
      `outcome`으로 합니다.
      - `DEGRADED`: 넣으면 장애가 지나간 뒤에도 답변 없는 응답이 TTL까지 히트로 나온다(ADR-007).
      - `NO_EVIDENCE`: 넣지 않는다 — 근거는 contracts/cache-lookup.md 7절. 요약하면 이 응답은
        LLM을 부르지 않아 **아낄 비용이 없고**, 값 스키마(embedding.md 6절)에 `outcome`이 없어
        Spring이 `answer == null`을 본문 없음으로 재분류하며, 적재가 새 근거를 넣어도 TTL
        동안 "근거 없음"이 고정된다.

NOTE: **실패가 응답을 막지 않습니다.** 호출 시점이 이미 응답을 보낸 뒤이고, 여기서 나는 어떤
      예외도 밖으로 나가지 않습니다. 대신 등록 결과를 전부 세어 둡니다 — 조용히 실패하면
      히트율이 낮은 이유를 설명할 수 없습니다.

NOTE: **Redis를 먼저, Chroma를 나중에 씁니다.** Redis가 실패하면 Chroma를 건너뜁니다 —
      본문 없이 벡터만 심으면 L1 히트가 전부 Spring에서 `body-missing`으로 재분류되어,
      히트율만 부풀리고 임베딩 CPU를 태우는 엔트리가 됩니다. 반대로 Chroma만 실패하면
      L0는 그대로 동작합니다.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from app.cache.instrumentation import record_write, record_write_skipped
from app.cache.keys import (
    CACHE_SCHEMA_VERSION,
    exact_cache_key,
    guard_metadata,
    response_key_for,
)
from app.cache.lifecycle import evict_over_capacity
from app.cache.normalize import normalize_query
from app.cache.redis_store import CacheEntryStore, build_cache_entry_store
from app.config import Settings, get_settings
from app.embedding import EmbeddingProvider, get_embedding_provider
from app.rag.prompt import PROMPT_VERSION
from app.store import CollectionHandle, get_semantic_cache

logger = logging.getLogger(__name__)

# contracts/recommend-api.md 7절의 값. 이 모듈이 받는 것은 **HTTP 응답 본문(JSON)**이라
# `RecommendationOutcome`이 아니라 문자열로 비교한다.
_STORABLE_OUTCOME = "ANSWERED"

_TARGET_REDIS = "redis"
_TARGET_SEMANTIC = "semantic"
_STORED = "stored"
_FAILED = "failed"
_SKIPPED = "skipped"


class CacheWriter:
    """miss 경로 응답 1건을 캐시 세 곳에 등록합니다 — 같은 `responseKey`를 가리키게."""

    def __init__(
        self,
        store: CacheEntryStore,
        provider: EmbeddingProvider,
        settings: Settings | None = None,
        *,
        collection=None,
    ) -> None:
        self._store = store
        self._provider = provider
        self._settings = settings or get_settings()
        # `None`이면 첫 저장에서 프로세스 컬렉션을 연다. 테스트가 대역을 넣는 자리다.
        self._collection = CollectionHandle(get_semantic_cache, collection)

    async def store(self, query: str, response: Mapping[str, Any]) -> None:
        """응답 1건을 저장합니다 — 어떤 실패도 예외로 올리지 않습니다.

        Args:
            query: 정규화 이전의 원문. 키 계산과 임베딩이 **조회와 같은 함수**를 지난다.
            response: `POST /internal/recommend`의 응답 본문(camelCase JSON). 사용자에게 나간
                것과 **같은 직렬화**라 캐시 히트와 미스가 같은 `items[]`를 낸다(`S-06`).
        """
        outcome = response.get("outcome")
        if response.get("degradedReason") is not None or outcome != _STORABLE_OUTCOME:
            record_write_skipped(str(outcome))
            return
        if response.get("answer") is None:
            # `ANSWERED`인데 답이 없으면 계약 위반이다. 넣으면 Spring이 본문 없음으로 재분류한다.
            logger.warning("ANSWERED response without an answer; not caching it")
            record_write_skipped(str(outcome))
            return

        try:
            await self._store_all(query, response)
        except Exception:  # noqa: BLE001 - 백그라운드 작업이라 여기서 끊지 않으면 로그만 흩어진다
            logger.exception("cache write failed unexpectedly")

    async def _store_all(self, query: str, response: Mapping[str, Any]) -> None:
        created_at = datetime.now(UTC).replace(microsecond=0)
        expires_at = created_at + timedelta(seconds=self._settings.cache_ttl_seconds)
        response_key = response_key_for(query, self._settings)

        try:
            await self._store.put(
                response_key=response_key,
                body=_body(response, created_at=created_at, expires_at=expires_at),
                exact_key=exact_cache_key(query, self._settings),
                ttl_seconds=self._settings.cache_ttl_seconds,
            )
        except Exception:  # noqa: BLE001 - 타임아웃 · 연결 실패 모두 같은 처리다
            logger.exception("cache write to redis failed; skipping the semantic entry")
            record_write(_TARGET_REDIS, _FAILED)
            record_write(_TARGET_SEMANTIC, _SKIPPED)
            return
        record_write(_TARGET_REDIS, _STORED)

        try:
            vector = await self._provider.embed_query(normalize_query(query))
            await asyncio.to_thread(
                self._upsert,
                response_key,
                vector,
                _entry_metadata(
                    response_key,
                    guards=guard_metadata(self._settings),
                    created_at=created_at,
                    expires_at=expires_at,
                ),
            )
        except Exception:  # noqa: BLE001 - 임베딩 타임아웃 · Chroma SDK 실패가 여러 타입으로 온다
            logger.exception("cache write to semantic_cache failed; L0 still serves this query")
            record_write(_TARGET_SEMANTIC, _FAILED)
            return
        record_write(_TARGET_SEMANTIC, _STORED)

        # 넣은 뒤에 상한을 본다(#144). 실패해도 방금 넣은 엔트리는 유효하므로 저장 결과를
        # 바꾸지 않는다 — 다음 저장이 다시 본다.
        try:
            await asyncio.to_thread(self._evict)
        except Exception:  # noqa: BLE001 - Chroma SDK 실패가 여러 타입으로 온다
            logger.exception("semantic_cache eviction failed; the next write will retry")

    def _upsert(self, response_key: str, vector: list[float], metadata: dict[str, str]) -> None:
        """엔트리 하나를 `responseKey`를 id로 덮어씁니다 — **블로킹 HTTP라 스레드에서 돕니다.**

        NOTE: `add`가 아니라 `upsert`다. `responseKey`가 결정적이라(`app.cache.keys`) 같은 질의의
              재저장은 같은 id가 되고, TTL이 없는 Chroma에서 만료된 엔트리를 새 값으로 갈아 끼운다.
              다시 오지 않는 질의의 만료 엔트리는 상한 초과 축출(`app.cache.lifecycle`)이 치운다.
        """
        with self._collection.use() as collection:
            collection.upsert(ids=[response_key], embeddings=[vector], metadatas=[metadata])

    def _evict(self) -> None:
        """상한 초과분을 축출합니다 — `_upsert`와 같은 핸들을 쓰고, 실패하면 같이 버립니다."""
        with self._collection.use() as collection:
            evict_over_capacity(collection, max_entries=self._settings.semantic_cache_max_entries)


def _body(response: Mapping[str, Any], *, created_at: datetime, expires_at: datetime) -> str:
    """응답 본문 값(contracts/embedding.md 6절)을 직렬화합니다 — 필드는 계약의 일곱 개뿐입니다.

    NOTE: `outcome` · `degradedReason`을 싣지 않는다. 계약이 값에 두지 않았고, Spring
          (`CachedResponse`)이 같은 일곱 필드로 읽는다.
    """
    meta = response.get("meta") or {}
    return json.dumps(
        {
            "answer": response["answer"],
            "items": response.get("items") or [],
            "model": meta.get("model"),
            "promptVersion": PROMPT_VERSION,
            "cacheSchemaVersion": CACHE_SCHEMA_VERSION,
            "createdAt": _instant(created_at),
            "expiresAt": _instant(expires_at),
        },
        ensure_ascii=False,
    )


def _entry_metadata(
    response_key: str,
    *,
    guards: dict[str, str],
    created_at: datetime,
    expires_at: datetime,
) -> dict[str, str]:
    """`semantic_cache` 엔트리 메타데이터(contracts/embedding.md 4절)를 만듭니다.

    NOTE: 가드는 L1 판정이 비교하는 `guard_metadata()` **그 자체**다. 여기서 값을 따로 적으면
          한쪽이 바뀌었을 때 모든 L1 조회가 조용히 미스가 된다.
    """
    return {
        "responseKey": response_key,
        **guards,
        "createdAt": _instant(created_at),
        "expiresAt": _instant(expires_at),
    }


def _instant(moment: datetime) -> str:
    """UTC 시각을 계약의 `...Z` 형태로 적습니다.

    NOTE: `isoformat()`의 `+00:00`을 그대로 두지 않는다. 계약 예시가 `Z`이고, Java `Instant`가
          읽는 쪽이라 표기를 계약에 맞춰 두는 편이 파서 설정에 기대는 것보다 안전하다.
    """
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_cache_writer(settings: Settings | None = None) -> CacheWriter:
    """프로세스 설정으로 저장자를 조립합니다 — 컬렉션과 Redis는 첫 저장에서 엽니다.

    NOTE: 임베딩 provider를 새로 만들지 않는다(ADR-013 결정 3번). 조회와 다른 인스턴스로
          벡터를 만들면 모델이 두 벌 상주하고, 무엇보다 저장한 벡터와 조회 벡터가 같은
          경로를 지났다는 보장이 사라진다.
    """
    resolved = settings or get_settings()
    return CacheWriter(build_cache_entry_store(resolved), get_embedding_provider(), resolved)
