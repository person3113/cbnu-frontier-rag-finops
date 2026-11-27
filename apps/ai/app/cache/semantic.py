"""
이 모듈은 캐시 조회의 L1 시맨틱 판정을 담당합니다 — 질의 임베딩과 top-1 거리 판정이 여기 있습니다.

상위(호출자): app.cache.lookup(L0에서 미스한 질의만 내려온다)
하위(협력 모듈): app.cache.normalize(정규화) · app.cache.keys(버전 가드) ·
               app.embedding(질의 벡터) · app.store(semantic_cache 컬렉션)
워크플로우 단계: L0 미스 -> [질의 임베딩 -> top-1 조회 -> 거리·가드 판정] -> l1-hit 또는 miss

NOTE: **유사도 판정은 Chroma가 합니다. Redis가 아닙니다**(ADR-012 결정 1번) — 일반 Redis에
      벡터 검색이 없습니다. 그리고 Chroma가 돌려주는 값은 유사도가 아니라 **거리**이므로
      히트 조건은 `distance <= T`입니다(contracts/embedding.md 4절).

NOTE: **top-1을 먼저 고르고 그 다음에 판정합니다.** 가드로 미리 걸러 낸 뒤 top-1을 고르지
      않는 이유는, 그렇게 하면 `cosineDistance`가 "가드가 맞는 엔트리 중의 거리"가 되어
      #32가 잰 분포(top-1 채점)와 **다른 값이 쌓이기** 때문입니다. 계약 4절의 값 조합표도
      "가드 불일치"에 거리를 싣습니다 — 임계값 `T`를 다시 볼 근거가 그 분포입니다.

NOTE: **개인화 조건을 넣지 않습니다**(`S-06`, ADR-012 결정 6번). 사용자 식별자 · 지역 · 연령 ·
      프로필이 조회 조건에 섞이면 캐시 키가 사용자 수만큼 갈라져 히트율이 구조적으로 0에
      수렴합니다. 이 계층은 **질문만의 함수**입니다.

NOTE: **실패는 전부 miss입니다**(fail-open, ADR-012 5절). 임베딩 타임아웃 · 동시성 상한
      초과 · Chroma 실패가 전부 여기서 흡수됩니다. 다만 타임아웃만은 `timed_out`으로
      구분해 남깁니다 — 포화하면 캐시가 조용히 꺼지므로, 그 값이 없으면 히트율 하락의
      원인을 질의 분포와 포화로 나눌 수 없습니다(contracts/cache-lookup.md 5절).

NOTE: **외부 호출이 한 건도 없습니다.** 임베딩은 로컬 모델이고(ADR-013 결정 1번) Chroma는
      같은 스택 안입니다. 큐 앞은 요청 100%가 지나는 자리라, 여기 외부 API를 두면 이 과제가
      막으려던 구조를 캐시 계층에 그대로 재현합니다.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from time import perf_counter

from app.cache.keys import guard_metadata
from app.cache.normalize import normalize_query
from app.config import Settings, get_settings
from app.embedding import EmbeddingProvider, EmbeddingTimeoutError, get_embedding_provider
from app.store import CollectionHandle, get_semantic_cache

logger = logging.getLogger(__name__)

# Chroma에서 받아 올 필드. top-1 하나면 되므로 본문(`documents`)은 받지 않는다 —
# 이 계층이 돌려주는 건 응답 본문이 아니라 `responseKey`까지다(계약 4절).
_INCLUDE = ["metadatas", "distances"]

# contracts/embedding.md 4절 엔트리 메타데이터의 본문 키. 버전 가드 다섯과 달리
# 이건 비교 대상이 아니라 **히트가 돌려줄 값**이다.
_RESPONSE_KEY_FIELD = "responseKey"

# 같은 절의 만료 시각. 가드 다섯과 함께 히트 조건에 들어가지만 **비교가 아니라 시각
# 판정이라**(`expiresAt > now`) 가드 딕셔너리와 나눠 둔다.
_EXPIRES_AT_FIELD = "expiresAt"


@dataclass(frozen=True, slots=True)
class SemanticOutcome:
    """L1 판정 1건의 결과 — 호출자(`app.cache.lookup`)가 계약 응답으로 옮긴다.

    `CacheResult`를 여기서 쓰지 않는 이유는 **판정 어휘의 소유자가 호출자**이기 때문이다.
    이 모듈이 `l1-hit` 문자열을 알면 L0·L1·miss를 한 자리에서 보는 코드가 둘로 갈린다.
    """

    hit: bool
    response_key: str | None = None
    cosine_distance: float | None = None
    embedding_latency_ms: int | None = None
    timed_out: bool = False


class SemanticCacheLookup:
    """`semantic_cache` top-1으로 "같은 질문인가"를 판정합니다 — 부수효과가 없습니다.

    저장은 하지 않는다. 엔트리를 심는 주체는 miss 경로의 AI 워커이고
    (contracts/cache-lookup.md 2절), 조회가 쓰기 시작하면 "같은 요청을 두 번 보내면 같은
    판정이 두 번 나온다"가 깨진다.
    """

    def __init__(
        self,
        provider: EmbeddingProvider,
        *,
        max_distance: float,
        settings: Settings | None = None,
        collection=None,
    ) -> None:
        self._provider = provider
        self._max_distance = max_distance
        self._settings = settings or get_settings()
        self._collection = CollectionHandle(get_semantic_cache, collection)

    @property
    def max_distance(self) -> float:
        """히트 조건의 `T`. 어떤 설정 키에서 왔는지를 테스트가 여기를 보고 확인한다."""
        return self._max_distance

    async def find(self, query: str, *, deadline_seconds: float) -> SemanticOutcome:
        """질의 하나를 L1으로 판정합니다 — 남은 예산 안에서 끝나거나 miss입니다.

        Args:
            query: 정규화 이전의 원문. 정규화는 L0 해시와 **같은 함수**를 지난다
                (contracts/embedding.md 3절).
            deadline_seconds: 이 판정에 쓸 수 있는 남은 시간. L0가 이미 쓴 몫을 뺀 값이라
                호출자가 계산해서 넘긴다.

        Returns:
            히트면 `response_key`가 채워지고, 그 밖에는 `hit=False`다. 어떤 실패도 예외로
            올라가지 않는다 — 단, 임베딩 계약 위반(차원·정규화)은 fail-open 대상이 아니라
            그대로 올라간다(`app/embedding/errors.py`).
        """
        if deadline_seconds <= 0.0:
            # L0가 예산을 다 썼다. 임베딩을 시작해 봐야 호출자의 데드라인 밖이다.
            logger.warning("no budget left for the L1 lookup; falling back to miss")
            return SemanticOutcome(hit=False, timed_out=True)

        try:
            return await asyncio.wait_for(self._judge(query), timeout=deadline_seconds)
        except TimeoutError:
            logger.warning("L1 lookup exceeded the internal deadline; falling back to miss")
            return SemanticOutcome(hit=False, timed_out=True)

    async def _judge(self, query: str) -> SemanticOutcome:
        """임베딩 -> top-1 조회 -> 거리·가드 판정의 순서를 그대로 따릅니다."""
        started = perf_counter()
        try:
            vector = await self._provider.embed_query(normalize_query(query))
        except EmbeddingTimeoutError:
            # 동시성 상한에서 밀린 것이다. 저하 응답이 아니라 그냥 캐시 미스다(ADR-013 결정 5번).
            logger.warning("query embedding timed out; falling back to miss")
            return SemanticOutcome(hit=False, timed_out=True)
        embedding_latency_ms = round((perf_counter() - started) * 1000)

        try:
            top1 = await asyncio.to_thread(self._query_top1, vector)
        except Exception:  # noqa: BLE001 - Chroma SDK가 연결 실패를 여러 타입으로 낸다
            # exception()으로 남긴다. fail-open이 조용하면 Chroma가 내내 죽어 있던 회차를
            # "히트율이 좀 낮았다"로만 읽게 된다.
            logger.exception("semantic cache lookup failed; falling back to miss")
            return SemanticOutcome(hit=False, embedding_latency_ms=embedding_latency_ms)

        if top1 is None:
            # 컬렉션이 비었다 — 온디맨드 재기동 직후의 정상 상태다. 거리는 없다(계약 4절).
            return SemanticOutcome(hit=False, embedding_latency_ms=embedding_latency_ms)

        distance, metadata = top1
        hit = distance <= self._max_distance and self._guards_match(metadata)
        response_key = metadata.get(_RESPONSE_KEY_FIELD)
        if hit and not isinstance(response_key, str):
            # 거리와 가드는 맞는데 돌려줄 키가 없다. 히트로 세면 히트율만 오르고 호출자는
            # 본문을 못 찾는다 — 그 재분류 비용을 여기서 막는다(계약 5절 `body-missing`).
            logger.warning("semantic cache entry has no responseKey; falling back to miss")
            hit = False

        return SemanticOutcome(
            hit=hit,
            response_key=response_key if hit else None,
            # **미스여도 거리를 남긴다.** 임계값 `T`를 다시 볼 근거가 이 분포다(#32 · 계약 7절).
            cosine_distance=distance,
            embedding_latency_ms=embedding_latency_ms,
        )

    def _query_top1(self, vector: list[float]) -> tuple[float, dict] | None:
        """컬렉션에 최근접 이웃 1건을 묻습니다 — **블로킹 HTTP라 스레드에서 돕니다.**

        NOTE: `chromadb` 클라이언트는 동기 HTTP다. 이벤트 루프에서 그대로 부르면 조회 한 건이
              워커 전체를 멈춰 세우는데, 큐 앞은 요청 100%가 지나는 자리다.
        """
        with self._collection.use() as collection:
            result = collection.query(query_embeddings=[vector], n_results=1, include=_INCLUDE)

        distances = _first(result, "distances")
        if not distances or distances[0] is None:
            return None

        metadatas = _first(result, "metadatas")
        return float(distances[0]), metadatas[0] or {}

    def _guards_match(self, metadata: dict) -> bool:
        """버전 가드 다섯과 만료 시각을 확인합니다 — **하나만 달라도 미스입니다.**

        NOTE: 가드 값의 원본은 `app.cache.keys`다. L0 해시와 같은 함수에서 나오지 않으면
              무효화가 두 계층에서 서로 다른 절차가 되고, 증상은 "캐시가 왜 이렇게 잘
              맞나"(낡은 답변이 나간다) 쪽으로 기운다(contracts/embedding.md 4·5절).
        """
        expected = guard_metadata(self._settings)
        if any(metadata.get(field) != value for field, value in expected.items()):
            return False
        return _is_alive(metadata.get(_EXPIRES_AT_FIELD))


def _first(result: dict, key: str) -> list:
    """Chroma의 질의 응답(질의별 2차원 배열)에서 첫 질의의 행을 꺼냅니다.

    NOTE: 질의를 하나만 넣었으므로 바깥 배열의 길이는 1이다. 빈 컬렉션에서는 비어 있을 수
          있어 인덱스로 바로 꺼내지 않는다.
    """
    rows = result.get(key) or []
    return rows[0] if rows else []


def _is_alive(expires_at: object) -> bool:
    """`expiresAt > now`를 판정합니다 — 값이 없거나 못 읽으면 **만료로 봅니다.**

    NOTE: Chroma 엔트리에는 TTL이 없어 이 비교가 유일한 수명 판정이다. 못 읽은 값을
          "살아 있다"로 접으면 `semantic_cache`에 만료 판정이 아예 없는 상태가 된다.
    """
    if not isinstance(expires_at, str):
        return False
    try:
        moment = datetime.fromisoformat(expires_at)
    except ValueError:
        logger.warning("semantic cache entry has an unparsable expiresAt; treating as expired")
        return False
    if moment.tzinfo is None:
        # 계약은 UTC(`...Z`)를 요구한다. 오프셋이 없으면 로컬 시각으로 읽히므로 UTC로 본다.
        moment = moment.replace(tzinfo=UTC)
    return moment > datetime.now(UTC)


def build_semantic_cache_lookup(settings: Settings | None = None) -> SemanticCacheLookup:
    """프로세스 설정으로 L1 판정자를 조립합니다 — 컬렉션은 첫 조회에서 엽니다.

    Args:
        settings: 주입할 설정. 생략하면 프로세스 설정을 쓴다.

    Returns:
        프로세스에 하나뿐인 `EmbeddingProvider`가 물린 판정자.

    NOTE: 임베딩 provider를 새로 만들지 않는다(ADR-013 결정 3번). 계층마다 만들면 모델이
          여러 벌 상주하고, 무엇보다 적재·검색·캐시가 다른 인스턴스를 지난다.
    NOTE: 조립 시점에 컬렉션을 열지 않는다. 열면 Chroma가 늦게 뜬 날 첫 조회가 아니라
          **기동이** 막히고, 그건 fail-open을 구성으로 되돌리는 것이다.
    """
    resolved = settings or get_settings()
    return SemanticCacheLookup(
        get_embedding_provider(),
        max_distance=resolved.semantic_cache_max_distance,
        settings=resolved,
    )
