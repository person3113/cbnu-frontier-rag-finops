# 임베딩 계약

- 근거: [ADR-013](../../decisions/ADR-013-embedding-path-local-model.md) (#68) · [ADR-012](../../decisions/ADR-012-semantic-cache-similarity-backend.md) (#65)
- 기준 `spec-version`: `v0.11.1-embedding-throughput-limits`
- 구현: #134(`EmbeddingProvider`) · #135(청킹) · #133(Chroma 컬렉션) · #136(적재) · #31(캐시 조회) ·
  #32(임계값) · #139(Redis 응답 본문 저장소 · 조회) · **#71(정규화 `v1` · L0 키 · L0 조회 — 완료)** ·
  **#140(L1 시맨틱 조회 — 완료)** · **#141(miss 경로 저장 — 완료)** · **#144(캐시 수명 — 완료)** · **#352(질의 벡터 메모 — 완료)** ·
  **#272(검색 지역 필터 — 완료)**

> **이 값들이 어긋나면 유사도가 조용히 깨진다.** 증상은 "검색이 잘 안 맞는다" 하나로만 보이므로
> 여기 적힌 값을 코드의 단일 `EmbeddingProvider`에 상수로 두고, 벗어나는 경로를 만들지 않는다.

---

## 1. 모델

| 키 | 값 |
| --- | --- |
| `embeddingModel` | `dragonkue/multilingual-e5-small-ko-v2` |
| `embeddingRevision` | `fcfc26bf355882620c48df58be112275bd756f50` (2026-09-09 다운로드 시점의 Hugging Face 커밋) |
| `embeddingDimension` | `384` |
| `embeddingNormalization` | `l2` |
| `distanceMetric` | `cosine` |
| `maxSequenceLength` | `512` (초과분은 **청킹에서 처리** — 1.1절. 잘라내지 않는다) |
| 폴백 후보 | `intfloat/multilingual-e5-small` — 같은 아키텍처·같은 384차원. 교체 시 스키마 변경 없음 |

**모델 3종 비교(2026-09-20, #275)의 판정은 기본값 유지다.** 폴백은 `contentType`을 83.3%로
떨어뜨리고(기본값 100%) known-item Top-3가 93.8%다(기본값 100%). OpenAI
`text-embedding-3-small` 기준선은 Top-1 53.1%로 한참 아래이고 **틀린 지역이 3.7배**다.
ADR-013 결정 7번의 교체 절차를 발동할 근거가 없다 —
[`260920-retrieval-quality.md`](../../reports/raw/260920-retrieval-quality.md).

- **모델을 실행 위치별로 따로 두지 않는다.** 적재 배치 · RAG 검색 · 캐시 조회가 같은
  `EmbeddingProvider` 인스턴스를 통과한다.
- 모델은 컨테이너 기동 시 1회 로드한다. 요청마다 로드하지 않는다.
- 이름이 같아도 **리비전이 다르면 거리 분포가 달라진다.** 리비전을 반드시 고정한다.

구현은 `apps/ai/app/embedding/`이다 (#134). 위 표의 값은 `app/config.py`에
`EMBEDDING_MODEL` · `EMBEDDING_REVISION` · `EMBEDDING_DIMENSION`으로 있고,
**이 문서와 설정이 갈리면 `tests/test_embedding.py`가 실패한다.**

### 1.1 청크 분할 (#135)

`maxSequenceLength` 512를 넘는 문서를 **잘라내지 않고 나누는** 규칙이다. 생산자는
`apps/ai/batch/chunk.py`이고 입력은 정제본([`refined-corpus.md`](refined-corpus.md)),
출력은 `data/chunks/`다.

| 키 | 값 | 왜 이 값인가 |
| --- | --- | --- |
| `maxChunkChars` | **500자** | 토큰이 아니라 **문자**로 잰다 — 아래 |
| `overlapChars` | **100자** | 앞 청크의 꼬리를 다음 청크 머리에 겹친다. **문장 단위로만** |
| 분할 기준 | **문단 -> 문장 -> 공백** | 줄바꿈이 먼저, 그다음 `.!?。！？．` + 공백, 마지막이 공백 |
| 짧은 문서 | **자르지 않는다** | 상한 안이면 청크 하나 그대로. 하한으로 거르지도 않는다 |

**길이를 문자로 재는 이유.** 토큰으로 재려면 실제 토크나이저(모델 470 MB)가 있어야 하고,
그러면 매 PR 검증이 모델을 내려받아 네트워크 없는 환경에서 `pytest`가 통째로 실패한다
([`CONVENTIONS.md` 6절](../CONVENTIONS.md)). 500자는 **어떤 비율에서도** 512토큰을 넘지
않는 값이다 — 프리픽스(`passage: ` 2토큰)와 특수 토큰 2개를 뺀 예산이 508토큰이고,
sentencepiece는 한 글자를 1토큰보다 많게 쪼개지 않는다.

- 문자 상한은 `tests/test_chunk.py`가 매번 단언하고, **토큰 상한과의 정합은
  `-m model` 테스트가 실제 토크나이저로 대조한다.** 모델을 바꾸면 그쪽이 먼저 깨진다.
- 실측(2026-09-17, 13,464청크 전량): 최장 **366토큰** · 중앙값 172토큰 · 512 초과 **0건**.
  여유가 상당하지만 **상한을 올리는 근거는 검색 품질이지 여유가 아니다** → #70.

**청크 텍스트에 제목을 붙이지 않는다.** 청크 본문이 그대로 응답 `items[].description`으로
나가므로([`recommend-api.md`](recommend-api.md) 6절), 임베딩에 넣는 텍스트와 응답에 싣는
텍스트가 갈리면 `S-02` 검증이 성립하지 않는다. 제목은 메타데이터로만 싣는다.

#### 청크 레코드

```json
{
  "chunkId": "1012063#1",
  "contentId": "1012063",
  "chunkIndex": 1,
  "chunkCount": 2,
  "contentType": "TOURIST_SPOT",
  "title": "[강릉 바우길 2구간] 대관령 옛길",
  "text": "대관령 옛길은 문화재청으로부터 역사적 문화적 가치를 인정받아 ...",
  "address": "강원특별자치도 평창군 대관령면 경강로 5754",
  "sido": "강원특별자치도",
  "eventPeriod": null
}
```

| 필드 | 의미 |
| --- | --- |
| `chunkId` | `contentId` + `#` + 순번. Chroma 문서 ID로 그대로 쓴다(#136) |
| `contentId` | **되묶기 키.** 한 콘텐츠가 여러 청크로 갈려도 이 값으로 모은다 |
| `chunkIndex` · `chunkCount` | 원문 순서와 총 조각 수 |
| `text` | 임베딩 입력이자 응답 `description`. **같은 문자열이다** |
| `sido` | 정제본의 표준 시도명. **응답으로 나가지 않고 검색의 지역 필터만 읽는다**(4.2절). 미상이면 `null` |

- **메타데이터는 [`recommend-api.md`](recommend-api.md) 6절 `Item`의 최소 집합에 `sido` 하나를 더한 것이다.**
  `sido`는 지역 필터(4.2절, #272)용이라 `Item`으로 옮기지 않는다 — 응답 계약은 그대로다.
  `category`는 거르는 질의가 없어 옮기지 않는다.
- **검색 결과 `n`건은 청크 `n`개가 아니라 콘텐츠 `n`건이다.** `S-01`의 근거 5건을 셀 때
  `contentId`로 먼저 되묶는다. 청킹으로 건수를 부풀리지 않는다 — `K-4`도 청크 수가 아니라
  정제본 건수로 센다([`refined-corpus.md`](refined-corpus.md) 5절).

#### 산출물과 실행

```
data/chunks/                        # .gitignore. 정제본을 덮어쓰지 않는다
  tourist-spots.jsonl
  cultural-events.jsonl
  stats.json                        # 적용된 규칙 + 조각 수 · 길이 통계
```

```bash
cd apps/ai && python -m batch.chunk   # --refined-dir / --output-dir
```

- **재실행하면 통째로 다시 쓴다.** 규칙이 바뀌면 다시 도는 것이 정상 경로다.
- `stats.json`에 적용된 규칙을 같이 남긴다 — 규칙 없이는 산출물을 재현할 수 없다.
- 실측 회차는 [`260917-chunking.md`](../../reports/raw/260917-chunking.md)다.

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `EMBEDDING_BACKEND` | `local` | `stub`은 **부하 테스트 arm**이다 (ADR-013 결정 5번). 대안 경로가 아니다 |
| `EMBEDDING_CACHE_DIR` | 라이브러리 기본값 | 모델 캐시 경로. 네트워크 없는 환경에서 기동하려면 여기에 캐시가 있어야 한다 |
| `EMBEDDING_MAX_CONCURRENCY` | `2` | 워커 동시 추론 수. **인스턴스 실측으로 확정됐다**(#276) — 아래 |
| `EMBEDDING_TIMEOUT_SECONDS` | `5.0` | 상한 포화 시 무한 대기 대신 실패로 끝내는 안전망. lookup 자체의 짧은 데드라인은 #31이 따로 건다 |
| `EMBEDDING_BATCH_SIZE` | `32` | 오프라인 적재가 한 번에 넣는 청크 수 |
| `EMBEDDING_QUERY_MEMO_SIZE` | `1024` | 질의 벡터 메모 LRU 상한(#352). 한 개 약 12 KB라 1024개 ≈ 12 MB. `0`이면 꺼진다 — 아래 |
| `EMBEDDING_QUERY_MEMO_TTL_SECONDS` | `300` | 같은 메모의 수명. 조회 → 저장 사이(큐 대기 + LLM)만 덮으면 된다. `0`이면 꺼진다 |

#### 질의 벡터 메모 — 미스 한 건의 추론 3회를 1회로 (#352)

캐시 미스 한 건이 같은 질의를 **조회(L1) · 검색 · 저장**에서 세 번 임베딩했다. #145 전부-미스 회차에서
요청당 2.31회였고, 그게 로컬 모델 구성의 처리 상한을 약 13 TPS로 묶었다
([`260924-cache-effect-round.md`](../../reports/raw/260924-cache-effect-round.md) 4.2절).

- `EmbeddingProvider.embed_query`가 **입력 문자열 그대로를 키로** 벡터를 짧게 기억한다. 호출자는 고치지 않았다.
- 조회와 저장은 같은 정규화 문자열(3절)이라 **항상 공유한다.** 검색은 원문을 넣으므로 **원문이 이미
  정규화 형태일 때만** 공유한다 — 키가 문자열 그 자체라 **어느 경로의 벡터도 바뀌지 않는다.**
  그래서 검색 품질(`retrieval_eval.py`)에 영향이 없다.
- 메모 히트는 추론이 아니므로 `recommendation_embedding_duration_seconds`에 **잡히지 않는다.** 그 카운트가
  곧 실제 추론 횟수다.
- 프로세스 안에만 산다(uvicorn 워커 1개). `shutdown()`이 비운다. 직접 조립한 `EmbeddingProvider`는 기본이
  꺼짐이라 적재 배치는 영향이 없다.

#### `EMBEDDING_MAX_CONCURRENCY` = `2` — 실측 확정값 (#276)

`m7i-flex.large`(2 vCPU)에서 상한 1·2·4를 제시 동시성 1·2·4·8과 교차해 45초씩 돌린 결과다
([`260921-embedding-instance-bench.md`](../../reports/raw/260921-embedding-instance-bench.md)).

| 상한 | 포화 처리량 | 호스트 CPU | 추론 p50 |
| --- | --- | --- | --- |
| `1` | 41.9 QPS | 58% — **코어 하나를 놀린다** | 22.5 ms |
| **`2`** | **47.9 QPS** | 91% | 38.5 ms |
| `4` | 46.0 QPS | 94% — **처리량이 오히려 준다** | 81.6 ms |

- **`4`로 올릴 근거가 없다.** CPU가 이미 91%라 워커를 늘려도 나눠 쓸 코어가 없고, 처리량은
  그대로인데 추론 p50만 2배가 된다. **vCPU 수와 같게 두는 것이 맞았다.**
- **인스턴스 타입이 바뀌면 이 값도 다시 잰다.** 확정된 것은 "2"라는 숫자가 아니라
  "vCPU 수와 같게 둔다"는 규칙이고, 숫자는 `m7i-flex.large` 기준이다.
- 상한 포화는 **실패가 아니라 지연으로 나타난다.** 제시 8(상한 2)에서 p99가 302 ms인데
  `EMBEDDING_TIMEOUT_SECONDS` 5.0 s의 6%라, 이 구간에서 타임아웃은 0건이었다.

## 2. 입력 프리픽스

E5 계열은 프리픽스를 붙여 학습됐다. **안 붙이거나 섞어 쓰면 성능이 떨어진다.**

| 대상 | 프리픽스 | 성격 |
| --- | --- | --- |
| `rag_documents` 적재 | `passage: ` | 비대칭 |
| RAG 검색 질의 | `query: ` | 비대칭 |
| `semantic_cache` 저장 | `query: ` | 대칭 |
| `semantic_cache` 조회 | `query: ` | 대칭 |

```text
passage: 청주 상당산성은 조선 시대 산성으로 ...
query: 충북에서 아이랑 갈 만한 곳 알려줘
```

- 프리픽스는 **정규화 이후에 붙인다.** `queryNormalizerVersion`은 아래 3절.

## 3. 질의 정규화

| 키 | 값 |
| --- | --- |
| `queryNormalizerVersion` | `v1` |

`v1`이 하는 것 — **확정 (#71).** 순서대로 셋뿐이다.

| 순서 | 규칙 | 예 |
| --- | --- | --- |
| 1 | 유니코드 **NFKC** 정규화 | `ＫＴＸ` → `KTX`, 조합형 한글 → 완성형 |
| 2 | 모든 공백류(`\s`)를 `U+0020` 하나로 접고 앞뒤를 자른다 | `"  청주   맛집\t알려줘 "` → `"청주 맛집 알려줘"` |
| 3 | 케이스 폴딩(`str.casefold`) | `KTX` → `ktx`. 한글에는 영향이 없다 |

**`v1`이 하지 않는 것** — 문장부호 제거 · 조사/어미 제거 · 불용어 제거 · 어간 추출.
세 규칙은 전부 **표기를 바꾼 것을 되돌리는** 연산이고 뜻을 바꾸지 않는다. 넓히면 뜻이 다른 두
질의가 같은 해시로 접히는데, **오히트는 미스보다 나쁘다** — 잘못된 히트가 시연에 한 번 나오면
RAG 신뢰성 논지가 무너진다. 의미가 가까운 질의를 잡는 것은 L0가 아니라 **L1의 일이다**(ADR-012).
`"청주 맛집 알려줘"`와 `"청주 맛집 알려줘?"`는 `v1`에서 다른 질의다.

- 구현은 `apps/ai/app/cache/normalize.py` 하나이고, L0 해시(5절)와 L1 임베딩 입력이 같은 함수를 지난다.
- 정규화 규칙이 바뀌면 `queryNormalizerVersion`을 올리고, L0 정확 일치 캐시(5절)를 통째로 무효화한다.
  **버전이 해시 입력에 들어 있어 무효화가 자동으로 성립한다** — 규칙만 바꾸고 버전을 그대로 두면
  새 규칙으로 만든 해시가 옛 규칙으로 심은 엔트리를 히트시킨다.

## 4. Chroma 컬렉션

| 컬렉션 | 용도 | 거리 지표 | 수명 |
| --- | --- | --- | --- |
| `rag_documents` | 공공데이터 청크 벡터 | `cosine` | 적재 스케줄러가 갱신 |
| `semantic_cache` | 과거 질의 벡터 | `cosine` | TTL + 적재 완료 시 무효화 + 엔트리 상한 (9절) |
| `eval_*` | **측정 전용.** 모델 비교 회차(#275)가 모델마다 하나씩 만든다 | `cosine` | 회차가 끝나면 지워도 된다 |

- **`hnsw:space`를 컬렉션 생성 시 `cosine`으로 명시한다.** Chroma 기본값은 L2다.
- Chroma가 돌려주는 값은 유사도가 아니라 **거리**다. 히트 조건은 `distance <= T`.
- 두 컬렉션을 합치지 않는다 (ADR-012).

구현은 `apps/ai/app/store/`다 (#133). **컬렉션을 만드는 코드는 저장소에서 여기 하나뿐이고**,
그 경계를 `tests/test_store_boundary.py`가 고정한다. 만드는 자리가 둘이 되면 위 명시가
한쪽에서 빠지고, 증상은 "검색이 잘 안 맞는다" 하나로만 보인다.

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `CHROMA_HOST` | `localhost` | 컨테이너 안에서는 compose가 서비스 이름(`chroma`)을 준다 |
| `CHROMA_PORT` | `8000` | 컨테이너 안의 포트. 로컬 override는 호스트 8001로 내보낸다(8000은 FastAPI) |
| `CHROMA_PERSIST_DIR` | `/data` | **서버 컨테이너 안**의 영속 경로. 보존 자체는 S3 스냅샷(#76)이 맡는다 |

**클라이언트와 서버 이미지를 같은 버전으로 고정한다** — `chromadb-client==1.5.9`(`pyproject.toml`)와
`chromadb/chroma:1.5.9`(`infra/compose/docker-compose.yml`)가 짝이다. 갈리면 컬렉션 설정의
해석이 달라진다. chromadb 1.5의 설정 형식은 `configuration={"hnsw": {"space": "cosine"}}`이고,
예전 `metadata={"hnsw:space": ...}` 형식은 폐기 경고를 낸다.

**임베딩 함수를 Chroma에 붙이지 않는다**(`embedding_function=None`). 벡터를 만드는 자리는
`EmbeddingProvider` 하나다(1절, ADR-013 결정 3번).

#### `eval_*` — 온라인 경로가 열지 않는 이름공간

모델 3종을 비교하려면 **같은 코퍼스가 모델 수만큼** 필요하다. `rag_documents`를 덮어 가며
재면 회차 하나가 끝날 때마다 기본 모델을 20분 걸려 되돌려 놓아야 하고, 되돌리기 전에 검색을
한 번 돌리면 **그게 무슨 모델의 결과인지 아무도 모른다.** 그래서 이름공간을 갈랐다.

- 이름은 `app/store/`의 `evaluation_collection_name()`이 만든다. **만드는 자리는 여전히
  하나다** — 측정용이라고 밖에서 `chromadb`를 직접 열면 거리 지표가 기본값 L2인 컬렉션에서
  잰 정확도가 나온다.
- **`app/`의 온라인 경로는 이 이름을 부르지 않는다.** 부르는 곳은 `scripts/measure/` 하나다.
- 차원이 모델마다 다를 수 있다(기준선은 1536). 컬렉션이 갈려 있어 섞이지 않는다.

### 4.1 `rag_documents` 적재 (#136)

청크(1.1절)를 벡터로 만들어 `rag_documents`에 넣는 규칙이다. 생산자는
`apps/ai/batch/ingest.py`이고 입력은 `data/chunks/`다.

| 키 | 값 | 왜 이 값인가 |
| --- | --- | --- |
| 문서 ID | **`chunkId`** | 청크 레코드의 값을 그대로 쓴다. 같은 ID가 다시 오면 upsert라 **재실행이 중복을 만들지 않는다** |
| 문서 본문 | **`text`** | 임베딩에 넣은 문자열과 **같은 문자열**이다. 갈리면 `S-02` 검증이 성립하지 않는다(1.1절) |
| 프리픽스 | **`passage: `** | 2절. `EmbeddingProvider`가 붙인다 — 배치가 문자열을 조립하지 않는다 |
| 메타데이터 | `contentId` · `chunkIndex` · `chunkCount` · `contentType` · `title` · `address` · **`eventStartDate` · `eventEndDate`** | 청크 레코드에서 `text`를 뺀 나머지. **값이 `None`인 키는 빼고 넣는다** |
| 메타데이터 (필터 전용) | **`sido`** (#272) | 검색의 `where` 필터만 읽는다(4.2절). 응답 `Item`으로 옮기지 않는다. 미상(`null`)이면 키가 빠지므로 시도를 건 질의에서는 걸리지 않는다 |
| 메타데이터 (적재 전용) | **`chunkHash`** (#371) | 다음 회차가 "바뀌었나"를 판정하는 해시. 아래 "바뀐 청크만 넣기". **검색 계층은 읽지 않는다** — 응답 `Item`은 그대로다 |
| 배치 크기 | `EMBEDDING_BATCH_SIZE` (32) | 입력 순서로 32개씩 본다. 그중 **바뀐 것만** 임베딩 1회 · upsert 1회로 넣고, 체크포인트는 32개 전부만큼 민다 |

**`eventPeriod`는 두 키로 펴서 싣는다.** 청크 레코드(1.1절)와 응답 항목
([`recommend-api.md`](recommend-api.md) 6절)에서는 `{ startDate, endDate } | null` 객체지만,
**Chroma 메타데이터는 스칼라만 받아 객체를 주면 그 배치 전체가 거부된다.** 그래서 적재는
`eventStartDate` · `eventEndDate`로 나눠 넣고, **응답 형태로 되묶는 것은 검색 계층(#137)이 한다.**
JSON 문자열로 말아 넣지 않는다 — 그러면 기간으로 거르는 질의가 문자열 파싱을 거쳐야 하고,
메타데이터 필터가 있는 이유가 없어진다.

**벡터를 만드는 자리는 `EmbeddingProvider` 하나다.** 컬렉션에 임베딩 함수가 안 붙어 있으므로
(위) 배치가 안 만들면 아무도 안 만든다.

#### 바뀐 청크만 넣기 (#371)

일일 적재는 대부분 전날과 같은 청크다(문화 행사만 하루 1 ~ 140건이 바뀐다). 전량을 다시 넣으면
**시간**(09-25 전량 21,454청크 1,976초)과 **인덱스**(같은 벡터의 재-`upsert`만으로 hnswlib
`updatePoint`가 이웃 연결을 다시 골라 HNSW 도달 불가 청크가 늘어난다 — #367
[`260925-isolated-index-probe.md`](../../reports/raw/260925-isolated-index-probe.md) 3절) 둘 다 잃는다.

| 규칙 | 내용 |
| --- | --- |
| 해시 입력 | `text` + 적재할 메타데이터 전부(`to_metadata`) + 임베딩 계약(백엔드 · 모델 · 리비전 · 차원) |
| 해시 | 위를 키 정렬 JSON(UTF-8)으로 직렬화한 **SHA-256 16진 문자열** |
| 건너뛰는 조건 | 컬렉션에 **같은 `chunkId` · 같은 `chunkHash`**가 있다. 임베딩도 upsert도 하지 않는다 |
| 다시 넣는 조건 | 해시가 다르거나, 없다(새 청크 · #371 이전에 넣은 문서) |

- **메타데이터도 해시에 넣는다.** 행사 기간이나 주소만 바뀐 날 본문으로만 판정하면 벡터는 맞아도
  메타데이터가 어제 값으로 남아, 바뀌기 전 기간이 응답에 나간다.
- **임베딩 계약이 바뀌면 해시가 전부 달라져 전량이 다시 들어간다** — 따로 `--reset`할 필요가 없다.
  백엔드까지 넣는 것은 스텁 벡터가 같은 모델 이름 아래 남아 건너뛰어지지 않게 하려는 것이다.
- 기존 해시는 적재 시작 때 **메타데이터만** 한 번 읽는다(`get(include=["metadatas"])`).
- **임베딩 모델은 바뀐 청크를 처음 만났을 때 올린다** (#373). 바뀐 청크가 0건인 날은 끝까지
  올리지 않는다 — 무변경 날 프로세스 38초 중 30초가 넣을 것도 없는 모델 로드였다.
- **캐시 무효화는 실제로 넣거나 지운 게 있을 때만 한다**(9절). 전량을 다시 넣던 때는 매일 비웠지만,
  이제 바뀐 게 없는 날은 비우지 않는다.
- 실측(2026-09-26, 21,454청크): 같은 청크로 다시 적재하면 upsert **0건** · 적재 **1,987초 → 5.6초**, 도달 불가 id가
  그대로였다 — [`260926-changed-only-ingest.md`](../../reports/raw/260926-changed-only-ingest.md).
  해시를 처음 싣는 첫 회차만 전량이 다시 들어간다.

#### 중단 · 재개 · 정리

```
data/ingest/rag_documents/
  checkpoint.json                   # 어디까지 넣었나. 배치 하나마다 원자적으로 쓴다
  stats.json                        # 회차 통계. **완주한 회차에서만 쓴다**
```

- **중단·재개가 정상 경로다.** 배치 하나를 넣은 직후 체크포인트를 저장하므로 되돌아가는
  최대 폭이 그 배치 하나다. 다시 부르면 그 다음부터 넣는다.
- **입력이나 모델이 바뀌면 이어받지 않고 처음부터 다시 훑는다.** 지문(청크 수·양 끝
  `chunkId`·모델·리비전·차원·**청크 해시 전체의 요약** `digest`)이 다르면 인덱스가 다른 청크를
  가리키거나 두 공간의 벡터가 섞인다. 처음부터 훑어도 **실제로 넣는 것은 바뀐 청크뿐이다**(위).
  `digest`가 없던 때는 가운데 청크만 바뀐 날 지문이 같아, 완주한 체크포인트가 그 회차를 통째로
  건너뛰었다(#371). 수집과 달리 **멈춰 세우지 않는 이유**는 재적재의 대가가 CPU 시간뿐이고,
  일일 파이프라인이 청크를 매일 다시 쓰기 때문이다 — 멈춰 세우면 적재가 매일 실패한다.
- **체크포인트와 `stats.json`에 건너뛴 수(`skipped`)를 남긴다.** `upserted`는 실제로 넣은 수다.
  전부 건너뛴 회차도 이번 프로세스가 훑은 시간을 잰 것이라 `stats.json`을 쓴다 — 쓰지 않는 것은
  이미 완주한 체크포인트를 다시 불러 **아무것도 훑지 않은** 호출뿐이다.
- **입력에 없어진 문서는 완주 시 지운다.** upsert만으로는 없어진 것이 안 없어져서,
  만료로 빠진 행사가 컬렉션에 남아 계속 검색된다([`refined-corpus.md`](refined-corpus.md) 4절).
- **부분 적재에서는 지우지도 `stats.json`을 쓰지도 않는다.** 지우면 아직 안 넣은 청크가
  통째로 날아가고, 중간 건수로 만든 `K-4` 증빙은 실제보다 작다.
- **`K-4`는 청크 수가 아니라 고유 `contentId` 수로 센다** (1.1절과 같은 규칙).

#### 실행

```bash
# 로컬 Chroma가 떠 있어야 한다. 호스트에서는 포트가 8001이다(CONVENTIONS.md 6절)
cd apps/ai && CHROMA_PORT=8001 python -m batch.ingest   # --chunk-dir / --state-dir / --reset
```

- 일일 파이프라인(`scripts/ops/run-daily-data-pipeline.ps1`)의 마지막 단계가 이것이다 —
  `수집 -> 재수집 -> 정제 -> 청킹 -> 적재`. 적재 직전에 Docker와 `chroma`·`redis-0~2`를 스스로 띄우고
  끝나면 자기가 띄운 것만 내린다(#403). 그래도 Chroma에 닿지 못하면 **건너뛰되 실패로 센다.**
- 수십 분짜리 작업이라 진행률·ETA·RSS를 500청크마다 찍는다.
- 실측 회차는 [`260917-rag-documents-ingest.md`](../../reports/raw/260917-rag-documents-ingest.md)다.

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `INGEST_STATE_DIR` | `data/ingest` | 체크포인트·회차 통계가 나가는 곳. **청크 디렉터리 안에 두지 않는다** — 청킹은 재실행하면 통째로 다시 쓴다 |

### 4.2 `rag_documents` 검색 (#137)

적재된 청크를 질문으로 찾아 **응답 항목**으로 만드는 규칙이다. 구현은
`apps/ai/app/rag/search.py`이고, 체인은 `rag/documents.py`의 포트만 알고 Chroma를 모른다.

| 키 | 값 | 왜 이 값인가 |
| --- | --- | --- |
| 질의 벡터 | **`EmbeddingProvider.embed_query()`** | `query: ` 프리픽스가 거기서 붙는다(2절). 검색이 문자열을 조립하지 않는다 |
| 하한 | **`distance <= RETRIEVAL_MAX_DISTANCE`(0.38)** | 코사인 **거리**다. 아래 |
| 절단 단위 | **콘텐츠 5건** | 청크 5개가 아니다. `contentId`로 먼저 되묶는다(1.1절 · `S-01`) |
| 대표 청크 | **가장 가까운 것 하나** | 합치지 않는다. 아래 |
| 과다 조회 | `limit × RETRIEVAL_CANDIDATE_MULTIPLIER`(5) | 콘텐츠 1건이 최대 5청크라, 청크로 5개만 받으면 콘텐츠가 5건 못 된다 |
| 지역 필터 | **질문에 적힌 시도 → `where`** (#272) | 하나면 `{"sido": 시도}`, 여럿이면 `$in`. 못 뽑으면 조건 없음. 아래 |
| 근거 없음 | **빈 목록** | 호출자가 `NO_EVIDENCE`로 간다([`recommend-api.md`](recommend-api.md) 7절). LLM을 호출하지 않는다 |

**되묶을 때 청크를 이어 붙이지 않는다.** 붙이면 `description`이 더 이상 "검색된 청크 원문
그대로"가 아니게 되어([`recommend-api.md`](recommend-api.md) 6절) `S-02` 검증의 대조 원본이
사라지고, 겹침 100자가 본문 안에 섞이며, 항목 5건 × 응답 크기가 `K-3`에 걸린다. 그래서
**콘텐츠마다 가장 가까운 청크 하나를 대표로** 쓰고 나머지는 버린다.

**`eventPeriod`를 객체로 되묶는 자리가 여기다.** 적재가 편 두 키(4.1절)를
`{ startDate, endDate }`로 조립한다.

#### 지역 필터 — 질문의 시도로 거른다 (#272, [ADR-041](../../decisions/ADR-041-retrieval-region-hard-filter.md))

| 규칙 | 값 | 왜 |
| --- | --- | --- |
| 추출 | **문자열 매칭** (`apps/ai/app/region.py`) | LLM 추출은 요청마다 유료 호출이라 `K-5`에 걸린다. 표는 정제본 정규화(`batch.normalize`)와 **같은 표**다 |
| 경계 | 시도 표기 앞뒤가 한글로 이어지면 지역이 아니다(조사·`시`는 허용). `○○ 근교`도 제외 | 정제본 제목으로 재면 부분 문자열 매칭의 오탐이 6.5% → 2.8% ("경기장", "세종대왕", "울산바위") |
| 시군구 | **올리지 않는다** ("청주", "경주"는 필터 없음) | 시군구 → 시도 표를 만들 근거가 #275 회차에 없다. 놓치면 #272 이전과 같은 검색일 뿐이다 |
| `광주`·`전남`·`광주광역시`·`전라남도` | → `전남광주통합특별시` | 정제본에 앞의 넷이 0건이다(`refined-corpus.md` 2절) |
| 그 시도에 근거가 없음 | **`NO_EVIDENCE`** — 다른 지역으로 넓히지 않는다 | 넓히면 "대전을 물었는데 양주를 답한다"로 돌아간다 |
| 다시도 여행코스 | 다수결 시도 하나로만 걸린다 | 47건(코퍼스 0.24%). 소수 쪽 시도 질의에서 빠지는 것을 감수한다 |

**하한으로 대신하지 않는다.** 틀린 지역 항목의 거리가 맞는 항목과 겹친다(아래 하한 절).

#### 하한 — `NO_EVIDENCE`의 판정선

**`semantic_cache`의 임계값 `T`(#32)와 다른 설정 키다.** 재는 대상이 다르다 — 여기는
"질문과 문서가 근거로 쓸 만큼 가까운가"이고 `T`는 "두 질문이 같은 질문인가"다.
한 키로 묶으면 캐시 적중률을 조이는 순간 근거가 같이 사라진다.

**0.38은 실측으로 고른 값이고 정량 회차가 확인했다.** 스모크 회차(2026-09-19, 12질의)에서
적재 범위 **안** 질의의 상위 10청크가 0.144~0.384, **밖** 질의가 0.450~0.566으로 갈렸다.
그 빈 구간의 엄격한 쪽 끝이 이 값이다
([`260919-retrieval-threshold.md`](../../reports/raw/260919-retrieval-threshold.md)).

평가 질의 67개로 다시 잰 회차(2026-09-20, #275)의 판정은 **유지**다.

| 확인 | 결과 |
| --- | --- |
| 하한이 맞는 답을 잘라 내는가 | **아니다.** Top-1로 맞힌 29개가 전부 `0.38` 안이다 |
| 하한이 틀린 지역을 걸러 내는가 | **아니다.** 틀린 지역 7건이 `0.3022~0.3782`로 전부 안쪽이다 |
| 조이면 되는가 | **안 된다.** 맞은 것의 거리가 `0.2055~0.3841`로 겹친다 |

**"근거 없음"을 가르는 값으로는 유효하고, 지역 오염에는 무력하다.** 후자는 하한이 아니라
메타데이터의 문제다(#272). 회차 기록은
[`260920-retrieval-quality.md`](../../reports/raw/260920-retrieval-quality.md).

**검색 실패를 `NO_EVIDENCE`로 흡수하지 않는다.** 계약 7절의 `NO_EVIDENCE`는 "검색은 됐는데
근거가 없었다"이고, Chroma에 닿지 못한 것은 그 사건이 아니다. 흡수하면 저장소가 죽은 날의
응답이 "추천할 데이터가 없다"로 보이고, 그 상태가 #37의 가용성 표에서 정상으로 집계된다.

#### 확인

```bash
# 거리 분포를 눈으로 본다. LLM을 호출하지 않아 0원이다. Chroma가 떠 있어야 한다
CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe scripts/measure/retrieval_smoke.py
```

되묶기·하한 판정·항목 변환의 **로직**은 기본 `pytest`의 `tests/test_retrieval.py`가 대역으로
본다. 유사도 자체는 거기서 재지 않는다 — 스텁 벡터로는 잴 것이 없다.

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `RETRIEVAL_MAX_DISTANCE` | `0.38` | 근거로 인정하는 코사인 거리의 상한. **#275가 유지로 판정했다.** 모델을 바꾸면 다시 잰다 |
| `RETRIEVAL_CANDIDATE_MULTIPLIER` | `5` | 되묶기 전에 받아 올 청크 배수. 콘텐츠당 최대 청크 수(1.1절)와 같은 값 |

### `semantic_cache` 엔트리 메타데이터

```json
{
  "responseKey": "sc-9f3c1a...",
  "embeddingModel": "dragonkue/multilingual-e5-small-ko-v2",
  "embeddingRevision": "<hf-commit-hash>",
  "queryNormalizerVersion": "v1",
  "promptVersion": "p2",
  "cacheSchemaVersion": "c1",
  "createdAt": "2026-11-01T12:00:00Z",
  "expiresAt": "2026-11-02T12:00:00Z"
}
```

히트 조건 (ADR-012 6절):

```text
hit = cosineDistance <= T
      AND embeddingModel          일치
      AND embeddingRevision       일치
      AND queryNormalizerVersion  일치
      AND promptVersion           일치
      AND cacheSchemaVersion      일치
      AND expiresAt > now
```

- **`T = 0.15`** (`SEMANTIC_CACHE_MAX_DISTANCE`, #32가 `Q-5`를 해소했다). 의도 24개 ·
  변형 질의 34개를 **top-1으로** 채점해 격자를 훑은 값이고, 그 표본에서 오히트가 0이다 —
  캐시가 차 있을 때도, 비어 있을 때도. 두 arm 모두 오히트 0인 가장 느슨한 격자값은 0.20이었지만
  **벽의 위치가 캐시 엔트리 수의 함수라** 그 값을 쓰지 않았다.
  근거: [`260922-cache-threshold.md`](../../reports/raw/260922-cache-threshold.md)
- **`T`는 모델 · 리비전 · `queryNormalizerVersion`의 함수다.** 셋 중 하나라도 바뀌면 다시 잰다.
  **엔트리가 수백 건 규모가 될 때도 다시 본다** — 캐시가 찰수록 낯선 질의 옆에 누군가 서게 되고,
  그 확인은 #35가 히트율을 L0/L1/miss로 분해할 때 같이 한다.
- **4.2절의 `RETRIEVAL_MAX_DISTANCE`(0.38)와 다른 값이고 다른 대상이다.** 그쪽은 질문과 문서가
  근거로 쓸 만큼 가까운가이고, `T`는 두 **질문**이 같은 질문인가다. 한 키로 묶으면 캐시를 조이는
  순간 근거가 같이 사라진다.
- **`promptVersion`은 [`recommend-api.md`](recommend-api.md) 9절이 원본이다.** 무엇이 바뀌면
  올리는지도 그쪽에 있다 (#199). 값이 갈리면 이 히트 조건이 낡은 답변을 통과시킨다 —
  두 문서가 같은 값을 가리키는 것이 `S-05` 버전 가드의 전부다.
- `degraded` 응답은 저장하지 않는다 (ADR-007, `S-04`). **`NO_EVIDENCE`도 저장하지 않는다** —
  근거는 [`cache-lookup.md`](cache-lookup.md) 7절 (#141).

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `SEMANTIC_CACHE_MAX_DISTANCE` | **`0.15`** | 히트 조건의 `T`. **#32가 실측으로 확정했다.** 모델 · 리비전 · 정규화 버전이 바뀌면 다시 잰다 |
| `SEMANTIC_CACHE_MAX_ENTRIES` | **`10000` (잠정)** | 엔트리 수 상한. 넘으면 저장 경로가 축출한다 — 규칙은 9절 (#144) |

**측정 스크립트는 `scripts/measure/cache_threshold.py`다** (0원 · Chroma 불필요).
회차 기록은 [`260922-cache-threshold.md`](../../reports/raw/260922-cache-threshold.md)에 있다.

### L1 조회 (FastAPI) — #140

구현은 `apps/ai/app/cache/semantic.py`다. L0(5절)에서 미스한 질의만 여기로 내려온다.

- **정규화 → 임베딩 → top-1 → 판정** 순서다. 정규화는 L0 해시와 **같은 함수**(3절)를 지나고,
  프리픽스(`query: `)를 붙이는 자리는 `EmbeddingProvider` 안이다(2절).
- **가드로 미리 걸러 낸 뒤 top-1을 고르지 않는다.** 필터를 먼저 걸면 `cosineDistance`가
  "가드가 맞는 엔트리 중의 거리"가 되어 #32가 잰 분포(top-1 채점)와 **다른 값이 쌓인다** —
  위 표의 "엔트리가 늘면 다시 본다"를 그 분포로 판정할 수 없게 된다. 그래서 top-1을 먼저
  고르고, 거리와 가드를 그 엔트리에 대해 판정한다. 가드 불일치도
  [`cache-lookup.md`](cache-lookup.md) 4절 값 조합표대로 **거리를 싣는다.**
- **조회 조건에 개인화가 없다** (`S-06`, ADR-012 결정 6번). `where` 필터를 걸지 않으며,
  사용자 식별자 · 지역 · 연령 · 프로필은 이 계층에 들어오지 않는다.
- **임베딩 타임아웃 · 동시성 상한 초과 · Chroma 실패는 전부 miss다**(fail-open, ADR-012 5절).
  타임아웃만 `lookupTimedOut`으로 갈린다. 임베딩 **계약 위반**(차원 · 정규화 불가)은 흡수하지
  않는다 — 유사도가 깨진 채 도는 상태라 `500`이 맞다([`cache-lookup.md`](cache-lookup.md) 6절).
- **`expiresAt > now`는 이 판정이 유일하게 본다.** Chroma 엔트리에는 TTL이 없다. 값이 없거나
  못 읽으면 **만료로 본다** — 살아 있는 쪽으로 접으면 수명 판정이 아예 사라진다.
- **거리를 미스까지 포함해 계측에 남긴다** — `recommendation_cache_lookup_distance`
  (`result` 라벨, 7절 · `ARCHITECTURE.md` 8절). `T`를 다시 볼 운영 근거가 이 분포뿐이다.
- **내부 데드라인은 L0와 나눠 쓴다.** `CACHE_LOOKUP_TIMEOUT_SECONDS`(5절) 하나가 조회 전체의
  예산이고 L1에는 L0가 쓰고 남은 몫만 간다. 계층마다 예산을 따로 주면 두 계층의 합이 호출자
  타임아웃(300ms)을 넘어, AI 서버가 재는 `lookupTimedOut`이 정작 포화한 회차에서 빈다.
  **Redis 조회가 실패했을 때도 L1으로 내려가지 않는다** — 응답 본문이 그 Redis에 있어(6절)
  시맨틱 히트를 내도 호출자가 본문을 못 찾고 miss로 재분류한다.
- 버전 가드의 이름과 값은 `app/cache/keys.py`의 `guard_metadata()` 하나에서 온다. L0 해시와
  같은 `version_guards()`를 쓰므로 두 계층의 무효화가 같은 절차다.

## 5. L0 정확 일치 캐시 (Redis)

시맨틱 조회 앞에 두는 계층이다. **임베딩을 만들지 않는다** (ADR-013 결정 5번).

```text
Key    semantic-cache:exact:{sha256(normalizedQuery | embeddingModel | embeddingRevision
                                    | queryNormalizerVersion | promptVersion | cacheSchemaVersion)}
Value  responseKey
TTL    Redis TTL (semantic-cache:response 와 동일 정책)
```

- 버전 가드를 **해시 입력에 넣는다.** 그래야 4절과 무효화 규칙이 같아진다.
- **TTL은 6절 응답 본문과 같은 값이다.** 설정 키와 값은 6절 표에 한 번만 적는다.
- 본문은 기존 `semantic-cache:response:{responseKey}` 하나를 그대로 쓴다. 저장소가 늘지 않는다.
- 키가 불투명하므로 다중 Redis 일관된 해싱(#31)이 그대로 성립한다.
- 조회 실패는 miss로 떨어진다(fail-open). ADR-012 5절과 같다.

### 조회 (FastAPI) — #71

- 구현은 `apps/ai/app/cache/`다. 키 계산은 `keys.exact_cache_key` **하나뿐이고, 저장 경로(#141)가
  같은 함수를 그대로 쓴다.** 저장과 조회가 각자 해시를 만들면 한쪽이 가드를 빠뜨려도 오류가 나지
  않고, 그 캐시는 영영 안 맞는다.
- **Redis SDK를 여는 코드는 `app/cache/redis_store.py` 하나다.** 그 경계를
  `tests/test_cache_boundary.py`가 고정한다 — 둘이 되면 데드라인과 fail-open이 경로마다 갈린다.
- **읽기만 한다.** 조회는 부수효과가 없고(→ [`cache-lookup.md`](cache-lookup.md) 2절), 키를 심고
  TTL을 거는 주체는 miss 경로 저장이다(6절 "저장 (FastAPI) — #141").
- 가드 여섯 중 셋은 코드가 소유한다 — `queryNormalizerVersion`(`app/cache/normalize.py`) ·
  `promptVersion`(`app/rag/prompt.py`) · `cacheSchemaVersion`(`app/cache/keys.py`). 나머지 둘
  (`embeddingModel` · `embeddingRevision`)은 `app/config.py`다.

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `CACHE_REDIS_NODES` | `redis-0=localhost:6379` | 노드 목록 `이름=호스트:포트,...`. **Spring과 같은 값이어야 한다**(8절). 컨테이너에서는 compose가 3노드 목록을 준다 |
| `CACHE_LOOKUP_TIMEOUT_SECONDS` | **`0.2` (잠정)** | 조회의 **내부 데드라인.** 넘기면 `miss` + `lookupTimedOut: true`다 |

- **`CACHE_LOOKUP_TIMEOUT_SECONDS`에는 실측 근거가 없다.** Spring 쪽 응답 본문 조회
  (`recommendation.cache.redis.timeout` 200ms)와 같은 값으로 맞춘 잠정치이고, 확정은 #35다. SDK 기본값
  (무한 대기)을 그대로 두면 fail-open이 이름만 남는다.
- **Redis가 없어도 앱은 뜬다.** 지연 연결이고 compose의 `depends_on`에도 넣지 않는다 —
  기다리게 만들면 "캐시가 없으면 조회 경로가 못 뜬다"가 구성으로 굳는다.

## 6. 응답 본문 (Redis)

```text
Key    semantic-cache:response:{responseKey}
Value  { answer, items[], model, promptVersion, cacheSchemaVersion, createdAt, expiresAt }
TTL    Redis TTL
```

`answer`와 `items[]`를 **한 단위로** 담는다. 따로 캐시하지 않는다 (ADR-006).

`items[]`의 항목 모양은 [`recommend-api.md`](recommend-api.md) 6절의 `Item`이다. **여기서 다시
정하지 않는다** — 캐시 히트와 미스가 같은 본문을 내야 `S-06`이 성립한다.

**`outcome` · `degradedReason`은 값에 없다.** 저장 대상이 `ANSWERED` 하나라 필요가 없다 —
저하 응답은 저장하지 않고(ADR-007), `NO_EVIDENCE`도 저장하지 않는다
([`cache-lookup.md`](cache-lookup.md) 7절, #141). 저장 대상을 넓히려면 **여기를 먼저 고치고
`cacheSchemaVersion`을 올린 뒤 양쪽 구현을 맞춘다.**

### 수명과 설정

| 키 | 값 | 어디 |
| --- | --- | --- |
| `recommendation.cache.ttl` | **`PT24H`** | `apps/api` `application.yml` — 5절 L0 엔트리와 **같은 값**을 쓴다 |
| `CACHE_TTL_SECONDS` | **`86400`** | `apps/ai` `app/config.py` — **실제로 TTL을 거는 값이다.** 위 키와 같은 시간이어야 한다 |

- **24시간으로 확정했다(#144).** 근거는 9절 — 요약하면 캐시를 실제로 비우는 건 매일 도는 적재 완료 시
  무효화이고, TTL은 **파이프라인이 하루 빠졌을 때의 상한**이다.
- **TTL을 실제로 거는 주체는 miss 경로 저장(#141)이고, 값은 `CACHE_TTL_SECONDS`다.** Spring 키는
  적용값을 측정 원본에 남기는 자리다([`cache-lookup.md`](cache-lookup.md) 8절). **두 값이 두 설정
  파일에 있다** — 한 언어가 다른 언어의 설정을 읽게 만들지 않았으므로, 바꿀 때는 둘을 같이 바꾼다.
  본문 · L0 · `semantic_cache`의 `expiresAt` 셋이 이 값 하나에서 나온다.

### 조회 (Spring) — #139

- 구현은 `apps/api` `recommendation/cache/ResponseBodyCache`다. **읽기만 한다** — 저장·TTL 연장을
  하지 않는다.
- **아래 셋을 전부 미스로 흡수한다**(fail-open, ADR-012 5절). 예외를 올리지 않는다.

  | 상태 | `result` 태그 | 왜 |
  | --- | --- | --- |
  | 키 없음 | `missing` | `semantic_cache` 엔트리와 본문의 TTL이 같은 시각에 끊기지 않는다 |
  | 값의 `expiresAt`이 지남 | `stale` | Redis TTL과 값 안의 만료는 서로 다른 시계가 건 것이다 |
  | 연결 실패 · 타임아웃 · 역직렬화 실패 | `failed` | 캐시 장애가 서비스 장애가 되면 안 된다 |

- 지표 이름은 `recommendation.cache.response`(Timer)이고 위 태그로 나눈다. **합쳐 세면 히트율
  하락이 질의 분포 탓인지 Redis 장애 탓인지 구분할 수 없다**(7절). **`node` 태그로 노드별로도
  나눈다**(#143) — 노드 하나만 죽으면 전체 히트율로는 "약 1/N 낮다"로만 보인다.
- 명령 타임아웃은 `recommendation.cache.redis.timeout` **200ms(잠정)**다. Lettuce 기본값 60초를 그대로 두면
  fail-open이 이름만 남는다 — 조회 몫 1초 미만 중 `cache/lookup` HTTP가 300ms를 쓰고
  ([`cache-lookup.md`](cache-lookup.md) 5절), 본문 조회는 그 뒤에 남는 구간에서 끝나야 한다.
- **Redis가 없어도 앱은 뜬다.** 노드별 커넥션이 지연 생성이다. Spring Boot Redis 자동 설정은 뺐다 —
  노드 하나짜리 연결이 컨텍스트에 남아 있으면 링을 건너뛰는 경로가 생긴다(8절).

### 저장 (FastAPI) — #141

구현은 `apps/ai/app/cache/writer.py`다. `POST /internal/recommend`가 **응답을 보낸 뒤**
백그라운드로 부른다 — 저장에 드는 임베딩 · Chroma 쓰기 시간이 miss 경로 지연(`K-3`)에 더해지지 않는다.

- **세 곳이 같은 `responseKey`를 가리킨다.** 본문(`semantic-cache:response:{responseKey}`) · L0
  (`semantic-cache:exact:{hash}` → `responseKey`) · `semantic_cache` 엔트리(id와 메타데이터의
  `responseKey`). 본문은 하나다(ADR-013 결정 5번).
- **`responseKey`는 `sc-{L0 해시의 sha256}`다.** 불투명 키라 해시 링(#143)이 성립하고, **결정적이라**
  같은 질의가 동시에 두 번 미스해도 세 곳이 하나로 덮어써진다. 무작위 키면 같은 답이 두 벌 쌓이고,
  TTL이 없는 Chroma에는 그 중복이 무효화 · 축출(9절)까지 남는다. 가드가 해시 입력에 있어 가드가 바뀌면 키도 바뀐다.
- **키 · 가드는 조회와 같은 함수다** — `exact_cache_key` · `guard_metadata` · `normalize_query`
  (`app/cache/keys.py`). 응답 본문 키 접두사도 같은 모듈에 있고, 그 경계를 `tests/test_cache_boundary.py`가
  고정한다.
- **저장 대상 판정은 저장 직전에 응답의 `degradedReason` · `outcome`으로 한다.** `ANSWERED`만 넣는다.
- **본문 값은 사용자에게 나간 응답 본문에서 그대로 옮긴다.** `items[]`를 따로 조립하지 않는다 —
  히트와 미스가 같은 모양을 내야 `S-06`이 선다.
- **순서는 Redis(본문 + L0, 같은 노드에 `MULTI` 한 번 — 8절) → Chroma다.** Redis가 실패하면 Chroma를 건너뛴다 — 본문 없는
  벡터는 L1 히트를 전부 `body-missing`으로 만든다. Chroma만 실패하면 L0는 그대로 동작한다. 본문 없이
  L0 · L1이 히트하는 상태(TTL 경계 등)는 Spring이 미스로 흡수한다(6절 조회 표 `missing` ·
  `CacheFirstRecommendationGatewayTest.reclassifiesAHitWithoutABodyAsAMiss`).
- **어떤 실패도 응답을 바꾸지 않는다.** 대신 결과를 센다 — 7절의 `recommendation_cache_write`.
- **재시도하지 않는다.** 다음 미스가 같은 키로 다시 심는다. 쓰기 데드라인은 1초(코드 상수)다 — 응답 뒤에
  돌아 사용자 지연에 더해지지 않지만, 무한 대기면 Redis가 멈춘 동안 작업이 워커에 쌓인다.
- `CACHE_WRITE_ENABLED=false`면 저장하지 않는다(기본 `true`). `pytest`는 이 값을 끈다 — 켜 두면 스텁
  답변이 개발용 Redis · Chroma에 심긴다.

## 7. 측정 필드

FinOps 리포트가 요구하는 분해다 (`ARCHITECTURE.md` 8절).
**이 이름들이 `/internal/cache/lookup` 응답의 어느 필드로 나가는지는
[`cache-lookup.md`](cache-lookup.md) 4절이 정한다** — 의미는 여기, 형태는 그쪽이다.

| 필드 | 의미 |
| --- | --- |
| `cacheResult` | `l0-hit` / `l1-hit` / `miss` — **합치지 않는다.** 합치면 시맨틱 캐시 기여분이 가려진다 |
| `embeddingLatencyMs` | 질의 임베딩 소요 시간. L0 히트면 없음 |
| `lookupLatencyMs` | `/internal/cache/lookup` 전체 |
| `cosineDistance` | L1 조회의 top-1 거리. 미스여도 남긴다 — 임계값 `T` 재판정의 근거가 된다. AI 서버 계측 이름은 `recommendation_cache_lookup_distance`(`result` 라벨, #140) |
| `lookupTimedOut` | lookup 타임아웃 여부. **포화하면 fail-open으로 캐시가 조용히 꺼지므로**, 이 값 없이는 히트율 하락이 질의 분포 탓인지 포화 탓인지 구분할 수 없다 |

- **miss 경로 저장 결과도 센다** — AI 서버 `recommendation_cache_write`(`target`=`redis`|`semantic`,
  `result`=`stored`|`failed`|`skipped`) (#141). 조용히 실패하면 히트율이 낮은 이유를 설명할 수 없다.
  저장 대상이 아니어서 안 넣은 응답은 `recommendation_cache_write_skipped`(`outcome` 라벨)로 따로
  센다 — 섞으면 "장애 중이라 안 넣었다"가 "Redis가 죽어서 못 넣었다"로 읽힌다.
- **축출 수를 센다** — AI 서버 `recommendation_cache_eviction`(`reason`=`expired`|`capacity`) (#144).
  `capacity`가 늘면 히트율 하락이 질의 분포가 아니라 상한 탓이다. `expired`는 히트율과 무관하다.
- **적재 완료 시 무효화는 Prometheus 지표가 아니다** — 오프라인 배치라 스크레이프되는 프로세스가 없다.
  대신 시각과 지운 수를 적재 회차 통계(`data/ingest/rag_documents/stats.json`의 `cacheInvalidation`)와
  일일 파이프라인 로그(`[캐시 무효화]` 줄)에 남긴다. **히트율이 갑자기 떨어진 시각을 이 `invalidatedAt`과
  맞춰 본다**(9절).
- **히트율은 부하 수준별로 분리 집계한다.** 낮은 부하의 히트율을 K-1 구간에 환산하면 절감액이
  과대 계상된다 (ADR-013).

## 8. 캐시 Redis 노드 라우팅 (해시 링) — #143

Redis는 **서로를 모르는 독립 노드 여럿**이고, 어느 노드에 무엇이 가는지는 **두 서버 안의 해시 링**이
정한다. 관리형 로드밸런서도 Redis Cluster도 쓰지 않는다(ADR-012 결정 2번 · ADR-032).
쓰는 쪽(FastAPI, 6절 저장)과 읽는 쪽(Spring 본문 조회 · FastAPI L0 조회)이 **같은 링**을 봐야 한다 —
어긋나면 오류 없이 히트만 사라진다.

### 알고리즘 (두 구현이 비트 단위로 같아야 한다)

```text
hash(s)        = SHA-256(UTF-8(s))의 앞 8바이트, big-endian, 부호 없는 64비트
가상 노드       = 노드 이름마다 "{name}#{i}" (i = 0..159) 를 hash 해 링에 찍는다
찍는 순서       = 노드 이름 오름차순. 점이 겹치면 먼저 찍은 쪽을 남긴다
노드 선택       = hash(routingKey) 이상인 첫 점의 노드. 없으면 가장 작은 점으로 돈다
routingKey     = responseKey  (본문 키도 L0 키도 아니다)
```

| 구현 | 위치 |
| --- | --- |
| Spring | `recommendation/cache/ConsistentHashRing.java` · `RedisNodes.java` |
| FastAPI | `app/cache/ring.py` · `app/cache/redis_store.py`(`RedisNodes`) |
| 공용 벡터 | [`fixtures/hash-ring-vectors.json`](fixtures/hash-ring-vectors.json) — `ConsistentHashRingTest` · `tests/test_cache_ring.py`가 **같은 파일**을 읽는다. 손으로 고치지 않는다 |

- **라우팅 키는 `responseKey`다.** 본문(`semantic-cache:response:{responseKey}`)과 L0
  (`semantic-cache:exact:{hash}`)가 **같은 노드**에 가야 저장이 `MULTI` 한 번으로 둘을 같이 심는다
  (6절 저장). L0 조회는 질의에서 `responseKey`를 결정적으로 계산할 수 있어(`response_key_for`) 같은
  노드를 찾아간다. Redis Cluster의 hash tag와 같은 발상이다.
- **링 위치는 주소가 아니라 노드 이름으로 정한다.** 호스트에서 돈 프로세스(`localhost:6379`)와
  컨테이너 안의 프로세스(`redis-0:6379`)가 같은 링을 봐야 하기 때문이다.
- **노드 목록은 두 서버가 같은 문자열을 받는다** — FastAPI `CACHE_REDIS_NODES`, Spring
  `recommendation.cache.redis.nodes`(`RECOMMENDATION_CACHE_REDIS_NODES`). compose는 앵커 하나
  (`x-cache-redis-nodes`)로 둘에 준다.
  **배포 스택에서는 이름 집합만 같고 주소는 다르다**(#341). FastAPI가 AI 인스턴스에 있어
  `docker-compose.ai.yml`이 `redis-N=<앱 사설 IP>:(6379+N)`으로 덮어쓴다. 링 위치는 이름으로
  정하므로(위 불릿) 두 서버는 같은 키를 같은 노드로 보낸다. **깨지는 조건은 이름 집합이 갈릴 때다** —
  노드 수를 바꾸는 회차는 두 파일을 같이 고친다.
- **노드가 죽어도 다른 노드로 돌리지 않는다(fail-open).** 그 노드로 가는 키만 miss가 된다. 죽은
  노드를 한 프로세스만 링에서 빼면 두 서버의 링이 갈려 살아 있는 노드의 키까지 엇갈린다.
- **벡터 인덱스(Chroma)는 샤딩하지 않는다.** 단순 해시 링으로 전역 최근접 이웃을 보장할 수 없다
  (ADR-012 안 A).

### 측정값 — 일관된 해싱이라고 부르는 근거

`responseKey` 모양의 키 1만 개로 잰다(`tests/test_cache_ring.py`). 비교 대상은 `hash % N`이다.

| 변화 | 해시 링 | `hash % N` |
| --- | --- | --- |
| 3 → 4노드 | **24.2%** 이동, 전부 새 노드로 | 74.6% 이동 |
| 3 → 2노드 | **34.0%** 이동 — 사라진 노드의 몫만 | 66.8% 이동 |
| 3노드 분포 (가상 노드 160) | 30.2% · 35.8% · 34.0% | — |
| 3노드 분포 (가상 노드 1) | 1.9% · 52.3% · 45.8% | — |

테스트는 이 값들을 통과 구간(이동 18~32% · 분포 28~39% 등)으로 고정한다. 실측 스모크(2026-09-23, 3노드 · 300건)에서 노드별 키
수가 링의 예측과 정확히 같았고, 노드 하나를 멈추자 그 노드 몫(120건)만 miss였다.

## 9. 캐시 수명 — TTL · 적재 완료 시 무효화 · 엔트리 상한 (#144)

캐시 엔트리가 낡는 이유는 셋이고, 각각에 장치가 하나씩 있다.

| 왜 낡나 | 장치 | 어디 |
| --- | --- | --- |
| 행사에는 기간이 있다 | **TTL 24시간** — 본문 · L0 · `semantic_cache`의 `expiresAt`이 같은 값 하나(6절)에서 나온다 | `app/cache/writer.py` |
| 재적재하면 근거 항목이 낡는다 | **적재 완료 시 무효화** — 세 저장소를 전부 비운다 | `batch/ingest.py` → `app/cache/lifecycle.py` |
| `semantic_cache`가 무한정 자란다 (ADR-012 남은 위험) | **엔트리 상한 10,000** — 만료 → 오래 전에 심은 순으로 축출 | `app/cache/writer.py` → `app/cache/lifecycle.py` |

### TTL 24시간 — 근거

- **캐시를 실제로 비우는 건 무효화다.** 일일 파이프라인이 매일 00:05에 돌고(`v0.18`), 적재가 무언가를
  바꾸면 끝에서 캐시를 통째로 비운다. 그래서 캐시 엔트리의 실제 수명은 **다음 적재까지**이고, TTL은
  **파이프라인이 빠진 날의 상한**이다.
- **더 길게 잡아도 얻는 게 없다.** 어차피 매일 비워지므로 히트율이 거의 오르지 않는다. 대신 파이프라인이
  멈춘 날 낡는 폭만 커진다. 2026-09-23 정제본의 행사 1,031건 중 기준일로부터 **하루 안에 끝나는 건
  35건(3.4%), 7일 안은 220건(21.3%), 30일 안은 619건(60.0%)**이다 — TTL을 7일로 잡으면 파이프라인이
  멈춘 한 주 동안 행사 근거의 1/5이 끝난 행사가 된다.
- **더 짧게 잡으면 히트율만 깎인다.** 하루 안에서 근거를 바꾸는 사건은 적재뿐이고, 그건 무효화가 맡는다.
- 관광지(10,459건)는 기간이 없어 TTL로 낡지 않는다. 낡음을 정하는 건 행사다.

### 적재 완료 시 무효화

- **부르는 자리는 `batch.ingest`가 prune까지 끝낸 직후다.** 그 앞에서 비우면 적재가 도는 사이 옛 근거로
  만든 답이 다시 심긴다.
- **적재가 무언가를 바꿨을 때만 부른다**(지난 회차가 못 비운 경우는 예외 — 아래) — 이번 호출이 넣은 청크(`upserted_now`)나 지운 문서(`pruned`)가
  있을 때. 넣을 것도 지울 것도 없는 재실행에서 비우면 근거가 그대로인데 히트율만 0이 된다.
  중단된 적재(부분 적재)도 부르지 않는다.
- **골라 지우지 않고 전부 지운다.** 캐시는 어느 답변이 어느 청크를 근거로 썼는지 기억하지 않는다.
- **세 저장소를 모두 지운다. 순서는 Redis(본문 + L0, 전 노드) → `semantic_cache`다.** 낡은 답이 나가려면
  L0 또는 L1과 **본문이 둘 다** 살아 있어야 하는데, 본문이 Redis에 있으므로 Redis를 먼저 비우면 그
  순간부터 낡은 답은 안 나간다. 남은 벡터는 Spring에서 `body-missing` miss가 될 뿐이다.
- Redis는 노드마다 `SCAN MATCH semantic-cache:exact:*` · `semantic-cache:response:*` → `UNLINK`다.
  **`FLUSHDB`를 쓰지 않는다** — 이름공간 밖의 키까지 매일 지워진다. 패턴은 `app/cache/keys.py`의
  `CACHE_KEY_PATTERNS` 하나에서 온다. 노드 하나가 실패해도 나머지 노드와 Chroma는 지운다.
- **`semantic_cache`는 id로 지우지 않고 컬렉션을 새로 만든다**(#363) — `delete_collection` →
  `get_or_create_collection`(`cosine`), `app/store/chroma.py`의 `recreate_collection` 하나다.
  chromadb 1.5.9에서 **수백 건 이상 id로 지운 컬렉션**에 다시 넣으면 엔트리 100개째에서 일부 레코드가
  `query()`에서 영구히 빠진다(`get()`으로는 남는다, #360 · chroma-core/chroma#7758). 이 무효화는 매일 ·
  캐시 회차 사이마다 돌아 그 조건이 매번 성립했다. 새로 만든 컬렉션에는 삭제 이력이 없다.
  `semantic_deleted`는 지우기 직전의 `count()`다.
- **재생성 뒤 AI 프로세스의 첫 Chroma 호출 한 건은 실패한다.** `CollectionHandle`이 옛 컬렉션 id를 들고
  있고, 서버는 그 id에 `NotFoundError`를 낸다(조회 · 저장 · 축출 모두). 핸들은 그 자리에서 버려지고 다음
  호출이 새 컬렉션을 연다. 실패한 한 건은 조회면 fail-open miss, 저장이면 그 엔트리 하나가 안 심긴다 —
  어느 쪽이든 무효화 직후라 비어 있는 캐시와 결과가 같다.
- **못 비우면 적재가 종료 코드 1을 낸다.** 적재 자체는 성공했지만 낡은 답이 TTL까지 나가는 상태라
  성공으로 보이면 안 된다. 일일 파이프라인은 이걸 `적재(1)` 실패로 잡는다.
- **못 비운 무효화는 다음 완주 회차가 이어받는다**(#433). 실패하면 `data/ingest/rag_documents/invalidation-pending.json`
  (그 회차의 `cacheInvalidation` 값)을 남기고, 이 파일이 있으면 다음 회차는 **바뀐 청크가 0건이어도** 다시 비운다.
  성공하면 지운다. 체크포인트와 따로 두는 건 지문이 바뀌거나 `--reset`이면 체크포인트가 버려지기 때문이다.
  2026-10-07 실제로 Redis가 꺼진 채 적재가 1,069청크를 넣어 무효화가 실패했고, Redis를 켜고 다시 돌린
  회차는 바뀐 게 없어 `skipped`였다 — 그 사이 캐시의 답은 옛 근거였다.
- 요약 한 줄(`cache_invalidation=ok|failed|skipped at=... redis_deleted=... semantic_deleted=...`)을
  표준출력에 찍고, 같은 값을 `stats.json`의 `cacheInvalidation`에 남긴다(7절).
- `CACHE_INVALIDATION_ENABLED=false`면 부르지 않는다(기본 `true`). `pytest`와 캐시 Redis가 없는 측정
  (`scripts/measure/embedding-bench-agent.sh`)이 끈다.
- **남는 틈:** 무효화가 도는 순간 miss 경로에서 생성 중이던 응답은 옛 근거로 만들어졌는데 무효화 **뒤에**
  심길 수 있다. 요청 하나당 한 건이고 00:05 전후라 받아들인다 — 막으려면 캐시 키에 코퍼스 세대를 넣어야
  하고, 그러면 조회 경로가 매 요청 세대를 읽어야 한다.
- **부하 측정 회차 도중에는 적재를 돌리지 않는다**(#35). 회차 안에서 히트율이 0으로 떨어진다.

### `semantic_cache` 엔트리 상한

| 설정 | 기본값 | 무엇인가 |
| --- | --- | --- |
| `SEMANTIC_CACHE_MAX_ENTRIES` | **`10000` (잠정)** | 상한. 넘으면 90%(9,000)까지 내린다 |

- **Chroma에는 TTL이 없다.** `expiresAt`은 L1 판정(4절)이 보는 값일 뿐, 엔트리를 지우지 않는다. 같은 질의가
  다시 오면 `upsert`가 덮지만(6절 저장), 다시 오지 않는 질의의 만료 엔트리는 누가 지우기 전까지 남는다.
- **확인하는 자리는 miss 경로 저장 직후다**(백그라운드, 응답 뒤). `count()` 한 번이고, 넘었을 때만
  메타데이터 전체를 읽는다. 상한에 딱 맞추지 않고 90%까지 내려 **1,000번 저장에 한 번**만 읽게 한다.
- **축출 순서는 만료된 것 전부 → 살아 있는 것 중 `createdAt`이 오래된 순이다.** `expiresAt`을 못 읽는
  엔트리는 만료로 본다(4절 L1 판정과 같은 규칙).
- **LRU가 아니다.** LRU를 하려면 히트마다 "마지막 사용 시각"을 써야 하는데, 조회는 부수효과가 없다는
  계약([`cache-lookup.md`](cache-lookup.md) 2절)이 그걸 막는다. 매일 비워지는 캐시라 하루 안에서 FIFO와
  LRU의 차이도 작다.
- **Redis는 건드리지 않는다.** 벡터만 지운 엔트리의 L0와 본문은 같이 살아 있어 L0 히트는 정상이고,
  둘 다 TTL로 끝난다. Redis 쪽 크기는 노드별 `maxmemory 300mb` + `allkeys-lru`가 막는다(compose).
- **10,000의 근거는 메모리가 아니라 "하루에 걸리지 않는 크기"다.** 384차원 float32 벡터는 1.5 KiB이고
  메타데이터 · HNSW 링크를 더해도 엔트리당 수 KiB라, 10,000건은 수십 MiB로 `rag_documents`(13,000여 청크)보다
  작다. 매일 비워지므로 이 상한은 **하루에 서로 다른 미스 질의가 1만 건을 넘을 때만** 걸린다 — 사실상 부하
  시나리오 B다. 실측 근거가 없는 잠정치이고, #35 회차에서 `capacity` 축출 수로 다시 본다.
- 상한 확인이 실패해도 저장 결과는 바뀌지 않는다. 방금 넣은 엔트리는 유효하고, 다음 저장이 다시 본다.
