# 캐시 조회 계약 — `POST /internal/cache/lookup`

- 근거: [ADR-012](../../decisions/ADR-012-semantic-cache-similarity-backend.md) 결정 4·5번(조회 주체·fail-open) ·
  [ADR-013](../../decisions/ADR-013-embedding-path-local-model.md) 결정 5번(L0 정확 일치)
- 기준 `spec-version`: `v0.15-edge-entrypoint`
- 명세: `R-01` · `S-05`(캐시) · `S-06`(응답은 질문만의 함수)
- 구현: **#71(엔드포인트 · L0 분기 — 완료)** · **#142(Spring 클라이언트 — 완료)** ·
  **#32(임계값 `T` — 확정)** · **#140(L1 시맨틱 분기 — 완료)** ·
  **#321(적용 설정 지표 — 완료)** · **#141(miss 경로 저장 — 완료)** · #35(타임아웃 확정)

> **이 문서는 HTTP 형태만 소유한다.** 모델 · 프리픽스 · 정규화 버전 · 히트 조건의 버전 가드 ·
> Redis 키 스키마는 [`embedding.md`](embedding.md)가 계속 소유한다. **두 곳에 적지 않는다** —
> 갈리면 어느 쪽이 맞는지 코드를 봐야 하고, 그 순간 계약이 아니다.
>
> **구현보다 먼저 있는 이유는 [`recommend-api.md`](recommend-api.md)와 같다.** Spring 클라이언트와
> FastAPI 엔드포인트가 스키마를 각자 짜면 **나중에 쓴 쪽이 먼저 나온 코드에 맞춰지고**, 그 시점엔
> 계약이 아니라 구현의 사후 기록이다.
>
> 구현 중 계약이 부족한 것으로 드러나면 **계약을 먼저 고치고 구현을 맞춘다.**

---

## 1. 경계 — 이 계약이 덮는 자리

```text
사용자 → Nginx → Spring (recommend-public-api.md)
                    │
                    ├─ POST /internal/cache/lookup   ← 여기. 큐 앞. 외부 LLM을 호출하지 않는다
                    │     hit  → Redis 응답 본문 → 즉시 반환
                    │     miss → 아래로
                    └─ 큐 (queue.md) → 워커 → POST /internal/recommend (recommend-api.md)
```

| 무엇 | 어디 |
| --- | --- |
| **조회 요청·응답 HTTP 스키마** | **이 문서** |
| 임베딩 모델 · 프리픽스 · `queryNormalizerVersion` | [`embedding.md`](embedding.md) 1·2·3절 |
| `semantic_cache` 메타데이터 · 히트 조건의 버전 가드 | [`embedding.md`](embedding.md) 4절 |
| L0 Redis 키 스키마 · 응답 본문 키 | [`embedding.md`](embedding.md) 5·6절 |
| 측정 필드의 **의미** | [`embedding.md`](embedding.md) 7절. 이 문서는 **어느 필드가 응답에 실리는지**만 정한다 |
| 임계값 `T` | [`embedding.md`](embedding.md) 4절. **`0.15` 확정** (#32) |
| 내부 AI 호출(큐 뒤) | [`recommend-api.md`](recommend-api.md) |

- **호출자는 Spring의 비동기 경로다.** 요청 스레드를 반납한 뒤에 호출한다(ADR-011 · ADR-012 결정 5번).
  `get()` · `join()` · `await()`를 쓰지 않는다.
  **이 항목은 리뷰 기준이 아니라 테스트다**(#142) — `ArchitectureBoundaryTest`의
  `cacheLookupDoesNotBlockOnTheResult`가 `recommendation.cache`와 `recommendation.web`의
  바이트코드에서 검사하므로, 어기면 `./gradlew check`가 멈춘다.
  [`queue.md`](queue.md) 8절이 `dispatch/`에 건 것과 같은 조건이고, **예외는 거기 적힌
  `blocking` 기준선 하나뿐**이다.
- **이 엔드포인트는 캐시에 쓰지 않는다.** 저장 주체는 miss 경로의 AI 워커다
  ([`ARCHITECTURE.md` 5절](../ARCHITECTURE.md)). 조회는 부수효과가 없다.
- **내부 API라고 방어를 생략하지 않는다.** 3절의 길이 상한은 Spring 경계와 여기 **두 곳에서** 건다
  ([`recommend-api.md`](recommend-api.md) 1절과 같은 규칙).

## 2. 엔드포인트

| | |
| --- | --- |
| 메서드 · 경로 | `POST /internal/cache/lookup` |
| 요청·응답 타입 | `application/json` · UTF-8 |
| 인증 | **없다.** Private Subnet 안이고 추천 경로는 인증 밖이다(`S-06`, ADR-008) |
| 부수효과 | **없다.** 저장·갱신·TTL 연장을 하지 않는다. 같은 요청을 두 번 보내면 같은 판정이 두 번 나온다 |
| 타임아웃 | **호출자가 건다.** 초기값 **300ms**(잠정) → 5절 |
| 외부 호출 | **하지 않는다.** LLM도 외부 임베딩 API도 이 경로에 없다(ADR-013) |

**`GET`이 아니라 `POST`인 이유** — 질문이 본문에 실린다. 질의를 URL에 넣으면 접근 로그와
중간 캐시에 사용자 문장이 그대로 남고, 150자 상한이 경로 길이 제한과 얽힌다.

## 3. 요청 스키마

```json
{
  "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
  "query": "가족이랑 주말에 갈 만한 대전 실내 여행지"
}
```

| 필드 | 타입 | 필수 | 의미 |
| --- | --- | --- | --- |
| `correlationId` | `string` (UUID v4) | ○ | [`queue.md`](queue.md) 2절과 **같은 값.** 미스로 떨어져 큐로 갈 때 같은 ID를 그대로 쓴다. AI 서버가 새로 만들지 않는다 |
| `query` | `string` | ○ | 사용자 질문 한 문장(`S-01`). **정규화 이전의 원문**이다 — 정규화는 AI 서버 책임([`embedding.md`](embedding.md) 3절) |

**받지 않는 것** — `S-06`이 캐시의 성립 조건이라, 아래가 들어오면 캐시 키가 갈라져 `K-5`·`K-7`이 같이 깨진다.

- 사용자 식별자 · 인증 토큰 · 대화 이력 · 프로필
- `expiresAt` — 만료 판정은 큐 뒤의 일이다([`recommend-api.md`](recommend-api.md) 3절).
  조회는 짧고 유료 호출이 없어서, "아무도 받지 않을 응답에 유료 호출을 쓰지 않는다"가 여기서는 걸리지 않는다
- `topK` · 임계값 `T` · `promptVersion` 같은 판정 노브 — 전부 AI 서버가 소유한다.
  호출자가 지정하면 **같은 질문의 히트 여부가 호출자 설정의 함수**가 되고, 히트율을 회차 간에 비교할 수 없다
- 정규화된 질의 · 질의 임베딩 — 호출자가 만들면 Spring에 임베딩 모델이 들어온다(ADR-012 결정 4번)

### 길이 상한

| 키 | 값 |
| --- | --- |
| `maxQueryLength` | **150자** (공백 포함, 정규화 이전 원문 기준) |
| `minQueryLength` | **1자** (앞뒤 공백 제거 후) |
| 초과·미달 시 | `400` + `QUERY_TOO_LONG` / `INVALID_REQUEST` (6절) |

**[`recommend-api.md`](recommend-api.md) 4절과 같은 값이고, 근거는 그쪽이 소유한다.**
갈리면 같은 질문이 **캐시에서는 통과하고 생성에서는 막힌다** — 미스로 떨어진 뒤 큐 뒤에서
`400`을 받으므로, 증상이 "캐시 미스인 질문만 실패한다"로 보인다. 값을 바꿀 때는 두 문서를 같이 바꾼다.

## 4. 응답 스키마

```json
{
  "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31",
  "cacheResult": "l1-hit",
  "responseKey": "sc-9f3c1a2e6b404f2e9d552c1f0b7a8e31",
  "embeddingLatencyMs": 38,
  "lookupLatencyMs": 44,
  "cosineDistance": 0.072,
  "lookupTimedOut": false
}
```

| 필드 | 타입 | 의미 |
| --- | --- | --- |
| `correlationId` | `string` | 요청과 같은 값 |
| `cacheResult` | `enum` | `l0-hit` · `l1-hit` · `miss` — **합치지 않는다**([`embedding.md`](embedding.md) 7절) |
| `responseKey` | `string \| null` | 히트한 엔트리의 응답 본문 키. **미스면 `null`** |
| `embeddingLatencyMs` | `int \| null` | 질의 임베딩 소요 시간. **L0 히트면 `null`** — 임베딩을 만들지 않았다 |
| `lookupLatencyMs` | `int` | 요청 수신부터 응답 직전까지. AI 서버가 잰 값이다 |
| `cosineDistance` | `float \| null` | L1 조회의 top-1 거리. **미스여도 싣는다** — 임계값 `T` **재판정**의 근거다(#32가 정한 값이 캐시가 찬 뒤에도 맞는지는 이 분포로 본다) |
| `lookupTimedOut` | `bool` | AI 서버 **내부** 데드라인이 끊겼는가 → 5절 |

- **응답 본문을 여기서 돌려주지 않는다.** `responseKey`까지다. 본문은 Spring이 Redis에서
  일관된 해싱으로 가져온다([`embedding.md`](embedding.md) 6절, ADR-012 결정 2번).
  본문을 실어 보내면 **이수계획서 산출물인 클라이언트 사이드 해싱이 경로에서 사라진다.**
- **없는 값은 필드를 빼지 않고 `null`을 싣는다.** 존재 여부로 분기하면 Java와 Python의
  역직렬화 기본값이 갈려 같은 응답이 두 언어에서 다르게 읽힌다
  ([`recommend-api.md`](recommend-api.md) 5절과 같은 규칙).
- **측정 필드 이름은 [`embedding.md`](embedding.md) 7절과 같다.** 이름이 갈리면 같은 값이 회차마다
  다른 키로 쌓여 FinOps 리포트가 회차를 가로질러 집계되지 않는다.

### 값 조합

| `cacheResult` | `responseKey` | `embeddingLatencyMs` | `cosineDistance` | 언제 |
| --- | --- | --- | --- | --- |
| `l0-hit` | non-null | `null` | `null` | 정규화 질의 + 버전 가드 해시가 Redis에 있었다 |
| `l1-hit` | non-null | 값 | 값 | top-1 거리가 `T` 이하이고 버전 가드 전부 일치 |
| `miss` | `null` | 값 | 값 | L1까지 갔으나 거리 초과 · 버전 가드 불일치 |
| `miss` | `null` | 값 또는 `null` | `null` | 컬렉션이 비었다 · 내부 데드라인·조회 실패로 판정을 못 냈다(5절) |

- **히트 조건 자체는 [`embedding.md`](embedding.md) 4절이 소유한다.** 위 표는 그 판정 결과가
  응답 필드에 어떻게 나타나는지만 정한다.
- **네 행 전부 도달한다 — #140에서 L1 분기가 붙었다.** 구현 규칙은
  [`embedding.md`](embedding.md) 4절 "L1 조회 (FastAPI)"이고, 판정 순서는 **top-1을 먼저 고른 뒤
  거리와 가드를 보는 것**이다. 그래서 가드 불일치에도 `cosineDistance`가 실린다 —
  세 번째 행이 그 조합이다. 호출자(#142)는 이미 네 행을 전부 처리하고 있었으므로 Spring 쪽
  변경은 없었다.
- `cosineDistance`는 유사도가 아니라 **거리**다. 낮을수록 유사하고 히트 조건은 `distance <= T`(ADR-012).

## 5. fail-open — 실패·타임아웃·`5xx`는 전부 miss다

**캐시는 비용 절감 수단이지 가용성 경로가 아니다**(ADR-012 결정 5번). 캐시가 죽어도 서비스는 살아야 한다.

| 호출자가 받은 것 | 호출자의 처리 |
| --- | --- |
| `200` + `l0-hit` · `l1-hit` | Redis에서 본문 조회 → 응답 완료. 큐로 보내지 않는다 |
| `200` + `miss` | 큐 발행 |
| 타임아웃 · 연결 실패 · `5xx` | **miss로 흡수하고 큐 발행** |
| `400` | **miss로 흡수하고 큐 발행. 단, 계약 위반 카운터를 따로 올린다** |

- **`400`을 조용히 삼키지 않는 이유** — 길이 상한을 두 경계에서 거는 구조라(3절), 여기서 `400`이
  나온다는 것은 **두 경계의 값이 갈렸다는 신고**다. 미스로만 흡수하면 증상이 "히트율이 좀 낮다"로만
  보이고 그 사이 모든 요청이 큐와 LLM을 탄다 — 절감이 아니라 손실이다.
- **`responseKey`는 있는데 Redis 본문이 없으면 miss다.** `semantic_cache` 엔트리와 응답 본문의
  TTL이 정확히 같은 시각에 끊기지 않으므로 실제로 일어난다. **호출자가 miss로 재분류해 큐로 보내고
  별도 카운터를 올린다** — 히트로 세면 히트율이 부풀고, 실패로 끝내면 TTL 경계에서 요청이 죽는다.

### `lookupTimedOut`을 누가 채우는가

- AI 서버는 자기 **내부** 데드라인(임베딩 · Chroma 조회)이 끊겼을 때 `miss` + `lookupTimedOut: true`로
  `200`을 돌려준다. 판정을 못 낸 것이지 요청이 잘못된 게 아니다.
- **그 데드라인은 `CACHE_LOOKUP_TIMEOUT_SECONDS` 하나이고 L0와 L1이 나눠 쓴다** (#140).
  L1에는 L0가 쓰고 남은 몫만 가고, 남은 예산이 없으면 임베딩을 **시작하지 않는다.** 계층마다
  예산을 따로 주면 두 계층의 합이 위 호출자 타임아웃을 넘어, 정작 포화한 회차에서 이 필드가
  비고 호출자 쪽 기록만 남는다.
- **호출자의 HTTP 타임아웃이 먼저 끊기면 응답 본문이 없다.** 그 경우는 호출자가
  `cacheResult = miss` · `lookupTimedOut = true`로 **직접 기록한다.**
- 이 필드가 없으면 히트율 하락이 **질의 분포 탓인지 포화 탓인지 구분할 수 없다.** 포화하면
  fail-open으로 캐시가 조용히 꺼지므로([`embedding.md`](embedding.md) 7절), 낮은 부하의 히트율을
  `K-1` 구간에 환산하면 절감액이 과대 계상된다(ADR-013).

### 호출자 타임아웃 초기값

| 키 | 값 |
| --- | --- |
| `recommendation.cache.lookup.timeout` | **`300ms`** (초기값 · 잠정) |

**상한은 예산 산술로 나온다.** `Q-8` 전체 대기 예산이 `5초`이고 그중 워커 → AI 서버 HTTP가
`4초`이므로([`queue.md`](queue.md) 6절), 조회에 쓸 수 있는 몫은 **`1초` 미만**이다 —
미스일 때 이 시간이 큐 발행 앞에 그대로 더해진다.

- **불변식**: `lookup 타임아웃 < wait-timeout − ai-request-timeout`.
- **상한에 붙이지 않는 이유** — 상한까지 쓰면 미스 경로에서 `WAIT_TIMEOUT`(근거 항목이 비는 저하)이
  `AI_PATH_FAILED`보다 먼저 발동한다. [`queue.md`](queue.md) 6절이 `ai-request-timeout <
  wait-timeout`을 기동 시 강제하는 것과 **같은 종류의 역전**이다.
- **이 숫자에는 실측 근거가 없다.** `300ms`는 코드가 돌기 위한 잠정값이고 **확정은 #35**다.
  근거 없는 숫자를 확정처럼 두면 #35의 arm 비교가 그 숫자의 함수가 되므로, 회차 스냅샷에
  **적용값을 같이 남긴다**([`queue.md`](queue.md) 9절).
- 설정 키로 노출하는 구현 Issue는 **값을 [`queue.md`](queue.md) 6절 표에 같이 등록한다.**
  타임아웃 셋의 관계를 한 자리에서 봐야 위 불변식을 기동 시 막을 수 있다.
  **#142에서 등록했다** — `queue.md` 6절의 "큐 **앞**의 하위 예산" 절이고, 위 불변식은
  `config/CacheConfig`가 **기동 시 강제한다**(어기면 컨텍스트가 뜨지 않는다).
- AI 서버의 `EMBEDDING_TIMEOUT_SECONDS`(`5.0`)는 **상한 포화 시 무한 대기를 막는 안전망**이고
  이 데드라인이 아니다([`embedding.md`](embedding.md) 1절). 조회의 짧은 데드라인은 위 값이다.

## 6. 오류 응답 — 계약 위반은 `4xx`, 판정 실패는 `200` miss

**이 구분이 5절의 fail-open이 성립하는 조건이다.** 조회가 판정을 못 낸 것은 실패가 아니라 miss다.
`5xx`로 내보내면 정상적으로 동작한 fail-open이 `K-1`(에러율 <1%)에 섞인다.

| 상태 | 언제 | 본문 |
| --- | --- | --- |
| `200` | `l0-hit` · `l1-hit` · `miss` **전부.** 내부 데드라인·조회 실패로 판정을 못 낸 경우도 포함 | 4절 응답 |
| `400` | 계약 위반 — 필수 필드 누락, 타입 오류, 길이 상한 초과 | 아래 오류 본문 |
| `500` | AI 서버 자체 실패 — 기동 불량, 모델 미로드, 예상 못 한 예외 | 아래 오류 본문 |

```json
{
  "error": {
    "code": "QUERY_TOO_LONG",
    "message": "query must be 1..150 characters",
    "correlationId": "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31"
  }
}
```

| `code` | 상태 | 언제 |
| --- | --- | --- |
| `INVALID_REQUEST` | `400` | 필수 필드 누락 · 타입 오류 · 빈 `query` · `correlationId`가 UUID가 아님 |
| `QUERY_TOO_LONG` | `400` | `query`가 150자 초과(3절) |
| `INTERNAL_ERROR` | `500` | 위 어디에도 없는 실패 |

- **[`recommend-api.md`](recommend-api.md) 10절과 같은 형태다.** 두 엔드포인트가 같은 FastAPI 앱에
  있으므로 오류 본문이 갈리면 호출자가 경로별로 파싱을 나눠야 한다.
- **FastAPI 기본값 `422`를 `400`으로 매핑한다.** 핸들러 한 곳에서 위 형태로 맞춘다.
  계약 위반이 두 코드로 나뉘면 리포트의 "계약 위반 수"가 한 줄로 안 나온다.
- **`correlationId`를 오류 본문에도 싣는다.** `4xx`·`5xx`는 정상 응답 경로를 타지 않아,
  이 값이 없으면 실패한 요청만 로그 상관에서 빠진다.
- **`204`를 쓰지 않는다.** 미스는 "내용 없음"이 아니라 **판정 결과**이고 측정 필드가 실려야 한다(4절).
  본문 없이 끊으면 `cosineDistance`와 `lookupTimedOut`이 사라져 임계값 재판정과 포화 판정의 근거가 없어진다.

## 7. 비워 둔 값

| 항목 | 상태 | 어디서 정하나 |
| --- | --- | --- |
| 코사인 거리 임계값 `T` | **채워졌다 (#32)** — `0.15` | [`embedding.md`](embedding.md) 4절이 소유한다. **여기서 중복해 정하지 않는다** |
| `queryNormalizerVersion` `v1`의 규칙 | **채워졌다 (#71)** | [`embedding.md`](embedding.md) 3절이 소유한다. **여기서 중복해 정하지 않는다** |
| 호출자 HTTP 타임아웃 | **`300ms` 기입(잠정)** — 5절 | #35 실측으로 확정 |
| `NO_EVIDENCE` 응답을 캐시에 넣는가 | **채워졌다 (#141) — 넣지 않는다** | 아래 근거. `DEGRADED`를 넣지 않는 것은 ADR-007로 이미 정해져 있었다. 저장 대상은 `ANSWERED` 하나다 |
| 히트율 집계 단위(부하 수준별 분리) | [`ARCHITECTURE.md` 8절](../ARCHITECTURE.md)이 소유 | #35 |

**`NO_EVIDENCE`를 넣지 않는 근거** (#141). `DEGRADED`와 달리 장애가 아니라 정상 판정이라
같은 규칙을 그대로 적용할 수 없어서 따로 따졌다.

1. **아낄 비용이 없다.** `NO_EVIDENCE`는 검색이 근거를 못 찾아 **LLM을 부르지 않은** 응답이다
   ([`recommend-api.md`](recommend-api.md)). 캐시가 줄이는 것은 LLM 호출(`K-5`)과 큐 왕복인데,
   이 응답이 절약하는 건 큐 왕복과 검색 한 번뿐이다.
2. **넣어도 히트가 되지 않는다.** 응답 본문 값([`embedding.md`](embedding.md) 6절)에 `outcome`이 없고,
   Spring 히트 경로는 `answer == null`을 **본문 없음(`body-missing`)으로 재분류해 큐로 보낸다.**
   넣으면 히트율만 부풀고 조회 · 본문 조회 비용은 그대로 든다. 넣으려면 값 스키마에 `outcome`을
   더하고 `cacheSchemaVersion`을 올려야 하는데, 1번 때문에 그 비용을 들일 이유가 없다.
3. **새 근거를 가린다.** 행사 데이터는 일일 적재로 들어온다(`SPEC.md` `v0.18`). 오늘 "근거 없음"인
   질문이 내일 적재 뒤에 답을 가질 수 있는데, 캐시에 있으면 TTL 동안 그 답이 가려진다.

## 8. 적용 설정 지표 — `recommendation.cache.config.info`

**이 계약이 HTTP 형태만 소유한다는 원칙의 예외가 아니다.** 여기서 고정하는 것은 조회의
**노브가 무엇으로 적용됐는지를 측정 원본에 남기는 이름**이고, 히트율·거리 같은 판정 지표는
[`../ARCHITECTURE.md`](../ARCHITECTURE.md) 8절이 계속 소유한다.

| 이름 | 타입 | 의미 |
| --- | --- | --- |
| `recommendation.cache.config.info` | Gauge (값 `1`) | **기동에 적용된 `recommendation.cache.*`를 라벨로 싣는다** |

라벨은 넷이고 **문자열은 설정 키와 같다.**

| 라벨 | 설정 키 | 예시 |
| --- | --- | --- |
| `lookup-enabled` | `recommendation.cache.lookup.enabled` | `false` |
| `lookup-timeout` | `recommendation.cache.lookup.timeout` | `PT0.3S` |
| `lookup-parallelism` | `recommendation.cache.lookup.parallelism` | `16` |
| `ttl` | `recommendation.cache.ttl` | `PT24H` |

- **기동 시 1회 등록한다.** `recommendation.dispatch.config.info`([`queue.md`](queue.md) 7절) ·
  `recommendation.ai.circuit.config.info`(같은 문서 11.6)와 같은 모양이고 같은 이유다 —
  **회차 스냅샷의 입력이라 설정 파일이 아니라 측정 원본에서 확인돼야 한다**
  ([`load-test.md`](load-test.md) 7절). `env` · `configprops`를 닫아 뒀으므로(#109) 적용값을
  사후에 되짚을 수단이 이것뿐이다.
- **`lookup-enabled=false`로 돌아도 이 이름은 나온다.** 캐시 회차(#31)의 대조군이 "캐시 없이
  돈 회차"인데, 스냅샷에 그 사실이 남지 않으면 두 회차를 구분할 근거가 없다. `K-5`(LLM 호출
  절감)와 `K-3`(지연)이 그 대조 위에 서 있다.
- **`recommendation.cache.path`의 미스 카운트가 이 지표를 대신하지 않는다.** "미스가 `0`이면
  꺼진 것"은 miss 경로 쓰기(#141)가 없어 전 요청이 미스인 동안만 성립하는 **정황**이고, 그
  Issue가 닫히는 순간 "꺼 놓고 돈 회차"와 "켜 뒀는데 전부 미스였던 회차"가 원본에서 같아진다
  ([`load-test.md`](load-test.md) 2절).
- **`recommendation.dispatch.config.info`의 라벨에 얹지 않는다.** 그 라벨은 큐 노브 7개로 고정돼
  있고 캐시 키는 접두사부터 `recommendation.cache.*`로 다르다 — 한 지표에 섞으면 "이것도
  라벨에 들어가나"를 매 회차 다시 논의하게 된다.
- Prometheus 라벨 이름에 `-`를 쓸 수 없어 노출 시점에 `_`로 바뀐다
  (`lookup-enabled` -> `lookup_enabled`). 메트릭 이름의 점과 같은 종류의 변환이라 계약에는
  설정 키의 문자열을 그대로 둔다.
- **#321에서 구현했다** — `recommendation/cache/CacheConfigMetrics`가 기동 시 1회 등록하고,
  이름 문자열은 `observability/RecommendationMetricNames` 한 곳에 있다. `MetricsExposureTest`가
  켠 회차와 끈 회차 양쪽을 확인한다.
