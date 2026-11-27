# 기술 계약

**코드와 함께 바뀌는 것만** 여기 둔다. API · JSON 스키마 · DB 스키마 · 큐 메시지 포맷.

> **여기는 사람이 구현 전에 쓰는 계약이다.** 코드에서 자동으로 떨어지는 대외 문서(OpenAPI)는
> [`../generated/openapi.json`](../generated/openapi.json)에 따로 있다. 둘이 어긋나면
> **이 폴더를 먼저 고치고 구현을 맞춘다.**

- 기획 문서를 복제하지 않는다. 제품 명세는 [`../SPEC.md`](../SPEC.md)에 있다.
- 계약이 바뀌면 **같은 PR에서** 코드·테스트와 함께 갱신한다.
- 파일명은 대상별로 나눈다: `recommend-api.md`, `queue-message.md`, `db-schema.md` 등

| 파일 | 내용 | 근거 |
| --- | --- | --- |
| [`embedding.md`](embedding.md) | 임베딩 모델·차원·프리픽스·정규화, Chroma 컬렉션과 `semantic_cache` 메타데이터, L0 정확 일치 캐시 키 | [ADR-013](../../decisions/ADR-013-embedding-path-local-model.md) · [ADR-012](../../decisions/ADR-012-semantic-cache-similarity-backend.md) |
| [`queue.md`](queue.md) | `RecommendationDispatcher` 시그니처, `Command`·`Result` 필드, 백프레셔 거부 신호와 저하 사유, ack/nack·재시도·DLQ, 병렬성 설정 키, 메트릭 이름, **AI 호출 서킷 브레이커**(실패 판정·접는 위치·설정 키·메트릭 이름, 11절) | [ADR-011](../../decisions/ADR-011-servlet-async-thread-release.md) · [ADR-010](../../decisions/ADR-010-queue-broker-kafka-revised.md) · [ADR-007](../../decisions/ADR-007-degraded-response.md) |
| [`load-test.md`](load-test.md) | 부하 회차의 고정 조건 — 시나리오(캐시 off · 전 요청 miss · LLM·임베딩 스텁), arm A·B·C의 설정 키와 값, 부하 프로파일과 집계 구간, 고정 질의 세트, 회차 스냅샷 필수 항목, 판정 규칙, **#35와 #36의 입력 동일성 목록** | [ADR-011](../../decisions/ADR-011-servlet-async-thread-release.md) · [ADR-012](../../decisions/ADR-012-semantic-cache-similarity-backend.md) · [ADR-013](../../decisions/ADR-013-embedding-path-local-model.md) · [ADR-007](../../decisions/ADR-007-degraded-response.md) · [ADR-019](../../decisions/ADR-019-measurement-schedule-shift.md) |
| [`cache-lookup.md`](cache-lookup.md) | `POST /internal/cache/lookup` 요청·응답 스키마 — `cacheResult` 세 갈래와 `responseKey`, 응답에 싣는 측정 필드, **fail-open 규약(실패·타임아웃·`5xx`·`400`을 전부 miss로 흡수)**, 호출자 타임아웃 초기값과 불변식 | [ADR-012](../../decisions/ADR-012-semantic-cache-similarity-backend.md) · [ADR-013](../../decisions/ADR-013-embedding-path-local-model.md) |
| [`recommend-api.md`](recommend-api.md) | `POST /internal/recommend` 요청·응답 스키마, `Item` 필드, 질문 길이 상한(방어값), 측정 필드, **4xx 오류와 200 저하의 구분** | [ADR-006](../../decisions/ADR-006-answer-shape.md) · [ADR-007](../../decisions/ADR-007-degraded-response.md) · [ADR-004](../../decisions/ADR-004-llm-provider-routing.md) |
| [`auth-api.md`](auth-api.md) | `POST /api/auth/signup` · `login` · `GET /me` 스키마, **필터체인이 걸리는 경로 목록**, JWT 알고리즘·클레임·만료, 실패 코드, 덮지 않는 것 | [ADR-008](../../decisions/ADR-008-minimal-auth-scope.md) · [ADR-018](../../decisions/ADR-018-rdb-for-member-domain.md) |
| [`recommend-public-api.md`](recommend-public-api.md) | `POST /api/v1/recommendations` 외부 공개 스키마 — 받지 않는 입력 목록, 사용자에게 보이는 저하 표기, **내부 계약 ↔ 외부 스키마 번역표**(`meta`·`204`·`500`), `permitAll` | [ADR-006](../../decisions/ADR-006-answer-shape.md) · [ADR-007](../../decisions/ADR-007-degraded-response.md) · [ADR-008](../../decisions/ADR-008-minimal-auth-scope.md) |
| [`tour-collection.md`](tour-collection.md) | TourAPI 수집 산출물 — 원본 페이지 파일, 이어받을 지점(`checkpoint.json`), 일일 호출 장부(`quota.json`), **정상 종료 세 갈래** | [ADR-005](../../decisions/ADR-005-public-data-domain.md) · [ADR-014](../../decisions/ADR-014-on-demand-state-persistence.md) |
| [`culture-collection.md`](culture-collection.md) | 문화정보 행사 수집 산출물 — **한 실행 = 스냅샷 하나**, 조회 기간(`from`·`to`)과 촬영 시각, TourAPI와 갈린 일일 호출 장부 | [ADR-017](../../decisions/ADR-017-culture-event-join-key.md) · [ADR-005](../../decisions/ADR-005-public-data-domain.md) |
| [`refined-corpus.md`](refined-corpus.md) | 정제본 JSONL 레코드 — `Item` 최소 집합과 1:1인 필드, **`description`의 출처가 소스마다 다름**(관광지 원문 인용 · 행사 구조 필드 조합), 텍스트·시도 정규화 규칙, 탈락 사유, `K-4` 증빙 `stats.json` | [ADR-016](../../decisions/ADR-016-detail-collection-scope.md) · [ADR-017](../../decisions/ADR-017-culture-event-join-key.md) · [ADR-014](../../decisions/ADR-014-on-demand-state-persistence.md) |

> **`load-test.md`는 API 계약이 아닌데 왜 여기 있나.** 이 폴더의 기준은 "대외 스키마인가"가
> 아니라 **"둘 이상이 같은 값을 써야 하는가"**다. `queue.md` 7절이 메트릭 이름을 구현보다 먼저
> 고정한 것과 같은 성격으로, 저 문서는 **#35와 #36이 공유해야 하는 회차 조건**을 회차 실행보다
> 먼저 고정한다. 두 회차의 입력이 같았다는 근거가 실행 뒤에 만들어지면 `K-7`이 성립하지 않는다.

> **`auth-api.md`가 고정하는 핵심은 스키마가 아니라 필터체인의 적용 범위다.** 인증 경로에만
> 체인이 걸리고 추천 경로에는 걸리지 않는다는 조건이 "인증 성능은 `K-1`~`K-3`·`K-7` 어디에도
> 넣지 않는다"의 실제 조건이다 (ADR-008, `ARCHITECTURE.md` 1절).

> **`recommend-api.md`는 내부 AI 호출 계약이고, 외부 공개 스키마는 `recommend-public-api.md`다.**
> 둘을 섞지 않는다 — 저하 표기와 오류 코드가 사용자 노출 형태로 한 번 더 번역된다.
> 번역이 실제로 어디서 일어나는지는 `recommend-public-api.md` 8절에 표로 있다 (#104).
>
> **`cache-lookup.md`와 `embedding.md`는 같은 엔드포인트의 다른 층을 소유한다.** 앞이 HTTP 형태
> (요청·응답 필드, 상태 코드, fail-open, 타임아웃)이고 뒤가 데이터(모델·프리픽스·정규화 버전·
> 버전 가드·Redis 키)다. **같은 값을 두 곳에 적지 않는다** — 갈리면 유사도가 조용히 깨진다.
>
> **큐 계약과 AI 호출 계약은 구현(#27·#88)보다 먼저 썼다** — 두 구현이 같은 계약을 구현해야
> `K-7` 비교가 공정한데, 나중에 쓰면 두 번째 구현이 첫 번째 코드에 맞춰진다.
