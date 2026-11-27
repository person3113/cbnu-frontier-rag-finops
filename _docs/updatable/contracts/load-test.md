# 부하 회차 계약 — 시나리오 · arm · 원본 이름

- 근거: [ADR-011](../../decisions/ADR-011-servlet-async-thread-release.md)(스레드 반납 전/후) ·
  [ADR-012](../../decisions/ADR-012-semantic-cache-similarity-backend.md)(캐시는 큐 앞) ·
  [ADR-013](../../decisions/ADR-013-embedding-path-local-model.md)(임베딩 스텁 arm) ·
  [ADR-007](../../decisions/ADR-007-degraded-response.md)(저하는 에러가 아니다) ·
  [ADR-019](../../decisions/ADR-019-measurement-schedule-shift.md)(회차 분리) ·
  [ADR-004](../../decisions/ADR-004-llm-provider-routing.md)(LLM 실호출 금지)
- 기준 `spec-version`: `v0.15-edge-entrypoint`
- 명세: `SPEC.md` PRD 성공 기준 `K-1`~`K-3` · `K-7` · "부하 테스트는 LLM을 실제로 때리지 않는다" ·
  "측정 회차" 절
- 회차: #119(예비) · #35(1차 본 측정) · #36(2차)
- 구현: #209(시나리오 스크립트) · #210(스냅샷 스크립트) · #211(실행) · #212(판정)
- 2차 회차: #285(이 계약의 Kafka 가드 · 스윕 절차) · #286(스냅샷 Kafka 확장) · #288(기준 회차) ·
  #289(스윕) · #290(판정)
- 캐시 회차(12절): #145 — `cache_query_pool.py` · `recommendation-cache.groovy` · `cache_effect.py`
- 진단·튜닝 회차(13절): #458([ADR-044](../../decisions/ADR-044-diagnostic-tuning-rounds-contract.md)) — `diag_manifest.py` · `run-queue-round.ps1 -Diag`. 회차는 #416 · #459 · #460 · #406 · #461

> **이 문서가 회차 실행보다 먼저 있는 이유가 `K-7`이다.** `K-7`은 #35와 #36의 **차이가 큐 구현
> 때문**이라고 말하는 지표다. 두 회차의 입력이 같았다는 근거가 회차 실행 뒤에 만들어지면
> 그건 근거가 아니라 사후 설명이다.
>
> 그래서 시나리오·arm·부하 프로파일·질의 세트·원본 이름을 **스크립트가 아니라 여기서** 정한다.
> 스크립트(#209 · #210)는 이 값을 파라미터로 받기만 한다.
>
> 회차를 돌려 보니 계약이 부족한 것으로 드러나면 **계약을 먼저 고치고 스크립트를 맞춘다.**
> 반대로 하면 위 문장이 무의미해진다.

---

## 1. 이 문서가 덮는 자리

| 무엇 | 어디 |
| --- | --- |
| **시나리오 · arm · 부하 프로파일 · 질의 세트 · 원본 이름 · 판정 규칙 · 입력 동일성** | **이 문서** |
| 큐 설정 키의 의미와 기본값 | [`queue.md`](queue.md) 6절 |
| 큐 메트릭 이름 | [`queue.md`](queue.md) 7절 |
| 측정 지점 목록(무엇을 어디서 재나) | [`../ARCHITECTURE.md`](../ARCHITECTURE.md) 8절 |
| 부하가 때리는 엔드포인트 스키마 | [`recommend-public-api.md`](recommend-public-api.md) |
| LLM · 임베딩 arm 노브가 컨테이너로 넘어가는 경로 | [`../../../infra/compose/README.md`](../../../infra/compose/README.md) |
| 예산 가드레일과 부하 테스트 원칙 | [`../CONVENTIONS.md`](../CONVENTIONS.md) 1절 |
| **진단·튜닝 회차의 키 · manifest · 수집 표 · 실행 상한** | **이 문서 13절** |

**여기서 정하지 않는 것**

- **스크립트 자체** — 시나리오 스크립트는 #209, 스냅샷 스크립트는 #210이다.
- **스텁 지연의 실측값** — #207(캘리브레이션)이 냈다. 3절 표의 `1100`이 그 값이고, 어떻게 잰
  값이며 왜 평균을 골랐는지는
  [`raw/260911-llm-latency-calibration.md`](../../reports/raw/260911-llm-latency-calibration.md)에 있다.
- **`Q-8`(`wait-timeout`) 확정값의 근거** — #212(판정 리포트)가 냈다. 값(`PT5S`)은 3절 표와
  [`queue.md`](queue.md) 6절, 근거는 [`260924-load-test-1st-inmemory.md`](../../reports/260924-load-test-1st-inmemory.md) 4절이다.
- **캐시 시나리오(유사 질의 비율 0 / 25 / 50 / 75%)** — #31 · #145. **12절이 따로 정한다.** 큐 회차와
  질의 세트 · 스크립트 · 가드가 전부 다르다.
- **파티션 스윕의 실행과 판정** — 절차는 6절이 정한다(#285). 실행은 #288(2차 기준 회차) ·
  #289(스윕), 판정은 #290이다.

## 2. 시나리오 — 하나다

**#35가 도는 시나리오는 `B`(미스 혼합) 계열 하나이고, 미스 비율은 100%다.**

| 항목 | 고정값 | 왜 |
| --- | --- | --- |
| 캐시 | **끈다.** 전 요청 miss | 히트한 요청은 큐를 지나가지 않는다([`queue.md`](queue.md) 1절, ADR-012). 한 회차에 캐시와 큐를 같이 두면 `K-7`의 개선 폭이 큐 때문인지 히트율 때문인지 분리되지 않는다 |
| LLM | **스텁.** `LLM_PROVIDER=stub` | 실호출 1회 회차가 약 399,000원이라 `K-5`(30만 원)를 한 번에 넘긴다(ADR-004) |
| 임베딩 | **스텁.** `EMBEDDING_BACKEND=stub` | 미스 비율이 100%면 임베딩이 요청마다 발생한다. 2 vCPU 로컬 모델의 지속 처리량이 **48.2 QPS 실측**이라(#276) `K-1`의 125~333 TPS를 못 받치고, 그대로 두면 재려던 대상(큐)이 아니라 **임베딩 CPU를 잰 값**이 된다(ADR-013) |
| 인증 | **없다.** 로그인·토큰 발급 단계를 넣지 않는다 | 추천 API가 `permitAll`이고 인증은 측정 대상이 아니다(ADR-008) |
| 엔드포인트 | `POST /api/v1/recommendations` **하나** | 상태 없는 단일 턴 호출이다([`recommend-public-api.md`](recommend-public-api.md) 2절) |
| 경유 | 발생기 → **Nginx(앞단)** → 앱 | Nginx도 시스템의 일부다. 다만 앞단이 먼저 포화하면 그 회차는 프록시를 잰 값이므로 앞단 CPU를 같이 기록한다(7절) |

#### 임베딩 스텁은 선택이 아니라 `C` 실측이 닫은 문이다 (#276)

`SPEC.md`가 건 조건은 `h₀ ≥ 1 − C / λ`이고, `C`는 **`m7i-flex.large`에서 10분 연속 48.2 QPS**다
([`260921-embedding-instance-bench.md`](../../reports/raw/260921-embedding-instance-bench.md)).

| 유입 `λ` | 필요한 최소 히트율 `h₀` |
| --- | --- |
| 125 TPS (저하 5초) | 61.4% |
| 200 TPS (`K-3` 2초) | 75.9% |
| 333 TPS (응답 0초 상한) | 85.5% |

**이 회차의 `h₀`는 0이다**(캐시 off · 전 요청 miss). 어느 `λ`를 잡아도 상한을 통째로 넘으므로
실모델로 돌리면 큐가 아니라 임베딩 CPU를 잰 회차가 된다. ADR-013 결정 5번이 열어 둔 arm을
**쓸지 말지가 아니라 반드시 쓴다**로 확정한 것이 이 수치다.

### 시나리오 `A`(전량 캐시 히트)를 이 회차에서 뺀다

`SPEC.md` 초안은 시나리오를 `A`(전량 캐시 히트) · `B`(미스 혼합) 둘로 나눠 뒀지만,
[`../ARCHITECTURE.md`](../ARCHITECTURE.md) 8절 "큐 실험과 캐시 실험을 나눈다"가 #35를
**캐시 off로 못 박았다**(ADR-012). 둘을 한 회차에 두면 히트율이 곧 큐의 입력량이 된다.

- **`A`(캐시 히트 참조값)는 캐시 실험(#31 · #145)으로 넘긴다.** 그쪽의 축은 유사 질의 비율이다.
- **`A`는 arm 이름이 아니다.** 아래 3절의 `arm A`는 스레드 전략의 A이지 캐시 시나리오의 A가
  아니다. 이름이 겹치므로 원본 파일과 리포트에서 **시나리오 문자를 쓰지 않는다** — 8절의
  회차 키에는 스레드 arm만 들어간다.

### 이 arm은 캐시 지연 측정에 쓰지 않는다

임베딩이 스텁이므로 **캐시 조회(L1)의 실제 지연도 히트율도 이 회차에서 나오지 않는다**
(`SPEC.md` "B의 미스 비율에는 상한이 하나 더 붙는다", ADR-013). 이 회차의 수치를 FinOps
리포트의 절감액 환산에 넣지 않는다. 그 값은 #31이 낸다.

### 캐시를 끄는 노브 — `recommendation.cache.lookup.enabled=false`

**조회는 이미 추천 경로에 붙어 있다.** `RecommendationController`가 큐가 아니라
`CacheFirstRecommendationGateway`를 부르고, 그 게이트웨이가 큐 발행 **앞에** 선다
(#142, [`cache-lookup.md`](cache-lookup.md) 5절). 그래서 이 회차는 **켜진 것을 끄고 돌린다.**

| 무엇 | 값 |
| --- | --- |
| 설정 키 | `recommendation.cache.lookup.enabled` |
| 환경변수 | `RECOMMENDATION_CACHE_LOOKUP_ENABLED` |
| **이 회차 값** | **`false`** (기본값은 `true`) |
| 어디 | `apps/api/src/main/resources/application.yml` |

**이 노브는 조회만 끈다. 쓰기는 AI 서버의 `CACHE_WRITE_ENABLED`가 따로 쥐고, 큐 회차는 그것도
`false`로 둔다** (#119). 조회만 끈 첫 예비 회차에서 AI 서버가 `ANSWERED` 응답마다
`semantic_cache`(Chroma)와 Redis에 계속 썼고(`recommendation_cache_write_total{result="stored"}`
5,462건), 그 upsert가 이 회차의 병목 후보인 Chroma 부하에 그대로 섞였다. 적용값은 아직 지표에
없어(#334) 부하 후 스냅샷의 `recommendation_cache_write_total`이 0인지로 확인한다.

끄면 게이트웨이가 **조회도 계측도 건너뛰고** 곧바로 큐로 발행한다. 계측까지 건너뛰는 이유는
꺼진 회차의 큐 왕복이 `recommendation.cache.path{result="miss"}`에 섞이면 캐시 회차(#31)의
대조군이 오염되기 때문이다.

#### 전 요청이 miss인 이유는 "조회가 없어서"가 아니다

**켜 둬도 지금은 전 요청이 miss다.** 조회는 붙어 있고 AI 쪽 엔드포인트도 있지만(#71),
**miss 경로의 쓰기(#141)가 아직 없어 캐시에 채워지는 엔트리가 없다.**

이 둘을 구분해 두지 않으면 **#141이 닫히는 순간 이 절이 조용히 거짓이 된다** — "캐시 off로
돌렸다"고 적힌 회차가 실제로는 캐시가 켜진 채 우연히 전부 miss였던 회차와 구분되지 않는다.
**회차 조건은 "결과적으로 miss였다"가 아니라 위 키가 `false`로 적용됐다는 사실이고**, 그
적용값을 회차 스냅샷에 남기는 자리가 7절이다.

## 3. arm 표 — 네 arm이 무엇을 바꾸나

### AI 연산 없는 방식 비교 모드 (#473, ADR-045)

이 모드는 `SPEC.md` `v0.29-stub-ai-method-sweep`의 방식 비교(#474 · #475)에만 쓴다.
기존 LLM/임베딩 스텁 회차와 달리 Chroma 검색까지 생략한다. 제품 기본값은 바꾸지 않는다.

| 환경변수 | 기본값 | 적용 |
| --- | --- | --- |
| `AI_FIXED_DELAY_ENABLED` | `false` | `true`면 임베딩 모델 로드 · 추천 체인 생성 · 검색 · LLM · 캐시 쓰기를 생략 |
| `AI_FIXED_DELAY_MS` | `1100` | `asyncio.sleep` 대기 시간(ms), 양수만 허용. 지연 0은 비교 목적을 없애므로 거부 |

`POST /internal/recommend`는 만료된 요청을 기존대로 `204`로 버린다. 유효한 요청은
비차단 대기 뒤 고정 답변 · 고정 근거 3건 · `ANSWERED`를 반환한다. `meta.model`은
`ai-fixed-delay`, 토큰 수 · `llmLatencyMs`는 `null`, `retrievedCount` · `searchLatencyMs`는
`0`이다. 근거는 검색 결과가 아닌 fixture다. 추천 처리 시간 · 결과 수 · inflight 계측은 유지한다.
캐시 저장 설정이 켜져 있어도 저장하지 않고, 캐시 조회 엔드포인트는 외부 저장소 호출 없이
`miss`를 반환한다. Spring 캐시 조회도 회차 조건대로 끈다.

서킷은 기존 `RECOMMENDATION_AI_CIRCUIT_ENABLED=false`로 끈다. 코드나 기본값은 바꾸지 않는다.
Spring의 `recommendation_ai_circuit_config_info{enabled="false"}`가 config의 `aiCircuit`에 남는다.
LLM/임베딩 설정 지표는 선택된 설정을 그대로 표시하지만, 이 모드에서는 그 코드를 실행하지 않는다.

적용된 모드 · 지연은 기동 시 `recommendation_ai_fixed_delay_config_info`의 `enabled` ·
`latency_ms` 라벨로 남고, `round_snapshot.py`가 config의 `applied.aiFixedDelay`에 옮긴다.
manifest는 `diag_manifest.py build --ai-fixed-delay --ai-fixed-delay-ms 1100`으로 만들며,
`stub.aiFixedDelay`로 기존 스텁 회차와 구분한다. `check`는 새 manifest의 모드 · 지연을
부하 전/후 config와 대조하고, 켜진 모드에서 서킷이 꺼져 있지 않아도 거부한다.
이 필드가 없는 과거 manifest는 기존 검사 방식을 유지한다. 같은 곡선에 서로 다른 모드를 섞지 않는다.
회차 수 · 가동 시간 상한을 늘리는 일과 #474 · #475 실행은 이 구현에 포함하지 않는다.

Spring의 `AiConfig`는 JDK HttpClient를 HTTP/1.1로 만들고 별도 연결 상한을 설정하지 않는다.
HTTP/2 동시 스트림 설정은 이 경로의 조절 대상이 아니다. 실제 호스트의 연결 수용량과
Tomcat · OS 한계는 #474 스모크에서 확인한다.

**큐 구현과 스레드 전략을 같이 움직이지 않는다.** 같이 움직이면 개선이 어디서 나왔는지 분리할
수 없다([`../ARCHITECTURE.md`](../ARCHITECTURE.md) 8절, ADR-011).

| 키 | **arm A** | **arm B** | **arm C** | **arm D** |
| --- | --- | --- | --- | --- |
| 무엇을 보이나 | Thread Pool 고갈의 실물 | 증설이 어디까지 밀어내나 | 상한이 스레드에서 AI 처리량으로 옮겨갔나 | **런타임만 바꿔도 상한이 풀리나** |
| `recommendation.dispatch.impl` | `blocking` | `blocking` | `inmemory` | **`blocking`** (A와 같다) |
| `SERVER_TOMCAT_THREADS_MAX` | **`200`** | **`400`** | **`200`** | **읽히지 않는다** |
| `recommendation.dispatch.parallelism` | 해당 없음 | 해당 없음 | `3` | 해당 없음 |
| `recommendation.dispatch.capacity` | 해당 없음 | 해당 없음 | `10` | 해당 없음 |
| `recommendation.dispatch.wait-timeout` | `PT5S` | `PT5S` | `PT5S` | `PT5S` |
| `recommendation.dispatch.ai-request-timeout` | `PT4S` | `PT4S` | `PT4S` | `PT4S` |
| `recommendation.dispatch.retry` | 해당 없음 | 해당 없음 | `1` | 해당 없음 |
| `recommendation.dispatch.dlq-capacity` | 해당 없음 | 해당 없음 | `100` | 해당 없음 |
| `LLM_PROVIDER` | `stub` | `stub` | `stub` | `stub` |
| `LLM_STUB_LATENCY_MS` | **`1100`** (#207 실측) | 같은 값 | 같은 값 | 같은 값 |
| `EMBEDDING_BACKEND` | `stub` | `stub` | `stub` | `stub` |
| `EMBEDDING_MAX_CONCURRENCY` | `2` | `2` | `2` | `2` |
| `RETRIEVAL_MAX_DISTANCE` | **`2.0`** (#119) | 같은 값 | 같은 값 | 같은 값 |
| `SPRING_THREADS_VIRTUAL_ENABLED` | `false` | `false` | `false` | **`true`** |

- **`RETRIEVAL_MAX_DISTANCE=2.0`이 없으면 스텁 arm이 LLM 스텁을 한 번도 안 부른다** (#119).
  스텁 임베딩은 해시 벡터라 실제 문서와의 코사인 거리가 운영 상한(`0.38`)을 늘 넘고, 그러면
  전 요청이 검색 직후 `NO_EVIDENCE`로 끝난다. #119 스모크에서 **전 요청이 약 70ms `NO_EVIDENCE`**로
  나왔다 — 스텁 지연 `1100`을 전제로 한 아래 "arm B의 `400`" 산식도, 스레드 고갈도, 큐 포화도
  성립하지 않는 회차다. `2.0`은 코사인 거리의 최대값이라 검색이 **항상 항목 5건을 채우고**,
  해시 벡터가 결정적이라 같은 질의는 같은 근거를 받는다(입력 동일성은 유지된다). 검색 내용은
  원래 이 회차의 측정 대상이 아니다(5절).
  - **적용값은 `recommendation_retrieval_config_info{max_distance}`가 말한다**(#334). 스냅샷
    가드(7절)가 `2.0`이 아니면 부하 전에 멈춘다. 예비 회차 스크립트(`scripts/measure/preliminary_load.py`)의
    **부하 전 1건 probe는 남겨 둔다** — 거리 상한이 맞아도 `rag_documents`가 비어 있으면
    `NO_EVIDENCE`로 끝나는데, 그건 지표가 말해 주지 않는다.
  - 컨테이너로 넘기는 줄은 `infra/compose/docker-compose.yml`의 `ai.environment`에 있다.
    **기본값은 운영값 `0.38` 그대로다.**
- **`SERVER_TOMCAT_THREADS_MAX`가 arm A·B·C의 유일한 스레드 노브다.** `A`와 `C`는 이 값을
  건드리지 않고 `B`만 올린다. 실제로 무엇으로 떴는지는 설정 파일이 아니라 스냅샷의
  `tomcat.threads.config.max`가 말한다(7절).
- **arm D의 노브는 `SPRING_THREADS_VIRTUAL_ENABLED` 하나뿐이다.** `impl`은 arm A와 같은
  `blocking`이고 — **arm C 위에 얹지 않는다** — 그래야 `D vs A`가 "같은 코드, 런타임만 교체"로
  변수가 하나가 된다(ADR-031). 가상 스레드를 켜면 요청 실행기가 통째로 바뀌어
  `SERVER_TOMCAT_THREADS_MAX`는 **읽히지 않는다.** 그 자리에 값을 넣어도 무시되므로, arm D
  회차에 `400`을 같이 주면 "증설한 arm D"라는 있지도 않은 구성이 이름에 남는다.
- **자체 큐 워커는 arm D에서도 플랫폼 스레드다.** `RecommendationWorkerPool`이
  `Executors.newFixedThreadPool()`로 직접 만들어 이 설정의 영향권 밖이고, 그래서 #27이 재려는
  큐의 경합 조건이 네 arm에서 같게 남는다. 다만 arm D의 `impl`은 `blocking`이라 이 회차에는
  큐 자체가 없다.
- **"해당 없음"은 "0"이 아니다.** `blocking`에는 큐가 없어 `parallelism` · `capacity` ·
  `retry` · `dlq-capacity`를 읽는 코드가 없다(`BlockingRecommendationDispatcher`,
  [`queue.md`](queue.md) 5·9절). **값을 넣지도 말고 0으로 적지도 않는다** — 0으로 적으면
  리포트에서 "용량 0인 큐"로 읽힌다.
- **`wait-timeout`과 `ai-request-timeout`은 세 arm 공통이다.** 둘을 거는 자리가 구현체가 아니라
  Controller(`DeferredResult`)와 AI 클라이언트라서, `blocking`에서도 그대로 적용된다.
- **`blocking`에는 재시도가 없다.** 넣으면 arm A·B와 arm C의 유료 호출 수가 달라져 `K-5`가 큐
  구현이 아니라 재시도 정책을 비교하게 된다([`queue.md`](queue.md) 5절).
- **가상 스레드는 arm D에서만 켠다.** A·B·C에서 켜면 Thread Pool 고갈이라는 현상 자체가
  사라져 arm A의 비교 대상이 없어진다(ADR-011). arm D는 그 현상을 없애는 것이 목적이고,
  없어진 자리를 **`0`이 아니라 `"absent"`로 기록하는 규칙**이 7절에 있다(ADR-031).
- **arm D의 런타임은 Java 25다**(#315). JEP 491(JDK 24) 이전 런타임에서는 `synchronized`
  블로킹이 가상 스레드를 캐리어에 핀닝해, **가상 스레드가 아니라 핀닝을 재게 된다.** 실측으로
  갈린다 — 같은 프로그램이 JDK 21에서 627ms 핀닝되고 25에서 6ms다(ADR-031 "적용 결과").
  회차에서 핀닝을 확인할 때는 JFR 이벤트 **`jdk.VirtualThreadPinned`**를 쓴다
  (`jdk.tracePinnedThreads` 속성은 JDK 24에서 없어졌다).

### arm B의 `400`은 어디서 나왔나

동기 블로킹에서 정상 처리에 필요한 스레드 수는 **동시 처리 중인 요청 수**와 같고, 그 값은
VUser · think time · 응답 시간의 함수다.

```
필요 스레드 ≈ VUser × R / (think time + R)      (R = 요청 하나의 응답 시간 ≈ 스텁 지연)
            = 1000 × 1.1 / (3 + 1.1) ≈ 268      (R = 1.1초 — #207이 확정한 LLM_STUB_LATENCY_MS)
```

- **`200`(arm A)은 이 값에 못 미친다.** 그래서 arm A에서 스레드가 먼저 고갈된다 — 그게 arm A가
  보이려는 것이다.
- **`400`은 위 추정치에 약 49% 여유를 얹은 값이고 arm A의 정확히 2배다.** "증설"이 무엇을
  뜻하는지가 리포트 표에서 한 줄로 읽혀야 한다.
- **상한은 메모리가 정한다.** 스레드 스택 예약이 1 MiB이므로 400스레드는 400 MiB이고, Spring
  컨테이너 예산 2.0 GiB − heap 1.5 GiB = **0.5 GiB의 비힙 몫 안**이다
  ([`../ARCHITECTURE.md`](../ARCHITECTURE.md) 7절). `600`은 이 예산을 넘는다.
- **#207이 1.1초로 확정해 재계산 조건에 걸리지 않았다.** 조건은 `R > 2.0초`였고(그 경우 필요
  스레드가 400이라 여유가 사라진다), 실측은 그 절반이다
  ([`raw/260911-llm-latency-calibration.md`](../../reports/raw/260911-llm-latency-calibration.md)).

## 4. 부하 프로파일

**아래 값은 스크립트에 박지 않는다.** #209의 스크립트는 전부 파라미터로 받고, 회차는 이 표의
값을 넣어 실행한다. 스크립트를 고쳐서 바꾸면 #36이 "같은 스크립트를 다시 돌렸다"고 말할 수 없다.

| 항목 | 고정값 | 왜 |
| --- | --- | --- |
| VUser | **1,000** | `K-1`~`K-3`의 조건 자체다 |
| think time | **평균 3초 · 균등 2.5~3.5초(반폭 0.5초) · 결정적 수열** — 아래 식 | 평균 3초는 `SPEC.md`가 요청률 산식(`1000 / (3 + R)`)의 전제로 쓴 값이다. 바꾸면 목표 TPS 범위(125~333)가 통째로 바뀐다. 분산은 VUser가 같은 박자로 묶이는 것을 막는다(#342) |
| ramp-up | **초기 100 VUser, 30초마다 100씩 증가 → 4분 30초에 1,000 도달.** 투입된 VUser는 첫 요청 전에 `[0, 3초)` 안의 결정적 시간만큼 기다린다 | 1,000을 한 번에 던지면 첫 수십 초의 연결 폭주가 곧 측정값이 된다. 계단식이라 "몇 VUser에서 무너졌나"도 같이 읽힌다 |
| steady(유지) | **10분** | `SPEC.md`의 비용 산정이 쓴 구간이다(10분에 7만~20만 요청) |
| 총 실행 시간 | **14분 30초** | ramp-up 4분 30초 + steady 10분. cool-down은 재지 않는다 |
| **워밍업 제외** | **ramp-up 전 구간 + steady 진입 후 2분** | 아래 |
| **집계 구간** | **실행 시작 6분 30초 ~ 14분 30초의 8분** | 위 둘의 나머지 |

### think time 수열 — 난수가 아니라 식이다 (#342)

```text
think(v, n)  = 3000 − 500 + (v × 7919 + n × 104729) mod 1001      [ms]   v = 전역 VUser 번호, n = 반복 번호(0부터)
offset(v)    = (v × 619) mod 3000                                 [ms]   첫 요청 전 한 번
```

- **왜 분산이 필요한가.** think time 3초 고정 + 스텁 지연 1.1초 고정이면, 같은 순간 투입된 VUser가
  `4.1초` 주기로 **계속 같은 박자에** 요청한다. #119 예비 회차 arm A의 VUser 200에서 동시 요청이
  **0 ↔ 168**을 오갔고(평균 87), 파도 사이에 서버가 놀아 처리량이 상한보다 낮게 나왔다
  (`_docs/reports/raw/260924-ai-capacity.md` 2절). 그 값은 서버가 아니라 부하 모양을 잰 것이다.
- **평균은 정확히 3초다.** `7919` · `104729`는 소수라 주기 `1001`(= 7·11·13)과 서로소다 — 한 VUser가
  1,001번 돌면 2,500~3,500ms의 모든 값을 한 번씩 거친다. 요청률 산식은 그대로다.
- **난수를 쓰지 않는다.** 5절(질의 세트)과 같은 이유다 — 시드를 고정해도 라이브러리·런타임이 바뀌면
  수열이 바뀐다. 정수 산술이라 Groovy(nGrinder)와 Python(예비 회차)이 **같은 값을 낸다.**
  그 일치는 `scripts/measure/ngrinder/parse-check.groovy`와 `apps/ai/tests/test_preliminary_load.py`가
  같은 기대값 표로 확인한다.
- **첫 요청 시점 흩기(`offset`)는 ramp-up 계단 하나를 3초에 펼친다.** 곱수 `619`가 3000과 서로소라
  연속한 VUser 번호 100개가 서로 다른 시점을 받는다. 한 계단(30초)의 첫 3초 안이라 워밍업 제외
  구간 밖으로 나가지 않는다.
- **nGrinder의 `grinder.sleep(mean, sigma)` 변동은 끈다(sigma=0).** 그것은 정규분포 난수다.
- 스크립트 파라미터: nGrinder `thinkTimeMs=3000` · `thinkJitterMs=500` /
  `preliminary_load.py --think-ms 3000 --think-jitter-ms 500`(둘 다 기본값).

- **워밍업을 빼는 이유는 JIT와 풀 예열이다.** 기동 직후의 인터프리터 실행 구간이 평균 응답
  시간에 섞이면 `K-3`(평균 2초)이 코드가 아니라 실행 시점을 잰 값이 된다. 200 TPS에서 2분은
  약 24,000요청이라 컴파일이 끝나기에 충분하다.
- **제외는 집계에서만 한다. 부하를 멈추지 않는다.** 멈추면 큐와 커넥션이 비워져 steady 진입이
  두 번 일어난다.
- **네 arm과 두 회차가 같은 구간을 쓴다.** 한 arm만 집계 구간이 다르면 그 arm의 평균이 다른
  분포에서 나온 값이 된다.
- **arm이 하나 늘어도 이 표는 바뀌지 않는다.** arm D가 더하는 것은 위 14분 30초짜리 실행 한
  번과 그 앞뒤 스냅샷뿐이다 — 발생기 가동 기준 **약 30분, 약 17원**(시간당 34원,
  `CONVENTIONS.md` 1절).
- **스레드 고갈로 응답이 느려지면 실제 요청률은 떨어진다.** 이것은 오류가 아니라 arm A가
  보이려는 현상이다. 그래서 **달성 TPS를 목표 TPS와 나란히 원본에 적는다**(7절).

## 5. 질의 세트

| 항목 | 고정값 |
| --- | --- |
| 위치 | **`scripts/measure/queries/load-queries.txt`** — 저장소에 커밋한다 |
| 형식 | UTF-8 · 한 줄에 질의 하나 · 빈 줄과 `#` 주석 없음 |
| 크기 | **100개** |
| 길이 | 각 질의 **1~150자**([`recommend-public-api.md`](recommend-public-api.md) 4절의 상한 안) |
| 구성 | 관광지 질의 50 · 행사 질의 30 · 둘이 섞인 질의 20 |
| 선택 방식 | **VUser `i`는 인덱스 `i mod 100`부터 순차 순환한다.** 난수를 쓰지 않는다 |
| 무결성 | **파일의 SHA-256을 회차 원본에 기록한다**(7절) |

- **랜덤 생성하지 않는다.** 1차와 2차의 입력이 같아야 `K-7`이 성립한다(`SPEC.md` "시나리오 골격").
  난수 시드를 고정하는 방식도 쓰지 않는다 — 시드가 같아도 라이브러리 버전이 바뀌면 순열이 바뀐다.
- **100개인 이유.** VUser 1,000이 순환하면 질의 하나당 동시 10명이라 특정 질의의 이상치가 전체를
  좌우하지 않고, 사람이 눈으로 검수할 수 있으며 커밋해도 수 KB다.
- **도메인은 대전·충북 관광지와 문화행사다**(ADR-005 · ADR-017). 데이터에 없는 지역을 섞으면
  `NO_EVIDENCE` 비율이 질의 세트의 함수가 된다.
- **`NO_EVIDENCE`를 유도하는 질의를 일부러 넣지 않는다.** 넣어야 한다면 별도 arm이다 —
  섞으면 `outcome` 분포가 큐 설정과 무관하게 움직인다.
- **이 회차는 임베딩이 스텁이라 검색 결과의 내용이 측정 대상이 아니다.** 그래도 `outcome` 분포는
  기록한다 — **회차 간 입력 동일성의 점검 항목**이다. 같은 질의 세트로 돌린 두 회차의 분포가
  다르면 무언가 다른 것이 바뀐 것이다.
- 캐시 실험(#31)의 유사 질의 세트는 **다른 파일이다.** 같은 파일을 두 실험이 나눠 쓰면 한쪽의
  요구로 목록이 바뀔 때 다른 쪽의 회차 간 동일성이 조용히 깨진다.

## 6. `parallelism` — 두 구현의 대응축

**`parallelism`은 arm의 일부가 아니라 별도 축이다.** arm A·B·C를 고정한 뒤 이 값만 움직인다.

| | 자체 큐(`inmemory`) | Kafka |
| --- | --- | --- |
| 의미 | 워커 스레드 수 | 컨슈머 동시성. **파티션 수와 같은 값으로 맞춘다** |
| 기준 회차 값 | **`3`** | **`3`** |
| 스윕 값 | `3` → `6` → `12` | `3` → `6` → `12` |

- **기준 회차(arm A·B·C 비교)는 `3` 하나로만 돈다.** 스윕을 섞으면 스레드 arm 비교의 표가
  세 배로 불어나고, 그 표에서는 "증설이 어디까지 밀어냈나"가 안 읽힌다.
- **두 구현이 같은 키를 읽는다.** 스윕 회차의 원본 이름은 8절, 스윕을 도는 절차는 아래
  "파티션 스윕 절차"다(#285).
- **`capacity`는 대응하지 않는다.** Kafka는 로그가 디스크라 자체 큐의 bounded queue와 같은
  자리에서 백프레셔가 걸리지 않는다([`queue.md`](queue.md) 4·6절). **이 비대칭은 없앨 수 없고,
  #38 리포트가 해석 조건으로 적는다.**

### 파티션 스윕 절차 (#285)

**스윕은 자체 큐와 Kafka 양쪽을 도는 축이다.** 한쪽만 돌면 `K-7`의 곡선이 한 줄이라 비교가 안 된다.
누가 어느 점을 도는지는 아래 표가 정본이다 — #211이 스윕을 "#36과 짝을 맞춰 돌린다"로 넘겼으므로,
**자체 큐 `p6` · `p12`도 #36 쪽의 몫이다.**

| 점 | 자체 큐(`inmemory`) | Kafka | 원본 이름(8절) |
| --- | --- | --- | --- |
| `3` | **#289 새 기준선** (과거 #211 원본 보존) | **#289 새 기준선** (과거 #288 원본 보존) | `-p`를 붙이지 않는다 |
| `6` | #289 | #289 | `...-vu1000-p6` |
| `12` | #289 | #289 | `...-vu1000-p12` |

- **#289는 `3`도 다시 잰다**(2026-10-23 사용자 결정, [ADR-043](../../decisions/ADR-043-parallelism-sweep-new-baselines.md)).
  지역 검색 필터·데이터 변경 뒤 과거 `p3`를 새 `p6`·`p12`와 연결하지 않는다.
  두 구현의 여섯 점은 같은 앱 이미지·청크·시나리오로 고정하고 새 `p3`를 기준으로 한다.
  과거 #211·#288 원본은 보존하며 #290·#38에서 비교군을 분리한다.
- **고정하는 것:** arm `C` · VUser 1,000 · 질의 세트(SHA-256) · think time · `wait-timeout` ·
  `ai-request-timeout` · `retry` · 스텁 지연(`LLM_STUB_LATENCY_MS`) — 10절의 오른쪽 열 전부.
  **움직이는 값은 `parallelism` 하나**이고, Kafka에서는 파티션 수가 그 값을 따라 같이 움직인다.
- **오름차순으로만 돈다: `3` → `6` → `12`.** 파티션 수는 줄일 수 없으므로 내림차순 스윕이라는
  선택지가 없다.

**점 하나를 도는 순서**(Kafka. 자체 큐는 3·4번 중 브로커 단계만 없다):

1. **앞 점의 `after` 스냅샷을 뜬 뒤**(7절 — 종료 후 5~10분) 그 점의 인스턴스를 내린다.
2. **브로커 인스턴스를 새로 만든다.** 기존 토픽에 `--alter`로 파티션을 늘리지 않는다 —
   온디맨드라 회차마다 빈 브로커에서 시작하는 것이 정상 절차이고
   ([`ARCHITECTURE.md`](../ARCHITECTURE.md) 9절), 앞 점의 로그 세그먼트 · 오프셋이 남은 브로커는
   입력이 같지 않다.
3. **`dispatch_parallelism`을 이 점의 값으로 바꿔 두 인스턴스(앱 · 브로커)를 다시 띄운다.**
   변수 하나가 앱의 컨슈머 동시성과 브로커의 토픽 파티션 수로 같이 나간다
   ([`infra/terraform/README.md`](../../../infra/terraform/README.md)). **한 인스턴스만 새 값으로
   뜨면** 파티션과 컨슈머 수가 어긋난 채 도는데, 그 증상은 수치에만 나타난다.
4. **7절의 가드를 전부 통과시킨다.** 공통 가드와 Kafka 전용 가드 네 줄 모두 — 특히 **"실제 토픽
   파티션 수 = 이 점의 `parallelism`"**. 점이 `6`인데 가드가 `3`을 보면 앞 점의 브로커가 남아
   있다는 뜻이다.
5. 부하를 건다(4절 프로파일 그대로).
6. `after` 스냅샷 → 1번으로.

- **로컬 compose 스택에서 되돌려야 할 때**(예: `12`에서 `6`으로 다시): `down -v`로 로그 세그먼트
  볼륨까지 지우고 `RECOMMENDATION_DISPATCH_PARALLELISM=<값>`으로 다시 올린다
  ([`infra/compose/README.md`](../../../infra/compose/README.md)). `-v`가 없으면 토픽이 남아
  **두 번째 점이 이전 파티션 수로 돈다.** 본 측정은 배포 스택이라 위 2번이 이 일을 한다 —
  로컬은 가드 검증과 스크립트 확인용이다.
- **버려진 점은 같은 점을 처음부터 다시 돈다.** 가드가 막았거나 회차 중 금지 행위(아래)가 있었으면
  그 점의 브로커를 새로 만들어 다시 돈다. 앞 점의 값으로 이어 붙이지 않는다.
- **`12`에서 브로커 인스턴스(4 GiB · Kafka heap 1 GiB)가 먼저 포화할 수 있다.** 그러면 그 점은
  파티션 병렬성이 아니라 **브로커를 잰 값**이다. 앞단 · 발생기 포화와 같은 규칙으로 7절의 인스턴스
  CPU · 크레딧 원본 옆에 그 사실을 적고, 판정(#290)이 해석 조건으로 쓴다.
- **스윕 점이 전부 포화 비교일 수 있다.** 1차 기준선에서 수요(약 235건/초)가 처리율에 닿지
  않았으므로(`parallelism=3`에서 수락 2.6건/초,
  [`260924-load-test-1st-inmemory.md`](../../reports/260924-load-test-1st-inmemory.md)),
  `12`여도 닿지 않을 것으로 추정한다. 이것은 점 순서나 입력을 바꿀 사유가 아니라 판정의 해석 조건이다.

### 회차 중 금지 행위 (Kafka)

- **브로커를 재기동하지 않는다.** 재기동 구간의 요청이 `QUEUE_SATURATED`(발행 실패)와
  `WAIT_TIMEOUT`(발행은 됐으나 소비 지연) **둘로 갈려 끝나서**([`queue.md`](queue.md) 4절의 한계),
  그 회차의 저하 사유 분해를 쓸 수 없다. 재기동이 일어났으면 **그 점을 버리고** 새 브로커로
  다시 돈다. 근거: [`260915-kafka-rebalance-broker-failure.md`](../../reports/raw/260915-kafka-rebalance-broker-failure.md) 4 · 5절.
- **회차 중에 `consumer-group` · 파티션 수 · `parallelism`을 바꾸지 않는다.** 그룹이 갈리면 같은
  토픽을 두 그룹이 각자 처음부터 읽고, 파티션 수가 움직이면 리밸런스가 부하 안에서 일어난다.

## 7. 회차 스냅샷 — 무엇을 반드시 남기나

**부하 전·후 두 번 뜬다.** 스크립트는 #210이고, 여기서는 **빠지면 안 되는 항목**을 정한다.
빠뜨린 항목은 회차가 끝난 뒤엔 되짚을 수 없다 — 크레딧 잔량도 레지스트리 크기도 그 시점에만 있다.

```bash
# 부하 전 — 종료 코드 3이면 부하를 걸지 않는다
... scripts/measure/round_snapshot.py --round-key <회차키> --phase before [--mode deploy]
# 부하 후 — 종료 후 5~10분 기다린 뒤에 뜬다
... scripts/measure/round_snapshot.py --round-key <회차키> --phase after  [--mode deploy]
```

- **배포 스택에서는 수집이 인스턴스 안에서 돈다**
  ([ADR-028](../../decisions/ADR-028-round-snapshot-collection-path.md)). 앱 인스턴스에 Public IP도
  SSH도 SSM도 없고 AI 서버가 컨테이너 네트워크 안에만 있어 밖에서 두 지표에 닿을 수 없다 —
  `--mode deploy`가 S3로 요청하고 S3에서 결과를 받는다.
- **`after`는 부하 종료 직후가 아니라 5~10분 뒤에 뜬다.** CloudWatch 기본 모니터링이 5분 주기라
  마지막 구간이 아직 안 올라와 있다. 상세 모니터링(1분)은 과금 대상이라 켜지 않았다.
  두 서버의 지표는 종료 직후 값이지만 **그건 카운터라 늦게 떠도 값이 남는다** — 게이지인
  `recommendation.pending`만 "0으로 돌아오는 중"일 수 있고, 그 사실은 대기 타임아웃(`PT5S`)
  안에 정리된다.

### 프리플라이트 가드 — 통과해야 부하를 건다

| 확인 | 조건 | 안 맞으면 |
| --- | --- | --- |
| `recommendation_llm_config_info` | `provider="stub"` | **멈춘다.** 스텁인 줄 알고 돌린 실호출 회차가 약 399,000원이다(ADR-004, #175) |
| `recommendation_embedding_config_info` | `backend="stub"` | **멈춘다.** `.env`가 조용히 무시되면 재려던 대상이 아니라 임베딩 CPU를 잰 값이 된다(ADR-013, #177) |
| `tomcat.threads.config.max` | arm 표(3절)의 값. **arm D는 `-1`** | **멈춘다.** A와 C가 같은 값으로 돌았다는 증빙이 이 지표다. **arm D에서는 가드가 뒤집힌다** — `200`으로 떴으면 가상 스레드가 안 켜진 것이고, 그 회차는 arm A를 arm D 이름으로 잰 값이 된다 |
| `recommendation.pending` | 부하 전 `0` | **멈춘다.** 앞 회차의 잔여가 남아 있으면 이번 회차의 누수 판정이 성립하지 않는다 |
| `recommendation_cache_config_info` | `lookup_enabled="false"` — 네 arm 모두 | **멈춘다.** 켜진 채 돌면 캐시 off로 적힌 회차가 히트 경로를 잰다(2절) |
| `recommendation_cache_write_config_info` | `enabled="false"` — 네 arm 모두 | **멈춘다.** 조회 스위치는 쓰기를 끄지 않는다. 켜져 있으면 응답마다 upsert가 Chroma 부하에 섞인다(2절) |
| `recommendation_retrieval_config_info` | `max_distance="2.0"` — 네 arm 모두 | **멈춘다.** 운영값(`0.38`)이면 전 요청이 `NO_EVIDENCE`로 끝나 LLM 스텁을 한 번도 안 탄다(3절) |

- **위 표의 마지막 세 줄은 compose가 노브를 넘기지 않아 `.env`가 조용히 무시되던 자리다**(#119 · #334).
  세 값 모두 컨테이너 기본값이 운영값이라 **빠져도 에러 없이 다른 회차가 돈다.** arm D의
  `SPRING_THREADS_VIRTUAL_ENABLED`도 같은 종류였고, 그쪽은 `tomcat.threads.config.max`가 `-1`인지로
  잡는다. 캐시 효과 회차(12절)는 방향이 반대라 이 가드가 아니라 `cache_effect.py capture`가 본다.

### Kafka 회차 추가 가드 — `impl=kafka`일 때 위 표에 더해 통과해야 한다 (#285)

위 표의 `recommendation.pending`은 자체 큐 회차 기준이다 — **Kafka 회차는 큐가 브로커 밖에 있어
앞 회차의 잔여가 `pending`이 아니라 토픽에 남는다.** 아래 네 줄은 그 자리를 채운다.

| 확인 | 조건 | 안 맞으면 | 어디서 |
| --- | --- | --- | --- |
| `__consumer_offsets` 토픽 | **브로커 토픽 목록에 있다** | **멈춘다.** 없으면 **어떤 컨슈머 그룹도 조인하지 못한다.** 증상이 조용하다 — 발행은 정상이고 브로커 헬스도 정상이고 로그에 에러도 없어, 토픽에 레코드만 쌓인다. 부하 8분 뒤에 알면 그 회차는 없는 회차다 | 브로커의 `kafka-topics.sh --list`. 원인은 복제 계수 — 브로커 1대에 기본값 `3`이면 못 만들어진다([`queue.md`](queue.md) 10절 `offsets.topic.replication.factor`) |
| **실제** 토픽 파티션 수 | 요청 · reply · DLQ 세 토픽 **모두** `parallelism`과 같다 | **멈춘다.** 앞 점의 브로커가 남았거나 한쪽 인스턴스만 새 값으로 뜬 것이다. 그대로 돌면 이름은 `-p6`인데 값은 `p3`인 회차가 된다. 토픽 자동 생성은 꺼져 있어 파티션 1개짜리로 조용히 도는 경로는 없고, **값이 어긋난 채 도는 경로는 이것 하나다** | 브로커의 `kafka-topics.sh --describe`의 `PartitionCount`. 설정 파일이 아니라 **실제 토픽**에서 읽는다 |
| 컨슈머의 파티션 배정 | 컨슈머 그룹 `consumer-group`(과 `-reply`) 멤버가 있고 **전 파티션이 멤버에 배정돼 있다** | **멈춘다.** 위 줄을 통과했는데 이 줄이 안 맞으면 앱이 그룹에 붙지 못한 것(주소 · 그룹 이름 · 동시성 불일치)이다 | 브로커의 `kafka-consumer-groups.sh --describe` |
| `recommendation.queue.depth` · `.queue.process` | **`depth`만 오르고 `process`가 한 건도 안 찍히는 상태가 아니다** — 가드 요청 몇 건으로 `process`가 `> 0`이 되는 것을 본다 | **멈춘다.** **이 상태가 `__consumer_offsets` 누락 · 배정 실패의 조용한 증상이다.** 앞의 세 줄이 놓친 것을 마지막으로 잡는 판정 조건이고, 부하를 걸기 전에 가드 요청 몇 건으로 확인한다 | 앱 `/actuator/prometheus` |

- **유휴 브로커에서는 `depth`도 `process`도 0이라 가드 요청 없이는 이 줄을 판정할 수 없다.**
  가드 요청 몇 건이 만든 `process` 카운터는 부하 회차의 값이 아니므로, **그 값이 `before` 스냅샷에
  포함돼 있다**는 사실을 원본 옆에 적는다(부하 전·후 차이로 읽으면 상쇄된다). **#286이 이렇게
  정했다:**
  - **요청은 3건이고**(`--guard-requests`, 0이면 이 줄만 경고로 낮아진다) 질의 세트의 첫 줄을 쓴다.
    앞의 세 줄(토픽 · 파티션 · 배정)이 **통과한 뒤에만** 보낸다 — 토폴로지가 틀린 브로커에 넣어도
    얻는 게 없다.
  - **판정은 절대값이 아니라 가드 요청이 만든 증가분이다.** `process`는 누적 카운터라, 앞 회차의
    값이 남아 있으면 컨슈머가 죽어 있어도 `> 0`이 참이 된다. 요청 직전·직후의 `process`를 읽어
    그 차이가 `0`이면 멈춘다.
  - **`before`의 앱 지표는 가드 요청 뒤에 뜬 것이다.** 요청 직전·직후 값과 결과 분포(`outcome`별
    건수)는 `config` 원본의 `before.kafka.guardRequests`와 Kafka 상태 원본(8절)에 같이 남는다 —
    부하 전·후 차이로 읽는 쪽이 이 몫을 빼려면 거기서 읽는다.
- **`after`는 컨슈머 랙이 `0`이 될 때까지 기다린 뒤에 뜬다**(상한 `--kafka-lag-wait`, 기본 120초).
  오프셋 랙은 부하 중에 뜨는 것이 의미 있는데 스냅샷은 전·후 두 번이라, 부하 종료 직후의 랙이 `0`이
  아니면 **그 회차는 아직 처리 중이다.** 상한에 닿아도 멈추지 않고 `lagDrained: false`로 남긴다 —
  이미 부하가 끝났고, 그 시점의 지연·처리율 수치가 처리가 끝나기 전의 값이라는 사실을 리포트가
  해석 조건으로 쓴다. 커밋이 없는 파티션은 CLI가 랙을 `-`로 내므로(실측), 로그가 비어 있으면 `0`
  · 로그가 있으면 `logEnd`로 환산한 값을 `lagEffective`로 따로 적는다.
- **`before`는 그룹이 안정될 때까지 상한(`--kafka-settle`, 기본 60초) 안에서 다시 뜬다.** 그룹
  조회는 리밸런스 중이면 비어 보여, 한 번만 떠서 "조인 실패"로 판정하면 정상 회차를 막는다. **기다려도
  풀리지 않는 것**(`__consumer_offsets` 누락 · 파티션 수 불일치)은 기다리지 않고 바로 멈춘다.
- **세 줄이 따로 있는 이유는 서로 다른 시점의 실패이기 때문이다.** 첫 줄은 브로커가 그룹을 받을 수 있는가, 둘째는 그 브로커가 이 점의 입력인가, 셋째·넷째는 앱이 실제로 읽고 있는가다. 한 줄로 합치면 "안 됨"만 알고 어느 단계인지 모른다.
- **수집 수단은 이 계약이 정하지 않는다.** 브로커에는 SSH도 없고 SSM 셸이 들어가는 자리이므로
  ([`../../../scripts/ops/README.md`](../../../scripts/ops/README.md)) 스냅샷 스크립트의 Kafka
  확장이 정한다 — **#286이 정했다**([ADR-038](../../decisions/ADR-038-kafka-snapshot-collection-path.md)):
  브로커 인스턴스 안의 에이전트가 CLI를 돌려 S3로 보낸다. **계약이 정하는 것은 조건과 "안 맞으면
  멈춘다"까지다.** 이 가드는 `impl=kafka`인 회차 키에서만 돈다 — 다른 구현체 회차에서는 스킵하고
  실패하지 않는다(`config` 원본에 `kafka: {status: "skipped"}`가 남는다).

### 반드시 들어가는 항목

| 묶음 | 항목 | 어디서 |
| --- | --- | --- |
| **적용 설정** | `recommendation.dispatch.*` 전부(`impl` · `parallelism` · `capacity` · `wait-timeout` · `ai-request-timeout` · `retry` · `dlq-capacity`) | 앱 `/actuator/prometheus` — `recommendation.dispatch.config.info`([`queue.md`](queue.md) 7절) |
| | `tomcat.threads.config.max` | 같은 곳 |
| | **`recommendation.cache.*` 전부**(`lookup-enabled` · `lookup-timeout` · `lookup-parallelism` · `ttl`) — 이 회차의 `lookup-enabled`는 `false`(2절) | 앱 `/actuator/prometheus` — `recommendation.cache.config.info`([`cache-lookup.md`](cache-lookup.md) 8절) |
| | `recommendation_llm_config_info` · `recommendation_embedding_config_info` · `recommendation_retrieval_config_info` · `recommendation_cache_write_config_info` | AI `/internal/metrics` |
| | 질의 세트 파일의 SHA-256 | 스크립트가 계산해 적는다 |
| **큐** | `recommendation.queue.depth` · `.wait` · `.process` · `recommendation.dispatch{outcome}` · `recommendation.retry` · `recommendation.dlq` | 앱 `/actuator/prometheus` |
| **Kafka 회차 추가** | **`max.poll.records` 적용값** · `max.poll.interval.ms` — 아래 불릿 | `config/DispatchConfig`가 계산해 넣는 값. 이 계산값을 스냅샷에 적는다 |
| | **토픽별 파티션 수**(요청 · reply · DLQ) | 브로커의 `kafka-topics.sh --describe` |
| | **컨슈머 그룹 멤버와 파티션 배정**(`consumer-group` · `-reply` 둘 다) | 브로커의 `kafka-consumer-groups.sh --describe` — **`before`와 `after` 둘 다.** 회차 중에 그룹이 흔들렸는지가 `after`와의 차이로 드러난다 |
| | **브로커 인스턴스 CloudWatch** — CPU · `CPUCreditBalance` · `CPUSurplusCreditBalance`(인스턴스 묶음에 이미 있음), **그리고 이 점의 브로커가 포화했는지의 판정** | CloudWatch(`<host>`=`broker`, 8절) |
| **대기** | `recommendation.pending` · `recommendation.wait.timeout` · `recommendation.result.orphaned` | 같은 곳 |
| **저하** | `recommendation.degraded{reason}` — **사유별로 나뉘어야 한다** | 같은 곳 |
| **스레드·풀** | `tomcat.threads.busy` · `tomcat.threads.current` · `tomcat.connections.current` · `hikaricp.connections.*` | 같은 곳. **arm D는 앞의 둘과 `config.max`가 `"absent"`다**(아래) |
| **인스턴스** | CPU 사용률 · `CPUCreditBalance` · `CPUSurplusCreditBalance` — **앞단 · 앱 · 브로커 · 발생기를 나눠서** | CloudWatch |
| **부하 결과** | 목표 TPS · 달성 TPS · 평균 · 에러율 | nGrinder |
| | **p50 · p95 · p99** · `outcome` 분포 | 시나리오 스크립트의 `LATENCY_CSV` · `OUTCOME_CSV`(발생기 쪽). **nGrinder 집계에는 백분위가 없다**(평균 · 표준편차뿐, #211) |

- **`max.poll.records`는 상수가 아니라 계산값이다**(#196, [`queue.md`](queue.md) 6절 "설정 키가
  아닌 컨슈머 값 넷"). 식은 `max.poll.interval.ms ÷ (ai-request-timeout × (retry+1))`이고
  정수로 버리며 최소 `1`이다. **계약에는 식으로 적고 숫자(`300,000 ÷ 8,000 = 37`)는 회차
  스냅샷에 남긴다.** 숫자를 계약에 박으면 `ai-request-timeout`이 움직이는 날(`Q-8`
  확정이 그 값을 건드린다) 조용히 어긋난다. 이 값은 **`ai-request-timeout` · `retry`의 함수라 회차 사이에
  그 둘이 같으면 같다** — 스냅샷의 값이 두 회차에서 다르면 10절의 오른쪽 열이 움직인 것이다.
  **측정이 아니라 계산값**이라는 사실도 같이 적는다 — 적용값을 앱에서 직접 읽는 수단은 없다.
  #286이 `DispatchConfig`와 같은 식을 스크립트에 옮겨 계산하고 `origin: "computed"`라고 적는다
  (`kafka-<회차키>-*.json`의 `consumer` 절과 `config`의 `kafka.consumer`).
- **`recommendation.dispatch.*`의 적용값은 설정 파일이 아니라 측정 원본에서 확인돼야 한다**
  (#210). 그 원본이 `recommendation.dispatch.config.info`이고, **#213에서 구현했다** — 이름은
  [`queue.md`](queue.md) 7절에 고정돼 있다. `queue.md` 9절이 요구하는 "회차마다 적용된 설정을
  산출물로 남긴다"가 집행되는 자리가 여기다. **`blocking` 회차에서는 `parallelism` ·
  `capacity` · `retry` · `dlq-capacity` 라벨이 비어 있다** — 읽는 코드가 없다는 뜻이고, 3절의
  arm 표와 같이 읽는다.
- **캐시 on/off도 같은 방식으로 원본에서 확인된다.** 그 자리가
  `recommendation.cache.config.info`이고 **#321에서 구현했다** — 이름과 라벨은
  [`cache-lookup.md`](cache-lookup.md) 8절에 고정돼 있다. **`lookup-enabled=false`로 돌아도
  이름이 나온다**: 대조군 회차가 산출물에서 식별되지 않으면 `K-5`(LLM 호출 절감)와 `K-3`을
  비교할 상대가 없다. **환경변수 값을 사람이 원본에 적는 절차는 없어졌다** —
  `recommendation.cache.path{result="miss"}`가 `0`인지 보는 간접 증빙도 마찬가지다. 그 증빙은
  miss 경로 쓰기(#141)가 없어 전 요청이 미스인 동안만 성립하는 정황이었다(2절).
- **arm D의 Tomcat 스레드 지표는 `"absent"`로 적는다** (ADR-031). **지표가 사라지는 게
  아니라 `-1`로 뜬다** — 바인더는 붙어 있고 Tomcat이 "셀 풀이 없다"는 뜻의 센티넬을 넣는다
  (#316 실측, `VirtualThreadArmTest`). 그 숫자를 그대로 남기면 리포트 평균에 음수가 섞이고,
  `0`으로 바꾸면 "놀고 있었다"로 읽힌다. 치환은 스크립트(`thread_gauge`)가 하고, 대상은
  `tomcat.threads.busy` · `.current` · `.config.max` 셋이다. **`tomcat.connections.current`는
  그대로 숫자다** — 커넥션은 스레드 모델과 무관하게 세어진다.
- **크레딧 지표는 버스터블 계열에서만 나온다.** 인스턴스 타입이 내지 않으면 **"이 타입은 내지
  않는다"고 원본에 적는다.** 빈칸으로 두면 "0이었다"와 "재지 않았다"가 구분되지 않는다.
- **부하 후 `recommendation.pending`이 0으로 돌아왔는지를 확인하고 그 값을 남긴다.**
  대기 레지스트리 누수는 ADR-011이 남긴 위험이고, 0이 아니면 그 회차의 지연 수치에 누수가 섞여 있다.
- **앞단 또는 발생기가 포화했으면 그 회차는 큐를 잰 값이 아니다.** 그 사실을 원본 옆에 적는다
  ([`../ARCHITECTURE.md`](../ARCHITECTURE.md) 1절).

## 8. 원본 파일 이름

**회차 키 하나를 모든 산출물이 공유한다.**

```
회차 키 = <impl>-<arm>-vu<N>[-p<parallelism>]

  <impl>        blocking | inmemory | kafka
  <arm>         a | b | c | d
  <N>           VUser 수
  -p<...>       parallelism이 arm 기준값(3)과 다를 때만 붙인다 (파티션·워커 스윕 회차)
```

| 무엇 | 이름 |
| --- | --- |
| 부하 결과 | `_docs/reports/raw/<YYMMDD>-queue-<회차키>.csv` |
| 앱 메트릭 | `_docs/reports/raw/<YYMMDD>-metrics-api-<회차키>-{before,after}.txt` |
| AI 메트릭 | `_docs/reports/raw/<YYMMDD>-metrics-ai-<회차키>-{before,after}.txt` |
| Kafka 상태 | `_docs/reports/raw/<YYMMDD>-kafka-<회차키>-{before,after}.json` — **`impl=kafka` 회차에만 생긴다** (#286). 토픽별 파티션 수 · 리더 · ISR, 컨슈머 그룹별 멤버 · 배정 · 오프셋 랙, 컨슈머 값 넷(계산값), 가드 요청 결과, 안정화 대기 기록, 브로커 CLI 원문(`raw`) |
| CloudWatch | `_docs/reports/raw/<YYMMDD>-cloudwatch-<host>-<회차키>.json` (`<host>` = `edge` \| `app` \| `ai` \| `broker` \| `obs` \| `gen-controller` \| `gen-agent`) |
| 적용 설정 | `_docs/reports/raw/<YYMMDD>-config-<회차키>.json` |
| nGrinder 요청 · 요약 | `_docs/reports/raw/<YYMMDD>-ngrinder-<회차키>.json` — 테스트 생성 본문 + 최종 결과 (#211) |
| 발생기 분류 | `_docs/reports/raw/<YYMMDD>-outcome-<회차키>.csv` — `bucket_epoch_sec,label,count` |
| 발생기 지연 분포 | `_docs/reports/raw/<YYMMDD>-latency-<회차키>.csv` — `bucket_epoch_sec,label,le_ms,count` (#211) |
| 스크립트 · 입력 확인 | `_docs/reports/raw/<YYMMDD>-runparam-<회차키>.txt` — 스크립트 리비전 · `param` · 로컬 해시 |

```
261101-queue-blocking-a-vu1000.csv          # 1차, arm A
261101-queue-blocking-d-vu1000.csv          # 1차, arm D — impl은 A와 같고 arm 토큰만 다르다
261101-metrics-api-inmemory-c-vu1000-before.txt
261208-queue-kafka-c-vu1000.csv             # 2차 기준 회차
261208-queue-kafka-c-vu1000-p6.csv          # 2차 파티션 스윕
```

- `<YYMMDD>`는 **측정한 날**이다. 파일을 정리한 날이 아니다.
- **같은 날 같은 회차 키를 다시 돌면 접두사가 `<YYMMDD>-2`, `-3` ...이 된다**(#361). 앞 회차의 커밋된
  원본을 덮지 않기 위해서다. 회차 스크립트(`run-queue-round.ps1` · `run-cache-round.ps1`)가 시작할 때
  한 번 골라 그 실행의 원본 전부와 `<접두사>-ai-capacity-<label>/`에 같은 값을 쓴다 — 자정을 넘겨도
  한 실행의 이름이 갈리지 않는다. 12절 캐시 회차도 같은 규칙이다.
- **arm 토큰이 이름에 있어야 한다.** #35 · #36 본문의 예시 이름(`261101-queue-inmemory-vu1000.csv`)에는
  arm이 없는데, 한 회차에 A·B·C·D를 돌리므로 그 이름으로는 네 파일이 겹친다.
  **arm A와 D는 `impl`까지 같아서**(둘 다 `blocking`) arm 토큰이 없으면 아예 구분되지 않는다.
  **이 문서의 규칙이 정본이다.**
- 상위 규칙(`YYMMDD-<대상>-<조건>.<확장자>`)은 [`../../reports/README.md`](../../reports/README.md)에 있다.
  위 이름은 그 규칙의 `<조건>` 자리를 회차 키로 채운 것이다.

## 9. 판정 규칙

### 무엇이 에러인가

| 무엇 | 에러인가 | 왜 |
| --- | --- | --- |
| HTTP `4xx` · `5xx` | **에러** | 서버가 응답을 만들지 못했거나 요청을 거부했다 |
| 연결 실패 · 읽기 타임아웃(발생기 쪽) | **에러** | 같다 |
| `200` + `outcome=DEGRADED` | **에러가 아니다** | 저하는 답변만 포기하고 근거를 내보낸 것이다. 에러로 세면 **장애 격리가 동작한 사실이 지표상 실패로 집계된다**(ADR-007) |
| `200` + `outcome=NO_EVIDENCE` | **에러가 아니다** | 검색은 했는데 근거가 없었던 것이다(`S-03`) |
| `200` + `outcome=ANSWERED` | **에러가 아니다** | |

- **저하 응답률은 에러율과 별도로, 사유별로 따로 보고한다** — `QUEUE_SATURATED` ·
  `WAIT_TIMEOUT` · `AI_PATH_FAILED`. 합치면 #37이 "큐에서 막힌 것"과 "AI가 실패한 것"을
  같은 줄에 세운다([`queue.md`](queue.md) 4절).
- **발생기가 `200`의 본문을 파싱해 `outcome`을 분류해야 한다.** HTTP 코드만 보면 위 세 줄이
  전부 성공으로 뭉친다(#209).

### 계산식

| 값 | 계산 |
| --- | --- |
| 에러율 | `집계 구간의 에러 응답 수 / 집계 구간에 완료된 요청 수` |
| 평균 응답 시간 | `집계 구간에 완료된 요청의 응답 시간 평균` — **에러 응답은 분자·분모에서 뺀다** |
| 달성 TPS | `집계 구간에 완료된 요청 수 / 집계 구간 길이(480초)` |
| 저하 응답률 | `사유별 저하 응답 수 / 집계 구간에 완료된 요청 수` — **사유마다 따로** |

- **집계 구간은 4절이 정한 8분이다.** ramp-up과 워밍업 구간의 요청은 분자·분모 모두에서 뺀다.
- **`WAIT_TIMEOUT`으로 끝난 요청의 응답 시간은 `wait-timeout` 값에 고정된다.** 평균에 그대로
  들어가면 평균이 저하 응답률의 함수가 되므로, **평균은 저하를 포함한 값과 제외한 값 둘 다
  보고한다.** 어느 쪽 하나만 적으면 `K-3` 달성 여부를 조작할 수 있다.
- 목표: **에러율 < 1% · 평균 응답 < 2초 · VUser 1,000 유지**(`SPEC.md` 성공 기준 `K-1`~`K-3`).

**`K-1` · `K-2` · `K-3`의 번호는 이수계획서를 따른다**(#212) — `K-1` VUser 1,000 유지 ·
`K-2` 에러율 1% 미만 · `K-3` 평균 응답 2초 이내. 번호의 원본은 `SPEC.md` 성공 기준 표다.

- **`K-3`은 저하를 뺀 평균으로 판정하고, 포함한 평균을 같이 적는다**(#212). 저하 응답은 답변이
  없고 `QUEUE_SATURATED`는 약 50ms 만에 돌아온다 — 포함한 평균으로 판정하면 **요청을 많이
  거절할수록 `K-3`이 좋아진다.** 1차 본 측정의 arm C가 그 예다(포함 41ms · 제외 약 4.8초 ·
  저하 99.2%).

**원본이 부족할 때의 판정 표시 (#290):** nGrinder 2초 CSV의 480초 전수와 발생기 30초
분류 버킷의 선택 범위는 같지 않다. 종료 덤프가 누락되기도 한다. 분류 비율·지연에는 선택된
표본 수를 붙이고, 서버 전후 차이는 회차 전체 통계로 따로 적는다. 비저하 응답이 0건이면
평균은 0이 아니라 산출 불가다. 히스토그램 평균은 칸의 하한·상한으로 보고하며,
표본 범위가 다르거나 그 범위가 목표를 가로지르면 정확한 전수 KPI 달성을 주장하지 않는다.
과거 #288은 6/10 프로세스분이고 #428 수정이 이를 복원하지 않는다.
근거는 [2차 판정 3·4절](../../reports/261024-load-test-2nd-kafka.md#3-집계-구간과-수집-범위),
후속 수집 보완은 #450이다. KPI 목표와 집계 구간은 그대로다.

### 후속 회차의 정확한 분류 집계 (`completion-second-v1`, #450)

큐 발생기는 완료 시각의 epoch 초별로 사유별 `count`와 `latency_sum_ns`를 남긴다.
지연은 단조 시계로 잰 HTTP 호출 시작부터 분류 완료까지이며 히스토그램 근삿값이 아니다.
집계는 기존 판정과 같은 `[floor(startTime/1000)+390, floor(startTime/1000)+870)`다.
밀리초 startTime을 초로 내리는 기존 경계는 유지하고, 30초 버킷 선택 오차를 없앤다.
질의 본문·응답 본문·개인정보는 추가하지 않는다.

- `EXACT_META v1,<runKey>,<agent>,<process>`와
  `EXACT_CSV <completed_epoch_sec>,<label>,<count>,<latency_sum_ns>`를 누적 덤프에 넣는다.
  기록과 복사는 같은 잠금으로 count/sum을 함께 처리하고, 주기·최종 덤프는 직렬화한다.
  **#466 이후 초별 전수 덤프는 워커 `@BeforeProcess` 시작에서 단조 시계로 810초가 지난
  주기 덤프와 `final`에만 넣는다.** 30초마다 큰 누적 전수 덤프를 반복해 1MB 워커 로그가
  회전하는 것을 줄인다. 30초 분류·히스토그램 덤프는 계속 남기며 형식은 그대로다.
  짧은 회차도 `final`에는 전수를 남긴다. 810초 전에 워커가 죽으면 초별 전수 원본은 없고,
  `final`이 없으면 늦은 주기 덤프가 있어도 `sample`이다. 누락을 전수로 승격하지 않는다.
- `fetch`는 끝 표시까지 온전한 덤프를 `<날짜>-exact-<회차키>.json`에 보존한다.
  `summarize`는 프로세스별 최신 덤프 하나만 골라 중복 다운로드를 제거한다.
- 예상 agent/process ID 전부의 `final`과 Controller `tests+errors` 합계가 맞아야
  `coverage=census`다. 누락·충돌·알 수 없는 분류·합계 불일치는 사유를 표시하고
  `sample`로 내린다. 종료 덤프가 없으면 구간 표본도 보수적으로 전수 판정을 하지 않는다.
- 사유별 건수와 나노초 합, 저하 포함 평균과 제외 평균을 전체/집계 구간으로 나눈다.
  `K-3` 분자·분모는 `ANSWERED`와 `NO_EVIDENCE`만 포함한다. 에러·저하·미분류는 제외한다.
  정상 응답 0건은 평균 `null`이며, 표본 또는 평균 미산출이면 KPI 비교도 `null`이다.
- 기존 `outcome`·`latency` 필드는 여전히 **30초 버킷 표본**이다. 정확한 평균은 새 `exact`
  필드만 사용한다. 새 원본이 없는 과거 회차는 `legacy`와 경계/지연 합 부족 사유를 표시한다.
  #428 전후의 과거 회차를 소급 복원하거나 새 수집 버전과 같은 조건으로 취급하지 않는다.

수집 변경 후 최초 회차에는 스크립트 리비전과 수집 버전을 함께 기록한다.
재측정 범위·비용·호출 상한은 실행 전에 별도로 확정한다. 이 변경 자체는 부하 실행을 허가하지 않는다.
**#466의 로그 출력 변경은 #459·#460 완료 후 다음 manifest부터 적용한다.** 과거 manifest의
`scriptSha256`과 측정 원본은 수정하지 않으며, 새 해시로 manifest를 만들고 기존 비교군과 분리한다.

## 10. 입력 동일성 — #36이 무엇을 바꿔도 되나

**#289 새 비교군은 ADR-043을 따른다.** 아래 동일성 조건은 여섯 점 내부에 적용한다.
과거 #211·#288과는 지역 필터·검색 데이터·이미지가 다를 수 있어 직접 이어 붙이지 않는다.
앱 커밋 태그와 이미지 digest, 적재 청크 SHA-256을 남기고 회차마다 같은 청크를 새로 적재한다.

**과거 두 기준 회차끼리도 직접 `K-7` 귀속에 쓰지 않는다 (#290).** 실제 `jvm_info`는
#211의 `25.0.4+7-LTS`와 #288의 `25.0.4.1+1-LTS`로 다르고, 코퍼스는 20,408청크와
25,905청크다. #289 새 여섯 점은 별도 비교군으로 사용한다.
입력별 증거와 남은 한계는 [2차 판정 2절](../../reports/261024-load-test-2nd-kafka.md#2-입력-동일성-검증)에 있다.

**`K-7`은 두 회차의 차이가 큐 구현 때문이라고 말하는 지표다.** 아래 오른쪽 열이 하나라도
움직이면 그 말을 할 수 없다.

| 바꿔도 되는 것 | **절대 바꾸면 안 되는 것** |
| --- | --- |
| `recommendation.dispatch.impl` (`inmemory` → `kafka`) | 질의 세트 파일 — 내용 · 순서 · 개수 (SHA-256이 같아야 한다) |
| `parallelism` (파티션 수와 같은 값. 6절) | VUser 1,000 · think time 수열(평균 3초 · 반폭 0.5초 · 4절의 식) · 첫 요청 흩기 · ramp-up 곡선 · steady 10분 · 워밍업 제외 규칙 |
| Kafka 전용 설정 — 토픽 이름 · 파티션 수 · 브로커 heap | `SERVER_TOMCAT_THREADS_MAX` (arm별 값) · `SPRING_THREADS_VIRTUAL_ENABLED`(2차는 arm C 고정이라 `false`) |
| 브로커 인스턴스의 존재 (11월 구성에 이미 있다) | `wait-timeout` · `ai-request-timeout` · `retry` |
| 실행 날짜 · 인스턴스 ID · 원본 파일의 날짜 접두사 | `LLM_PROVIDER=stub` · `LLM_STUB_LATENCY_MS` |
| | `EMBEDDING_BACKEND=stub` · `EMBEDDING_MAX_CONCURRENCY` · `RETRIEVAL_MAX_DISTANCE=2.0` |
| | `recommendation.cache.lookup.enabled=false` · `CACHE_WRITE_ENABLED=false` (캐시 off · 전 요청 miss) |
| | 엔드포인트 · 요청 본문 스키마 |
| | 앱 인스턴스 타입 · JVM 버전 · heap 상한 |
| | nGrinder 시나리오 스크립트 (**고치지 않고 파라미터만 바꾼다**) |
| | **시계열 관측 스택(Prometheus · Grafana · `obs` 인스턴스)과 앱 · AI 코드의 계측 추가는 판정 회차에 없다** — 1차 · 2차 모두 같은 상태로 돈다 ([ADR-039](../../decisions/ADR-039-timeseries-observability-outside-in-diagnostic-rounds.md), #405). 켠 회차는 진단 회차이고 `K-*` 증빙으로 인용하지 않는다 |

- **시나리오 스크립트는 #428에서 한 번 고쳤다 — 로그 출력만 바뀌었다.** 응답이 5~6초인 회차에서
  Controller가 워커를 `@AfterProcess` 전에 내려 발생기 분류 원본이 일부 프로세스분만 남았다(#288).
  그래서 별도 데몬 스레드가 버킷마다 누적 스냅샷을 찍게 했다. 요청 · 질의 순서 · think time 수열 ·
  첫 요청 흩기는 VUser 스레드의 코드 그대로라 **부하 패턴은 같다.** 스크립트 SHA-256은 1차
  (`7764c9…`)와 다르다(#428 이후 `a4d8f8…`). #288(`kafka-c-vu1000`)은 고치기 전 리비전으로 돌았고,
  #289 스윕부터 고친 리비전이다. 분류 원본을 받는 법은 `scripts/measure/ngrinder/README.md` 5절.
- **`capacity` · `dlq-capacity`는 자체 큐 전용이라 2차에 대응 항목이 없다.** "바꾼 것"이 아니라
  "대응하지 않는 것"이고, 그 비대칭은 #38 리포트의 해석 조건이다(6절).
- **`LLM_STUB_LATENCY_MS`를 회차 사이에 다시 캘리브레이션하지 않는다.** 두 회차의 AI 처리량이
  달라지면 큐 앞의 입력 자체가 달라진다. #207이 낸 `1100`을 12월까지 그대로 쓴다.
- **리밸런스 비대칭은 입력이 아니라 해석 조건이다**(#196, #285). 자체 큐는 단일 JVM이라 **리밸런스
  자체가 없고**, Kafka는 컨슈머가 그룹에서 빠지거나 `max.poll.interval.ms`를 넘기면 일어난다.
  이 차이는 두 회차의 입력을 다르게 만든 것이 아니라 **구현이 치르는 값**이라 10절 표의 어느 열도
  움직이지 않고, `capacity` 비대칭과 같이 #38 리포트가 `K-7`의 비대칭 지불 항목으로 적는다.
  읽는 법:
  - **유료 호출은 두 배가 되지 않는다.** 이탈 판정(`session.timeout.ms` 45초)이 대기 예산(5초)보다
    훨씬 길어, 재전달 시점에는 이미 만료돼 만료 가드가 AI 호출을 막는다. `K-5`는 안전하다.
  - **중복 처리는 일어난다.** 커밋 전에 빠진 배치는 다른 컨슈머가 다시 받는다(at-least-once).
    자체 큐에는 없는 일이라 Kafka 쪽 처리량 · `queue.process` 분포에 남는다.
  - **이 가정은 추론이다.** 위 두 문장은 두 값의 관계에서 나온 것이고 실제 프로세스 급사나 부하 중
    리밸런스를 관찰한 것이 아니다([원본](../../reports/raw/260915-kafka-rebalance-broker-failure.md)
    3 · 8절). 2차 회차가 처음 보는 자리다.
  - **회차 중 리밸런스가 났는지는 `after` 스냅샷의 그룹 멤버 · 배정으로 본다**(7절). 났으면 그 사실을
    원본 옆에 적고, 위 "회차 중 금지 행위"에 걸린 것이 아닌 한 회차를 버리지는 않는다 — 그 자체가
    Kafka가 치르는 값이기 때문이다. 브로커 재기동이 만든 `QUEUE_SATURATED`/`WAIT_TIMEOUT`
    혼합은 별개이고 6절이 버리라고 한다.
- **arm C가 1차 기준선이다.** `K-7`이 비교하는 것은 `inmemory`의 arm C와 `kafka`의 같은 구성이다.
  arm A·B는 스레드 비교이고 2차에서 다시 돌리지 않는다.

## 11. 비워 둔 값

| 항목 | 상태 | 어디서 채우나 |
| --- | --- | --- |
| `wait-timeout`(`Q-8`) · `ai-request-timeout` | **`PT5S` · `PT4S` 확정** — #212. 정상 경로에서 5초를 넘긴 요청 0건이고 1차 회차가 이 값으로 돌았다 | 해당 없음. 근거는 [`260924-load-test-1st-inmemory.md`](../../reports/260924-load-test-1st-inmemory.md) 4절 · `spec-version` `v0.24-wait-timeout-confirmed` |
| 파티션 스윕 절차 · Kafka 프리플라이트 가드 | **확정** — #285. 절차와 점별 소유는 6절, 가드 네 줄과 `max.poll.records` 규칙은 7절, 리밸런스 비대칭은 10절 | 해당 없음. **수집 수단 · 가드 요청 절차는 #286이 정했다**([ADR-038](../../decisions/ADR-038-kafka-snapshot-collection-path.md), 7절). 실행은 #288 · #289, 판정은 #290 |
| `parallelism` · `capacity` | **`3` · `10` 유지(잠정)** — #128. #212 실측: 수락 처리율 2.6건/초 · 수락 요청 평균 약 4.8초 · 저하 99.2%로 `K-3` 미달. 두 식(`parallelism / R` · `capacity × R / parallelism`)이 실측과 맞았다 | **#39**(튜닝). `K-7` 1차 기준선의 조건이라 #212는 바꾸지 않았다 — 바꾸면 #36의 비교 대상이 사라진다 |
| 캐시를 끄는 설정 키 | **`recommendation.cache.lookup.enabled` 확정** — #142가 조회와 같이 만들었다 | 해당 없음. 회차 값(`false`)과 환경변수 이름은 2절 |
| 캐시 on/off의 `config.info` 지표 | **구현됨** — #321. `recommendation.cache.config.info`이고 이름·라벨은 [`cache-lookup.md`](cache-lookup.md) 8절이 소유한다 | 해당 없음. #210이 이 지표를 읽는다 |
| `recommendation.dispatch.config.info` | **구현됨** — #213 | 해당 없음. #210이 이 지표를 읽는다 |
| arm B의 `SERVER_TOMCAT_THREADS_MAX` | **`400` 확정** — #207이 `R = 1.1초`를 냈고 재계산 조건(`R > 2.0초`)에 걸리지 않았다 | 해당 없음 |
| `K-1` · `K-2` · `K-3`의 번호별 분해 | **확정** — #212. 이수계획서 번호를 따르고 `K-3`은 저하 제외 평균으로 판정한다(9절) | 해당 없음 |
| 캐시 회차 사이 캐시 초기화 (배포 스택) | **확정** — #145. S3 `reset-request` 표식을 AI 인스턴스의 hold 에이전트가 받아 AI 컨테이너 안에서 `invalidate_all()`을 부른다(12절 "회차 사이") | 해당 없음 |

## 12. 캐시 효과 회차 (#145)

**큐 회차와 같은 발생기 인스턴스에 붙여 도는 별도 시나리오다.** 캐시를 켠 채 큐를 비교하면
캐시 효과가 큐 성능으로 읽히므로(2절, ADR-012), 캐시 효과는 이 회차에서만 잰다.

### 무엇이 큐 회차와 다른가

| 항목 | 큐 회차 (2절) | **캐시 회차** |
| --- | --- | --- |
| 캐시 | 끈다 | **켠다** (`recommendation.cache.lookup.enabled=true`) |
| LLM | 스텁 | **스텁** — 같다(ADR-004) |
| 임베딩 | 스텁 | **로컬 모델.** L1 히트와 조회 지연이 여기서 나온다. 단 `-embstub` arm은 스텁 |
| 스크립트 | `recommendation-load.groovy` | **`recommendation-cache.groovy`** — 큐 회차 스크립트의 SHA를 건드리지 않으려고 파일을 나눴다 |
| 질의 세트 | `load-queries.txt` 100개 순환 | **유사 세트 + 고유 풀** (아래) |
| 스냅샷 · 가드 | `round_snapshot.py` | **`cache_effect.py capture`** — 가드 방향이 반대다(임베딩 `local` · 캐시 on이어야 통과) |

- **캐시 시나리오 스크립트도 #431에서 로그 출력만 고쳤다** — 10절의 #428과 같은 이유 · 같은 방식이다
  (데몬 스레드가 버킷마다 누적 스냅샷을 찍는다). 요청 배정 · think time 수열 · 첫 요청 흩기는 그대로라
  **부하 패턴은 같다.** 스크립트 SHA-256은 `d71f24…`(#145 회차들)에서 `53e158…`로 바뀌었다.
  #145 회차 원본은 고치기 전 리비전이다 — 그 회차들은 응답이 짧아 원본이 빠지지 않았다.

### 질의 세트 — 두 파일

| 파일 | 내용 | 어디서 왔나 |
| --- | --- | --- |
| `queries/cache-similar.tsv` | `l0` 원문 24 + `l1` 변형 15 | #32의 의도 묶음. 변형은 **`T = 0.15`에서 top-1이 자기 의도인 것만** 남겼다(34개 중 15) |
| `queries/cache-unique-pool.txt` | 고유 질의 11,812 | 정제 코퍼스의 장소·행사 이름. **서로 · 유사 세트와 코사인 거리 0.20 밖**인 것만 남겼다 |

- **유사 질의 비율이 0%여도 성립하려면 미스 몫이 "한 번도 캐시에 없던 질의"여야 한다.** 고정
  목록을 순환하면 두 바퀴째부터 전부 L0 히트다. 그래서 미스 몫은 풀에서 **한 번씩만** 꺼낸다.
- **풀을 조합형으로 만들지 않은 이유** — 지역 × 주제 × 수식어 11,520건 중 거리 0.20 밖에
  남은 것이 411건뿐이었다. 한 단어만 다른 질의는 이 모델에서 서로 가깝다.
  원본: [`260923-cache-query-pool.md`](../../reports/raw/260923-cache-query-pool.md).
- **풀이 서로 멀다는 것이 오히트 판정의 전제다.** 풀 질의는 미스로 떨어져 `semantic_cache`에
  심기므로, 서버의 `l1-hit`이 발생기가 보낸 `l1` 몫보다 많으면 그 초과분은 설계에 없는 히트다
  (`misHitLowerBound`). 공개 응답에 캐시 결과가 없어 요청 단위로는 못 센다 — 이 값은 하한이다.
- 두 파일도 무결성은 SHA-256으로 본다. 스크립트가 기동 로그 `RUN_PARAM`에 찍는다.

### 요청 배정 — 난수를 쓰지 않는다

- VUser `g`의 `n`번째 요청은 `floor((n+g+1)·p) > floor((n+g)·p)`이면 유사 몫이다(`p` = 비율).
  어느 구간을 잘라도 비율이 `p`에 붙는다.
- 유사 몫은 `cache-similar.tsv`를 `g mod 39`부터 순환한다. `l0` · `l1`이 섞여 나간다.
- 미스 몫은 풀의 `poolOffset + g + vusersTotal · m`번째를 쓴다(`m` = 그 VUser의 미스 수).
  **풀이 바닥나면 그 VUser를 멈추고 `POOL_EXHAUSTED`를 센다.**
- **`recyclePool=true`는 `-embstub` arm에서만 허용한다.** 스텁 벡터는 글자 해시라 풀 질의 뒤에
  바퀴 번호를 붙여도 미스가 된다. 실제 모델에서는 그 둘이 L1 히트라 오히트를 만든다.

### 회차 키와 원본 이름

```
회차 키 = cache-s<p>-vu<N>[-embstub]

  <p>        0 | 25 | 50 | 75     유사 질의 비율(%)
  <N>        VUser 수 — 부하 수준 축이다
  -embstub   임베딩만 스텁으로 바꾼 arm. 캐시 지연 측정에 쓰지 않는다(2절)
```

| 무엇 | 이름 |
| --- | --- |
| 앱 · AI 메트릭 | `<YYMMDD>-metrics-{api,ai}-<회차키>-{before,after}.txt` — 8절과 같은 모양 |
| 발생기 분류 | `<YYMMDD>-outcome-<회차키>.csv` — 로그의 `OUTCOME_CSV` 줄. 라벨이 `<보낸 몫>:<분류>`다 |
| 발생기 지연 | `<YYMMDD>-latency-<회차키>.csv` — 로그의 `LATENCY_CSV` 줄 |
| 회차 수치 | `<YYMMDD>-cache-effect-<회차키>.json` — `cache_effect.py report`가 쓴다 |

### 풀 크기가 회차 길이를 정한다

미스 몫이 풀을 한 번씩만 쓰므로 **`(1 − p) × λ × 지속시간 ≤ 풀 크기 − poolOffset`** 이어야 한다.
여기에 `semantic_cache` 상한(10,000, FIFO 축출)이 하나 더 걸린다 — 한 회차의 미스 저장이
만 건 가까이 쌓이면 **먼저 심은 원문(`l0`)부터 밀려나** 히트율이 설계보다 낮아진다. 그 값은
`evictedByCapacity`로 같이 남는다.

| 부하 수준 (예) | `λ` (think 3초) | `p = 0`에서 풀이 버티는 시간 |
| --- | --- | --- |
| VUser 30 | 약 10 TPS | 약 19분 |
| VUser 75 | 약 24 TPS | 약 8분 |
| VUser 150 | 약 45 TPS | 약 4분 |

- **로컬 모델 arm의 부하 상한은 `C`(48.2 QPS, #276)가 정한다.** 미스 몫 × `λ`가 `C`를 넘으면
  조회가 포화해 fail-open으로 캐시가 스스로 꺼진다 — 그 구간이 바로 "부하 수준별 히트율"이
  보여야 할 현상이고, `lookupTimedOut` 비율이 그 증거다.
  **실측(#145)은 이 식보다 훨씬 일찍 포화했다** — 미스 한 건이 임베딩을 최대 3번(조회 · 검색 · 저장) 부르고,
  AI 인스턴스(`c7i-flex.large`)의 실효 임베딩 처리량이 약 30회/초라 VU 75(λ ≈ 13~22)에서 이미 조회
  타임아웃이 났다. 실효 조건은 `h₀ ≥ 1 − C_eff ÷ (k · λ)`(`k` ≈ 3, `C_eff` ≈ 30)이다.
  원본: [`260924-cache-effect-round.md`](../../reports/raw/260924-cache-effect-round.md) 4절.
- **`K-1` 구간(125~333 TPS)은 `-embstub` arm으로 돈다.** 이 arm은 L1이 나지 않으므로 L0 히트와
  회피한 큐 발행·LLM 호출만 본다.
- **think time은 큐 회차와 같은 결정적 수열 · 첫 요청 흩기다**(4절, #342). ramp-up이 없어 고정 3초면
  VUser 전부가 같은 박자로 들어오고, 조회 격벽(`parallelism` 16)과 임베딩 세마포어가 평균 유입으로는
  안 넘칠 자리에서 넘친다(#145 첫 회차 — 버렸다).
- **회차 구성 (#145)** — 로컬 모델: VUser 75에서 `p` = 0 · 25 · 50 · 75, `p` = 50에서 VUser 30 · 150 · 300.
  임베딩 스텁: VUser 1,000 `p` = 50. 지속시간은 `min(8분, 9,000 ÷ ((1 − p) × VU ÷ 3))` —
  미스 저장을 `semantic_cache` 축출 목표(상한의 90%) 밑으로 묶는다. 스텁 arm은 풀을 돌려 써 5분이다.

### 회차 절차

1. **적재 스케줄러를 멈춘다** — 회차 중 적재가 돌면 캐시 세 저장소가 통째로 비워진다(#144, #35 코멘트).
2. `cache_effect.py warmup` — 원문 24건을 한 번씩 보내 심는다. `ANSWERED`가 아니면 저장되지 않아(#141)
   그 원문은 회차 내내 미스다. 하나라도 그러면 종료 코드 1이다.
3. `cache_effect.py capture --phase before` — 가드(LLM 스텁 · 임베딩 arm · 캐시 on · 대기 0)가 틀리면 3으로 멈춘다.
4. nGrinder `recommendation-cache.groovy` — `param`에 `similarPct` · `vusersTotal`(콘솔 VUser와 같은 값) · `runKey`.
5. `cache_effect.py capture --phase after` → 로그에서 `OUTCOME_CSV` · `LATENCY_CSV`를 떼어 원본 이름으로 저장.
   **프로세스 로그마다 마지막 온전한 스냅샷 하나만** 쓴다(`ngrinder_round.py fetch --scenario cache`, #431).
6. `cache_effect.py report` — 히트율 3갈래 · `lookupTimedOut` · 회피한 큐 발행·LLM 호출과 단가 환산 ·
   `misHitLowerBound` · 보낸 몫별 p50/p95 · ADR-013 `h₀ ≥ 1 − C/λ` 판정.
7. `cache_timeline.py` (#357) — 5의 부하 후 스냅샷에 붙은 **Spring 조회 로그**(`<date>-lookup-log-<회차>.log.gz`,
   `queryDigest=`가 든 줄)를 시간대(시작 30초는 3초 칸, 그 뒤 30초 칸)와 `l1` 변형별 **첫 비히트 사유**
   (`miss-distance` · `ai-timeout` · `caller-timeout` · `rejected` 등)로 가른다. 지표는 회차 합계라 이 둘을 못 낸다.
   `queryDigest`는 질의 원문 UTF-8의 SHA-256 앞 12자다 — 로그에 원문을 싣지 않고 질의 세트와 맞춰 본다.

### 회차 사이

**다음 회차 전에 캐시를 비운다.** 앞 회차의 풀 질의가 캐시에 남아 있으면, 같은 풀을 다시 쓰는
순간 미스 몫이 L0 히트가 된다. 비우지 못하면 `poolOffset`으로 **앞 회차가 쓴 범위를 건너뛴다.**

- 로컬 스택 (2026-09-23 실행 확인. `--env-file` · `-f`는 [`infra/compose/README.md`](../../../infra/compose/README.md)와 같다):

  ```bash
  docker compose ... exec -T ai python -c "from app.cache.lifecycle import invalidate_all; print(invalidate_all())"
  ```
- 배포 스택 (#145, 2026-09-24 실행 확인): 앱 인스턴스에 셸 경로가 없고(ADR-028) `ssm:SendCommand`도
  없어 **S3 표식으로 부탁한다.** `run-cache-round.ps1`이 `measure/ai-capacity/result/<label>/reset-request`에
  nonce를 올리면, AI 인스턴스의 hold 에이전트(`ai-capacity-agent.sh --role ai`)가 AI 컨테이너 안에서
  위 로컬 명령과 같은 `invalidate_all()`을 부르고 `ai/reset-done`에 같은 nonce와 결과를 쓴다.
  스택 재기동은 쓰지 않는다 — 코퍼스 적재까지 회차마다 다시 돌아 15분이 붙는다.

## 13. 진단·튜닝 회차 (#458)

**11월 진단·튜닝 회차(#416 · #459 · #460 · #406 · #461)는 이 절을 따른다.** 결정과 버린 안은
[ADR-044](../../decisions/ADR-044-diagnostic-tuning-rounds-contract.md)에 있다. 1~11절의 판정 회차
규칙은 그대로 두고, 과거 회차(#211 · #288 · #289)와 그 판정(#212 · #290 · #38)을 새 결과로 바꾸지 않는다.

| 무엇 | 판정 회차(1~11절) | **진단 회차(이 절)** |
| --- | --- | --- |
| 목적 | `K-1`~`K-3` · `K-7` 판정 | 조건별 병목과 적정 설정 범위 |
| 회차 키 | `<impl>-<arm>-vu<N>[-p<K>]` | `dx-<impl>-t<N\|virt>[-p<K>]-vu<N>-obs<0\|1>-imp<0\|1>-r<N>` |
| 움직이는 노브 | arm 표(3절)의 고정값 | 스레드 수 · 워커 수 · 관측 · 개선 |
| 입력 고정 | 10절 표 | 10절 표 + 실행 전 manifest(아래) |
| 관측 스택 | 끈다(10절 마지막 줄) | 켤 수 있다 — 키의 `obs1` |
| 증빙 | `K-*` | **`K-*`로 인용하지 않는다** |

부하 프로파일(4절) · 질의 세트(5절) · 에러 판정(9절) · 스텁 지연 `1100` · 캐시 off ·
`RETRIEVAL_MAX_DISTANCE=2.0`은 판정 회차와 같다. 이 절이 바꾸는 것은 노브와 기록 방식뿐이다.

### 회차 키

```text
dx-<impl>-t<N|virt>[-p<K>]-vu<N>-obs<0|1>-imp<0|1>-r<N>

  <impl>    blocking | inmemory | kafka
  t<N>      SERVER_TOMCAT_THREADS_MAX. tvirt = 가상 스레드(옛 arm D) — blocking에서만
  -p<K>     워커 수(자체 큐) · 파티션 수(Kafka). 큐 구현에서만 붙이고, 빠지면 거부한다
  vu<N>     VUser 수. 본회차 1000, 스모크 10
  obs<0|1>  시계열 관측 스택(obs 인스턴스)을 켰나
  imp<0|1>  개선(#461)을 적용한 이미지인가
  r<N>      같은 조건의 반복 번호
```

```text
261103-queue-dx-blocking-t400-vu1000-obs1-imp0-r1.csv       # A 탐색 400
261104-config-dx-inmemory-t200-p48-vu1000-obs1-imp0-r1.json # C 탐색 p48
261110-queue-dx-blocking-tvirt-vu1000-obs1-imp0-r1.csv      # 대표 비교 D
```

- **arm A=200 · B=400 이름은 과거 의미 그대로다.** 진단 회차에서 300을 `-a-`로 돌리지 않는다.
- 원본 이름 규칙(8절)은 그대로 쓴다. 회차 키 자리에 위 키가 들어간다.
- **덮어쓰기를 막는 장치는 셋이다.** 같은 날 같은 키면 접두사가 `<YYMMDD>-2`가 된다(8절).
  `round_snapshot.py --phase before`는 진단 키의 before 원본이 이미 있으면 거부한다(종료 코드 2).
  장부에 같은 키가 있으면 `diag_manifest.py budget`이 거부한다. 반복이면 `-r<N>`을 올린다.
- 가드(7절)는 키에서 기대값을 만든다. `tomcat.threads.config.max`는 `t<N>`과 같아야 하고, `tvirt`면
  `-1`이어야 한다. 큐 구현은 `recommendation.dispatch.config.info{parallelism}`이 `<K>`와 같아야 하고,
  자체 큐는 `capacity=10`이어야 한다. 하나라도 어긋나면 부하를 걸지 않는다.

### 실행 전 manifest — 같은 코드 · 데이터 · 관측 설정의 근거

회차 묶음을 시작하기 전에 한 번 만들고 덮지 않는다(`scripts/measure/diag_manifest.py build`).
`--image-tag`는 커밋 SHA 태그다(`latest` 거부).

**새 manifest는 `manifestVersion=2`다(#472).** 먼저 `preserve-measurement.yml`을 앱 SHA로 실행하고
artifact의 `measurement-images.json`을 `build --image-record`에 넘긴다. CI는 기존 ECR push 역할로
두 이미지의 **digest별 `measure-<digest의 sha256 본문>` 태그**를 붙이고, AI 이미지를 digest로 pull해
`python -m pip freeze --all`을 읽는다. 태그 추가 전 보존 이미지와 일반 3세대의 저장량을 계산해
20 GiB를 넘으면 중단한다. 모델·서버·LLM은 실행하지 않는다.
`build`는 실제 ECR 보존 태그·원래 SHA 태그의 digest와 Terraform 보존 정책 적용 여부를 되읽는다.
하나라도 없거나 달라지면 manifest를 만들지 않는다. 패키지 목록은 호스트 PC가 아니라 이 이미지의 것이다.

| 묶음 | 담는 것 | 출처 |
| --- | --- | --- |
| 이미지 | API · AI 이미지 태그와 **digest** · 보존 태그, **AI 실제 전체 패키지 목록과 SHA-256** | ECR · 보존 workflow의 실제 `pip freeze --all` |
| 입력 | 질의 파일 SHA-256 · 줄 수, 청크 파일별 SHA-256 · 묶음 SHA · **기대 적재 건수(청크 줄 수)**, 시나리오 스크립트 SHA-256 | 저장소 파일 |
| 부하 | VUser 1,000 · 프로세스 10 · 870초 · ramp-up 100/100/30초 · think 3,000±500 · 집계 구간 `[390, 870)`초 · 요청 경계 | `ngrinder_round.py` 기본값 |
| 스텁 | `LLM_STUB_LATENCY_MS=1100` · `EMBEDDING_MAX_CONCURRENCY` · `RETRIEVAL_MAX_DISTANCE` | `run-queue-round.ps1`의 공통 노브 |
| 호스트 | 역할별 인스턴스 타입(app · ai · edge · loadgen · broker · obs) | Terraform |
| 런타임 | API 베이스 이미지 · `mem_limit` · `MaxRAMPercentage`(heap) · `wait-timeout` · `ai-request-timeout` · `retry` · `capacity` · 연결 풀 · **JVM 버전** | Dockerfile · compose · `application.yml`, JVM은 첫 회차 `jvm_info` |
| 관측 | Prometheus · Grafana 이미지 버전, 스크레이프 주기 · 타임아웃, `docker stats` 주기, CloudWatch 주기 | `docker-compose.obs.yml` · `prometheus.yml.tftpl` · 측정 에이전트 |
| 상한 | 아래 "실행 상한" | 이 절 |

- **JVM은 실행 전에 알 수 없다.** 베이스 이미지 태그(`25-jre`)가 움직이기 때문이다. 이미지 digest가
  값을 고정하고, 첫 회차의 `jvm_info`를 `check --pin-jvm`이 한 번만 적는다. 뒤 회차는 그 값과 대조한다.
- **회차마다 실제 값을 되읽는다**(`diag_manifest.py check`, 러너가 회차 끝에 부른다):
  두 호스트에 실제로 뜬 컨테이너 digest(측정 에이전트의 `host-before.txt` `digest=` 줄) · `jvm_info` ·
  질의 SHA · 적재한 청크 해시 · 적재 뒤 `rag_documents` 건수 · **AI 패키지 목록 SHA-256**을 대조한다.
  AI 호스트는 실제 컨테이너에서 `pip freeze --all`을 읽어 `<label>-ai-packages-before.txt`에 남긴다.
  패키지 해시는 빈 줄 제거·줄 정렬·LF 결합(마지막 LF 포함) 후 UTF-8 SHA-256이다.
  새 manifest에서 패키지 목록 누락·해시 불일치도 실패다. 과거 v1 manifest는 종전 항목만 대조하며
  **패키지 동일성이 검증됐다는 뜻은 아니다.** 어긋난 회차는 원본을 지우지 않는다.
  비교군에서만 빼고, 이유를 리포트에 적는다.
- **#416 이후 A · C · D 비교를 마칠 때까지 같은 manifest를 쓴다.** 코드 · 이미지 · 입력이 바뀌면 새
  manifest를 만든다. 비교에 쓰는 기준 조건도 그 아래에서 다시 잰다. 단, 남은 상한 안에서만 한다.
  두 manifest의 점을 한 곡선에 잇지 않는다(ADR-043과 같은 이유).
- 본회차는 `-FreshCorpus`로 manifest의 청크를 새로 적재한다. digest가 빈 manifest(`--skip-aws`)로는
  러너가 본회차를 걸지 않는다.

### 수집 표 — 위치 · 단위 · 분모 · 실제 간격

**기존 지표를 먼저 쓴다.** #458이 더한 것은 앱의 `recommendation.queue.active` ·
`recommendation.queue.expired{stage}`, 에이전트의 호스트 전체 표본, 스냅샷의 `runtime` 발췌다.
AI in-flight는 #415가 냈다. 간격의 "실제"는 설정값이 아니다. 원본의 이웃 표본 시각 차이로 확인한다.

| 축 | 지표 | 위치 | 단위 · 분모 | 간격 |
| --- | --- | --- | --- | --- |
| **사용자** | 답변 완료 TPS | 발생기 `exact`(`EXACT_CSV`, 9절) | `ANSWERED` 건수 ÷ 480초 | 완료 epoch 초 · 집계 구간 전수 |
| | 답변율 | 같음 | `ANSWERED` ÷ 집계 구간 완료 요청 | 같음 |
| | 답변 평균 | 같음 | `ANSWERED`의 `latency_sum_ns` ÷ 건수 | 같음(정확값) |
| | 답변 p95 | 발생기 `latency`(30초 버킷 히스토그램) | 칸 상한 · 하한으로 표시 | 30초 버킷 · **표본** |
| | 에러율 · 저하 사유별 비율 | `exact` | 사유별 건수 ÷ 완료 요청 | 완료 초 |
| | 관측 유입률 | `exact` 전 사유 합(에러 포함) | 건 ÷ 480초 | 완료 초 |
| **앱** | 프로세스 CPU · 코어 수 | `process_cpu_usage` · `system_cpu_count` | 0~1(전 코어 기준) | Prometheus 5초 |
| | heap · GC | `jvm_memory_used_bytes{area=heap}` · `jvm_gc_pause_seconds` | 바이트 · 초(합 ÷ 횟수) | 5초 |
| | 컨테이너 CPU · 메모리(RSS) | 앱 호스트 에이전트 `docker stats` | % (100 = 1코어) · MiB / 한도 | 3초 |
| | busy thread | `tomcat_threads_busy` ÷ `config_max` | 스레드 · 비율. `tvirt`는 `absent` | 5초 |
| | 연결 풀 대기 | `hikaricp_connections_pending` | 건(추천 경로는 0이어야 정상) | 5초 |
| **AI · Chroma** | AI 프로세스 CPU · RSS | `process_cpu_seconds_total` · `process_resident_memory_bytes` | 초(차분 ÷ 경과) · 바이트 | 5초 |
| | ai · chroma 컨테이너 CPU · 메모리 | AI 호스트 에이전트 `docker stats` | % · MiB | 3초 |
| | in-flight | `recommendation_inflight` | 건 | 5초 |
| | 처리 시간 | `recommendation_duration_seconds` | 초. 버킷 0.1 ~ 10 | 5초(누적 히스토그램) |
| **큐** | depth | `recommendation_queue_depth{impl}` | 건(Kafka는 랙 합) | 5초 |
| | active | `recommendation_queue_active{impl}` | 건. `parallelism`에 붙으면 워커가 다 찬 것 | 5초 |
| | 대기 · 처리 | `recommendation_queue_wait_seconds` · `_process_seconds` | 합 ÷ 횟수 | 5초 |
| | 만료 | `recommendation_queue_expired_total{stage}` · `recommendation_wait_timeout_total` | 건. 컨슈머 폐기와 사용자 응답을 나눈다 | 5초 |
| **Kafka** | 랙 | `recommendation_queue_depth{impl=kafka}` · 스냅샷 그룹 기록(7절) | 건 | 5초 · 전후 |
| | 소비 처리량 | `recommendation_queue_process_seconds_count{impl=kafka}` 차분 | 건/초 | 5초 |
| **호스트 전체** | CPU · 가용 메모리 | 두 호스트 에이전트 `<label>-host.csv`(`/proc/stat` 누적 tick · `MemAvailable`) | 이웃 줄 차분 → %, kB | 3초 |
| | 인스턴스 CPU · 크레딧 | CloudWatch(7절) | % | 300초 |

- **호스트 전체와 컨테이너 합을 나눠 쓴다.** `docker stats` 합에는 에이전트 · Docker 데몬 · 커널 몫이
  없다. 둘의 차이가 크면 그 사실을 리포트에 적는다.
- **분모가 다른 값을 곱해 새 값을 만들지 않는다.** 예: nGrinder TPS × 30초 버킷의 답변 비율로 "답변
  TPS"를 만들지 않는다. 답변 TPS는 `exact`의 `ANSWERED` 건수에서만 나온다.
- **10개 발생기 프로세스가 모두 제출했는지 본다.** `summarize`의 `exact.coverage`가 `census`여야
  정확값이다. `sample`이면 누락 사유를 붙이고 정확값을 주장하지 않는다(9절). 누락을 성공으로 세지 않는다.
- I/O · CPU 프로파일(JFR 등)은 위 표로 원인이 갈리지 않을 때만 더한다.

### 고정 VUser는 고정 RPS가 아니다

이 부하는 닫힌 모델이다. VUser 1,000이 응답을 받은 뒤 think time만큼 쉬고 다시 요청한다. 서버가
느려지면 유입률도 떨어진다. 그래서 설정 A가 B보다 "처리량이 높다"는 말은 같은 유입에서의 비교가
아니다. 회차마다 **관측 유입률(전 완료 ÷ 480초)과 저하 사유별 비율**을 같이 적는다.

- 여기서 찾은 최적값은 **이 부하 · 스텁 지연 1.1초 · 이 서버 구성에서의 후보와 범위**다.
  일반적인 최적값이라고 쓰지 않는다.
- 저하(`QUEUE_SATURATED` 등)가 많아 응답이 빨라진 회차를 "빠르다"로 읽지 않는다(9절의 `K-3` 판정과
  같은 이유).

### 탐색 · 선택 규칙

- **A(스레드, #459)** — 200 · 400 · 600 · 800을 먼저 본다. 증가가 둔화되거나 품질이 나빠지는 경계에만
  300 · 500 · 700 중 최대 두 점을 보탠다. 400이 이미 충분하면 300을 먼저 본다 — 더 작은 자원으로
  같은 결과를 내는지 보기 위해서다.
- **C(워커, #460)** — 자체 큐 `p12 → 24 → 48 → 96 → 192 → 384`. `capacity=10` · Tomcat 200 등
  나머지는 고정한다. 384에서도 곡선이 계속 오르면 "탐색 범위 내 상한 미확인"으로 끝낸다. Kafka는 자체
  큐 결과를 보고 같은 `p`의 대표 두 점만 대조한다. 파티션 · 소비자 결합과 브로커 자원 수용 여부는
  먼저 확인한다(6절).
- **멈춤 기준(실행량 제한용)** — 답변 TPS 증가가 연속 두 구간에서 5% 미만이고 답변율 · p95 개선도
  없으면 더 올리지 않는다. 답변율이 1%p 이상 떨어지거나 p95가 10% 이상 나빠지면 자원 시계열과 함께
  다시 본다. 통계적 유의성이나 제품 SLO가 아니다. 히스토그램 해상도로 구분되지 않으면 판정 불가로 남긴다.
- **최종 후보** — 답변율 · 답변 지연 · 자원 사용을 함께 본다. 답변 TPS가 관측 최상위의 95% 이상이고
  품질 악화 근거가 없으면 더 작은 설정을 후보로 둔다. 최상위 자체가 서비스 목표에 못 미치면 그
  사실을 먼저 쓴다. 한 번의 근소한 차이를 순위로 확정하지 않는다. 반복(`-r2`)은 후보 사이를 가려야 할 때만 한다.

### 실행 상한 — 실패 · 반복도 들어간다

| 상한 | 값 | 누가 막나 |
| --- | --- | --- |
| 이슈별 본회차 | #416 4 · #459 8 · #460 10 · #406 6 · #474 17 · #475 4 · #502 14 | `diag_manifest.py budget` — 부하 직전에 장부(`_docs/reports/raw/diag-ledger.jsonl`)에 한 줄 |
| 총 본회차 | 63회 · 요청 경계 누계 32,000,000건(2026-11-24 #502로 49회 · 2,200만 건에서 올림) | 같음 |
| 회차당 | 20분 · 1,500,000건(#502 1600건/초 회차 1,392,001건. 그 전에는 500,000건) | 실행 전 경계 계산(`profile_problems`, 4절 프로파일은 348,000건) — 러너와 `ngrinder_round.py run` |
| 스모크 | 12회 · 회차당 2분 · 1,000건 · VUser ≤ 10 | 같음(장부의 `smoke`) |
| 스택 가동 벽시계 | 총 **33시간**(기동 · 관측 · 대기 포함). 2026-11-13 #474 실행 준비 요청으로 20→30시간(17회) 등록, 2026-11-16 #475 실행 요청으로 30→33시간(신규 4회 · 총 49회) 등록, 2026-11-24 #502 실행 요청으로 33→45시간(12회 + 재측정 2회) 등록. 보류 #461의 4회 배정은 회수했고 이전 manifest와 원본은 그대로 보존한다 | 실행 계획·기동/정지 기록 — 아래 |

- 같은 조건으로 이미 확보한 회차는 다시 돌지 않는다. 장부가 같은 키를 거부한다.
- 동일 실패의 재시도는 로그로 원인을 확인한 뒤 최대 2회, 그 이슈의 상한 안에서만 한다. 준비 중
  의미 없는 자동 재시도는 하지 않는다.
- 상한을 늘려야 하면 추가 실행 전에 근거를 들고 사용자에게 묻는다.
- 2026-11-13 #483 준비 실행은 본회차16회 실행과 별개다. 실제 기동은 최대2시간·2500원,
  기존 VUser10/120초 스모크2회와 고정 요청 연결 프로브2회로 제한한다. 연결 프로브는
  Linux 앱 호스트에서 Spring→AI 경로로 각1600요청1묶음(재시도0)을 보내며 전체 준비 요청은
  설정 확인을 포함해5000건 이하로 잡는다. VUser10 스모크의1000건 상한을 늘려 돌리는 것이 아니다.
  `--connection-smoke`를 준 hold 에이전트만 이 프로브를 먼저 수행한다. 검색/임베딩/LLM이
  없는1100ms 고정 지연과 서킷끔을 검증한 뒤 요청하고, 성공/실패 원본과 동시 처리 표본을 보존한다.
  이 프로브는 발생기가 앱 CPU를 공유하는 연결 점검이므로 TPS 증빙으로 사용하지 않는다.
  1600건 동시 시도와 실제 관측된 최대 inflight를 구분한다. 실패하면 원인을 확인하고 본회차를 시작하지 않는다.
  #483의 초기 동시 시작 결과는 두 방식 모두 저하가 있었다. 메모리/OOM 자료를 보존하고
  대표 유입률과 순간 폭주를 구분하기 위해 유한 프로브에 `--rate-rps`(최대244건/초)와
  `--metric-samples`(최대60)를 지원한다. 이 옵션은 제품 제한이나 본회차 프로파일을 바꾸지 않는다.
  후속 확인은 각400건·244건/초·관측20표본 이내, 전체 준비5000건 상한 안에서만 한다.
  원래 실패 자료는 남기고 실제 시도율·관측 최대 동시 처리를 함께 기록한다.
- **가동 벽시계는 아직 자동으로 세지 않는다.** 기동 · 정지 시각을 회차 이슈에 적고, 인스턴스별 시간은
  `scripts/ops/collect-aws-cost.ps1`의 결과로 대조한다.

**중단 조건** — 아래에 닿으면 그 회차를 멈추고 원인을 기록한다. 포화 · 중단 자료와 이유도 보존한다.

| 조건 | 처리 |
| --- | --- |
| OOM · 컨테이너 재시작 · 수집기 실패 | 즉시 중단 |
| HTTP · 전송 에러율 1% 초과가 60초 지속 | 회차 중단 |
| 컨테이너 메모리가 한도의 90% 이상으로 60초 지속 | 회차 중단 |
| 측정 대상 앱·AI의 CPU 100% · 큐 저하 | **중단하지 않는다** — 관측 대상이다 |

- **진단 회차(`dx-`)는 자동 중단기가 본다**(#463, 아래 "회차 중 자동 중단"). 판정 회차 키에는 붙지
  않는다. #481에서 앱·AI·발생기 호스트의 메모리와 발생기 CPU도 자동 감시에 추가했다(아래).
- **스레드 600 · 800은 메모리 위험이 있다.** 3절의 비힙 예산(0.5 GiB)은 스택 예약 1 MiB 기준이라
  600부터 넘는다. 실제 RSS는 예약보다 작을 수 있어 돌려 보되, 위 90% 조건으로 멈춘다.

### 회차 중 자동 중단 (#463)

`ngrinder_round.py run`이 `dx-` 회차의 폴링(20초)마다 위 중단 조건을 본다. 판정은 순수 함수
(`scripts/measure/round_abort.py`)이고 경계는 `apps/ai/tests/test_round_abort.py`가 고정한다.
러너(`run-queue-round.ps1 -Diag`)는 측정 에이전트 결과 접두사를 `--watch-s3`로 넘긴다.

**#481 이후의 사전 준비** — 진단 러너는 `-Parallelism 40`을 허용하고,
`-AiFixedDelay -AiFixedDelayMs 1100`으로 AI 고정 지연과 서킷 끔을 함께 전달한다.
고정 지연은 `-Diag`에서만 허용한다. 기동 전 manifest의 모드·지연을 검사하고,
부하 전 스냅샷의 `aiFixedDelay`·`aiCircuit` 적용값도 검사한다. 판정 회차와 제품 기본값은 유지한다.
호스트 감시 기준(`observability.hostWatch`)·발생기 부팅 템플릿 SHA-256이 없는 과거 manifest는
새 러너로 본회차를 시작하지 않는다. 기존 원본은 보존하고 새 manifest를 만든다.

호스트 감시는 `--watch-hosts`와 발생기 두 대의 `--loadgen-host-source`로 연결한다.
앱·AI 에이전트의 `host.csv`에 `mem_total_kb`를 다섯째 열로 추가했다.
발생기 부팅은 systemd 수집기를 띄워 `/proc/stat`·`MemAvailable`·`MemTotal`을 3초마다
기록하고 30초마다 `measure/loadgen/<instance-id>/host.csv`로 올린다. 최대 최근 2시간분을
유지하며, 회차별 로컬 원본을 받는다. 기존 인스턴스 프로파일 권한을 사용하고
CloudWatch Agent·유료 지표·IAM 권한은 추가하지 않는다.

| 추가 중단 조건 | 판정 |
| --- | --- |
| 앱·AI·발생기 호스트 가용 메모리 | `MemAvailable / MemTotal ≤ 5%`가 60초 지속 |
| 발생기 두 대의 CPU | 인접 `/proc/stat` 차분이 `95% 이상`으로 120초 지속 |
| 호스트 표본 누락 | 180초 초과. 본회차 생성 전에는 각 호스트의 신선한 5열 표본이 필수 |

짧은 CPU 튐·발생기 CPU 40% 초과는 중단하지 않는다(40% 초과 여부는 감시 원본에 기록).
앱·AI CPU 포화도 계속 관측한다. 표본 간격이 15초를 넘거나 CPU 누적값이 초기화되면
지속 CPU 판정을 다시 시작한다. 빠진 표본을 포화가 이어졌다는 근거로 쓰지 않는다.
S3 업로드30초·폴링20초·조회 제한25초 때문에 실제 stop 요청은 기준 지속 시간보다
늦을 수 있다. 컨테이너/OOM/오류 감시의 기존 경계는 그대로다.

대기·감시는 Python 프로세스가 수행하고 감시 JSONL에 경로·가용 비율·CPU·이유를 남긴다.
발생기 CSV도 회차별로 수신한다. 중단이면 원본 수신 뒤 진단 러너가 종료 코드 `4`를 반환하므로
배치 실행자는 다음 회차를 시작하지 않는다. 완료 알림으로 모델을 자동 재개하는 기능은 제공하지 않는다.
이 감시는 회차 중 안전장치다. 스택 전체 가동시간·비용 한도·종료 정리는 별도 실행 계획으로 관리하며,
이번 구현으로 회차 수·가동시간·예산 상한은 늘리지 않는다.

| 조건 | 표본 출처 | 표본 간격 | 판정 | 판정 지연(조건 시작 → stop 요청) |
| --- | --- | --- | --- | --- |
| 에러율 1% **초과** 60초 | Controller `GET /perftest/api/{id}/sample`의 누적 `Tests` · `Errors`(아래) | 폴링 20초 · Controller 표본 2초 | 폴링 사이 차분의 `Errors ÷ (Tests + Errors)`. 완료 0건 구간은 판정하지 않고 상태를 둔다 | 60 ~ 약 80초 |
| 메모리 한도 90% **이상** 60초 | 두 호스트 에이전트 `<label>[-ai]-docker.csv`의 `MemUsage`(사용 / 한도) | `docker stats` 3초 · S3 업로드 30초 | 컨테이너별로 회차 시작 뒤 표본이 60초 이어서 90% 이상. 한 표본이라도 아래면 다시 센다 | 60 ~ 약 115초(업로드 30 + 폴링 20 + 표본 3 + 판정 60) |
| OOM · 재시작 · 내려감 | 두 호스트 에이전트 `<label>[-ai]-containers.csv`(`docker inspect` RestartCount · OOMKilled · Status, compose 컨테이너만) | 3초 · 업로드 30초 | 회차 시작 직전 표본보다 RestartCount가 늘었거나, OOMKilled=true, Status≠running이면 즉시 | 약 55초 이내 |
| 수집기 실패 | 위 네 파일의 마지막 표본 시각 · Controller 표본 API | — | 에이전트 표본이 120초 넘게 새로 오지 않거나, Controller 표본이 3회 연속 실패하면 즉시 | 120초 · 60초 |

- **에러 정의는 9절과 같다.** 시나리오가 `HTTP_<코드>`와 전송 실패를 nGrinder 에러로 넘기고
  (`recommendation-load.groovy`), `200` + `DEGRADED`는 성공이다.
- **메모리 한도는 컨테이너 한도다.** `mem_limit`이 없는 컨테이너는 `docker stats`가 호스트 전체를
  한도로 보여 주므로 그 비율로 판정한다. 호스트 전체 `MemAvailable`로는 멈추지 않는다.
- **중단하면** Controller에 stop을 보내고(`PUT /perftest/api/{id}?action=stop`), 종료 상태까지 기다린
  뒤 요약 JSON(`<stamp>-ngrinder-<key>.json`)의 `abort`에 이유 · 시각 · stop 응답을 남긴다. 폴링마다의
  판정 근거는 `<stamp>-watch-<key>.jsonl`에 남는다(첫 줄은 표본 응답 전문). 종료 코드는 4다.
- **중단한 회차도 원본을 다 받는다.** 러너는 4를 실패로 보지 않고 원본 수신 · 부하 후 스냅샷 ·
  에이전트 표본 수신을 그대로 잇는다. 장부 줄은 부하 직전에 이미 남았으므로 상한에서 1회로 센다.
  집계 구간을 다 채우지 못한 회차라 비교군에는 넣지 않고, 포화 근거로만 인용한다.
- **실측(2026-10-28 진단 스모크 `dx-blocking-t200-vu10-obs0-imp0-r1`, nGrinder 3.5.8, `-ForceAbortAfterSec 60`)** —
  표본 응답 최상위는 `agent` · `perf` · `status`, 누적 합계는 `perf.totalStatistics`의 `Tests` · `Errors`(실수 `26.0`).
  `lastSampleStatistics`는 표본 하나라 쓰지 않는다. stop은 `200 {"success": true}` 뒤 `CANCELED`
  (`Stop requested by user`)로 끝났고, 결과 CSV · 로그 수신과 부하 후 스냅샷은 그대로 됐다.
  폴링 간격은 S3 읽기 4회가 더해져 실제 약 25초였다. 에이전트 표본의 마지막 시각은 판정 시점보다
  8 ~ 33초 뒤처졌다(업로드 30초 주기) — 위 판정 지연 표의 범위 안이다.
  Spot 용량 부족(`c7i-flex.large`, ap-northeast-2d)으로 이 스모크는 `-OnDemand`로 돌았다.

## 14. 사용자 대기0초·고정 유입률 진단 (#485, ADR-046)

### 관측 포트 분리 (#474, ADR-048)

새 `#474`는 `SPEC v0.31-isolated-management-observation`을 따른다.
공개 요청은8080, 관측은8081이며 기존 KPI와 일반 실행의 기본값은8080이다.
SSM·컨테이너 헬스·호스트 스냅샷·Prometheus·사설 SG는 같은 `app_management_port`를 사용한다.
8081은 관측 SG만 접근하며 공개 Nginx 경로로 내보내지 않는다.
Tomcat 지표는 요청 커넥터8080을 선택한다. 가상 스레드의 센티넬은 기존대로 `absent`다.

집계 구간에서 앱·AI·Prometheus의 `up` 시계열과 필수 자원 지표를 확인한다.
연속180초 이상 수집이 실패하거나 필수 시계열이 없으면 관측 불완전으로 보존하고 다음 회차를 멈춘다.
종료 시 target이 회복됐다는 사실만으로 통과시키지 않는다.

기존 공유 포트1회는 응답 원본 유효·JVM 관측 불완전으로 보존한다. 새 비교군과 합치지 않는다.
총 시도17회 안에서 새16개 키를 사용하며 월5만원·누계 가동10시간은 유지한다.
현재 작업은 포화 검증·준비까지만 수행하고 새 본회차16회는 실행하지 않는다.

아래 기본 부하 계약은 `SPEC v0.30-zero-think-arrival`의 #474·#475에서 시작했으며,
새 `#474`의 관측 분리는 위 추가 계약을 따른다. 기존 KPI와 `-vu` 회차는
4절·10절·13절의 기존 동작과3초를 유지한다. 예전 수치를 새 부하의 개선 전후로 합치지 않는다.

- AI 연산 없는1100ms·서킷끔·캐시끔은 유지한다. 스레드/워커 실험 축은 그대로다.
- #474·#475의 선정 요청률은 **300건/초**다. 실행 입력은
  `_docs/reports/raw/261113-zero-manifest-m8.json`, 키·검증 근거는
  `_docs/reports/raw/261113-zero-readiness.json`이다.
  짧은 예비 선정은 본회차의 지속 성능을 보장하지 않는다.
- 새 키는 `dx-<impl>-t<N|virt>[-p<K>]-rps<N>-obs<0|1>-imp<0|1>-r<N>`.
  `rps`는 초당 요청 시작 목표이고 사용자 수가 아니다. 발생기 최대 worker 수와 분리한다.
- 사용자 think/jitter는0이다. 별도 Agent의 Vegeta12.13.0이 요청을 시간에 분산한다.
  API 응답을 기다려야 다음 요청이 시작되는 고정 사용자 수 모델을 사용하지 않는다.
- 본회차는 고정 요청률로870초를 진행하고390~870초(480초)를 집계한다. 시작 직후의
  과도 구간은 원본에는 남기고 집계에서 제외한다. 유입은 정해진 비율로 시작하므로 VU ramp는 없다.
- 요청 경계는 `ceil(rate×duration)+1`, 회차당50만 건이다(#502부터 150만 건, 유입률 상한 1600건/초).0요청률/0기간(무한 실행)은 금지한다.
- HTTP는1.1, 요청 제한30초, 응답 본문 캡처64KiB, 리다이렉트0회다. 서버 대기/AI 예산5초·4초는 유지한다.
- source binary SHA와 실제 worker/collector/assets 코드 SHA, Python 버전, query SHA를 기록한다.
  `-ArrivalRunner`를 준 새 Agent에서만 S3 작업 서비스가 켜진다. 기존 KPI/nGrinder 기본값은false다.
  이미 본 jobId는 재실행하지 않는다. 재시작으로 같은 부하를 두 번 보내지 않는다.

### 실험 3 — 유입 1600건/초 · 앱 직행 (#502, ADR-050)

- 본회차 유입은 **1600건/초**, 워커(=파티션) 100 · 200 · 400 · 800 · 1600이다. 나머지 부하 조건은 위와 같다.
- 발생기는 앞단을 건너뛰고 `http://<앱 사설 IP>:8080/api/v1/recommendations`로 보낸다.
  manifest `profile.target`이 `app-direct`일 때만이고, 값이 없으면 앞단 경로다.
  발생기는 앱 SG 안이라 `app_self` 규칙으로 8080에 닿는다.
- 실험 2와 경로가 달라진 영향은 워커 80 · 300건/초 다리 회차(자체 큐 · Kafka 각 1회)로 잰다.
  자체 큐가 실험 2의 72.4건/초에서 5% 넘게 벗어나면 본회차를 시작하지 않는다.
- Tomcat `max-connections`는 manifest `runtime.tomcatMaxConnections`(20,000)를 `SERVER_TOMCAT_MAXCONNECTIONS`로 넘긴다.
  api 컨테이너 `nofile`은 65,536이다.
- 실행 입력은 `_docs/reports/raw/261124-zero-manifest-m10-direct-rps1600.json`(본회차)과 `-rps300.json`(다리)이다.
  이미지 · 질의 · 코퍼스 · 발생기 바이너리는 m9와 같다.
- 본회차 전에 1600건/초 120초 예비(`-preflight.json`, 192,001건, 장부의 스모크)로 발생기 · AI 스텁 · 연결 한도를 확인한다.
  예비 요청 상한은 #502에 1,000,000건이다(단계 예비를 더하며 40만에서 올림).
- 예비 결과(ADR-050)로 1600건/초 본회차는 400 · 800건/초 60초씩 예열한 뒤 시작한다(manifest `profile.warmupStages`, 원본 `warmup-rps*`, 집계 제외).
  AI 스텁은 uvicorn 2프로세스(`runtime.aiUvicornWorkers` → `AI_UVICORN_WORKERS`)이고 다리 회차도 같다. AI CPU는 docker stats로 본다.
- 다리 회차 키는 실험 2와 겹치지 않게 `-r2`다(`dx-<impl>-t200-p80-rps300-obs1-imp0-r2`).
- 발생기 로컬 포트 고갈(`bind: address already in use`)은 발생기 자원 오류다.

### 유입·원본 검증

공식 archive 체크섬과 실행 파일 SHA를 확인한다. 타깃 입력도 SHA로 검증한다.
Vegeta 결과 원본은 `results.bin.gz`, 그 원본에서 초별 전수 `exact.csv`, 시작 수 `arrivals.csv`,
요약/중간 metrics를 만든다. 분류는 `ANSWERED`, `DEGRADED_<reason>`, `HTTP_<code>`,
`TRANSPORT_ERROR`, `MALFORMED_BODY`다. 응답 본문은 압축 원본에 남기며 집계 메모리에 보관하지 않는다.
지연은 원본의 나노초 정수다. 응답 완료 시각 기준으로 집계하고 실제 시작 시각은 유입 검증에 쓴다.

실제 시작률99% 이상, 예정 시퀀스 대비 지연250ms 이하, 중복/누락 시퀀스 없음,
해석 오류 없음이어야 비교군에 쓴다. 늦어서 구간 밖으로 밀린 요청도 예정 시각 기준 lag 검사에 포함한다.
설정한RPS를 달성한RPS로 가정하지 않는다. 발생기 자원 오류(파일/로컬 포트 부족)도 무효다.

### 중단과 완료

새 진단에서는 목표 서버의 HTTP/전송 오류·저하를 측정값으로 보존한다. 이를1%라는 이유만으로
포화 구간에서 잘라내지 않는다. 기존 nGrinder/KPI의 오류 중단 규칙은 변경하지 않는다.
OOM·재시작·컨테이너 내려감·컨테이너 메모리90%60초·호스트 가용5%60초·발생기CPU95%120초,
수집 단절180초 등 하드웨어/발생기/수집기 위험은 자동 중단한다. 중단한 원본도 받고 다음 회차를 시작하지 않는다.

S3 작업 입력과 stop 신호만 사용하며 임의 셸 명령이나 IAM 권한을 추가하지 않는다.
원본 최종 업로드 뒤 `done.json`의 파일별 SHA로 완전성을 확인한다. 중간 heartbeat를 완료로 보지 않는다.
실패·부분 원본은 보존하고 성능 비교군에서 제외한다. 성공·실패 모두 계획한45분/비용 제한 안에서 IaC로 종료한다.

### 예비 선정

50RPS10초,150RPS10초,300RPS9초의 유한 후보를 대표 가상 스레드에서 검증한다.
경계 합계4703건이며 설정 확인을 포함한 준비 부하5000건 이내다.50은 발생기 준비를 확인하는 값이고,
스레드100의 이론 용량 약91건/초보다 큰150 이상 후보만 본회차 선정 대상이다.
실제 유입/지연/원본 검증·정상답변99%·p95≤2초·발생기CPU85%미만·가용 메모리10%이상을
모두 만족하는 후보 중 최고값을 선택한다. 하나도 만족하지 않으면 요청률은 미선정이다.
결과를 보고 기준을 바꾸거나 기존244RPS 준비를 새 부하의 통과 증거로 바꾸지 않는다.
