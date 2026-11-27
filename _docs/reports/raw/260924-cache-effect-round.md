# 캐시 효과 회차 기록 — 유사 비율 · 부하 수준별 히트율과 절감 (#145)

- 날짜: 2026-09-24 22:50 ~ 09-25 01:15 (KST) · 기준 `spec-version`: `v0.24-wait-timeout-confirmed`
- 계약: [`contracts/load-test.md`](../../updatable/contracts/load-test.md) 12절 (회차 조건 정본) ·
  [`contracts/cache-lookup.md`](../../updatable/contracts/cache-lookup.md) 4 · 5절
- 도구: 시나리오 [`recommendation-cache.groovy`](../../../scripts/measure/ngrinder/recommendation-cache.groovy) ·
  회차 한 줄 [`run-cache-round.ps1`](../../../scripts/ops/run-cache-round.ps1) ·
  집계 [`cache_effect.py`](../../../scripts/measure/cache_effect.py)

> 이 문서는 **원본의 목록 · 회차 조건 · 원본에서 옮긴 수치**다. #145 "포함할 내용"의 판정 항목(ADR-013
> 성립 조건 · fail-open · 데드라인)은 4절에 적었다. 절감액을 `K-5` 계산에 어떻게 올릴지는 #40이 정한다.

---

## 1. 조건

| 항목 | 값 |
| --- | --- |
| arm (로컬 모델) | `LLM_PROVIDER=stub`(1,100ms) · `EMBEDDING_BACKEND=local`(`multilingual-e5-small-ko-v2`, 384차원) · `EMBEDDING_MAX_CONCURRENCY=2` · 캐시 조회 · 쓰기 on · `RETRIEVAL_MAX_DISTANCE=2.0` · `blocking` · Tomcat 스레드 400 (큐 회차 arm B 바탕) |
| arm (임베딩 스텁) | 위와 같고 `EMBEDDING_BACKEND=stub`만 다르다. 스택을 다시 띄웠다 |
| 캐시 설정 | `T = 0.15` · `CACHE_LOOKUP_TIMEOUT_SECONDS=0.2`(AI 내부) · `recommendation.cache.lookup.timeout=300ms`(호출자) · 조회 격벽 `parallelism` 16 · `semantic_cache` 상한 10,000 |
| 부하 프로파일 | ramp-up 없음 · think time 평균 3초(2.5~3.5초 결정적 수열) · 첫 요청 `[0, 3초)`에 흩음(#342와 같은 식) |
| 질의 세트 | `cache-similar.tsv` 39줄(`l0` 24 + `l1` 15) SHA-256 `cb4673c4…2f7d` · `cache-unique-pool.txt` 11,812줄 `af160378…160e` — 에이전트 `RUN_PARAM`과 로컬 해시가 일치 |
| 스크립트 | `recommendation-cache.groovy` SHA-256 `d71f2449…3b79` (think 분산을 넣은 판) |
| 지속시간 | `min(8분, 9,000 ÷ ((1 − p) × VU ÷ 3))` — 미스 저장을 `semantic_cache` 축출 목표 밑으로 묶는다. 스텁 arm은 풀을 돌려 써 5분 |
| 회차 앞 | S3 `reset-request`로 캐시 세 저장소 초기화 → 원문 24건 워밍업(전부 `ANSWERED`) → `capture --phase before` 가드 4항목 OK |
| 코퍼스 | `rag_documents` 20,408청크를 **스텁 임베딩으로** 적재(98초). 질의만 로컬 모델이라 검색 품질은 의미가 없고, 차원(384)이 같아 검색 경로는 정상으로 돈다(`ANSWERED`) |
| 인스턴스 | **전부 온디맨드** — 앞단 `t4g.small` · 앱 `m7i-flex.large` · AI `c7i-flex.large` · 발생기 `c7i-flex.large` × 2. `ap-northeast-2d`에 `t4g.small` Spot 용량이 없었다 |
| 대상 주소 | 발생기 → 앞단 Public IP → Nginx → Spring |

## 2. 실행 순서와 버린 회차

| 순서 | 무엇 | 결과 | 원인 · 조치 |
| --- | --- | --- | --- |
| 1 | `start-stack -EdgeOnly` × 2 | Spot 용량 부족 | `-OnDemand`로 전환 |
| 2 | 스택(온디맨드) → `start-loadgen` | **앞단이 지워진 채 멈췄다** | 발생기의 `-target`이 앞단까지 닿고 `use_spot` 기본값(true)으로 교체를 시도 → Spot 용량 부족. `start-loadgen`·`stop-loadgen`에 `-OnDemand`를 넣고 앞단만 다시 만들었다(앱 · AI는 유지) |
| 3 | `cache-s50-vu30` · `cache-s0-vu75` | 완주, **원본에서 뺐다** | 시나리오가 think time을 **고정 3초**로 자고 첫 요청을 흩지 않았다(#342가 부하 스크립트에만 들어가 있었다). 분산을 넣고 다시 돌았다 |
| 4 | 로컬 모델 7회차 | 완주 | 아래 3절 |
| 5 | 스택을 임베딩 스텁으로 재기동 → `cache-s50-vu1000-embstub` | 완주 | |

- **버린 회차의 숫자는 참고로만 남긴다**(원본 파일 없음). 고정 think 판의 `cache-s0-vu75`는 AI 내부 조회
  타임아웃 53.7% · `rejected` 1,257건, 분산 판은 54.6% · 1,409건 — **분산을 넣어도 포화가 줄지 않았다.**
  포화는 박자가 아니라 실제 처리량 문제였다(4.1절). 입력 동일성을 맞추려고 전 회차를 분산 판으로 다시 돌았다.
- 회차 사이 초기화는 매번 `ok`였다(AI 쪽 에이전트 로그 `260924-ai-capacity-c145-local/ai/`).

## 3. 결과 — 원본에서 옮긴 수치

`λ` = 서버 조회 판정 수 ÷ 지속시간. 히트율의 분모는 판정 + 판정 없음(`fallback`)이다.
지연 백분위는 발생기 히스토그램 칸의 상한(ms)이다.

### 3.1 히트율 · 포화

| 회차 | λ (TPS) | 요청 | 보낸 l0 · l1 · miss | 판정 l0-hit · l1-hit · miss | 히트율 l0 · l1 · miss | 조회 생략 `rejected` | AI 내부 · 호출자 타임아웃 (비율) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `cache-s0-vu75` | 13.16 | 4,737 | 0 · 0 · 4,734 | 0 · 0 · 3,325 | 0.0% · 0.0% · 70.2% | 1,409 (29.7%) | 2,583 · 3 (54.6%) |
| `cache-s25-vu75` | 15.42 | 7,400 | 1,113 · 733 · 5,544 | 1,540 · 4 · 4,751 | 20.8% · 0.1% · 64.2% | 1,095 (14.8%) | 2,715 · 10 (36.8%) |
| `cache-s50-vu75` | 18.95 | 9,098 | 2,777 · 1,765 · 4,551 | 4,290 · 12 · 4,365 | 47.1% · 0.1% · 48.0% | 426 (4.7%) | 1,517 · 5 (16.7%) |
| `cache-s75-vu75` | 22.45 | 10,778 | 4,951 · 3,127 · 2,699 | 7,993 · 63 · 2,721 | 74.2% · 0.6% · 25.2% | 0 (0.0%) | 199 · 1 (1.9%) |
| `cache-s50-vu30` | 8.23 | 3,951 | 1,167 · 806 · 1,978 | 1,866 · 92 · 1,993 | 47.2% · 2.3% · 50.4% | 0 (0.0%) | 89 · 0 (2.2%) |
| `cache-s50-vu150` | 40.07 | 14,425 | 4,430 · 2,767 · 7,178 | 6,243 · 3 · 6,190 | 43.3% · 0.0% · 42.9% | 1,939 (13.4%) | 5,333 · 50 (37.3%) |
| `cache-s50-vu300` | 78.62 | 14,152 | 4,303 · 2,749 · 7,050 | 5,770 · 2 · 5,894 | 40.8% · 0.0% · 41.6% | 2,436 (17.2%) | 5,599 · 49 (39.9%) |
| `cache-s50-vu1000-embstub` | 268.28 | 80,484 | 24,759 · 15,445 · 40,204 | 18,007 · 0 · 18,034 | 22.4% · 0.0% · 22.4% | 44,367 (55.1%) | 13,047 · 73 (16.3%) |

- **AI 내부 타임아웃은 `miss` 판정에 들어 있다**(fail-open). `rejected`는 Spring 격벽이 조회를 건너뛴 것이라
  판정이 없다. 두 값을 더한 것이 "캐시가 스스로 꺼진" 몫이다.
- `evictedByCapacity` · `POOL_EXHAUSTED` · HTTP 에러 라벨은 **전 회차 0**이다.

### 3.2 절감 · 오히트 · 임베딩

단가: 실측 `gpt-5-mini` 0.63원/호출 · ADR-004 추정 1.995원/호출 (`CONVENTIONS.md` 1절). 회차 한 번(수 분)의 값이다.

| 회차 | 회피 LLM 호출 = 회피 큐 발행 | 관측 LLM 호출 | 절감 환산 (실측 · ADR-004) | 오히트 하한 | 임베딩 호출/초 · 요청당 · 평균 ms |
| --- | --- | --- | --- | --- | --- |
| `cache-s0-vu75` | 0 | 4,734 | 0원 · 0원 | 0 | 30.4 · 2.31 · 61.4 |
| `cache-s25-vu75` | 1,544 | 5,300 | 972.7원 · 3,080.3원 | 0 | 28.7 · 1.86 · 60.9 |
| `cache-s50-vu75` | 4,302 | 4,567 | 2,710.3원 · 8,582.5원 | 0 | 26.7 · 1.41 · 57.4 |
| `cache-s75-vu75` | 8,056 | 2,721 | 5,075.3원 · 16,071.7원 | 0 | 17.1 · 0.76 · 43.0 |
| `cache-s50-vu30` | 1,958 | 1,993 | 1,233.5원 · 3,906.2원 | 0 | 12.6 · 1.54 · 36.7 |
| `cache-s50-vu150` | 6,246 | 2,479 | 3,935.0원 · 12,460.8원 | 0 | 23.0 · 0.57 · 75.8 |
| `cache-s50-vu300` | 5,772 | 1,529 | 3,636.4원 · 11,515.1원 | 0 | 27.5 · 0.35 · 69.2 |
| `cache-s50-vu1000-embstub` | 18,004 | 6,922 | 11,342.5원 · 35,918.0원 | 0 | 105.9 · 0.39 · 0.1 |

- **회피한 큐 발행 = 회피한 LLM 호출**이다(`recommendation_cache_queue_skipped_total`). 히트는 큐 앞에서 끊긴다.
- VU 150 · 300 · 1,000에서 관측 LLM 호출이 미스보다 훨씬 적은 이유는 미스 대부분이 AI 경로 포화로
  `DEGRADED:AI_PATH_FAILED`로 끝났기 때문이다(3.4절).
- **오히트 하한(`misHitLowerBound`)은 전 회차 0이다.** L1 히트 거리는 전부 `T = 0.15` 안이다(`l1Distance`).

### 3.3 응답 시간 (발생기 · AI 조회 한 건)

| 회차 | l0 p50 · p95 (ms) | l1 p50 · p95 (ms) | miss p50 · p95 (ms) | AI 조회 l0-hit · l1-hit · miss (p50/p95 초) |
| --- | --- | --- | --- | --- |
| `cache-s0-vu75` | — | — | 3000 · 5000 | — · — · 0.3/0.3 |
| `cache-s25-vu75` | 1000 · 3000 | 1000 · 3000 | 3000 · 5000 | 0.001/0.01 · 0.2/0.2 · 0.3/0.3 |
| `cache-s50-vu75` | 20 · 2000 | 20 · 2000 | 1500 · 5000 | 0.001/0.01 · 0.2/0.2 · 0.2/0.3 |
| `cache-s75-vu75` | 5 · 20 | 5 · 30 | 1500 · 2000 | 0.001/0.005 · 0.1/0.2 · 0.1/0.3 |
| `cache-s50-vu30` | 5 · 20 | 10 · 75 | 1500 · 1500 | 0.001/0.005 · 0.05/0.2 · 0.05/0.2 |
| `cache-s50-vu150` | 20 · 5000 | 20 · 5000 | 300 · 5000 | 0.001/0.025 · 0.2/0.2 · 0.3/0.3 |
| `cache-s50-vu300` | 30 · 5000 | 30 · 5000 | 300 · 5000 | 0.001/0.025 · 0.1/0.2 · 0.3/0.3 |
| `cache-s50-vu1000-embstub` | 5 · 5000 | 10 · 3000 | 20 · 5000 | 0.001/0.005 · — · 0.3/0.3 |

- 발생기의 `l0` · `l1`은 **"보낸 몫"**이다 — 조회가 건너뛰어지거나 타임아웃이면 그 요청은 AI 경로를 탄다.
  p95가 수 초인 회차는 그 몫이 섞인 값이다. 히트 자체의 지연은 오른쪽 열(AI 조회 한 건)이 정확하다.

### 3.4 보낸 몫별 응답 분류

| 회차 | 분류 (발생기 `OUTCOME_CSV`) |
| --- | --- |
| `cache-s0-vu75` | `miss:ANSWERED` 4,729 · `miss:DEGRADED:WAIT_TIMEOUT` 5 |
| `cache-s25-vu75` | `l0:ANSWERED` 1,110 · `l0:DEGRADED:AI_PATH_FAILED` 3 · `l1:ANSWERED` 721 · `l1:DEGRADED:AI_PATH_FAILED` 11 · `l1:DEGRADED:WAIT_TIMEOUT` 1 · `miss:ANSWERED` 4,947 · `miss:DEGRADED:AI_PATH_FAILED` 583 · `miss:DEGRADED:WAIT_TIMEOUT` 14 |
| `cache-s50-vu75` | `l0:ANSWERED` 2,775 · `l0:DEGRADED:AI_PATH_FAILED` 2 · `l1:ANSWERED` 1,765 · `miss:ANSWERED` 4,289 · `miss:DEGRADED:AI_PATH_FAILED` 255 · `miss:DEGRADED:WAIT_TIMEOUT` 7 |
| `cache-s75-vu75` | `l0:ANSWERED` 4,951 · `l1:ANSWERED` 3,127 · `miss:ANSWERED` 2,699 |
| `cache-s50-vu30` | `l0:ANSWERED` 1,167 · `l1:ANSWERED` 806 · `miss:ANSWERED` 1,978 |
| `cache-s50-vu150` | `l0:ANSWERED` 4,105 · `l0:DEGRADED:AI_PATH_FAILED` 325 · `l1:ANSWERED` 2,527 · `l1:DEGRADED:AI_PATH_FAILED` 237 · `l1:DEGRADED:WAIT_TIMEOUT` 3 · `miss:ANSWERED` 865 · `miss:DEGRADED:AI_PATH_FAILED` 6,220 · `miss:DEGRADED:WAIT_TIMEOUT` 93 |
| `cache-s50-vu300` | `l0:ANSWERED` 3,772 · `l0:DEGRADED:AI_PATH_FAILED` 531 · `l1:ANSWERED` 2,387 · `l1:DEGRADED:AI_PATH_FAILED` 360 · `l1:DEGRADED:WAIT_TIMEOUT` 2 · `miss:ANSWERED` 561 · `miss:DEGRADED:AI_PATH_FAILED` 6,432 · `miss:DEGRADED:WAIT_TIMEOUT` 57 |
| `cache-s50-vu1000-embstub` | `l0:ANSWERED` 12,127 · `l0:DEGRADED:AI_PATH_FAILED` 12,631 · `l0:DEGRADED:WAIT_TIMEOUT` 1 · `l1:ANSWERED` 7,610 · `l1:DEGRADED:AI_PATH_FAILED` 7,835 · `miss:ANSWERED` 1,838 · `miss:DEGRADED:AI_PATH_FAILED` 38,329 · `miss:DEGRADED:WAIT_TIMEOUT` 37 |

### 3.5 AI 인스턴스 CPU (회차 창 평균, 2 vCPU = 200%)

| 회차 | `ai` | `chroma` |
| --- | --- | --- |
| `cache-s0-vu75` | 126% | 41% |
| `cache-s25-vu75` | 126% | 44% |
| `cache-s50-vu75` | 118% | 38% |
| `cache-s75-vu75` | 64% | 23% |
| `cache-s50-vu30` | 43% | 20% |
| `cache-s50-vu150` | 106% | 71% |
| `cache-s50-vu300` | 134% | 50% |

원본: `260924-ai-capacity-c145-local/ai/c145-local-ai-docker.csv` (3초 표본, nGrinder 시작 +30초 ~ 끝).

## 4. #145 판정 항목

### 4.1 부하 수준별 히트율 — **낮은 부하의 히트율을 K-1 구간에 옮기면 과대 계상이다**

- 같은 `p = 50`에서 판정 히트율(l0 + l1)은 VU 30 **49.5%** → 75 **47.2%** → 150 **43.3%** → 300 **40.8%** →
  VU 1,000(스텁) **22.4%**로 떨어진다. 보낸 유사 몫은 전부 50%다. 떨어진 몫은 `rejected` +
  조회 타임아웃이고, 이 두 값이 **분포 탓이 아니라 포화 탓**이라는 증거다.
- **L1(시맨틱) 히트는 VU 30에서만 의미 있게 난다(2.3%).** VU 75부터는 0.1% 안팎이다. `l1` 변형이 조회
  타임아웃으로 한 번 미스가 되면 그 답이 자기 문자열로 저장돼, 이후에는 **L0 히트**로 잡힌다 — 판정
  `l0-hit`이 보낸 `l0`보다 많은 차이(예: `s50-vu75` 4,290 − 2,777 = 1,513)가 그 몫이다. **포화 구간에서는
  시맨틱 캐시가 "첫 요청 뒤의 정확 일치 캐시"로 퇴화한다.**

### 4.2 포화의 원인 — 임베딩이 요청당 최대 3번이고, AI 인스턴스 CPU가 먼저 찬다

- **미스 한 건이 임베딩을 세 번 부른다.** 조회(`app/cache/semantic.py` — 정규화 문자열), 검색(`app/rag/search.py` —
  원문), 저장(`app/cache/writer.py` — 조회와 **같은** 정규화 문자열). 전부 미스인 `s0-vu75`에서 요청당
  2.31번(격벽이 건너뛴 29.7%는 조회 임베딩이 없다)이다.
- **실효 임베딩 처리량은 약 30회/초였다.** 전부 미스 회차에서 30.4회/초 · 평균 61ms · 세마포어 2 — 2 ÷ 0.061 ≈
  33회/초가 상한이고, 그 근처에서 조회가 0.2초 예산을 넘었다. #276의 `C = 48.2`는 `m7i-flex.large`에서
  **임베딩만** 돌린 값이고, 이 AI 인스턴스(`c7i-flex.large`)는 같은 2 vCPU를 Chroma · AI 경로와 나눠 쓴다(3.5절 —
  `ai` + `chroma` 합이 VU 75 · `p ≤ 50`에서 156~170%).
- 그래서 **로컬 모델 arm은 VU 75(λ ≈ 13~22)에서 이미 포화했다.** 전부 미스일 때 이 구성의 처리 상한은
  약 `30 ÷ 2.3 ≈ 13 TPS`다.

### 4.3 `lookupTimedOut` 비율

3.1절 마지막 열. `p`가 높을수록(미스 몫이 적을수록) 낮고(`s75-vu75` 1.9%), 부하가 높을수록 높다
(`p = 50`: 2.2% → 16.7% → 37.3% → 39.9%). **이 값이 있어야 4.1절의 히트율 하락을 포화로 읽을 수 있다.**

### 4.4 ADR-013 성립 조건 `h₀ ≥ 1 − C/λ`

| 회차 | `h₀` | 필요 `h₀` (`C = 48.2`) | 판정 (`cache_effect.py`) |
| --- | --- | --- | --- |
| `cache-s50-vu300` | 40.8% | 38.7% | 성립 |
| `cache-s50-vu1000-embstub` | 22.4% | 82.0% | **불성립** |
| 나머지 로컬 회차 | 0~74% | 0% (`λ < C`) | 성립 |

- **식으로는 로컬 회차 전부가 "성립"인데 실측은 VU 75부터 포화했다.** 식의 두 가정이 틀렸다 —
  (1) 미스 한 건 = 임베딩 한 번(실측 최대 3번), (2) `C`는 임베딩 전용 인스턴스의 값(실측 약 30회/초).
  두 값을 넣으면 `h₀ ≥ 1 − C_eff ÷ (k · λ)`(`k` ≈ 3, `C_eff` ≈ 30)이고, `s50-vu75`(λ 18.95)의 필요 `h₀`는
  약 47%로 실측 47.1%와 경계가 맞는다 — 16.7%의 조회 타임아웃이 난 자리다.
- **스텁 arm(K-1 구간, 268 TPS)은 식과 무관하게 조회 격벽에서 막혔다.** 임베딩이 0.1ms인데도 `rejected`가
  55.1%다. 격벽 16칸 × 조회 한 건 약 0.3초(AI 서버가 AI 경로로 포화해 조회 응답도 늦다) ≈ 초당 53건이
  격벽의 상한이다. `application.yml`의 `parallelism: 16` 주석이 "K-1 구간에서 모자라면 `rejected`가 오른다"고
  예고한 자리다 → #39.
- **#35(임베딩 스텁 arm 조건)로 넘길 값**: 로컬 모델에서 미스 비율의 상한은 `C/λ`가 아니라
  `C_eff ÷ (k · λ)` ≈ `10 ÷ λ`다. #35는 이미 닫혔고 모든 arm을 스텁으로 돌았으므로 영향은 없다.

### 4.5 fail-open 실물 확인 — **통과**

- 포화 구간의 조회 타임아웃(AI 내부 최대 13,047건)과 격벽 생략(최대 44,367건)이 **전부 `miss`로 떨어졌고
  HTTP 에러 라벨은 전 회차 0건**이다. `recommendation.cache.fallback{reason=timeout}`(호출자)은 최대 73건,
  `recommendation_cache_lookup_timeout_total`(AI 내부)은 위 값이다.
- 대가도 보였다: **캐시에 있던 질의가 조회를 못 해 AI 경로로 가고, AI 경로가 포화해 저하로 끝난다**
  (`s50-vu300`의 `l0:DEGRADED:AI_PATH_FAILED` 531건, 스텁 arm 12,631건). 에러는 아니지만 캐시가 있었으면
  즉답이었을 요청이다.

### 4.6 데드라인 세 값이 따로 동작하는지 — **따로 동작한다**

`s50-vu300` 기준: AI 내부 `CACHE_LOOKUP_TIMEOUT_SECONDS=0.2` **5,599회** · 호출자 `300ms` **49회** · 안전망
`EMBEDDING_TIMEOUT_SECONDS=5.0` **0회**(임베딩 한 건 최댓값이 1초 칸 안이다). 조회 한 건의 AI 쪽 p95가 0.3초에
묶여 있어, 포화해도 조회가 AI 경로 전체를 끌고 늘어지지 않는다.

### 4.7 오히트 — **0건**

8회차 모두 `misHitLowerBound = 0`. 보낸 `l1`보다 많은 `l1-hit`이 한 번도 없었고, L1 히트 거리 전부 `T` 안이다.
단 **L1이 포화로 거의 나지 않은 회차가 많아** 이 0은 VU 30 회차(L1 히트 92건)가 주로 받친다.

## 5. 원본 파일

| 무엇 | 파일 |
| --- | --- |
| 회차 수치 | `260924-cache-effect-cache-s{0,25,50,75}-vu75.json` · `260924-cache-effect-cache-s50-vu{30,150,300}.json` · `260925-cache-effect-cache-s50-vu1000-embstub.json` |
| 앱 · AI 지표 | `<날짜>-metrics-{api,ai}-<회차키>-{before,after}.txt` |
| 발생기 분류 · 지연 | `<날짜>-outcome-<회차키>.csv` · `<날짜>-latency-<회차키>.csv` |
| nGrinder 요약 · CSV · 입력 해시 | `<날짜>-ngrinder-<회차키>.{json,csv}` · `<날짜>-runparam-<회차키>.txt` |
| 호스트 · 컨테이너 CPU · 에이전트 로그 | `260924-ai-capacity-c145-local/` · `260925-ai-capacity-c145-stub/` |

`<날짜>`는 로컬 arm이 `260924`(자정을 넘긴 회차도 실행 시작 날짜), 스텁 arm이 `260925`다.

## 6. 비용

**LLM 0원**(스텁 · 가드가 확인). AWS는 온디맨드 약 2.4시간 — 앞단 `t4g.small`, 앱 `m7i-flex.large`, AI ·
발생기 2대 `c7i-flex.large`로 **약 1,500원 추정**이다(청구 확정은 `collect-aws-cost.ps1`). 가드레일(5,000원) 안이다.
