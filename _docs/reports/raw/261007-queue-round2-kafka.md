# 2차 기준 회차 기록 — `kafka` · arm C · VUser 1,000 · `parallelism` 3 (#288)

- 날짜: 2026-10-07 (KST 09:19 ~ 10:18, 부하 09:52:09 ~ 10:06:39) · 기준 `spec-version`: `v0.26-second-round-earlier`
- 계약: [`contracts/load-test.md`](../../updatable/contracts/load-test.md) 2 · 3 · 4 · 5 · 7 · 8 · 10절 ·
  [`contracts/queue.md`](../../updatable/contracts/queue.md) 4 · 6 · 7 · 10절
- 짝: 1차 arm C [`260924-queue-round1.md`](260924-queue-round1.md) · 동일 조건 목록은
  [`260924-load-test-1st-inmemory.md`](../260924-load-test-1st-inmemory.md) 8절
- 도구: nGrinder 3.5.8 (Controller 1 + Agent 1) · [`run-queue-round.ps1`](../../../scripts/ops/run-queue-round.ps1) `-Arm c -Impl kafka`

> ⚠️ **이 문서는 원본의 목록과 회차 조건이다. 해석 · `K-1`~`K-3` 2차 판정 · 입력 동일성 판정은 #290, `K-7` 비교표는 #38이 한다.**
> 아래 숫자는 원본에서 그대로 옮긴 것이고, 무엇이 무엇보다 낫다는 문장은 일부러 쓰지 않았다.

---

## 1. 조건 — 1차와 같은가

| 항목 | 1차 arm C (`inmemory-c-vu1000`) | **이 회차 (`kafka-c-vu1000`)** | 확인한 곳 |
| --- | --- | --- | --- |
| `recommendation.dispatch.impl` | `inmemory` | **`kafka`** — 여기만 다르다 | `config.info` (가드) |
| `parallelism` | 3 | 3 = 토픽 파티션 3 = 컨슈머 멤버 3 | `config.info` · `kafka-*-before.json` |
| `wait-timeout` · `ai-request-timeout` · `retry` | `PT5S` · `PT4S` · 1 | `PT5S` · `PT4S` · 1 — **#212 확정값과 같다** | `metrics-api-*-before.txt`의 `recommendation_dispatch_config_info` |
| `capacity` · `dlq-capacity` | 10 · 100 | 빈 라벨 (Kafka는 읽지 않는다) | 같은 줄 |
| `max.poll.records` 적용값 | 해당 없음 | **37** (`max.poll.interval.ms` 300,000 / (`PT4S` × (1+1)), 버림) · `session.timeout.ms` 45,000 · `heartbeat` 3,000 | `kafka-*-before.json`의 `consumer` |
| 부하 프로파일 | VUser 1,000 (10 × 100) · ramp-up 100 → 30초마다 +100 · 14분 30초 · think 3초(±0.5) | 같다 | `ngrinder-*.json`의 `request` |
| 집계 구간 | 실행 6분 30초 ~ 14분 30초 | 같다 (KST 09:58:39 ~ 10:06:39) | `ngrinder_round.py summarize` |
| 질의 세트 SHA-256 | `8c3361ae…a6a1` | `8c3361ae1134a34d0fbb4048a352804878684c2c522c47495f01eb0c3563a6a1` — **같다** | `runparam-*.txt` (로컬) · 같은 날 스모크의 `RUN_PARAM`(에이전트 쪽) |
| 시나리오 SHA-256 | `7764c9…c317` (리비전 5) | `7764c9aa…c317` — **같다** (리비전 3) | `runparam-*.txt` |
| 공통 노브 | 스텁 LLM 1,100ms · 스텁 임베딩 · `EMBEDDING_MAX_CONCURRENCY=2` · 캐시 off · 거리 2.0 · Tomcat 200 · 가상 스레드 off | 같다 | 가드 |
| 인스턴스 | 전부 Spot — 앞단 `t4g.small` · 앱 `m7i-flex.large` · AI `c7i-flex.large` · 발생기 2 | 같다 (앞단도 Spot으로 떴다) · **브로커 인스턴스 추가** | `start-stack.ps1` 출력 |
| 경로 | 발생기 → 앞단 Nginx → Spring | 같다 (앞단 `15.165.40.64`) | `ngrinder-*.json`의 `targetHosts` |

- **리비전 번호가 5 → 3인 건 내용 차이가 아니다.** 발생기를 새로 띄우면 Controller의 SVN 저장소가 비어
  업로드 횟수부터 다시 센다. 파일 해시가 같다.
- 부하 전 가드 **17줄 전부 `OK`**, 부하 후 가드 **19줄 전부 `OK`**(Kafka 랙 0 · 멤버 ID 불변 포함).

## 2. 실행 순서

| 순서 | 무엇 | 결과 |
| --- | --- | --- |
| 1 | 앞단 Spot 기동 · 발생기 기동 · 스크립트 업로드 | 통과 |
| 2 | **축소 스모크** `kafka-c-vu10` (VUser 10 · 120초 · ramp-up 없음, #287 절차) | 가드 전후 통과 · 에러 0 · `process` 243 · `orphaned` 2 = `WAIT_TIMEOUT` 2 · 랙 0 · 리밸런스 없음. **증빙이 아니다** — 원본 `261007-*-kafka-c-vu10*` |
| 3 | **본 회차** `kafka-c-vu1000` | 완주(`FINISHED`, 14:30) · 버린 실행 없음 |
| 4 | `stop-loadgen` → `stop-stack` | 살아 있는 인스턴스 0 확인 |

- 스모크의 `orphaned` = `WAIT_TIMEOUT`은 #287 기록의 읽는 법("증가분 = `WAIT_TIMEOUT` 건수")과 같다.
- 스모크와 본 회차는 **각각 새 스택(새 브로커)** 에서 돌았다. `run-queue-round.ps1`이 회차마다 앱 · AI · 브로커를 다시 만든다.

## 3. 부하 결과 — nGrinder · 발생기 분류

| | 전체 (14분 30초) | **집계 구간 (8분)** |
| --- | --- | --- |
| nGrinder 건수 | 82,854 | 56,381 |
| TPS / 처리율 | 98.37 (peak 134) | **117.5 건/초** |
| 평균 응답 시간 | 5,511ms | 5,512ms |
| nGrinder 에러 | 0 | 0 |

1차 arm C를 같은 방법(`queue-*.csv`의 2초 샘플을 집계 구간으로 자름)으로 다시 계산하면 157,773건 · 328.7건/초 ·
41ms로, 1차 리포트 8절의 "달성 TPS 328.7"과 같다 — 집계 방식이 두 회차에서 같다.

### 발생기 분류 · 지연 히스토그램 — ⚠️ 10개 프로세스 중 6개분

| 라벨 | 전체 (6개분) | 집계 구간 (6개분) | p50 · p95 · p99 (구간) |
| --- | --- | --- | --- |
| `ANSWERED` | 18 | 0 | — (전체 18건: <=5000 · <=6000 · <=6000ms) |
| `DEGRADED:WAIT_TIMEOUT` | 50,368 | 32,823 | <=6000ms · <=6000ms · <=6000ms |
| `DEGRADED:QUEUE_SATURATED` · `AI_PATH_FAILED` | 0 | 0 | |
| 에러 라벨(`HTTP_*` · `TRANSPORT_ERROR` · `UNPARSED`) | 0 | 0 | |

- **`OUTCOME_CSV` · `LATENCY_CSV`가 프로세스 0~3번 로그에 없다.** 합계 50,386건으로 nGrinder 82,854건의 61%다.
  30초 버킷별로 보면 정상 상태에서 nGrinder 약 3,525건 대 분류 약 2,110건 — 10분의 6과 맞는다.
- **원인(로그로 확인):** 지속시간이 끝나면 Controller가 stop을 세 번(10:06:39.6 · 42.3 · 44.8) 보내고 워커를 내린다.
  이 회차는 응답이 5~6초라 스레드가 늦게 끝났고, 0~3번은 `@AfterProcess`가 로그를 찍기 전에 내려갔다
  (p0은 100 스레드 중 97개만 `finished`). 4~9번은 10:06:45.3에 찍고 끝났다. 1차 arm C는 응답이 약 50ms라
  이 경합이 없었다. 원본 로그 묶음은 `261007-ngrinder-log-kafka-c-vu1000.zip`에 남겼다.
- **사유별 건수의 정본은 4절의 서버 카운터다**(전수). 위 표는 **사유 비율과 지연 분포의 표본**(VUser 600)으로만 쓴다.
  분류 원본이 왜 전수가 아닌지는 #428로 분리했다 — 시나리오는 이 Issue에서 고치지 않는다(입력 동일성).
- 백분위는 히스토그램 칸의 상한이다. `WAIT_TIMEOUT`은 대기 예산 5초 뒤에 응답하므로 5,000~6,000ms 칸에 몰린다.

## 4. 서버 쪽 — 부하 전 · 후 카운터 차이 (전수)

| 지표 | 차이 (after − before) | 메모 |
| --- | --- | --- |
| `recommendation.dispatch{outcome=accepted}` | **84,017** | |
| `recommendation.dispatch{outcome=rejected}` | **0** | 프로듀서 버퍼 포화 없음 → `QUEUE_SATURATED` 0 |
| `recommendation.degraded{reason=WAIT_TIMEOUT}` | **83,962** | 수락의 99.93% |
| `recommendation.degraded{reason=QUEUE_SATURATED}` · `{AI_PATH_FAILED}` | 0 · 0 | 줄 자체가 없다(값이 붙은 적 없음) |
| 저하 아닌 응답 (= 수락 − 저하) | 55 | |
| `recommendation.wait.timeout` | 83,962 | `degraded{WAIT_TIMEOUT}`과 같다 |
| `recommendation.result.orphaned` | **2,238** | `WAIT_TIMEOUT`보다 작다 — 스모크 기준의 "짝 불일치"(`orphaned` > `WAIT_TIMEOUT`)가 아니다 |
| `recommendation.queue.wait` 건수 · 평균 | 84,017 · **5,522ms** | 발행 → 컨슈머 수신 |
| `recommendation.queue.process` 건수 · 평균 | **2,473** · 1,032ms | 만료 폐기는 넣지 않는다(`queue.md` 7절) |
| `recommendation.ai.call{outcome=success}` | 2,473 | `failure` · `short_circuited` 0, 서킷 전이 0 |
| AI 서버 `recommendation_outcome{ANSWERED}` · 평균 처리 | 2,293 · 1,108ms | `metrics-ai-*` |
| `recommendation.retry` · `recommendation.dlq` | **0 · 0** | |
| `http.server.requests` (`/api/v1/recommendations`, 200) | 167,979 · 평균 5,506ms | **= 수락 84,017 + `WAIT_TIMEOUT` 83,962** — 아래 |
| 부하 후 `recommendation.pending` | **0** | 부하 종료 7분 뒤 |
| 부하 후 Tomcat busy · 커넥션 | 1 · 2 | 게이지라 두 시점 값뿐 |
| 부하 후 `recommendation.queue.depth{impl=kafka}` | 0 | |

- **`http.server.requests` 건수가 `WAIT_TIMEOUT` 한 건마다 두 번 잡혔다**(167,979 = 84,017 + 83,962, 정확히 일치).
  서블릿 비동기에서 타임아웃 디스패치가 한 번 더 관측된 것으로 보인다. 그래서 이 지표의 건수 · 평균을 요청 수로
  읽지 않는다. 1차 arm C는 `WAIT_TIMEOUT`이 276건이라 드러나지 않았다.
- **원본에 맞지 않는 두 수가 있다 — 해석은 #290이 한다.** ① 앱의 `ai.call{success}`·`queue.process` 2,473 vs
  AI 서버 `ANSWERED` 2,293 · reply 토픽 오프셋 증가 2,296(가드 3 포함) — 180건 차이.
  ② 처리된 결과 2,473 − `orphaned` 2,238 = 235 vs 저하 아닌 응답 55.
- 발생기 분류와 서버 카운터: nGrinder 82,854건 < 서버 수락 84,017건. 1차도 같은 방향(232,028 < 233,604)이다 —
  stop 시점에 진행 중이던 요청은 nGrinder가 세지 않는다.

## 5. Kafka — 랙 · 리밸런스 · 브로커

| 항목 | 부하 전 (00:51:15Z) | 부하 후 (01:15:17Z) |
| --- | --- | --- |
| `recommendation-command` 오프셋 (p0 · p1 · p2) | 100 · 72 · 71 | 28,120 · 28,182 · 27,961 (+84,020 = 수락 84,017 + 부하 전 가드 3) |
| `recommendation-result` 오프셋 | 100 · 72 · 71 | 866 · 837 · 836 (+2,296) |
| 그룹 `recommendation-api` | `Stable` · 멤버 3 · 배정 3/3 · 랙 0 | `Stable` · 멤버 3 · 배정 3/3 · **랙 0** |
| 그룹 `recommendation-api-reply` | `Stable` · 멤버 3 · 랙 0 | `Stable` · 멤버 3 · **랙 0** |
| 멤버 ID | — | **부하 전과 같다** |

- **리밸런스: 관측되지 않았다(0회).** 근거는 두 시점의 멤버 ID · 배정이 같다는 것이다. 멤버 이탈 · 재가입이
  있었다면 ID가 바뀐다. **한계** — 그룹 generation과 부하 중의 그룹 상태는 원본에 없어, 멤버가 그대로인 채
  일어난 리밸런스까지 0이라고 말할 수는 없다.
- **부하 중 랙의 최대치는 원본에 없다.** `queue.depth{kafka}`는 게이지라 두 시점 값뿐이다(1차의 큐 깊이와 같은 한계).
  대신 `queue.wait` 평균 5,522ms가 부하 중 대기를 간접으로 보여 준다.
- **회차 중 브로커를 재기동하지 않았다.** 스크립트 · 사람 모두 브로커에 손대지 않았다. 부하 전 · 후 스냅샷이 같은
  브로커 인스턴스(`i-0725f397fd8fa6de1`)에서 떴고, 컨슈머 멤버 ID가 그대로이며, 재기동 구간의 특징인
  `QUEUE_SATURATED`(#196)가 0이다. 회차 중 Spot 회수도 없었다(완주).

## 6. 호스트 CPU — 앞단 · 발생기 · 브로커가 포화했나

집계 구간(09:58:39 ~ 10:06:39 KST)과 겹치는 CloudWatch 5분 점 셋(09:55 · 10:00 · 10:05)의 평균(최대).
컨테이너는 hold 에이전트의 `docker stats` 표본(구간 안 87개) 평균(최대), 1코어 = 100%.

| 앞단 | 발생기 agent | 발생기 controller | 앱 호스트 | **브로커** | `api` | `ai` | `chroma` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3.0% (4.0%) | 7.2% (19.8%) | 1.6% (2.2%) | 33.6% (39.0%) | **26.3% (31.3%)** | 8.0% (24.4%) | 3.5% (37.4%) | 1.5% (4.8%) |

- **앞단 · 발생기 · 브로커 모두 포화하지 않았다.** 이 회차의 수치는 프록시나 발생기가 아니라 뒤쪽 스택을 잰 값이다.
  부하 첫 5분 버킷(09:50)의 발생기 agent 최대 42.9%는 ramp-up 구간이고 집계 구간 밖이다.
- 앞단 `t4g.small`의 `CPUCreditBalance`는 새로 뜬 인스턴스라 0.5에서 시작해 17까지 쌓였고 `CPUSurplusCreditBalance`는
  0이다 — 구간 CPU(최대 4%)가 기준선(20%) 아래라 크레딧이 제약이 되지 않았다.
- **앱 호스트 33.6%는 `api` 컨테이너 8.0%보다 크다.** 1차 arm C(호스트 20.2% · `api` 10.9%)와 같은 방향이다.

## 7. 비용

**실행 전 추산(이슈 본문 기록용).** 스모크 약 25분 + 본 회차 약 40분, 재시도 여유 포함 인스턴스 1.5~2시간 —
앞단 · 앱 · AI · 브로커 · 발생기 2대 Spot ≈ **600~900원**. LLM · 임베딩은 스텁이라 API 지출 0원.

**실제.** 버린 실행이 없어 약 1시간이다(앞단 · 발생기 09:19 ~ 10:18, 앱 · AI · 브로커는 스모크 25분 + 본 회차 30분).
시간당 약 140~170원(1차 6절 단가 + 브로커) × 1시간 ≈ **약 150~200원 추정.** 10월 상한 30,000원 안이다.
확정값은 월 비용 집계(`collect-aws-cost.ps1`, #152)에 들어온다.

## 8. 원본 파일

회차 키 `<k>` = `kafka-c-vu1000`. 이름은 `load-test.md` 8절 규칙이다.

| 파일 | 무엇 |
| --- | --- |
| `261007-queue-<k>.csv` | nGrinder 2초 샘플 CSV — TPS · 평균 · 에러의 전수 원본 |
| `261007-ngrinder-<k>.json` | 테스트 생성 요청 본문 + 최종 결과 |
| `261007-outcome-<k>.csv` · `261007-latency-<k>.csv` | 발생기 분류 · 지연 히스토그램 — **프로세스 4~9번(6개)분** (3절) |
| `261007-ngrinder-log-<k>.zip` | 에이전트 워커 로그 10개 — 0~3번에 분류 줄이 없다는 증거 |
| `261007-runparam-<k>.txt` | 스크립트 리비전 · `param` · 로컬 해시 |
| `261007-metrics-{api,ai}-<k>-{before,after}.txt` | 두 서버의 지표 본문 |
| `261007-kafka-<k>-{before,after}.json` | 토픽 · 파티션 · 그룹 · 오프셋 · 랙 · 멤버 · `max.poll.records` |
| `261007-config-<k>.json` | 적용 설정(가드가 확인한 값) |
| `261007-cloudwatch-{edge,app,broker,gen-agent,gen-controller}-<k>.json` | 호스트 CPU · 크레딧 |
| `261007-ai-capacity-q211-<k>/` | hold 에이전트 — 두 호스트의 `docker stats` · 코퍼스 적재 · 가드 |
| `261007-*-kafka-c-vu10*` · `261007-ai-capacity-q211-kafka-c-vu10/` | 같은 날 축소 스모크 — **증빙 아님** |

> 이슈 본문의 `cloudwatch-{edge,app,broker,gen}`은 실제로 `gen-agent` · `gen-controller` 둘로 나뉘어 저장된다(1차와 같은 규칙).

## 9. 한계

- **발생기 분류 · 지연 히스토그램이 10분의 6이다**(3절). 사유별 건수는 서버 카운터로 전수지만, 백분위는 VUser 600 표본이다.
- **게이지의 부하 중 최대치가 없다** — Tomcat busy · 커넥션 · 큐 깊이(Kafka 랙)가 부하 전 · 후 두 점뿐이다. 1차와 같은 한계라
  두 회차의 비교 조건은 깨지지 않는다.
- **리밸런스 0은 멤버 ID 비교로만 말한다**(5절).
- **CPU는 CloudWatch 5분 평균이다.** 5분 점이 집계 구간 경계에 걸쳐 부하 전후 유휴가 섞인다.
