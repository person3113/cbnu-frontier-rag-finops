# 261007 장애 주입 — ① 지연 — AI 서버가 ai-request-timeout(PT4S)을 넘긴다

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-10-06T16:24:45+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **사유가 WAIT_TIMEOUT이 아니라 AI_PATH_FAILED로 접히는가 (근거 항목 유무가 다르다, queue.md 4절) · 서킷이 여는가**
- 부하: **지속** — 초당 2건 · 45초 = 요청 90건 (열린 루프: 응답을 기다리지 않고 일정한 도착률로 보낸다. 재는 것은 처리량이 아니라 서킷 켬/끔의 차이다)
- 스냅샷 원본: `261007-fault-injection/`

## 1. 적용된 설정

**회차 조건은 설정 파일이 아니라 여기서 읽는다** (`env` · `configprops`는 닫혀 있다, #109).

**메인 서버**

- `recommendation_dispatch_config_info` — `ai_request_timeout=PT4S` · `capacity=10` · `dlq_capacity=100` · `impl=inmemory` · `parallelism=3` · `retry=1` · `wait_timeout=PT5S`
- `recommendation_ai_circuit_config_info` — `enabled=true` · `failure_rate_threshold=50` · `minimum_number_of_calls=5` · `permitted_calls_in_half_open=3` · `sliding_window_size=10` · `wait_duration_in_open_state=PT10S`

**AI 서버**

- `recommendation_fault_injection_config_info` — `delay_ms=2000` · `mode=timeout` · `rate=1.0` · `timeout_delay_ms=6000`
- `recommendation_llm_config_info` — `provider=stub` · `stub_latency_ms=1100`
- `recommendation_embedding_config_info` — `backend=stub` · `max_concurrency=2`


## 2. 응답 분포

| 상태 · outcome · 사유 · 근거항목 | 건수 |
| --- | --- |
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 78 |
| `200 · DEGRADED · QUEUE_SATURATED · items=0` | 2 |
| `200 · DEGRADED · WAIT_TIMEOUT · items=0` | 10 |

- 응답시간 최소 219 ms · 중앙 267 ms · 최대 6039 ms **(로컬 수치다. 위 경고 참고)**

### 2.1 수락된 요청 — 서킷 켬/끔 비교 지표 (#422)

- 도착 90건 = 수락 **88** + 큐 거절(`QUEUE_SATURATED`) 2
- 수락된 요청의 응답시간 중앙 **267 ms** · p95 5,542 ms · 최대 6,039 ms **(로컬 수치다. 위 경고 참고)**
- 수락된 요청 중 `WAIT_TIMEOUT` **10건** (11%)
- `recommendation.pending` 평균 **2.9** · 최대 12 (표본 82개, 큐 점유의 대용이다)
- 서킷 상태 표본 수: closed 16 · half_open 18 · open 48 (표본 82개)

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 82개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **3** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **12** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **open**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 88 | **+88** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 2 | **+2** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 78 | **+78** |
| `recommendation_degraded_total{reason="QUEUE_SATURATED"}` | 0 | 2 | **+2** |
| `recommendation_degraded_total{reason="WAIT_TIMEOUT"}` | 0 | 10 | **+10** |
| `recommendation_wait_timeout_total` | 0 | 10 | **+10** |
| `recommendation_ai_call_total{outcome="failure"}` | 0 | 16 | **+16** |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 0 | 69 | **+69** |
| `recommendation_ai_call_total{outcome="success"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="closed"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="half_open"}` | 0 | 2 | **+2** |
| `recommendation_ai_circuit_transition_total{to="open"}` | 0 | 3 | **+3** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 0 | **+0** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 9 | **+9** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| (표본 없음 — 이 계층을 지나 완료된 요청이 없다) | | | |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **0건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 7. 응답 본문 표본

**200·DEGRADED·AI_PATH_FAILED** (seq 0 · 4591 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```

**200·DEGRADED·WAIT_TIMEOUT** (seq 3 · 6039 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"WAIT_TIMEOUT"}
```

**200·DEGRADED·QUEUE_SATURATED** (seq 16 · 267 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"QUEUE_SATURATED"}
```


## 8. 판정

> **판정 문장은 회차를 읽고 사람이 적는다.** 스크립트는 위 수치까지다. 같은 시나리오를 다시 돌리면 이 파일을 덮어쓰므로, 재실행 전에 판정을 옮겨 둔다.

