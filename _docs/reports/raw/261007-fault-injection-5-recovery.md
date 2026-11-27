# 261007 장애 주입 — ⑤ 복구 — 주입을 끄면 half-open → CLOSED로 돌아오는가

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-10-06T15:51:54+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **몇 초 걸리는가. 서킷이 둘이라 어느 쪽이 언제 닫혔는지를 나눠 적는다(#202 11.8)**
- 부하: 요청 20건 · 동시 5 (재는 것은 처리량이 아니라 상태 전이다)
- 스냅샷 원본: `261007-fault-injection/`

## 1. 적용된 설정

**회차 조건은 설정 파일이 아니라 여기서 읽는다** (`env` · `configprops`는 닫혀 있다, #109).

**메인 서버**

- `recommendation_dispatch_config_info` — `ai_request_timeout=PT4S` · `capacity=10` · `dlq_capacity=100` · `impl=inmemory` · `parallelism=3` · `retry=1` · `wait_timeout=PT5S`
- `recommendation_ai_circuit_config_info` — `enabled=true` · `failure_rate_threshold=50` · `minimum_number_of_calls=5` · `permitted_calls_in_half_open=3` · `sliding_window_size=10` · `wait_duration_in_open_state=PT10S`

**AI 서버**

- `recommendation_fault_injection_config_info` — `delay_ms=2000` · `mode=none` · `rate=1.0` · `timeout_delay_ms=6000`
- `recommendation_llm_config_info` — `provider=stub` · `stub_latency_ms=1100`
- `recommendation_embedding_config_info` — `backend=local` · `max_concurrency=2`


## 2. 응답 분포

| 상태 · outcome · 사유 · 근거항목 | 건수 |
| --- | --- |
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 20 |

- 응답시간 최소 238 ms · 중앙 253 ms · 최대 745 ms **(로컬 수치다. 위 경고 참고)**

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 3개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **6** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **5** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **closed**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 23 | **+23** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 0 | **+0** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 20 | **+20** |
| `recommendation_wait_timeout_total` | 0 | 0 | **+0** |
| `recommendation_ai_call_total{outcome="failure"}` | 0 | 5 | **+5** |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 0 | 15 | **+15** |
| `recommendation_ai_call_total{outcome="success"}` | 0 | 3 | **+3** |
| `recommendation_ai_circuit_transition_total{to="closed"}` | 0 | 1 | **+1** |
| `recommendation_ai_circuit_transition_total{to="half_open"}` | 0 | 1 | **+1** |
| `recommendation_ai_circuit_transition_total{to="open"}` | 0 | 1 | **+1** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 5 | **+5** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 5 | **+5** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_outcome_total{outcome="ANSWERED"}` | 0 | 3 | **+3** |
| `recommendation_llm_call_total{outcome="success",provider="stub"}` | 0 | 3 | **+3** |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **3건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 6. 복구 관측

> **여기서 잰 것은 Spring 쪽 서킷의 복구다.** 주입 스위치가 기동 시점에만 읽혀 AI 서버를 다시 세워야 끌 수 있고(#204), 그 재기동이 AI 서버 안쪽 프로바이더 서킷(30초, #87)을 같이 초기화한다. **두 시계의 합성은 이 회차가 재지 못한다** — 계약 11.8이 말하는 '뒤에 닫히는 쪽'을 보려면 재기동 없이 벤더만 되살리는 수단이 필요하다. `ai_restart_seconds`는 그 재기동에 걸린 시간이고 경과 0초의 기준점이다.

```json
{
  "ai_restart_seconds": 70.7,
  "first_half_open_s": 2.12,
  "first_closed_s": 6.96
}
```

| 경과(초) | 서킷 | outcome | 사유 | 근거항목 | 응답(ms) |
| --- | --- | --- | --- | --- | --- |
| 2.12 | `half_open` | `ANSWERED` | `-` | 5 | 1680.7 |
| 4.54 | `half_open` | `ANSWERED` | `-` | 5 | 1391.3 |
| 6.96 | `closed` | `ANSWERED` | `-` | 5 | 1390.8 |

## 7. 응답 본문 표본

**200·DEGRADED·AI_PATH_FAILED** (seq 0 · 743 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```


## 8. 판정

> **판정 문장은 회차를 읽고 사람이 적는다.** 스크립트는 위 수치까지다. 같은 시나리오를 다시 돌리면 이 파일을 덮어쓰므로, 재실행 전에 판정을 옮겨 둔다.

판정은 [`261007-availability-circuit-breaker.md`](../261007-availability-circuit-breaker.md)에 있다 (#37).
