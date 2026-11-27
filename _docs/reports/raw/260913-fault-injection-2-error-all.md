# 260913 장애 주입 — ② 에러 전량 — 5xx 100%

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-09-12T15:03:45+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **임계값에서 OPEN이 되는가 · OPEN 동안 AI 서버가 받은 요청 수가 0인가**
- 부하: 요청 20건 · 동시 5 (재는 것은 처리량이 아니라 상태 전이다)
- 스냅샷 원본: `260913-fault-injection/`

## 1. 적용된 설정

**회차 조건은 설정 파일이 아니라 여기서 읽는다** (`env` · `configprops`는 닫혀 있다, #109).

**메인 서버**

- `recommendation_dispatch_config_info` — `ai_request_timeout=PT4S` · `capacity=10` · `dlq_capacity=100` · `impl=inmemory` · `parallelism=3` · `retry=1` · `wait_timeout=PT5S`
- `recommendation_ai_circuit_config_info` — `enabled=true` · `failure_rate_threshold=50` · `minimum_number_of_calls=5` · `permitted_calls_in_half_open=3` · `sliding_window_size=10` · `wait_duration_in_open_state=PT10S`

**AI 서버**

- `recommendation_fault_injection_config_info` — `delay_ms=2000` · `mode=error` · `rate=1.0` · `timeout_delay_ms=6000`
- `recommendation_llm_config_info` — `provider=stub` · `stub_latency_ms=1100`
- `recommendation_embedding_config_info` — `backend=stub` · `max_concurrency=2`


## 2. 응답 분포

| 상태 · outcome · 사유 · 근거항목 | 건수 |
| --- | --- |
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 20 |

- 응답시간 최소 16 ms · 중앙 54 ms · 최대 405 ms **(로컬 수치다. 위 경고 참고)**

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 1개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **6** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **0** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **open**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 40 | **+40** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 0 | **+0** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 40 | **+40** |
| `recommendation_wait_timeout_total` | 0 | 0 | **+0** |
| `recommendation_ai_call_total{outcome="failure"}` | 0 | 5 | **+5** |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 0 | 35 | **+35** |
| `recommendation_ai_call_total{outcome="success"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="closed"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="half_open"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="open"}` | 0 | 1 | **+1** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 5 | **+5** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 5 | **+5** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| (표본 없음 — 이 계층을 지나 완료된 요청이 없다) | | | |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **10건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 6. 오픈 구간 재타격 — AI 서버가 받은 요청 수

```json
{
  "state_at_probe": "open",
  "requests": 20,
  "ai_received": 0,
  "outcomes": {
    "200 · DEGRADED · AI_PATH_FAILED · items=0": 20
  },
  "max_elapsed_ms": 63.7
}
```

## 7. 응답 본문 표본

**200·DEGRADED·AI_PATH_FAILED** (seq 0 · 405 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```


## 8. 판정

**질문에 대한 답: 그렇다, 둘 다.**

- **임계값에서 열렸다.** 실패 5건(= `minimum-number-of-calls`)에서 `transition{to="open"}` +1.
  그 뒤 35건은 호출이 나가지 않았다(`short_circuited` +35).
- **OPEN 동안 AI 서버가 받은 요청 수는 0이다.** 오픈을 확인하고 20건을 다시 때렸고
  (`state_at_probe=open`), 그 구간의 AI 서버 접근 로그 증가분이 **0건**이었다.
  `error` 모드는 미들웨어가 응답을 완결하므로 요청이 닿았으면 로그에 남는다 — ①과 달리
  이 값이 0인 것은 실제로 안 닿았다는 뜻이다.
- **20건 전부 `200`이다.** 저하는 `5xx`가 아니라 `200` + `degradedReason`이므로 `K-1` 에러율에
  섞이지 않는다(ADR-007). 응답시간도 중앙 54 ms로, 격리 없이 4초를 쓰는 요청이 남지 않았다.
- 메인 서버 생존: health 200, busy 6 / 200, `pending` 0 복귀.

