# 260926 장애 주입 — ① 지연 — AI 서버가 ai-request-timeout(PT4S)을 넘긴다

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-09-25T16:01:15+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **사유가 WAIT_TIMEOUT이 아니라 AI_PATH_FAILED로 접히는가 (근거 항목 유무가 다르다, queue.md 4절) · 서킷이 여는가**
- 부하: 요청 20건 · 동시 5 (재는 것은 처리량이 아니라 상태 전이다)
- 스냅샷 원본: `260926-fault-injection/`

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
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 18 |
| `200 · DEGRADED · WAIT_TIMEOUT · items=0` | 2 |

- 응답시간 최소 41 ms · 중앙 2633 ms · 최대 5958 ms **(로컬 수치다. 위 경고 참고)**

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 17개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **6** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **5** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **open**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 20 | **+20** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 0 | **+0** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 18 | **+18** |
| `recommendation_degraded_total{reason="WAIT_TIMEOUT"}` | 0 | 2 | **+2** |
| `recommendation_wait_timeout_total` | 0 | 2 | **+2** |
| `recommendation_ai_call_total{outcome="failure"}` | 0 | 6 | **+6** |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 0 | 14 | **+14** |
| `recommendation_ai_call_total{outcome="success"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="closed"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="half_open"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="open"}` | 0 | 1 | **+1** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 0 | **+0** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 4 | **+4** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| (표본 없음 — 이 계층을 지나 완료된 요청이 없다) | | | |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **0건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 7. 응답 본문 표본

**200·DEGRADED·AI_PATH_FAILED** (seq 0 · 4615 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```

**200·DEGRADED·WAIT_TIMEOUT** (seq 2 · 5958 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"WAIT_TIMEOUT"}
```


## 8. 판정

> #241 재측정이다. 같은 시나리오의 이전 원본은
> [`260913-fault-injection-1-delay.md`](260913-fault-injection-1-delay.md)이고, 바뀐 것은
> **타임아웃을 재시도하지 않는 판정** 하나다(세 값 `PT5S` · `PT4S` · `retry=1`은 같다).

**질문에 대한 답: 큐에서 기다리지 않은 요청은 그렇다.**

| | #205 (260913) | #241 (260926) |
| --- | --- | --- |
| `AI_PATH_FAILED` | 10 | **18** |
| `WAIT_TIMEOUT` | 10 | **2** |
| `retry_total` | +3 | **+0** |
| `dlq_total` | +0 | **+4** |

- **타임아웃을 재시도하지 않자 첫 시도의 타임아웃(약 4.6초)에서 `AI_PATH_FAILED`로 끝났다**
  (seq 0 · 1 · 4). 이전에는 같은 자리에서 4초짜리 재시도를 걸어 5초 예산이 먼저 끝났다.
  `retry` +0 · `dlq` +4가 그 판정이 돈 흔적이다.
- **남은 `WAIT_TIMEOUT` 2건(seq 2 · 3)은 큐에서 기다린 요청이다.** 동시 5 · `parallelism` 3이라
  같은 시각(0.5초)에 들어온 다섯 중 둘이 앞의 셋이 끝날 때까지(약 4.6초) 큐에 섰고, 남은 약
  0.9초로 AI 호출을 시작했다. 예산이 호출보다 먼저 끝났다 — 계약 5절 "사유는 응답을 확정한 시점에
  먼저 마감된 쪽"의 예고된 경우다.
- **그 2건의 AI 호출은 받을 쪽이 없는 호출이었다.** 남은 0.9초로 4초 제한의 호출을 걸었다.
  스텁이라 0원이지만 실 LLM이면 유료 호출이고, 서킷에도 실패로 세어졌다(`failure` 6 =
  격리 4 + 만료 2). 남은 시간으로 호출 제한을 묶거나 호출을 시작하지 않는 판정은 이번 범위 밖이라
  #376으로 넘긴다.
- **서킷은 열렸다** (`transition{to="open"}` +1). 열린 뒤 14건은 `short_circuited`로 접혔다.
- **메인 서버는 살아 있다.** `/actuator/health` 200 유지, `tomcat.threads.busy` 최대 6 / 200,
  `recommendation.pending`이 주입 종료 후 0으로 돌아왔다(ADR-011).

