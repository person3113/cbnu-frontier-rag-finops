# 260913 장애 주입 — ⑥ 대조군 — circuit.enabled=false로 ②를 한 번 더

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-09-12T15:06:07+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **서킷이 없을 때와의 차이가 이 과제의 주장이다. 없으면 '살아남았다'는 말의 비교 대상이 없다**
- 부하: 요청 20건 · 동시 5 (재는 것은 처리량이 아니라 상태 전이다)
- 스냅샷 원본: `260913-fault-injection/`

## 1. 적용된 설정

**회차 조건은 설정 파일이 아니라 여기서 읽는다** (`env` · `configprops`는 닫혀 있다, #109).

**메인 서버**

- `recommendation_dispatch_config_info` — `ai_request_timeout=PT4S` · `capacity=10` · `dlq_capacity=100` · `impl=inmemory` · `parallelism=3` · `retry=1` · `wait_timeout=PT5S`
- `recommendation_ai_circuit_config_info` — `enabled=false` · `failure_rate_threshold=50` · `minimum_number_of_calls=5` · `permitted_calls_in_half_open=3` · `sliding_window_size=10` · `wait_duration_in_open_state=PT10S`

**AI 서버**

- `recommendation_fault_injection_config_info` — `delay_ms=2000` · `mode=error` · `rate=1.0` · `timeout_delay_ms=6000`
- `recommendation_llm_config_info` — `provider=stub` · `stub_latency_ms=1100`
- `recommendation_embedding_config_info` — `backend=stub` · `max_concurrency=2`


## 2. 응답 분포

| 상태 · outcome · 사유 · 근거항목 | 건수 |
| --- | --- |
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 20 |

- 응답시간 최소 30 ms · 중앙 66 ms · 최대 354 ms **(로컬 수치다. 위 경고 참고)**

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 2개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **6** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **0** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **unknown**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 20 | **+20** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 0 | **+0** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 20 | **+20** |
| `recommendation_wait_timeout_total` | 0 | 0 | **+0** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 20 | **+20** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 20 | **+20** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| (표본 없음 — 이 계층을 지나 완료된 요청이 없다) | | | |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **40건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 7. 응답 본문 표본

**200·DEGRADED·AI_PATH_FAILED** (seq 0 · 354 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```


## 8. 판정

**질문에 대한 답: 차이가 분명하다 — AI 서버가 계속 얻어맞는다.**

같은 주입(`error` 100% · 20건)을 ②와 ⑥에서 돌린 결과다. **응답만 보면 둘이 같다** —
20건 전부 `200` + `AI_PATH_FAILED`이고 응답시간도 비슷하다. 갈리는 것은 **AI 서버가 받는 부하**다.

| | ② 서킷 켬 | ⑥ 서킷 끔 (이 회차) |
| --- | --- | --- |
| `recommendation_ai_circuit_config_info{enabled}` | `true` | **`false`** |
| AI 서버 접근 로그 증가분 (본 부하 20건) | **10건** | **40건** |
| `recommendation_ai_call_total{outcome="failure"}` | 5 | 20 |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 35 | **0** |
| `recommendation_retry_total` | 5 | 20 |
| `recommendation_dlq_total` | 5 | 20 |

- **서킷이 없으면 요청 20건이 재시도까지 40번의 HTTP 호출로 장애 중인 AI 서버에 그대로 간다.**
  서킷이 있으면 5건에서 판정이 끝나고 나머지는 호출 없이 접힌다 — 장애 구간에 벤더·AI 서버로
  나가는 호출이 **1/4**이 된다. 유료 프로바이더였다면 그 차이가 그대로 `K-5`다.
- **주의: 이 회차에서 "메인 서버가 죽었다"는 관측은 없다.** `error` 주입은 AI 서버가 즉시
  `500`을 주므로 서킷이 없어도 스레드가 오래 묶이지 않는다(busy 최대 6 / 200). 스레드 점유
  차이를 보려면 **①의 `timeout` 주입을 서킷 없이 한 번 더** 돌려야 한다 — #37이 그 비교가
  필요하다고 판단하면 `--scenario 1-delay`에 `RECOMMENDATION_AI_CIRCUIT_ENABLED=false`를
  얹어 한 회차 더 돌린다.
- **⑥의 첫 회차는 `enabled=true`로 돌았다.** compose가 그 환경변수를 api 컨테이너에 넘기지
  않아서였고, `recommendation_ai_circuit_config_info` 라벨이 그 사실을 잡았다. 같은 PR에서
  compose에 한 줄을 넣어 고쳤다 — **대조군 회차를 원본에서 식별할 수단이 그 라벨뿐이라는
  계약 11.7의 이유가 그대로 증명된 자리다.**

