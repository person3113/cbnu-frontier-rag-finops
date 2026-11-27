# 261007 장애 주입 — ③ 부분 실패 — 5xx 50%

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-10-06T15:47:26+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **열리는가 안 열리는가. #203이 넣은 초기 임계값(50% · 최소 5콜)의 검증이다**
- 부하: 요청 20건 · 동시 5 (재는 것은 처리량이 아니라 상태 전이다)
- 스냅샷 원본: `261007-fault-injection/`

## 1. 적용된 설정

**회차 조건은 설정 파일이 아니라 여기서 읽는다** (`env` · `configprops`는 닫혀 있다, #109).

**메인 서버**

- `recommendation_dispatch_config_info` — `ai_request_timeout=PT4S` · `capacity=10` · `dlq_capacity=100` · `impl=inmemory` · `parallelism=3` · `retry=1` · `wait_timeout=PT5S`
- `recommendation_ai_circuit_config_info` — `enabled=true` · `failure_rate_threshold=50` · `minimum_number_of_calls=5` · `permitted_calls_in_half_open=3` · `sliding_window_size=10` · `wait_duration_in_open_state=PT10S`

**AI 서버**

- `recommendation_fault_injection_config_info` — `delay_ms=2000` · `mode=error` · `rate=0.5` · `timeout_delay_ms=6000`
- `recommendation_llm_config_info` — `provider=stub` · `stub_latency_ms=1100`
- `recommendation_embedding_config_info` — `backend=local` · `max_concurrency=2`


## 2. 응답 분포

| 상태 · outcome · 사유 · 근거항목 | 건수 |
| --- | --- |
| `200 · ANSWERED · - · items=5` | 16 |
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 4 |

- 응답시간 최소 238 ms · 중앙 1915 ms · 최대 3608 ms **(로컬 수치다. 위 경고 참고)**

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 15개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **6** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **5** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **closed**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 20 | **+20** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 0 | **+0** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 4 | **+4** |
| `recommendation_wait_timeout_total` | 0 | 0 | **+0** |
| `recommendation_ai_call_total{outcome="failure"}` | 0 | 4 | **+4** |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 0 | 0 | **+0** |
| `recommendation_ai_call_total{outcome="success"}` | 0 | 16 | **+16** |
| `recommendation_ai_circuit_transition_total{to="closed"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="half_open"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="open"}` | 0 | 0 | **+0** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 10 | **+10** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 4 | **+4** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_outcome_total{outcome="ANSWERED"}` | 0 | 16 | **+16** |
| `recommendation_llm_call_total{outcome="success",provider="stub"}` | 0 | 16 | **+16** |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **30건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 7. 응답 본문 표본

**200·ANSWERED·** (seq 0 · 2387 ms)

```json
{"outcome":"ANSWERED","answer":"스텁 응답입니다. 실제 LLM 호출이 아닙니다.","items":[{"contentId":"3346724","contentType":"TOURIST_SPOT","title":"아름드리소공원","description":"대전에 위치한 아름드리소공원은 조용한 분위기로, 산책로와 작은 정자가 마련되어 있어 휴식을 취하기에 좋다. 또한 넓은 호수와 푸른 숲으로 둘러싸여 있어 주변의 아름다운 경치를 감상하면서 가족과 함께 산책하기에 이상적인 장소이다. 어린이 놀이터, 운동 시설 등 여러 시설이 있다. 대전 서구의 숨은 명소로 현지인들이 자주 방문하는 곳으로 최근에는 SNS에서 사진 명소로 알려지기 시작하였고 많은 방문객들이 찾아오는 곳이 되었다.","address":"대전광역시 서구 도안동 2377","eventPeriod":null},{"contentId":"2384827","contentType":"TOURIST_SPOT","title":"대전의 즐거운 공부나들이 코스","description":"지구의 나이는 얼마나 될까? 우주 속 지구는 어떤 존재일까? 어린이들의 궁금증은 무한하다. 대전에 가면 지구에 대해 다양하게 보고 관찰하고 배울 수 있는 박물관과 연구센터들이 많다. 약간은 생소하고 딱딱해 보이지만 신기한 것이 많은 지질 박물관부터 시민 천문대, 천연기념물센터, 창의발면체험관까지 둘러보는 코스다.","address":null,"eventPeriod":null},{"contentId":"2758646","contentType":"TOURIST_SPOT","title":"마치광장","description":"대전 서구에 위치한 마치광장은 다양한 먹거리와 음식점, 카페가 가득한 광장이다. 이외에도 아이들이 즐길 수 있는 놀이시설이 있어 가족과 함께 둘러보기에도 적합하다. 광장 중심에서는 유아 전동차를 대여 할 수 있어 영유아 부터 초등학생 아이들까지 전동차를 타며 즐기는 아이들의 모습을 볼 수 있다. 아이들의 노는 모습을 지켜보며 부모님들은 쉴 수 있고 광장에는 은행, 마트, 공원도 갖추고 있어 가볍게 산책을 즐기기에도 좋다. 광장 옆의 하천 주변으로는 꽃도 피어 있어 계절에 따라 변화하는 모습도 볼 수 있다.","address":"대전광역시 서구 구봉로131번길 27","eventPeriod":null},{"contentId":"1968521","cont …(잘림, 전체는 요청 CSV와 같은 회차의 응답이다)
```

**200·DEGRADED·AI_PATH_FAILED** (seq 4 · 2382 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```


## 8. 판정

> **판정 문장은 회차를 읽고 사람이 적는다.** 스크립트는 위 수치까지다. 같은 시나리오를 다시 돌리면 이 파일을 덮어쓰므로, 재실행 전에 판정을 옮겨 둔다.

판정은 [`261007-availability-circuit-breaker.md`](../261007-availability-circuit-breaker.md)에 있다 (#37).
