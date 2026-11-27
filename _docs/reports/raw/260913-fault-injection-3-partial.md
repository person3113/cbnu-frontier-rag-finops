# 260913 장애 주입 — ③ 부분 실패 — 5xx 50%

> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다.

- 측정: 2026-09-12T15:04:20+00:00 (UTC)
- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`
- 판정 질문: **열리는가 안 열리는가. #203이 넣은 초기 임계값(50% · 최소 5콜)의 검증이다**
- 부하: 요청 20건 · 동시 5 (재는 것은 처리량이 아니라 상태 전이다)
- 스냅샷 원본: `260913-fault-injection/`

## 1. 적용된 설정

**회차 조건은 설정 파일이 아니라 여기서 읽는다** (`env` · `configprops`는 닫혀 있다, #109).

**메인 서버**

- `recommendation_dispatch_config_info` — `ai_request_timeout=PT4S` · `capacity=10` · `dlq_capacity=100` · `impl=inmemory` · `parallelism=3` · `retry=1` · `wait_timeout=PT5S`
- `recommendation_ai_circuit_config_info` — `enabled=true` · `failure_rate_threshold=50` · `minimum_number_of_calls=5` · `permitted_calls_in_half_open=3` · `sliding_window_size=10` · `wait_duration_in_open_state=PT10S`

**AI 서버**

- `recommendation_fault_injection_config_info` — `delay_ms=2000` · `mode=error` · `rate=0.5` · `timeout_delay_ms=6000`
- `recommendation_llm_config_info` — `provider=stub` · `stub_latency_ms=1100`
- `recommendation_embedding_config_info` — `backend=stub` · `max_concurrency=2`


## 2. 응답 분포

| 상태 · outcome · 사유 · 근거항목 | 건수 |
| --- | --- |
| `200 · ANSWERED · - · items=5` | 17 |
| `200 · DEGRADED · AI_PATH_FAILED · items=0` | 3 |

- 응답시간 최소 39 ms · 중앙 1378 ms · 최대 2381 ms **(로컬 수치다. 위 경고 참고)**

## 3. 메인 서버 생존

- `/actuator/health` 응답 코드: [200] (표본 13개 · 0.5초 간격)
- `tomcat.threads.busy` 최대 **6** / `config.max` 200
- `recommendation.pending` 부하 중 최대 **5** · 주입 종료 후 **0.0** (0으로 돌아와야 한다, ADR-011)
- 회차 종료 시 서킷 상태: **closed**

## 4. 카운터 델타 — 메인 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_dispatch_total{impl="inmemory",outcome="accepted"}` | 0 | 20 | **+20** |
| `recommendation_dispatch_total{impl="inmemory",outcome="rejected"}` | 0 | 0 | **+0** |
| `recommendation_degraded_total{reason="AI_PATH_FAILED"}` | 0 | 3 | **+3** |
| `recommendation_wait_timeout_total` | 0 | 0 | **+0** |
| `recommendation_ai_call_total{outcome="failure"}` | 0 | 3 | **+3** |
| `recommendation_ai_call_total{outcome="short_circuited"}` | 0 | 0 | **+0** |
| `recommendation_ai_call_total{outcome="success"}` | 0 | 17 | **+17** |
| `recommendation_ai_circuit_transition_total{to="closed"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="half_open"}` | 0 | 0 | **+0** |
| `recommendation_ai_circuit_transition_total{to="open"}` | 0 | 0 | **+0** |
| `recommendation_retry_total{impl="inmemory"}` | 0 | 6 | **+6** |
| `recommendation_dlq_total{impl="inmemory"}` | 0 | 3 | **+3** |
| `recommendation_result_orphaned_total` | 0 | 0 | **+0** |

## 5. 카운터 델타 — AI 서버

| 지표 | 전 | 후 | 델타 |
| --- | --- | --- | --- |
| `recommendation_outcome_total{outcome="ANSWERED"}` | 0 | 17 | **+17** |
| `recommendation_llm_call_total{outcome="success",provider="stub"}` | 0 | 17 | **+17** |

- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **26건**
  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 않는다 — 수신 여부의 원본은 접근 로그다)
  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` 모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` 모드라 이 함정에 걸리지 않는다).

## 7. 응답 본문 표본

**200·ANSWERED·** (seq 0 · 1377 ms)

```json
{"outcome":"ANSWERED","answer":"스텁 응답입니다. 실제 LLM 호출이 아닙니다.","items":[{"contentId":"126508","contentType":"TOURIST_SPOT","title":"국립중앙과학관","description":"대전 유성구에 있는 국내 최대 규모의 종합 과학관이다. 자연사관·과학기술관·천체관 등 상설 전시관과 실내 체험 공간이 있어 날씨와 무관하게 관람할 수 있고, 어린이 동반 가족 단위 관람객이 많다.","address":"대전광역시 유성구 대덕대로 481","eventPeriod":null},{"contentId":"128456","contentType":"TOURIST_SPOT","title":"대전시립미술관","description":"대전 서구 둔산대공원 안에 있는 공립 미술관이다. 기획 전시 위주로 운영하며 실내 관람 동선이 길지 않아 반나절 일정에 맞다. 인근에 이응노미술관과 한밭수목원이 붙어 있어 함께 둘러보기 좋다.","address":"대전광역시 서구 둔산대로 155","eventPeriod":null},{"contentId":"132277","contentType":"TOURIST_SPOT","title":"한밭수목원","description":"둔산대공원 안에 조성된 도심 인공 수목원으로 동원·서원·열대식물원으로 나뉜다. 열대식물원은 실내라 겨울과 우천 시에도 관람할 수 있다. 입장료가 없고 주차 공간이 넓다.","address":"대전광역시 서구 둔산대로 169","eventPeriod":null},{"contentId":"140912","contentType":"CULTURAL_EVENT","title":"대전사이언스페스티벌","description":"대전 엑스포과학공원 일대에서 매년 가을에 열리는 과학 축제다. 체험 부스와 전시가 주를 이루며 상당수 프로그램이 실내 전시관에서 진행된다. 초·중등 자녀를 동반한 관람객 비중이 높다.","address":"대전광역시 유성구 대덕대로 480","eventPeriod":{"startDate":"2026-10-16","endDate":"2026-10-20"}},{"contentId":"141830","contentType":"CULTURAL_EVENT","title":"대전 0시 축제","description":"대전역에서 옛 충남도청까지 이어지는 중앙로 일대에서 열리는 도심형 축 …(잘림, 전체는 요청 CSV와 같은 회차의 응답이다)
```

**200·DEGRADED·AI_PATH_FAILED** (seq 12 · 1065 ms)

```json
{"outcome":"DEGRADED","answer":null,"items":[],"degradedReason":"AI_PATH_FAILED"}
```


## 8. 판정

**질문에 대한 답: 열리지 않는다. 그리고 그게 맞다 — 임계값을 고치지 않는다.**

- 주입은 50%였지만 **서킷이 본 실패율은 15%(3/20)다.** 재시도 1회가 실패의 대부분을 흡수했고
  (`retry` +6), 흡수하지 못한 3건만 최종 실패로 세어졌다(계약 11.1 "재시도 실패는 서킷에 한 번만").
  `failure-rate-threshold: 50`을 넘길 수 없는 구조다.
- **이 부하에서는 안 여는 게 맞다.** 요청 20건 중 17건이 정상 답변을 받았고, 메인 서버 지표에
  이상이 없다. 여기서 서킷이 열렸다면 답변을 받을 수 있었던 17건까지 근거 없는 저하로 바뀐다.
- **그래서 ②·③을 다시 돌리지 않았다.** #205 본문의 "임계값을 고쳤으면 다시 돈다"는 조건부이고,
  고칠 근거가 나오지 않았다. 계약 10절의 해당 행을 이 결과로 갱신했다.
- 남는 관측: 3건은 저하로 끝났고 DLQ에 3건이 격리됐다(`dlq` +3). **DLQ 적재는 `K-1` 에러율이
  아니다**(계약 5절) — 그 요청들은 이미 `200` 저하로 응답을 받았다.

