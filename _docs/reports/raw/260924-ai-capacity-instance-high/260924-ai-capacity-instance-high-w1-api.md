# AI 경로 처리 상한 프로브 — instance-high-w1-api (#335)

- 시각: 2026-09-24T01:26:28+00:00 · 대상: `api` · 닫힌 루프(think time 0) · 단계 30초(앞 5초 집계 제외) · 발생기 2프로세스
- AI 서버 설정 지표:

```
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
```

| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 | 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 160 | 109.0 | 1486.0 | 1327.3 | 2390.2 | 3461.6 | 1309.7 | 176.2 | None | None | None | ANSWERED 2725 |  | 0.19 (2프로세스) |
| 240 | 118.6 | 2087.3 | 1666.2 | 6311.8 | 9009.1 | 1341.7 | 745.5 | None | None | None | ANSWERED 2964 |  | 0.49 (2프로세스) |
| 320 | 70.4 | 4503.5 | 4142.3 | 8380.5 | 8848.2 | 1273.9 | 3229.6 | None | None | None | ANSWERED 1760 |  | 1.28 (2프로세스) |
| 400 | 208.1 | 1816.1 | 943.0 | 6332.6 | 9037.6 | 1322.4 | 493.7 | None | None | None | ANSWERED 980 · DEGRADED:AI_PATH_FAILED 4222 |  | 1.4 (2프로세스) |
