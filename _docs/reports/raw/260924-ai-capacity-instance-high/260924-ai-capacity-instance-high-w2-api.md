# AI 경로 처리 상한 프로브 — instance-high-w2-api (#335)

- 시각: 2026-09-24T01:31:47+00:00 · 대상: `api` · 닫힌 루프(think time 0) · 단계 30초(앞 5초 집계 제외) · 발생기 2프로세스
- AI 서버 설정 지표:

```
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
```

| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 | 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 160 | 127.0 | 1259.5 | 1197.9 | 3936.7 | 6775.6 | 1599.6 | -340.2 | None | None | None | ANSWERED 879 · DEGRADED:AI_PATH_FAILED 2297 |  | 0.43 (2프로세스) |
| 240 | 78.3 | 3083.7 | 3101.5 | 3708.7 | 4013.9 | 1892.7 | 1191.0 | None | None | None | ANSWERED 1958 |  | 0.28 (2프로세스) |
| 320 | 77.4 | 4185.9 | 4232.6 | 5537.3 | 6329.4 | -157998.2 | 162184.1 | None | None | None | ANSWERED 1934 |  | 0.29 (2프로세스) |
| 400 | 57.2 | 6919.6 | 6094.2 | 14175.3 | 17072.2 | 2034.0 | 4885.6 | None | None | None | ANSWERED 1421 · DEGRADED:AI_PATH_FAILED 9 |  | 0.78 (2프로세스) |
