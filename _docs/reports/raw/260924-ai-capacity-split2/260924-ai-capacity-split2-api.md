# AI 경로 처리 상한 프로브 — split2-api (#335)

- 시각: 2026-09-24T05:47:29+00:00 · 대상: `api` · 닫힌 루프(think time 0) · 단계 30초(앞 5초 집계 제외) · 발생기 2프로세스
- AI 서버 설정 지표:

```
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
```

| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 | 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 160 | 140.7 | 1134.9 | 1122.0 | 1234.9 | 1304.0 | 1121.9 | 13.0 | None | None | None | ANSWERED 3518 |  | 0.19 (2프로세스) |
| 200 | 172.5 | 1159.6 | 1132.4 | 1308.9 | 1519.0 | 1143.7 | 15.9 | None | None | None | ANSWERED 4312 |  | 0.25 (2프로세스) |
| 240 | 171.7 | 1389.8 | 1363.9 | 1559.1 | 1618.9 | 1146.2 | 243.6 | None | None | None | ANSWERED 4292 |  | 0.24 (2프로세스) |
| 280 | 156.7 | 1838.2 | 1585.2 | 4821.9 | 7093.7 | 1139.1 | 699.0 | None | None | None | ANSWERED 3917 |  | 0.58 (2프로세스) |
| 320 | 173.7 | 1833.8 | 1832.0 | 1968.5 | 2005.7 | 1135.7 | 698.1 | None | None | None | ANSWERED 4343 |  | 0.27 (2프로세스) |
