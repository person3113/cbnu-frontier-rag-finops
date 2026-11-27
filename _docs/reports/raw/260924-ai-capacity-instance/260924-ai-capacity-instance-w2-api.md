# AI 경로 처리 상한 프로브 — instance-w2-api (#335)

- 시각: 2026-09-24T01:14:17+00:00 · 대상: `api` · 닫힌 루프(think time 0) · 단계 30초(앞 5초 집계 제외) · 발생기 2프로세스
- AI 서버 설정 지표:

```
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
```

| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 | 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | 9.0 | 1127.2 | 1126.0 | 1148.0 | 1158.1 | 1110.9 | 16.4 | None | None | None | ANSWERED 226 |  | 0.02 (2프로세스) |
| 20 | 17.6 | 1125.4 | 1121.5 | 1142.2 | 1240.4 | 1112.4 | 12.9 | None | None | None | ANSWERED 440 |  | 0.03 (2프로세스) |
| 40 | 35.6 | 1124.3 | 1119.3 | 1152.0 | 1190.0 | 1114.1 | 10.3 | None | None | None | ANSWERED 891 |  | 0.06 (2프로세스) |
| 80 | 71.7 | 1123.5 | 1118.0 | 1155.0 | 1204.4 | 1115.1 | 8.3 | None | None | None | ANSWERED 1792 |  | 0.1 (2프로세스) |
| 160 | 132.1 | 1208.7 | 1182.0 | 1391.5 | 1527.4 | 1179.1 | 29.6 | None | None | None | ANSWERED 3302 |  | 0.21 (2프로세스) |
