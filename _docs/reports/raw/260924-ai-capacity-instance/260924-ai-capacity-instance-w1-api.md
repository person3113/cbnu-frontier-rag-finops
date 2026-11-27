# AI 경로 처리 상한 프로브 — instance-w1-api (#335)

- 시각: 2026-09-24T01:08:23+00:00 · 대상: `api` · 닫힌 루프(think time 0) · 단계 30초(앞 5초 집계 제외) · 발생기 2프로세스
- AI 서버 설정 지표:

```
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
```

| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 | 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | 9.1 | 1126.6 | 1123.6 | 1150.8 | 1168.0 | 1110.7 | 15.9 | None | None | None | ANSWERED 228 |  | 0.02 (2프로세스) |
| 20 | 17.6 | 1124.0 | 1121.9 | 1142.4 | 1150.9 | 1112.3 | 11.7 | None | None | None | ANSWERED 440 |  | 0.03 (2프로세스) |
| 40 | 35.6 | 1121.3 | 1118.0 | 1144.2 | 1182.6 | 1112.1 | 9.2 | None | None | None | ANSWERED 889 |  | 0.05 (2프로세스) |
| 80 | 70.9 | 1130.5 | 1121.0 | 1193.4 | 1224.6 | 1119.0 | 11.5 | None | None | None | ANSWERED 1773 |  | 0.1 (2프로세스) |
| 160 | 130.8 | 1229.4 | 1198.2 | 1499.7 | 1604.3 | 1192.5 | 36.9 | None | None | None | ANSWERED 3271 |  | 0.21 (2프로세스) |
