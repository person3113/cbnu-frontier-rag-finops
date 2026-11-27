# AI 경로 처리 상한 프로브 — w1-current-via-api (#335)

- 시각: 2026-09-24T01:09:57+09:00 · 대상: `api` · 닫힌 루프(think time 0) · 단계 30초(앞 5초 집계 제외) · 발생기 4프로세스
- AI 서버 설정 지표:

```
recommendation_embedding_config_info{backend="stub",max_concurrency="2"} 1.0
recommendation_llm_config_info{provider="stub",stub_latency_ms="1100"} 1.0
```

| 동시성 | TPS | 왕복 avg | p50 | p95 | p99 | 핸들러 avg | 핸들러 밖 | 검색 avg | 검색 p95 | LLM avg | 결과 | CPU avg | 발생기 코어 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 40 | 33.7 | 1173.8 | 1152.2 | 1264.0 | 1506.5 | 1156.6 | 17.2 | None | None | None | ANSWERED 843 | ai 46.7% · api 36.0% · chroma 47.6% · postgres 1.1% | 0.2 (4프로세스) |
| 80 | 61.9 | 1295.0 | 1295.8 | 1484.2 | 1551.8 | 1274.3 | 20.7 | None | None | None | ANSWERED 1547 | ai 100.4% · api 48.3% · chroma 91.4% | 0.27 (4프로세스) |
| 160 | 70.0 | 2280.2 | 2267.3 | 2466.5 | 2561.6 | 2266.1 | 14.2 | None | None | None | ANSWERED 1751 | ai 119.0% · api 35.4% · chroma 101.6% · redis-0 1.3% · redis-1 1.4% | 0.32 (4프로세스) |
| 240 | 69.0 | 3505.0 | 3465.3 | 3775.2 | 4545.4 | 2876.1 | 628.9 | None | None | None | ANSWERED 1726 | ai 118.4% · api 38.6% · chroma 96.6% · postgres 1.5% | 0.35 (4프로세스) |
