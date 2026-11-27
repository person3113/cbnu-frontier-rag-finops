# 리포트 — 과제 산출물

이수계획서가 약속한 산출물은 배포 URL 하나를 빼면 **전부 여기 있는 문서다.**
곁다리 문서가 아니라 이 과제의 결과물 그 자체다.

## 작성 예정 목록

| 리포트 | 시점 | 근거 데이터 | 상태 |
| --- | --- | --- | --- |
| 요구사항 정의서 · 아키텍처 다이어그램 | 9월 | `updatable/SPEC.md`, `ARCHITECTURE.md` | 미착수 |
| API 명세서 (Swagger) | 10월~ | 코드에서 자동 생성 | 미착수 |
| **[프롬프트·토큰 최적화 전후 비교](prompt-token-optimization.md)** | 10월 | `raw/260912-token-density.md`, `raw/260912-prompt-p2-regression.md`, `raw/260921-context-output-limits.md` | **완료 (#201)** — LLM 토큰 쪽의 유일한 원본 |
| **자체 큐 vs Kafka 성능 비교 리포트** | 11~12월 | `raw/` nGrinder 결과 | 미착수 |
| **[1차 본 측정 판정 — 한계점 · `K-1`~`K-3` · `Q-8`](260924-load-test-1st-inmemory.md)** | 9월(당김) | `raw/260924-queue-round1.md` · `raw/260924-*-vu1000.*` | **완료 (#212)** — arm B · D 달성, 자체 큐 기준선(arm C) `K-3` 미달 · `Q-8` 5초 확정 |
| **[1차 A~D 방법 비교 — 그래프·면담용 중간 분석](261018-load-test-1st-method-comparison.md)** | 10월 | 9월 24일 원본 · 위 #212 판정 | **완료 (#440)** — 시간축·응답 구성·AI CPU 그래프, 재집계 차이와 관측 한계 명시 |
| 부하 테스트 결과 · 성능 튜닝 리포트 | 11~12월 | `raw/261101-*` · 위 1차·2차 판정 | 진행 중 (#39) — [새 진단 기준선 obs on/off 검증 (#416)](261101-diagnostic-obs-validation.md) 완료 · [대표 A·C·D 비교와 병목 판정 (#406)](261110-representatives-comparison.md) 초안 · [방식 비교 실험 1 — 0초·300 RPS 고정 유입률 16회 (#474)](261114-method-arrival-comparison.md) 초안 · [방식 비교 실험 2 — 스레드 200 고정, 워커 20·40·80 × 자체 큐·Kafka (#475)](261116-worker-arrival-comparison.md) 초안 |
| **[가용성 확보 보고서 — 서킷 브레이커 장애 격리 검증](261007-availability-circuit-breaker.md)** | 10월(당김) | `raw/261007-fault-injection-*.md` — 시나리오 7종(서킷 켬/끔 대조 포함) · `raw/261007-fault-injection-highload/` | **완료 (#37)** — 생존은 큐 계층이 만들고 서킷은 하류 호출·대기 시간을 줄인다. 지속 부하 비교는 #422 |
| **FinOps 비용 분석 보고서** | 12월 | `raw/aws-cost-*.md` (매달 쌓임), [`prompt-token-optimization.md`](prompt-token-optimization.md)(LLM 토큰·단가) | 미착수 (#40) |

## `raw/` — 측정 원본

**리포트만 남기고 원본을 버리지 않는다.** 재현하려고 또 돈을 쓰게 된다.

파일명: `YYMMDD-<대상>-<조건>.<확장자>`

```
261201-queue-inmemory-vu1000.csv
261201-queue-kafka-vu1000.csv
261203-circuitbreaker-failover.log
261210-llm-token-usage.json
```

**월별 비용 집계만 날짜 접두사를 안 쓴다** — `aws-cost-2026-09.md`처럼 **대상 달**로 이름을
붙인다. 나머지 원본은 한 번 재고 끝나는 측정이지만 이건 **청구가 확정되면 같은 달을 다시
뽑아 덮는** 파일이라, 뽑은 날짜를 파일명에 박으면 같은 달의 잠정본과 확정본이 두 파일로
갈린다. 조회 시각은 파일 안에 적힌다. 만드는 명령은
[`scripts/ops/README.md`](../../scripts/ops/README.md) "월별 비용 집계", 산식은
[ADR-024](../decisions/ADR-024-cost-baseline-method.md).

## 측정 전 확인

- 측정 지점이 코드에 있는가? ([`../updatable/ARCHITECTURE.md`](../updatable/ARCHITECTURE.md) 8절)
- 예상 비용을 계산했는가? ([`../updatable/CONVENTIONS.md`](../updatable/CONVENTIONS.md) 1절)
- 같은 조건으로 재실행할 수 있는 스크립트가 있는가?

> ⚠️ **12월 일정 주의.** 수행보고서 마감(12-13)과 결과보고서·영상 마감(12-16)이 사흘 간격이다.
> 부하 테스트와 FinOps 정산은 **12-08까지** 끝나 있어야 리포트를 쓸 시간이 남는다.
