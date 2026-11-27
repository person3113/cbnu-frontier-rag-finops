# RAG 추천 서비스 트래픽 병목 분석과 FinOps

생성형 AI(RAG) 기반 문화·여가 추천 서비스를 만들고, 대규모 동시 요청에서 어디가 병목인지와
3개월 운영비를 얼마나 줄일 수 있는지를 측정한 1인 프로젝트다.

충북대학교 2026학년도 2학기 개신프론티어 Ⅰ · 2026-09 ~ 2026-12

## 무엇을 했나

메인 서버(Spring Boot)와 AI 서버(FastAPI)를 나누고, 둘 사이에 큐를 두어 AI 응답 지연이 메인 서버
스레드로 번지지 않게 했다. 큐는 Java로 직접 만든 Bounded In-Memory Queue와 Apache Kafka 두 가지로
구현해 같은 조건에서 비교했다.

비용 쪽은 Spot 인스턴스, 시맨틱 캐시, Private Subnet 격리(Public IPv4 하나), 온디맨드 배포로
3개월 총 운영비 30만 원 이하를 목표로 했다.

| 지표 | 목표 |
| --- | --- |
| `K-1`~`K-3` | VUser 1,000 동시 접속에서 에러율 1% 미만, 평균 응답 2초 미만 |
| `K-4` | 공공데이터 10,000건 이상 수집·적재 |
| `K-5` | 3개월 총 운영비 300,000원 이하 |
| `K-6` | Spot 단가 할인율 70% 이상 |
| `K-7` | 자체 큐와 Kafka 성능 비교 |

결과는 아래 리포트에 있다. 목표에 못 미친 지표도 그대로 적었다.

## 시연

배포는 온디맨드다. 상시 떠 있는 서버를 두지 않고, 시연할 때 Terraform으로 스택을 올렸다가
끝나면 내린다. 그래서 고정 URL이 없다. API 명세는 서버 없이도
[`_docs/updatable/generated/openapi.json`](_docs/updatable/generated/openapi.json)에서 볼 수 있다.

## 문서

| 문서 | 내용 |
| --- | --- |
| [`_docs/updatable/SPEC.md`](_docs/updatable/SPEC.md) | 요구사항 정의서 |
| [`_docs/updatable/ARCHITECTURE.md`](_docs/updatable/ARCHITECTURE.md) | 아키텍처 — 시스템 구성도(3.1절), 큐(4절), 캐시(5절), 인프라·비용(7절) |
| [`_docs/updatable/contracts/`](_docs/updatable/contracts/) | API · 큐 메시지 · 데이터 계약 |
| [`_docs/reports/`](_docs/reports/) | 측정 리포트 전체와 원본(`raw/`) |

주요 리포트:

- [1차 부하 판정 — 자체 큐 한계점](_docs/reports/260924-load-test-1st-inmemory.md)
- [2차 부하 판정 — Kafka](_docs/reports/261024-load-test-2nd-kafka.md)
- [자체 큐와 Kafka 비교](_docs/reports/261025-queue-comparison.md)
- [가용성 — 서킷 브레이커 장애 격리](_docs/reports/261007-availability-circuit-breaker.md)
- [프롬프트·토큰 최적화](_docs/reports/prompt-token-optimization.md)
- 방식 비교 실험 [1](_docs/reports/261114-method-arrival-comparison.md) ·
  [2](_docs/reports/261116-worker-arrival-comparison.md) ·
  [3](_docs/reports/261124-arrival-1600-comparison.md)
- [FinOps 비용 분석](_docs/reports/261117-finops-cost-analysis.md)

리포트에 나오는 `ADR-0xx`는 설계 결정 기록이다. 수업 행정 기록이 섞여 있어 이 공개본에는 넣지 않았다.
측정 원본의 AWS 계정 ID는 `000000000000`으로 가렸다.

## 구성

```
apps/api     메인 서버 — Spring Boot 4 · Java 25 (가상 스레드 측정 포함)
apps/ai      AI 서버 — FastAPI · Python 3.12 · Chroma · 로컬 임베딩 모델
infra/       Terraform(AWS) · docker compose
scripts/     인프라 운영(ops/)과 측정 집계(measure/)
```

## 실행

```bash
# 메인 서버 — JDK 25가 없으면 Gradle이 받아 온다
cd apps/api
./gradlew check build
./gradlew bootRun            # http://localhost:8080/

# AI 서버
cd apps/ai
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

컨테이너 스택과 AWS 배포는 [`infra/`](infra/)와 [`scripts/ops/README.md`](scripts/ops/README.md)에 있다.
비밀값은 `.env.example`을 복사해 채운다.
