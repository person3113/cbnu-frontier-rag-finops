# scripts — 인프라 운영과 측정, 제출물 변환

**애플리케이션 코드를 두지 않는다.** 공공데이터 수집·정제·적재는 임베딩을 만드는 코드가
온라인 경로와 같아야 해서 `apps/ai/batch/`에 있다.
근거와 전체 구조는 [`_docs/updatable/ARCHITECTURE.md` 2절](../_docs/updatable/ARCHITECTURE.md).

| 하위 | 역할 | 언제 |
| --- | --- | --- |
| `ops/` | 온디맨드 기동·정지, Spot 회수 재기동 (AWS CLI) | #22 |
| `verify/` | PR 전 검증 — `verify-before-pr.sh` | 스택 확정 후 |
| `measure/` | 측정 회차 전후 스냅샷 → `_docs/reports/raw/` | #35 |
| `admin/` | 교과 제출물 변환 — 결과보고서 원고 → 학교 [서식 5] hwpx, 구성도 PNG. pyhwpxlib 환경의 파이썬으로 돈다 | #503 |

**Terraform은 리소스의 정의, 여기는 운영 액션이다.** 인스턴스를 `terraform apply`로 껐다 켜지
않는다 ([ADR-003](../_docs/decisions/ADR-003-on-demand-deployment.md)).

> 하위 디렉터리는 **첫 스크립트가 생길 때 만든다.** 빈 디렉터리를 미리 두지 않는다.
