# 11월 수행보고서용 AWS gross 잠정 조회

- 조회 시각: 2026-11-23 09:08 KST
- 실행: `powershell -NoProfile -ExecutionPolicy Bypass -File scripts/ops/collect-aws-cost.ps1 -Month 2026-11 -Print`
- 조회 구간: `2026-11-01` 이상 `2026-11-24` 미만. 진행 중인 달이며 Cost Explorer 반영 지연도 남는다.
- 집계: 크레딧 차감 전 `Usage` gross. 환율은 기존 규칙의 1달러당 1,400원이다.
- 확정값은 12월 초 같은 명령으로 `aws-cost-2026-11.md`를 생성해 갱신한다.

| 항목 | 조회값 |
| --- | ---: |
| AWS gross | $14.7889 |
| 원화 환산 | 20,704원 |
| 적용 크레딧 | -$14.7889 |
| 11월 AWS 내부 상한 | 50,000원 (ADR-047) |
| 11월 원래 예상액 | 20,300원 (예상 대비 +404원) |

| 서비스 | gross |
| --- | ---: |
| Amazon Elastic Compute Cloud - Compute | $10.4852 |
| EC2 - Other | $3.3612 |
| AWS Cost Explorer | $0.3700 |
| Amazon Simple Storage Service | $0.2911 |
| Amazon EC2 Container Registry (ECR) | $0.1447 |
| Amazon Virtual Private Cloud | $0.1367 |

## Spot 단가 할인율 및 폴백 현황 (잠정, ADR-049)

- 11월 13일 `ap-northeast-2b` Spot 용량 부족에 따라 11월 방식 비교 측정은 온디맨드로 전환했다(ADR-047).
- 전체 컴퓨트 가동시간 `156.55`시간 중 온디맨드 폴백이 `151.74`시간(**96.9%**)이고, Spot 가동시간은 `4.81`시간(3.1%)이다.
- `K-6` ① Spot 시간만 할인율은 **66.1%**(`c7i-flex.large` 64.8% · `m7i-flex.large` 68.8% · `t4g.small` 65.1%, 표본 4.81시간으로 작음), ② 폴백 포함 실제 할인율은 **2.2%**다.
- 보조 지표인 온디맨드 24/7 기준선($251.8679 = 352,615원) 대비 절감률은 94.1%이나 가동시간 축소 효과여서 주 지표로 인용하지 않는다.
- `EC2 - Other`($3.3612) 중 `APN2-EBS:VolumeUsage.gp2`($2.4557)와 `APN2-EBS:SnapshotUsage`($0.3500)는 10월과 마찬가지로 프로젝트 Terraform(`gp3` 전용) 밖 계정 단위 잔존 리소스 가능성이 높아 12월 확정 정산 전 콘솔 확인 대상이다.
- 외부 LLM API 지출은 미확인이다(부하 측정은 스텁 고정).
