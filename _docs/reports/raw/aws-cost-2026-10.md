# AWS 월별 비용 집계 — 2026-10

- Issue: #152 · 부모 epic #22 · 소비처 #40(FinOps 비용 분석 보고서, 12월)
- 뽑은 명령: `powershell -ExecutionPolicy Bypass -File scripts\ops\collect-aws-cost.ps1 -Month 2026-10`
- 조회 시각: 2026-11-17 20:19 · 구간 `2026-10-01 ~ 2026-11-01` (End는 열린 구간)
- 환율: 1 USD = 1400 원 (ADR-003 산정과 같은 값)
- 집계 규칙: **크레딧 차감 전 gross** · 산식은 [ADR-024](../../decisions/ADR-024-cost-baseline-method.md) · Spot 단가 축은 [ADR-049](../../decisions/ADR-049-k6-spot-unit-price-primary.md)

---

## 1. 요약

| 항목 | 값 |
| --- | --- |
| 실제 gross 지출 | $2.3400 = 3,276원 |
| 적용된 크레딧 | $-2.3400 |
| **`K-6` ① Spot 시간만의 할인율** (같은 시간 온디맨드 대비) | **82.9%** (목표 70%, ADR-049) |
| **`K-6` ② 폴백 포함 실제 할인율** | **70.9%** |
| 온디맨드 폴백 시간 비중 | 22.2% (8.14 / 36.61시간) |
| (보조) 온디맨드 24/7 환산 기준선 | $179.2271 = 250,918원 |
| (보조) 24/7 대비 절감률 | 98.7% — 가동시간 축소 효과가 대부분이라 주 지표가 아니다 |
| `CONVENTIONS.md` 1절 예상액 | 13,600원 |
| 예상 대비 차이 | -10,324원 |

## 2. 인스턴스별 가동시간과 두 축 분해

**절감의 두 축을 합쳐 놓지 않는다.** Spot 할인은 단가를 낮추고 가동시간 축소는 시간을 줄인다.
합쳐 놓으면 ADR-003이 `안 1`(Spot 상시 가동)을 62.6%로 탈락시킨 근거가 리포트에서 사라진다.

| 타입 | 대수 | 실제 가동 | 실제 지출 | Spot 단가 | 단가 출처 | 온디맨드 단가 | 24/7 기준선 | Spot 할인분 | 가동시간 축소분 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `c7i-flex.large` | 1 | 19.73시간 | $0.4675 | $0.0237 | 실효(청구액/시간) | $0.0958 | $69.9048 | $52.6097 | $16.8276 |
| `m7i-flex.large` | 1 | 5.76시간 | $0.2146 | $0.0373 | 실효(청구액/시간) | $0.1177 | $85.9283 | $58.7193 | $26.9944 |
| `t4g.small` | 1 | 6.57시간 | $0.0178 | $0.0027 | 실효(청구액/시간) | $0.0208 | $15.1840 | $13.2110 | $1.9553 |

기준선 가동시간은 타입당 730 시간 × 대수다. 온디맨드 단가는 스크립트 상수(AWS 공개 가격 파일, ADR-037)다.

**Spot 단가는 Spot과 온디맨드 폴백(`BoxUsage`, `-OnDemand` 기동분)을 합친 실효값이다.** 폴백 비중이 크면 이 값이
온디맨드 단가에 가까워지고 `Spot 할인분`이 그만큼 작아진다. 아래 표가 그 비중과 단가 대조다.

| 타입 | 온디맨드 폴백 시간 | 폴백 비중 | `BoxUsage` 실효 단가 | 상수 대조 |
| --- | --- | --- | --- | --- |
| `c7i-flex.large` | 2.23시간 | 11.3% | $0.0958 | 일치 |
| `m7i-flex.large` | 0.65시간 | 11.2% | $0.1177 | 일치 |
| `t4g.small` | 0.72시간 | 10.9% | $0.0000 | 0원 청구 — 대조 제외 |

### Spot 단가 축 — 타입별 (ADR-049)

| 타입 | Spot 시간 | Spot 지출 | 같은 시간 온디맨드 환산 | ① Spot 할인율 | 폴백(`BoxUsage`) 시간 | 폴백 지출 |
| --- | --- | --- | --- | --- | --- | --- |
| `c7i-flex.large` | 17.51시간 | $0.2543 | $1.6763 | 84.8% | 2.23시간 | $0.2132 |
| `m7i-flex.large` | 5.11시간 | $0.1386 | $0.6018 | 77.0% | 0.65시간 | $0.0761 |
| `t3.micro` | 0.00시간 | $0.0000 | Spot 시간 없음 — 폴백 지출만 ②에 포함 | — | 0.05시간 | $0.0006 |
| `t3.small` | 0.00시간 | $0.0000 | Spot 시간 없음 — 폴백 지출만 ②에 포함 | — | 4.50시간 | $0.1171 |
| `t4g.small` | 5.85시간 | $0.0178 | $0.1217 | 85.4% | 0.72시간 | $0.0000 |

① = 1 − Spot 지출 ÷ (Spot 시간 × 온디맨드 단가). ② = 1 − (Spot 지출 + 폴백 지출) ÷ (Spot 시간 × 온디맨드 단가 + 폴백 지출).
폴백 지출은 청구액이 곧 온디맨드 가격이라 그대로 분모에 들어간다.

## 3. 기준선 구성

| 항목 | 산식 | 금액 |
| --- | --- | --- |
| 컴퓨트 (온디맨드 24/7) | 위 표의 `24/7 기준선` 합 | $171.0171 |
| EBS gp3 | $0.0912/GB·월 × 50GB | $4.5600 |
| Public IPv4 | $0.0050/시 × 730 시 × 1 | $3.6500 |
| **합계** | | **$179.2271** |

> **기준선과 실제 지출은 대칭이 아니다.** 기준선은 ADR-003 비교표와 같은 정의라 컴퓨트·EBS·IPv4만
> 세는데, 실제 지출에는 S3·데이터 전송처럼 기준선에 없는 항목도 들어간다. 절감률을 **낮게** 잡는
> 방향이라 증빙으로는 안전한 쪽이다.

## 4. 서비스별 gross 지출

| 서비스 | gross |
| --- | --- |
| EC2 - Other | $1.1737 |
| Amazon Elastic Compute Cloud - Compute | $0.8175 |
| Amazon EC2 Container Registry (ECR) | $0.1798 |
| Amazon Simple Storage Service | $0.0629 |
| Amazon Virtual Private Cloud | $0.0561 |
| AWS Cost Explorer | $0.0500 |

## 5. USAGE_TYPE 원본

| USAGE_TYPE | gross | 사용량 |
| --- | --- | --- |
| `APN2-EBS:VolumeUsage.gp2` | $0.9623 | 8.440860 |
| `APN2-SpotUsage:c7i-flex.large` | $0.2543 | 17.505276 |
| `APN2-BoxUsage:c7i-flex.large` | $0.2132 | 2.226112 |
| `APN2-TimedStorage-ByteHrs` | $0.1826 | 1.909719 |
| `APN2-EBS:SnapshotUsage` | $0.1405 | 2.809140 |
| `APN2-SpotUsage:m7i-flex.large` | $0.1386 | 5.112223 |
| `APN2-BoxUsage:t3.small` | $0.1171 | 4.502223 |
| `APN2-BoxUsage:m7i-flex.large` | $0.0761 | 0.646111 |
| `APN2-EBS:VolumeUsage.gp3` | $0.0581 | 0.637277 |
| `APN2-PublicIPv4:InUseAddress` | $0.0561 | 11.214169 |
| `USE1-APIRequest` | $0.0500 | 5.000000 |
| `APN2-Requests-Tier2` | $0.0329 | 93,946.000000 |
| `APN2-Requests-Tier1` | $0.0271 | 6,023.000000 |
| `APN2-SpotUsage:t4g.small` | $0.0178 | 5.850278 |
| `APN2-DataTransfer-Regional-Bytes` | $0.0119 | 2.194934 |
| `APN2-BoxUsage:t3.micro` | $0.0006 | 0.046389 |
| `APN2-CPUCredits:t4g` | $0.0005 | 0.012685 |
| `APN2-USE1-AWS-Out-Bytes` | $0.0004 | 0.005614 |
| `Requests-Tier1` | $0.0001 | 13.000000 |
| `APN2-TagStorage-TagHrs` | $0.0000 | 35.612903 |
| `USE2-Requests-Tier1` | $0.0000 | 2.000000 |
| `APN2-APS1-AWS-Out-Bytes` | $0.0000 | 0.000103 |
| `USW2-Requests-Tier1` | $0.0000 | 1.000000 |
| `APN2-USW2-AWS-Out-Bytes` | $0.0000 | 0.000003 |
| `USE1-APN2-AWS-Out-Bytes` | $0.0000 | 0.000001 |
| `USW2-USE1-AWS-Out-Bytes` | $0.0000 | 0.000000 |
| `USE1-USE2-AWS-Out-Bytes` | $0.0000 | 0.000000 |
| `USE1-Catalog-Request` | $0.0000 | 64.000000 |
| `Global-Bucket-Hrs-FreeTier` | $0.0000 | 0.083333 |
| `ap-northeast-2-KMS-Requests` | $0.0000 | 346.000000 |
| `USE2-Catalog-Request` | $0.0000 | 62.000000 |
| `APN2-USW2-AWS-In-Bytes` | $0.0000 | 0.000010 |
| `APN2-CloudFront-In-Bytes` | $0.0000 | 10.734469 |
| `APN2-CloudFront-Out-Bytes` | $0.0000 | 0.021815 |
| `APN2-DataTransfer-In-Bytes` | $0.0000 | 2.614001 |
| `APN2-BoxUsage:t4g.small` | $0.0000 | 0.719167 |
| `APN2-CW:Requests` | $0.0000 | 193.000000 |
| `APN2-Catalog-Request` | $0.0000 | 62.000000 |
| `APN2-APS1-AWS-In-Bytes` | $0.0000 | 0.000325 |
| `APN2-SoftwareUsage:t3.small` | $0.0000 | 10.000000 |
| `APN2-USE1-AWS-In-Bytes` | $0.0000 | 0.007092 |
| `APN2-DataTransfer-Out-Bytes` | $0.0000 | 0.173163 |
| `APN2-EBSOptimized:t3.micro` | $0.0000 | 0.046389 |
| `APN2-EBSOptimized:t3.small` | $0.0000 | 4.250556 |

## 6. API로 못 읽는 것

`freetier:GetFreeTierUsage`와 `pricing:GetProducts` 둘 다 이 IAM 사용자에 없다.
온디맨드 단가는 권한 없이 받을 수 있는 공개 가격 파일에서 읽어 상수로 두었다 (ADR-037).
**권한을 넓히는 건 사람만 할 수 있으므로**(`AGENTS.md` 1절) 아래는 콘솔에서 확인해 적는다.

| 확인할 것 | 어디서 |
| --- | --- |
| 잔여 크레딧 · 만료일 | Billing and Cost Management → Credits |
| 프리티어 사용 한도 | Billing and Cost Management → Free tier |

<!-- 손으로 적는 구간 시작 -->

### 크레딧 (콘솔에서 확인 — API 없음)

| 항목 | 값 | 확인일 |
| --- | --- | --- |
| 잔여 크레딧 | US$? | |
| 만료일 | 2027-01-04 | |

### 프리티어 한도 확인

- (무엇이 무료였고 무엇이 크레딧에서 나갔는지)

### 예상과의 차이 해석

- (왜 어긋났는지 · 월별 상한 표를 조정할지)

<!-- 손으로 적는 구간 끝 -->
