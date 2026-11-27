# Spot 기동 가능성 확인 원본 — ap-northeast-2 (2026-09-09)

- Issue: #147 · 부모 epic #22
- 근거 문서: [ADR-003](../../decisions/ADR-003-on-demand-deployment.md) "남은 위험" — 무료 플랜 Spot 제약(미검증)
- 관련 KPI: `K-6`(온디맨드 대비 70% 절감) · `K-5`(비용)
- 계정: 무료 플랜(2025-07-15 이후 신규 = 크레딧 모델), 리전 `ap-northeast-2`
- 조회 주체: `cbnu-frontier-terraform` IAM 사용자

> **이 파일은 측정 원본이다.** ADR-003의 단가는 2026-09-06 조회값이고, 여기 값이
> `K-6` 증빙의 원본이 된다. 리포트만 남기고 원본을 버리면 재현하려고 또 돈을 쓰게 된다.

---

## 1. 결론

| 확인 항목 | 결과 |
| --- | --- |
| Spot vCPU 서비스 한도 | **32 vCPU** — 기본값 5보다 높다. 12월 구성 10 vCPU는 한도 안 |
| Graviton(`c7g`·`t4g`)이 별도 한도인가 | **아니다.** Standard 한도 하나에 함께 잡힌다 |
| 실제 Spot 단가 | 네 종 모두 ADR-003 산출값 이하 (아래 3절) |
| 회수 빈도 | 네 종 모두 **`<5%`** (Spot Instance Advisor 공개 데이터) |
| Spot 인스턴스 실제 기동 | **성공** — `running` 도달 후 `destroy`로 소멸 (아래 5절) |

**무료 플랜에서 Spot은 제한되지 않는다.** ADR-003이 미검증 위험으로 남겨 둔 항목이 해소됐다.
`t4g.small` Spot 1대가 요청 52초 만에 `fulfilled` · `running`에 도달했고, 한도는 기본값보다
오히려 높게(32 vCPU) 잡혀 있다.

따라서 **ADR-003의 대체안(온디맨드 `t3.medium`)으로 넘어갈 근거가 없고, `K-6`의 근거 한 축인
Spot 할인은 유지된다.** Issue #147의 "막혔을 경우 ADR을 쓴다" 조건에 해당하지 않으므로 쓰지 않는다.

한 번 막혔던 적은 있으나 원인은 무료 플랜이 아니라 IAM이었다. 기록은 5절에 남긴다.

---

## 2. Spot vCPU 서비스 한도

```bash
aws service-quotas get-service-quota \
  --service-code ec2 --quota-code L-34B43A08 --region ap-northeast-2
aws service-quotas get-aws-default-service-quota \
  --service-code ec2 --quota-code L-34B43A08 --region ap-northeast-2
```

| 항목 | 값 |
| --- | --- |
| 한도 이름 | All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests |
| 코드 | `L-34B43A08` |
| **적용값** | **32 vCPU** |
| AWS 기본값 | 5 vCPU |
| 적용 수준 | `ACCOUNT` (리전별) |
| 조정 가능 | 예 |

**계정 기본값(5)보다 올라가 있다.** 무료 플랜이라 낮게 잡혔을 것이라는 ADR-003의 우려는
적어도 이 한도에는 해당하지 않는다.

### 12월 구성 대조

| 인스턴스 | 대수 | vCPU/대 | 소계 |
| --- | --- | --- | --- |
| `t3.large` | 1 | 2 | 2 |
| `t3.medium` | 1 | 2 | 2 |
| `c7g.large` (nGrinder) | 2 | 2 | 4 |
| `t4g.small` (확인용) | 1 | 2 | 2 |
| **합계** | | | **10 vCPU** |

한도 32의 31% 수준이다. 12월 부하 테스트에서 nGrinder를 두 배로 늘려도(총 14 vCPU) 여유가 있다.

### Graviton은 별도 한도가 아니다

vCPU 기반 Spot 한도는 리전당 아래 여덟 개뿐이고, 아키텍처(x86/arm64)로는 나뉘지 않는다.
`c7g`·`t4g`는 문자 계열(C·T)로 Standard에 들어간다.

| 한도 | 값 |
| --- | --- |
| All Standard (A, C, D, H, I, M, R, T, Z) | **32** |
| All G and VT / All P / All X / All DL / All F / All Inf / All Trn | 각 0 |

Standard 외 계열이 전부 0이므로, GPU가 필요해지면 별도 상향 요청이 필요하다.
현재 계획에는 GPU 인스턴스가 없다([ADR-020](../../decisions/ADR-020-self-hosted-llm-deferred.md)).

---

## 3. 실제 Spot 단가 (2026-09-09 조회, Linux/UNIX)

```bash
aws ec2 describe-spot-price-history --region ap-northeast-2 \
  --instance-types <타입> --product-descriptions "Linux/UNIX" \
  --start-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
```

AZ별 최신 가격(USD/시)이다. AZ마다 두 배 가까이 벌어지므로 **AZ 선택이 곧 비용 결정이다.**

| 인스턴스 | `2a` | `2b` | `2c` | `2d` | **최저** | ADR-003 산출값 |
| --- | --- | --- | --- | --- | --- | --- |
| `t4g.small` | 0.0079 | 0.0086 | 0.0074 | **0.0059** | 0.0059 | 0.0058 |
| `t3.medium` | 0.0175 | 0.0128 | 0.0143 | **0.0124** | 0.0124 | 0.0169 |
| `t3.large` | 0.0369 | 0.0236 | 0.0257 | **0.0106** | 0.0106 | 0.0320 |
| `c7g.large` | 0.0395 | 0.0277 | 0.0297 | **0.0191** | 0.0191 | 0.0243 |

- **`ap-northeast-2d`가 네 종 모두 최저다.** #18에서 서브넷 AZ를 정할 때의 입력이다.
- `t3.large`가 산출값의 3분의 1이다(0.0320 → 0.0106). ADR-003의 4개월 전망 $50.55는
  **보수적인 쪽으로 틀렸다.** 지금 고쳐 쓰지는 않는다 — Spot 가격은 변동하고,
  최종 정산은 12월 실제 청구액으로 한다(`CONVENTIONS.md` 1절).
- 이 값은 **한 시점의 스냅샷**이다. 회차 간 비교에 쓰려면 측정 시점마다 다시 뽑는다.

### 온디맨드 대비 절감률 (Spot Instance Advisor 집계)

| 인스턴스 | 절감률 |
| --- | --- |
| `t4g.small` | 65% |
| `t3.medium` | 59% |
| `t3.large` | 63% |
| `c7g.large` | 62% |

**Spot 할인 단독으로는 59~65%로 `K-6`(70%)에 미달한다.** ADR-003이 안 1(Spot 상시 가동)을
탈락시킨 근거(62.6%)가 독립 데이터로 재확인됐다. **절감률은 "Spot 할인 + 가동시간 축소"
합산이어야 한다**는 결론이 유지된다.

---

## 4. 회수 빈도

두 경로로 받았다. 하나는 계정 API, 하나는 AWS 공개 데이터다.

### 4-1. Spot Instance Advisor 공개 데이터 (권장 근거)

출처: `https://spot-bid-advisor.s3.amazonaws.com/spot-advisor-data.json`
(AWS Spot Instance Advisor 웹페이지가 그대로 쓰는 원본. 지난 30일 집계)

| 인스턴스 | 회수 빈도 |
| --- | --- |
| `t4g.small` | **`<5%`** |
| `t3.medium` | **`<5%`** |
| `t3.large` | **`<5%`** |
| `c7g.large` | **`<5%`** |

네 종 모두 최저 구간이다.

> **앞단 인스턴스를 온디맨드로 올릴 근거가 약하다.**
> `ARCHITECTURE.md` 7절이 "앞단 인스턴스가 단일 장애점"이라고 적어 둔 것에 대한 입력값인데,
> 회수 빈도가 최저 구간이면 Spot으로 두고 재기동 스크립트로 감당하는 쪽이 비용상 낫다.
> 단, **회수는 확률이지 보장이 아니다.** 시연·측정처럼 중단되면 안 되는 시점에는
> 그 시간대만 온디맨드로 올리는 선택지가 따로 있다. 확정은 #18·#22 후속에서 한다.

### 4-2. Spot Placement Score (계정 API)

```bash
aws ec2 get-spot-placement-scores --region ap-northeast-2 \
  --instance-types <타입> --target-capacity 1 --target-capacity-unit-type units \
  --single-availability-zone --region-names ap-northeast-2
```

10점 만점. AZ ID는 계정마다 물리 AZ 매핑이 다르므로 이름과 함께 적는다.

| 인스턴스 | `apne2-az1`(`2a`) | `apne2-az2`(`2b`) | `apne2-az3`(`2c`) | `apne2-az4`(`2d`) |
| --- | --- | --- | --- | --- |
| `t4g.small` | 3 | 1 | 3 | 3 |
| `t3.medium` | 3 | 3 | 3 | 3 |
| `t3.large` | 3 | 3 | 3 | 3 |
| `c7g.large` | 1 | 3 | 3 | 3 |

> **이 점수를 회수 빈도로 읽지 않는다.** 목표 용량이 1대로 아주 작으면 점수가 뭉개져서
> 대부분 같은 값이 나온다. 4-1의 공개 데이터를 우선 근거로 쓰고, 이 표는
> **AZ를 배제할 때만** 쓴다 — `t4g.small`의 `2b`, `c7g.large`의 `2a`가 1점이다.
> 최저가 AZ인 `2d`는 네 종 모두 3점으로, 가격과 가용성이 어긋나지 않는다.

---

## 5. 실제 기동

`infra/terraform/spot-probe.tf`로 `t4g.small` Spot 1대를 기본 VPC에 요청했다.

### 5-0. 결과 — 성공

```bash
terraform apply -auto-approve -var spot_probe_enabled=true
aws ec2 describe-instances --instance-ids i-0eaaf67a8f3617518 --region ap-northeast-2
aws ec2 describe-spot-instance-requests --spot-instance-request-ids sir-4187jthn --region ap-northeast-2
terraform destroy -var spot_probe_enabled=true   # ⚠️ 6절 주의 — 이 명령은 예산까지 지운다
```

| 항목 | 값 |
| --- | --- |
| 인스턴스 ID | `i-0eaaf67a8f3617518` |
| Spot 요청 ID | `sir-4187jthn` |
| 요청 시각 | 2026-09-09 05:59:11 UTC |
| **상태** | **`running`** (기동 완료 05:59:11 → 확인 06:00 이내) |
| `InstanceLifecycle` | **`spot`** — 온디맨드로 대체 기동된 게 아니다 |
| 요청 상태 | `active` · `fulfilled` |
| 배치 AZ | `ap-northeast-2d` (3절 최저가 AZ와 일치) |
| 최대 입찰가 | $0.0208/시 — 온디맨드 가격이 상한으로 잡혔다 |
| 퍼블릭 IP | 없음 (의도한 구성) |
| 소멸 | `destroy`로 30초 만에 종료, 잔여 인스턴스·볼륨 0 |

**`InstanceLifecycle`이 `spot`인 것이 이 확인의 핵심이다.** Spot 요청이 조용히 온디맨드로
대체되지 않았다는 뜻이고, 그래야 `K-6`의 Spot 할인 축이 성립한다.

배치 AZ가 최저가 AZ(`2d`)와 일치한 건 우연이다 — `spot-probe.tf`는 기본 서브넷 목록의
첫 번째를 쓸 뿐 AZ를 고르지 않는다. **#18에서 서브넷 AZ를 정할 때는 명시적으로 고른다.**

### 5-1. 처음 막혔던 지점 — IAM, 무료 플랜 아님

```
Error: creating EC2 Instance: operation error EC2: RunInstances, StatusCode: 403,
api error AuthFailure.ServiceLinkedRoleCreationNotPermitted:
The provided credentials do not have permission to create the service-linked role
for EC2 Spot Instances.
```

### 무료 플랜 제약이 아니라는 근거

같은 자격증명으로 **온디맨드** `RunInstances`를 dry-run 하면 통과한다.

```bash
aws ec2 run-instances --region ap-northeast-2 --image-id <al2023-arm64> \
  --instance-type t4g.small --subnet-id <default-subnet> --dry-run
# → DryRunOperation: Request would have succeeded, but DryRun flag is set.
```

즉 EC2 기동 권한 자체는 있고, **Spot 경로에서만** 막힌다. 원인은 계정에
`AWSServiceRoleForEC2Spot` 서비스 연결 역할이 아직 없고(이 계정은 Spot을 한 번도 쓴 적이 없다),
`cbnu-frontier-terraform` 정책에 그 역할을 만들 권한이 없다는 것이다.

**계정 수준 Spot 제한과는 다른 문제다.** 제한이라면 한도가 기본값(5) 이하로 잡히거나
요청이 `MaxSpotInstanceCountExceeded` 계열로 거부됐어야 한다. 둘 다 아니다.

### 해소 (완료)

역할은 **계정당 한 번만** 만들면 되고 이후 영구히 남는다.
`cbnu-frontier-terraform` 정책에 `SpotServiceLinkedRole` Statement를 추가했다 —
역할 ARN 하나와 `iam:AWSServiceName` 조건으로 이중으로 좁혔고, 서비스 연결 역할은
붙는 정책을 AWS가 정하므로 권한 상승 경로가 아니다. 판단 근거는
[`infra/iam/README.md`](../../../infra/iam/README.md)의 "`SpotServiceLinkedRole` — 왜 이건 넣었나"에 있다.

사람이 콘솔에서 정책을 갱신한 뒤 아래를 실행해 역할이 생겼고, 곧바로 5-0의 기동이 성공했다.

```bash
aws iam create-service-linked-role --aws-service-name spot.amazonaws.com
# → arn:aws:iam::<계정>:role/aws-service-role/spot.amazonaws.com/AWSServiceRoleForEC2Spot
```

> **다른 계정에서 이 저장소를 다시 세우면 같은 자리에서 막힌다.** 정책에 Statement가 남아 있어도
> 역할 생성은 한 번 실행해야 한다. Terraform으로 만들지 않는 이유는 계정 수준 리소스라
> `destroy`에 딸려 나가면 안 되기 때문이다.

---

## 6. 이 확인에 든 비용과 부작용

### 비용 — 사실상 0원

인스턴스가 `t4g.small` Spot으로 **약 1~2분** 떠 있었다. 최저가 AZ 단가 $0.0059/시 기준
**$0.0002 미만**이고, 퍼블릭 IPv4를 붙이지 않아 IPv4 과금도 없다. EBS 8GB는 인스턴스와 함께
`delete_on_termination`으로 사라졌다. `describe-*`·`get-service-quota`·`get-spot-placement-scores`는
모두 무과금 API다. 9월 상한 20,000원에 미치는 영향이 없다.

잔여 리소스 0을 `describe-instances`·`describe-volumes`·`describe-security-groups`로 확인했다.

### ⚠️ 부작용 — `terraform destroy`가 예산 가드레일까지 지웠다

**Issue #147과 `infra/terraform/README.md`가 원복 명령으로 적어 둔 `terraform destroy`는
이 디렉터리의 리소스를 전부 지운다.** 프로브 2개만이 아니라 예산·이상탐지까지 5개가 지워졌다.

```
Destroy complete! Resources: 5 destroyed.
```

**즉시 `apply`로 3개를 복구했고**, AWS 쪽에서 실제 상태를 확인했다.

| 리소스 | 복구 확인 |
| --- | --- |
| `aws_budgets_budget.monthly_guardrail` | 9월 상한 $14.29, 임계 알림 4개 |
| `aws_ce_anomaly_monitor.services` | DIMENSIONAL 모니터 1개 |
| `aws_ce_anomaly_subscription.daily_email` | 일간 이메일 구독 |

**되돌아오지 않은 것이 하나 있다.** AWS가 계정 생성 시 만들어 둔 `Default-Services-Subscription`이
가리키던 모니터가 사라지면서 `MonitorArnList`가 빈 채로 남았다. 과금은 없고, 우리 구독
(`cbnu-frontier-rag-finops-anomaly-daily`)은 새 모니터에 정상 연결돼 있어 **이상 탐지 알림 자체는
동작한다.** AWS 기본 구독을 되살리는 절차가 따로 없어 그대로 둔다.

**재발 방지는 `spot-probe.tf`와 `infra/terraform/README.md`에 넣었다** — 프로브를 내릴 때는
`destroy`가 아니라 `apply -var spot_probe_enabled=false`를 쓴다. 리소스가 늘어난 뒤에
같은 실수를 하면 복구가 이만큼 간단하지 않다.
