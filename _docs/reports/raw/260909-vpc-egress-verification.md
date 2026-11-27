# VPC 망분리 · Private 아웃바운드 확인 원본 — ap-northeast-2 (2026-09-09)

- Issue: #18 · 후속 #150(앱 인스턴스) · #149(상태 버킷)
- 근거 문서: [ADR-021](../../decisions/ADR-021-private-egress-nat-instance.md) · [ADR-003](../../decisions/ADR-003-on-demand-deployment.md)
- 관련 KPI: `K-6`(단일 Public IP · 온디맨드 절감 서술) · `K-5`(비용)
- 계정: 무료 플랜, 리전 `ap-northeast-2`, AZ `ap-northeast-2d`
- 조회 주체: `cbnu-frontier-terraform` IAM 사용자

> **이 파일은 확인 원본이다.** #18의 완료 조건 세 개(망분리 · 단일 Public IP · 비용)가
> 실제로 충족됐다는 증거가 여기 있다. 결과보고서의 인프라 절이 이 표를 재사용한다.

---

## 1. 결론

| 확인 항목 | 결과 |
| --- | --- |
| Private Subnet에서 외부 통신 | **된다** — 일반 인터넷·S3 모두 도달 |
| 나가는 경로가 앞단 인스턴스인가 | **그렇다** — 밖에서 보이는 출발지 IP가 앞단의 Public IP와 일치 |
| Public IPv4를 가진 리소스 수 | **1개** (앞단 인스턴스) |
| Nginx 공개 진입점 | **동작** — `/healthz` 200, 그 외 503(프록시 대상 미배포) |
| 원복 | `apply -var edge_instance_enabled=false` 한 번. 잔여 인스턴스·볼륨·역할 0 |
| 이 확인에 든 비용 | **약 1원** (아래 5절) |

---

## 2. 만들어진 망

`terraform apply` 결과 (`infra/terraform/network.tf` · `edge.tf`).

| 리소스 | 값 | 과금 |
| --- | --- | --- |
| VPC | `vpc-0dacb8e5f3aa98492` (`10.20.0.0/16`) | 없음 |
| Public Subnet | `subnet-0258feaaa78722056` (`10.20.0.0/24`, `2d`) | 없음 |
| Private Subnet | `subnet-075259ae5c9572191` (`10.20.10.0/24`, `2d`) | 없음 |
| Internet Gateway | `igw-05639743b603d0509` | 없음 |
| S3 Gateway 엔드포인트 | `vpce-0112d971e601398e0` | **없음** (Gateway는 무과금) |
| 보안 그룹 | `sg-00e41f4c8f0ca2741`(edge) · `sg-050fd518077e93bc9`(app) | 없음 |
| 앞단 인스턴스 | `i-0c7a97011bb0332d5` `t4g.small` Spot | **과금** |
| 확인용 프로브 | `i-0f600bf0973183251` `t4g.small` Spot | **과금** |

**`az = ap-northeast-2d`를 고른 근거**는 [`260909-spot-probe-ap-northeast-2.md`](260909-spot-probe-ap-northeast-2.md)
3절이다. 네 인스턴스 타입 모두 이 AZ가 최저 Spot 단가이고 배치 점수도 3점으로 최고 구간이다.
**#147 프로브가 `2d`에 뜬 것은 우연이었지만, 이번에는 명시적으로 골랐다.**

### 라우트 테이블

```bash
aws ec2 describe-route-tables --region ap-northeast-2 \
  --filters "Name=vpc-id,Values=vpc-0dacb8e5f3aa98492"
```

| 라우트 테이블 | 목적지 | 다음 홉 |
| --- | --- | --- |
| `rt-public` | `10.20.0.0/16` | `local` |
| `rt-public` | `0.0.0.0/0` | `igw-05639743b603d0509` |
| `rt-private` | `10.20.0.0/16` | `local` |
| `rt-private` | `0.0.0.0/0` | **`eni-0a884c0abadccfe54`** (앞단 인스턴스 ENI) |
| `rt-private` | `pl-78a54011` (S3 접두사 목록) | `vpce-0112d971e601398e0` |
| main (이름 없음) | `10.20.0.0/16` | `local` |

> **VPC 기본 보안 그룹(`sg-0a3be7aecd63782f9`)은 쓰지 않는다.** AWS가 VPC와 함께 만드는
> 것이고 Terraform이 선언하지 않았다. 이 저장소의 인스턴스는 전부 `edge` 또는 `app` SG를
> 명시하므로 여기에 붙는 것이 없다.

**main 라우트 테이블에 기본 경로가 없는 것도 의도한 상태다.** 서브넷을 새로 만들고 연결을
빠뜨리면 그 서브넷은 인터넷으로 나가지 못한다. 실수의 기본값이 "격리"인 쪽이 안전하다.

---

## 3. Private Subnet 아웃바운드 확인

Private Subnet에 프로브 인스턴스를 하나 띄우고, 부팅 스크립트가 밖으로 나가 본 결과를
**자기 인스턴스 태그에 기록**하게 했다.

> **왜 태그인가.** 프로브는 Public IP가 없고 SSH도 SSM도 열려 있지 않다(#150의 접속 수단은
> 아직 미정). 에이전트 IAM 정책에 `ec2:GetConsoleOutput`이 없어 콘솔 출력도 못 읽는다.
> 반면 `ec2:Describe*`는 있으므로 태그는 밖에서 읽힌다. 그리고 **태그를 다는 행위 자체가
> EC2 공개 API 호출이라, 태그가 보이는 것만으로 아웃바운드가 열렸다는 증거가 된다.**

```bash
aws ec2 describe-instances --region ap-northeast-2 --instance-ids i-0f600bf0973183251 \
  --query "Reservations[].Instances[].Tags[?starts_with(Key,'Probe')]"
```

| 태그 | 값 | 의미 |
| --- | --- | --- |
| `ProbeLlmHttp` | `404` | `https://generativelanguage.googleapis.com/` 도달. 루트 경로라 404가 정상이고, **TLS 왕복이 끝났다는 뜻**이다 |
| `ProbeS3Http` | `307` | `https://s3.ap-northeast-2.amazonaws.com/` 도달(리다이렉트). S3 Gateway 엔드포인트 경로 |
| `ProbeSeenIp` | **`54.116.141.7`** | 밖에서 보이는 출발지 IP |

**`ProbeSeenIp`가 이 확인의 핵심이다.** 이 값이 앞단 인스턴스의 Public IP와 **정확히 같다.**
즉 Private 인스턴스의 패킷이 앞단에서 MASQUERADE되어 나갔다는 뜻이고, 다른 경로로
새지 않았다는 뜻이다. 단순히 "인터넷이 된다"만 봤으면 프로브에 Public IP가 잘못 붙어 있어도
같은 결과가 나왔을 것이다.

`ProbeLlmHttp`의 목적지를 Google로 고른 이유는, **ADR-021이 VPC 엔드포인트를 탈락시킨 근거가
바로 이 호출**이기 때문이다(LLM은 AWS 밖이다). 실제 런타임 경로와 같은 목적지를 찔렀다.

---

## 4. 단일 Public IP 확인

```bash
aws ec2 describe-instances --region ap-northeast-2 \
  --filters "Name=instance-state-name,Values=running,pending"
```

| 인스턴스 | 타입 | AZ | Lifecycle | Private IP | **Public IP** | SrcDstCheck |
| --- | --- | --- | --- | --- | --- | --- |
| `...-edge` | `t4g.small` | `2d` | `spot` | `10.20.0.109` | **`54.116.141.7`** | **`False`** |
| `...-egress-probe` | `t4g.small` | `2d` | `spot` | `10.20.10.158` | **없음** | `True` |

- **Public IPv4는 하나뿐이다.** 이수계획서가 약속한 "Nginx에만 단일 Public IP" 그대로다.
- **앞단의 `SourceDestCheck`가 `False`다.** NAT의 필수 조건이다. `True`면 자기 IP가 아닌
  패킷을 EC2가 버려서, iptables 규칙이 맞아도 Private에서 나가는 트래픽이 전부 사라진다.
- 둘 다 `InstanceLifecycle`이 `spot`이다 — 온디맨드로 조용히 대체되지 않았다.
- **Elastic IP를 쓰지 않는다.** 유휴 EIP는 붙어 있지 않아도 과금되는데, 온디맨드 구성에서는
  꺼져 있는 시간이 대부분이다. 대가는 **기동할 때마다 주소가 바뀐다**는 것이고,
  `terraform output edge_public_ip`로 확인한다.

### Nginx 진입점

```bash
curl http://54.116.141.7/healthz   # 200  "edge ok"
curl http://54.116.141.7/          # 503  "app instance not deployed yet"
```

503이 **정상이자 의도한 상태다.** 9월에는 프록시할 앱이 아직 없다(`ARCHITECTURE.md` 7절).
`location /`이 `proxy_pass`로 바뀌는 건 앱 인스턴스가 올라가는 #150·#34다.

---

## 5. 이 확인에 든 비용

인스턴스 2대가 **약 2분** 떠 있었다 (기동 `06:50:16` UTC, 종료 `06:52:22` UTC).

| 항목 | 단가 | 시간 | 금액 |
| --- | --- | --- | --- |
| 앞단 `t4g.small` Spot (`2d`) | $0.0059/시 | 0.035시 | $0.00021 |
| 프로브 `t4g.small` Spot (`2d`) | $0.0059/시 | 0.033시 | $0.00019 |
| Public IPv4 (in-use) | $0.005/시 | 0.035시 | $0.00018 |
| EBS gp3 8 GB × 2 | $0.092/GB·월 | 0.035시 | $0.00007 |
| VPC · 서브넷 · IGW · SG · S3 Gateway 엔드포인트 | — | — | **$0** |
| **합계** | | | **약 $0.0007 ≈ 1원** |

`describe-*` 계열은 무과금 API다. 9월 상한 20,000원에 미치는 영향이 없다.

> **NAT Gateway를 썼다면 인스턴스를 다 내린 지금도 시간당 $0.045가 계속 흐르고 있을 것이다.**
> 그게 ADR-021이 피한 것이고, 이 표에서 인스턴스 항목이 전부 반올림 아래인 것과 대비된다.

---

## 6. 원복

```bash
cd infra/terraform
terraform apply -var edge_instance_enabled=false -var egress_probe_enabled=false
```

두 변수의 기본값이 이미 `false`라 **인자 없이 `apply`해도 같다.**

> ⚠️ **`terraform destroy`를 쓰지 않는다.** 대상을 지정하지 않은 `destroy`는 이 디렉터리의
> 예산·이상탐지까지 전부 지운다. #147에서 실제로 그렇게 날아갔다
> ([그 원본 6절](260909-spot-probe-ap-northeast-2.md)).

### 잔여 확인

| 확인 | 결과 |
| --- | --- |
| `describe-instances` (running/pending/stopping/stopped) | `[]` |
| `describe-volumes` | `[]` |
| `iam get-role cbnu-frontier-egress-probe` | `NoSuchEntity` |
| `iam get-instance-profile cbnu-frontier-egress-probe` | `NoSuchEntity` |
| `terraform plan` | **`No changes`** |

**망 리소스(VPC·서브넷·IGW·SG·엔드포인트)는 남겨 둔다.** 전부 무과금이고, 매번 지웠다
만들면 서브넷 ID가 바뀌어 #150의 기동 스크립트가 그때마다 깨진다.

과제가 끝나 정말 전부 지울 때는 예산 리소스까지 함께 지우는 것이 맞으므로 그때는
`terraform destroy`가 올바른 명령이다.
