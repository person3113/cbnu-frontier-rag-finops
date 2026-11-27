# infra/iam — Terraform 실행용 자격증명

**여기 있는 정책은 Terraform으로 만들지 않는다.** 사람이 콘솔에서 직접 붙여넣는다.

> **2026-09-21 갱신 (#165): `SsmStartShellSession` Statement가 추가됐다. 콘솔에서 다시
> 붙여넣어야 `aws ssm start-session --target <앱·브로커 인스턴스 ID>`로 셸이 열린다.**
> 안 붙여넣으면 세션을 여는 명령만 `AccessDeniedException`으로 실패하고, 스택 기동·정지와
> 배포는 그대로 된다. 붙여넣는 절차는 아래 "정책 갱신 절차 (사람)"에 있다.
>
> **2026-09-15 갱신 (#208): `SsmStartPortForwardSession` · `SsmManageOwnSession` ·
> `SsmSessionReadOnly` 세 Statement가 추가됐다. 콘솔에서 다시 붙여넣어야
> `scripts/ops/loadgen-ui.ps1`(nGrinder 콘솔 포트 포워딩)이 돈다.** 안 붙여넣으면 그 스크립트만
> `AccessDeniedException`으로 실패하고, 발생기 기동·정지 자체는 그대로 된다.
IAM 사용자·권한·키 발급은 `AGENTS.md` 1절의 "사람만" 항목이고, 애초에 이 키가 있어야
Terraform이 돌기 때문에 닭-달걀이라 IaC로 만들 수 없다.

발급된 **뒤의** `terraform apply`·`destroy`는 에이전트 자율 범위다.

## `terraform-agent-policy.json`

예산·이상탐지(#15)에 더해 **#22가 만들 EC2·VPC·S3·인스턴스 프로파일**, 그리고 **#34 배포
경로가 쓸 ECR·SSM Parameter Store까지 열려 있다.**
서비스별로 Statement를 나눠 두는 이유는 아래 "왜 `AdministratorAccess`가 아닌가"와 같다.

| Sid | 왜 필요한가 |
| --- | --- |
| `BudgetsManage` | `ViewBudget` · `ModifyBudget`이 예산의 생성·수정·삭제를 덮는다. 리소스를 자동 정지시키는 예산 액션(`budgets:*BudgetAction`)은 쓰지 않으므로 **뺐다**. `Tag*`는 프로바이더의 `default_tags` 때문에 필요하다 — 없으면 `CreateBudget`이 `budgets:TagResource` 거부로 실패한다 |
| `CostAnomalyManage` | `anomaly.tf`용. `Tag*`는 프로바이더의 `default_tags` 때문에 필요하다 |
| `CostReadOnly` | Terraform은 안 쓰지만, 같은 키로 AWS CLI 비용 조회를 하게 된다. K-5·K-6 증빙의 원본을 뽑는 용도 |
| `Ec2Manage` | #18(VPC·서브넷·라우팅·SG)과 #22(Spot 인스턴스·EBS)가 쓴다. **액션은 자원 종류별 와일드카드로 묶여 있다**(`ec2:*Vpc*` · `ec2:*Route*` · `ec2:*SecurityGroup*` …) — 이유는 아래 "자수 상한". 인스턴스 수명주기(`RunInstances` 등)만 그대로 적혀 있는데, `ec2:*Instances`로 묶으면 `PurchaseScheduledInstances`가 같이 걸려 **키 하나로 선결제 약정을 살 수 있게** 되기 때문이다. **키페어 액션은 아예 뺐다** — #165가 SSM 셸로 정리하면서 키페어를 안 만들기로 했다. `Describe*`는 Terraform의 refresh와 AMI 조회, 그리고 K-6 증빙의 원본인 `describe-spot-price-history`가 함께 쓴다. `GetManagedPrefixListEntries`(#233)는 `Describe*`에 안 걸린다 — prefix list 내용(대역 목록)을 보려면 별도 액션이 필요해서 추가했다. **`aws:RequestedRegion`으로 서울 리전에 묶어 뒀다** — 키가 새더라도 다른 리전에서 인스턴스를 띄우지 못한다 |
| `SpotServiceLinkedRole` | Spot 요청은 계정에 `AWSServiceRoleForEC2Spot`이 있어야 통한다. 없으면 `RunInstances`가 403으로 막힌다(#147). **역할 ARN 하나와 `iam:AWSServiceName` 조건으로 이중으로 좁혔다** — 다른 서비스의 연결 역할은 못 만든다. 아래 "왜 이건 넣었나" 참고 |
| `CloudWatchMetricsReadOnly` | #233. 앞단 인스턴스에는 Actuator도 셸도 없어서 CPU·네트워크 지표를 **CloudWatch로만** 읽을 수 있다(`ARCHITECTURE.md` 8절). `GetMetricStatistics`·`ListMetrics`는 리소스 수준 권한을 지원하지 않아 `Resource`가 `*`다. **처음엔 `cloudwatch:namespace` 조건으로 `AWS/EC2`에만 묶으려 했는데, 실제로 콘솔에 올려서 확인해 보니 이 두 액션은 그 조건 키를 요청 컨텍스트에 채우지 않아 조건이 절대 참이 될 수 없었다** — Statement가 아예 매치되지 않아 암묵적 거부와 똑같이 실패했다(2026-09-12). `SsmDescribeParameters`와 같은 이유로 **`aws:RequestedRegion`으로만** 묶는 쪽으로 고쳤다. 기본 지표(5분 단위)만 쓴다 — 상세 모니터링(1분)은 과금 대상이라 켜지 않는다 |
| `ServiceQuotaReadOnly` | #147이 **Spot vCPU 서비스 한도**를 조회해 기록한다. 읽기 전용이고 과금이 없다 |
| `S3StateBucket` | 상태 보존 버킷([ADR-014](../../_docs/decisions/ADR-014-on-demand-state-persistence.md), #149)과 Terraform state 백엔드(#148 결정에 따라)를 만들고 스냅샷 객체를 읽고 쓴다. **`cbnu-frontier-*` 이름으로 시작하는 버킷에만** 걸린다 |
| `EcrManage` | #184가 만들 이미지 리포지토리 2개(`cbnu-frontier-api` · `cbnu-frontier-ai`)와 **수명주기 정책**용. `PutLifecyclePolicy`가 없으면 리포지토리는 만들어지는데 세대 상한이 안 걸려 **스토리지 비용이 커밋 수의 함수가 된다** — #184가 "정책 없이 만들지 않는다"를 완료 조건으로 둔 이유다. `DescribeImages`는 그 Issue의 마지막 완료 조건(실측 스토리지로 예상액 교체)이 쓴다. `Tag*`는 프로바이더의 `default_tags` 때문에 필요하다. **`cbnu-frontier-*` 리포지토리와 서울 리전으로 이중으로 좁혔다** |
| `SsmParameterManage` | #185가 `/cbnu-frontier/` 아래에 런타임 설정·회차 arm 노브·비밀값 파라미터를 선언한다. **경로 접두사가 곧 권한 경계다** — `parameter/cbnu-frontier/*` 밖은 이 키로 읽지도 쓰지도 못한다. `PutParameter`는 Terraform의 placeholder 선언과 **사람이 실제 비밀값을 한 번 넣는 절차**(#185 "사람이 하는 것")가 같이 쓴다 |
| `SsmDescribeParameters` | **`aws_ssm_parameter`의 read가 `DescribeParameters`를 부른다**(설명·tier 같은 메타데이터가 `GetParameter` 응답에 없다). 이 API는 **리소스 수준 권한을 지원하지 않아** `Resource`가 `*`여야 한다 — 경로로 좁히면 `arn:aws:ssm:...:*`에 대한 요청으로 평가돼 항상 거부된다. 그래서 **`aws:RequestedRegion`으로만** 묶었다. 빠뜨리면 `PutParameter`는 통과하고 **직후의 read만 거부돼서**, 파라미터가 AWS에 만들어진 채 state에는 `tainted`로 남는다(2026-09-12에 실제로 그랬다). 권한을 붙이고 `apply`를 다시 돌리면 삭제·재생성으로 스스로 정리된다 |
| `SsmKmsDefaultKey` | `SecureString` 파라미터는 KMS를 거친다. 쓸 때 `kms:Encrypt`, `--with-decryption`으로 읽을 때 `kms:Decrypt`가 없으면 SSM이 거부한다. `alias/aws/ssm`은 계정 기본 키라 **키 ID를 저장소에 적을 수 없어** `Resource`가 `*`다. 대신 **`kms:ViaService`로 서울 리전 SSM 경유로만 묶었다** — 이 키로 다른 서비스의 암호문은 풀지 못한다 |
| `SsmSessionDocuments` | #301. **세션 문서 둘을 조건 없이 연다** — `AWS-StartPortForwardingSession`(#208)과 `SSM-SessionManagerRunShell`(#165). 조건이 없어도 넓어지지 않는다: 세션 하나는 **문서와 인스턴스 둘 다** 인가돼야 열리고, 인스턴스 쪽은 아래 두 Statement가 태그로 좁힌다. 왜 문서를 따로 뺐는지는 아래 "세션 문서는 별도 Statement다" |
| `SsmStartPortForwardSession` | #208. 부하 발생기 Controller 콘솔에 닿는 **유일한 경로**다 — 발생기에는 Public IP가 없고 앞단 Nginx에도 경로를 얹지 않았다(앞단 80 포트가 `0.0.0.0/0`이라 기본 계정 콘솔이 인터넷에 열린다). **인스턴스 태그로 좁혔다** — `ssm:resourceTag/Purpose`가 `ngrinder-controller`·`ngrinder-agent`·`prometheus-grafana`인 것에만 걸린다. **`prometheus-grafana`는 #414(`obs` 인스턴스의 Grafana 콘솔)가 더했다 — `scripts/ops/update-iam-policy.ps1`로 올려야 `scripts/ops/obs-ui.ps1`이 열린다** |
| `SsmStartShellSession` | #165. 앱·브로커 인스턴스에 `aws ssm start-session`으로 들어가는 대화형 셸이다. 컨테이너가 올라온 뒤(#34) `docker logs` 한 줄을 보려고 인스턴스를 다시 만들지 않기 위한 것이고, 키페어도 22번 포트도 만들지 않는다. **여기도 인스턴스 태그로 좁혔다** — `Purpose`가 `app-workload`·`kafka-broker`인 것에만 걸리므로 앞단·프로브 인스턴스에는 안 열린다(애초에 그쪽 역할에는 세션 권한이 없다, `infra/terraform/iam.tf`) |
| `SsmManageOwnSession` | 위에서 연 세션을 끊고 다시 잇는다. `session/${aws:username}-*`이라 **자기가 연 세션에만** 걸린다 |
| `SsmSessionReadOnly` | 세션을 열기 **전에** 인스턴스가 SSM 관리 대상으로 등록됐는지 확인한다(`scripts/ops/loadgen-ui.ps1`). 등록은 앞단 NAT을 통해 이뤄져 1~2분 늦는데, 확인하지 않으면 `TargetNotConnected`가 원인 없이 튀어나온다. 리소스 수준 권한을 지원하지 않아 `Resource`가 `*`이고 `aws:RequestedRegion`으로만 묶었다 |
| `IamSelfPolicyUpdate` | #297. `scripts/ops/update-iam-policy.ps1`이 **이 정책 자체를 새 기본 버전으로 올린다.** 콘솔 붙여넣기가 #208 · #233 · #165에서 세 번 반복됐고, 그때마다 "머지는 됐는데 그 기능만 `AccessDeniedException`"인 구간이 생겼다. `Resource`가 `policy/cbnu-frontier-terraform` **하나**라 다른 정책은 못 건드리고, `iam:SetDefaultPolicyVersion`은 **일부러 안 받았다** — 원복은 사람이 콘솔에서 한다. **이게 권한 상승 경로라는 점은 아래 "남은 위험"에 적혀 있다** |
| `IamInstanceProfile` | 인스턴스가 상태 버킷을 읽으려면 역할과 인스턴스 프로파일이 필요하다(ADR-014 "남은 위험"). 이름이 `cbnu-frontier-*`인 역할·프로파일에만 걸린다 |
| `IamPassRoleToEc2` | `RunInstances`에 인스턴스 프로파일을 붙이려면 `iam:PassRole`이 따로 필요하다. **역할 이름으로 한 번, `iam:PassedToService`로 한 번** 좁혔다 — EC2가 아닌 서비스에는 이 역할을 넘길 수 없다 |

Cost Explorer는 대부분의 액션에서 리소스 수준 권한을 지원하지 않아 `Resource`가 `*`다.
대신 액션 목록을 이상 탐지·조회로 좁혔다.

### 세션 문서는 별도 Statement다 (#301)

**`ssm:StartSession` 한 번은 리소스를 둘 인가한다 — 대상 인스턴스와 세션 문서다.**
`--document-name`을 안 줘도 그렇다. 2026-09-21 실측:

```
aws ssm start-session --target i-072473359247c6c71

AccessDeniedException: ... is not authorized to perform: ssm:StartSession on resource:
arn:aws:ssm:ap-northeast-2:000000000000:document/SSM-SessionManagerRunShell
```

> #165는 이걸 반대로 적어 놨었다 — "문서 ARN을 적으면 오히려 기본 호출이 거부된다".
> **틀렸다.** 문서를 안 적으면 거부된다. 위가 그 증거다.

**문서 ARN을 태그 조건이 걸린 Statement에 같이 넣어도 안 된다.** 두 번째 실측에서 같은
오류가 그대로 나왔다 — `ssm:resourceTag/Purpose`는 **인스턴스**에서 채워지는 키라, 문서
리소스를 평가할 때는 조건이 참이 될 수 없다. 그래서 문서만 조건 없는 Statement로 뺐다.

**조건을 뗐다고 경계가 사라지지는 않는다.** 세션은 문서와 인스턴스가 **둘 다** 허용돼야
열리므로, 어느 인스턴스에 들어갈 수 있는지는 여전히 인스턴스 쪽 태그 조건이 짓는다.
문서만 열린 키로는 아무 인스턴스에도 못 들어간다.

**대신 "어느 인스턴스에 어떤 방식으로"는 못 나눈다.** 문서가 공용이라 발생기에도 셸이
열리고 앱에도 포트 포워딩이 열린다. **IAM으로는 표현할 수 없는 구분이다** — 문서를
인스턴스 태그에 묶을 방법이 없다. 나누려면 사용자를 둘로 쪼개야 하는데, 1인 프로젝트에서
키 하나가 이미 EC2·S3·IAM을 들고 있어 살 가치가 없다. `start-loadgen.ps1`에 있던
"발생기에는 셸이 안 열린다"는 주석은 #301에서 지웠다.

> ⚠️ **#208의 포트 포워딩도 같은 구조였다.** 문서 ARN이 태그 조건과 한 Statement에 있었고,
> 그대로는 `loadgen-ui.ps1`이 열리지 않는다. **아무도 몰랐던 이유는 로컬에 Session Manager
> 플러그인이 없어서 그 스크립트가 한 번도 돈 적이 없기 때문이다**(#165 검증 중 확인).
> #301이 두 문서를 함께 `SsmSessionDocuments`로 옮기면서 같이 고쳐졌다.

### 자수 상한 — 공백 제외 6,144자 (#299)

**관리형 정책에는 길이 상한이 있다.** #165·#297의 Statement를 더했더니 6,852자가 되어
콘솔이 저장을 거부했다 (`글자 수 한도를 708자 초과함`). 액션을 하나씩 나열하는 방식으로는
서비스가 늘어날 때마다 이 벽에 다시 닿는다.

그래서 **액션 목록을 와일드카드로 묶었다.** 줄인 것은 액션 목록뿐이고
**`Resource` 접두사와 `aws:RequestedRegion` 조건은 그대로다** — 권한 경계는 원래 그 둘이지
액션의 개수가 아니었다. 판단 근거는
[ADR-029](../../_docs/decisions/ADR-029-iam-policy-size-limit.md).

| | 공백 제외 자수 |
| --- | --- |
| 압축 전 | 6,852 (상한 708자 초과) |
| **압축 후** | **4,654 (여유 1,490)** |

- **무엇이 삼켜졌는지는 스크립트가 본다.** `scripts/ops/update-iam-policy.ps1`이 올리기 전에
  자수와 **"일부러 뺀 것" 표의 액션 33개가 와일드카드에 걸리는지**를 확인하고, 하나라도
  걸리면 올리지 않는다. 와일드카드가 금지 액션을 삼키는 일은 **아무 오류도 내지 않기**
  때문에 사람 눈으로 잡는 자리가 아니다.
- **인스턴스 수명주기와 역할(Role) 액션은 일부러 안 묶었다.** `ec2:*Instances`는
  `PurchaseScheduledInstances`를, `iam:*RolePolicy`는 `AttachRolePolicy`를 같이 삼킨다.
  둘 다 이 저장소가 명시적으로 막아 둔 것이다.
- **다음에 또 넘치면 압축이 아니라 정책을 쪼갠다.** 사용자에게 붙는 관리형 정책은 10개까지
  가능하다. 여유 1,490자를 다 쓰기 전에는 그 복잡도를 사지 않는다.

### 이름 접두사가 곧 권한 경계다 — `cbnu-frontier-*`

S3 버킷과 IAM 역할·인스턴스 프로파일, **그리고 ECR 리포지토리까지** 이름이 `cbnu-frontier-`로
시작해야 이 정책이 통한다. SSM 파라미터만 이름이 아니라 **경로**로 걸린다 —
`/cbnu-frontier/` 아래여야 한다. 접두사냐 경로냐만 다르고 규약은 하나다.

계정 ID로 `Resource`를 좁히지 않은 이유는 ADR-014가 적어 둔 것과 같다 — **계정 ID를 저장소에
커밋하지 않는다.** 버킷 이름의 전역 유일성은 계정 ID 접미사로 확보하되, 그 값은 Terraform이
`aws_caller_identity`로 런타임에 읽는다.

**#148·#149·#150·#184·#185는 이 접두사를 지켜서 리소스 이름을 짓는다.** 안 지키면 `apply`가
`AccessDenied`로 멈춘다. 접두사를 바꿔야 하면 이 파일과 콘솔 정책을 함께 고친다.

### EC2에서 일부러 뺀 것

`Ec2Manage`에 없는 건 빠뜨린 게 아니라 **가드레일이다.** 필요해지면 그때 근거와 함께 추가한다.

| 뺀 것 | 왜 |
| --- | --- |
| `ec2:CreateNatGateway` | 서울 월 46,000원. `CONVENTIONS.md` 1절 "쓰지 않는 리소스" 1순위다. 만들 수 없어야 실수로도 안 만든다 |
| `ec2:AllocateAddress` (Elastic IP) | **붙이지 않은 EIP도 상시 과금된다.** #18은 아직 EIP를 요구하지 않는다 |
| `ec2:CreateSnapshot` · 이미지 생성 | 상태 보존 수단을 S3로 정했다(ADR-014). EBS 스냅샷은 저장 과금이 남는 경로다 |
| `ec2:CreateKeyPair` · `ImportKeyPair` | #165가 SSM 셸로 정리하면서 **키페어를 안 만들기로 했다.** 개인키가 로컬에 남고 저장소에 커밋하면 안 되는 물건이 하나 는다. #299에서 목록에서 지웠다 |
| 선결제 계열 (`PurchaseScheduledInstances` · `ModifyReservedInstances`) | **`ec2:*Instances`로 묶지 않은 이유다.** 이 키로 약정을 사면 온디맨드 원칙(ADR-003)이 통째로 무너지고 환불도 안 된다 |
| 다른 리전 전부 | `aws:RequestedRegion` 조건. 워크로드는 `ap-northeast-2` 하나다 |

### ECR · SSM에서 일부러 뺀 것

> **이 표의 액션은 `update-iam-policy.ps1`이 올리기 전에 기계로 대조한다**(#299).
> 와일드카드로 줄이다가 하나라도 삼키면 그 자리에서 멈춘다.

| 뺀 것 | 왜 |
| --- | --- |
| `ecr:GetAuthorizationToken` | **Terraform은 이미지를 push하지 않는다.** 리포지토리라는 그릇만 만든다. push하는 신원은 아래 GitHub Actions 역할이고, 토큰 발급 권한은 거기에만 있다. 이 키가 새더라도 이미지를 바꿔치기할 수 없다 |
| `ecr:PutImage` · `ecr:*LayerUpload` · `ecr:BatchDeleteImage` | 같은 이유. **이미지 내용은 CI만 건드린다.** 리포지토리를 통째로 지우는 것(`DeleteRepository`)과 이미지를 조용히 갈아 끼우는 것은 위험이 다르다 |
| `ecr:SetRepositoryPolicy` · `ecr:DeleteRepositoryPolicy` | 리포지토리 정책은 **다른 계정에 pull을 여는 수단**이다. 이 계정 안에서만 pull하므로 필요 없고, 없어야 실수로 공개되지 않는다 |
| `ecr:PutReplicationConfiguration` · pull-through 캐시 | 복제는 **리전을 넘겨 스토리지 요금을 두 배로 만든다.** `Ec2Manage`에서 다른 리전을 막은 것과 같은 논리다 |
| `ssm:DescribeParameters` | 이 액션만 리소스 수준 권한을 지원하지 않아 `Resource: "*"`가 강제된다 — **넣는 순간 계정의 모든 파라미터 이름이 보인다.** 경로를 이미 아는데 전역 목록이 필요하지 않다. 경로 기준 조회는 `GetParametersByPath`로 충분하다 |
| `ssm:SendCommand` · `ssm:StartAutomationExecution` | **명령을 밀어 넣는 것은 셸로 들어가는 것과 다르다.** 셸(#165)은 사람이 들어가 보는 통로이고, `SendCommand`는 사람 없이 스크립트가 인스턴스 위에서 도는 경로다. 후자를 열면 "인스턴스는 부팅 스크립트대로만 뜬다"(ADR-014)는 전제가 무너져, 어느 회차가 무엇으로 떴는지 설명할 수 없게 된다. **인스턴스 위의 측정 회차는 대신 부팅 입력(`app_measure_job`)으로 띄운다**([ADR-033](../../_docs/decisions/ADR-033-measurement-job-as-boot-input.md), #339) |
| `ssm:PutParameter`의 Advanced 티어 | 정책으로 막지는 않지만 #185가 표준 티어만 쓴다. Advanced는 파라미터당 월 과금이다 |
| `iam:CreateOpenIDConnectProvider` | OIDC 공급자 등록은 **신원을 만드는 행위**라 `AGENTS.md` 1절의 "사람만"이다. 아래 절차대로 사람이 콘솔에서 한 번 한다 |

### `ecr:DeleteRepository`는 왜 줬나

`Ec2Manage`에서 스냅샷 생성을 뺀 것과 방향이 반대로 보이지만 기준은 하나다 —
**`destroy` 한 번으로 원복되는가**(`CONVENTIONS.md` 1절 가역성 조건 2).
리포지토리를 지우지 못하면 `terraform destroy`가 중간에 멈추고, **지워지지 않은 스토리지가
매달 과금된다.** 온디맨드 배포에서 지우지 못하는 리소스는 그 자체가 비용 위험이다.

지워도 잃는 것이 없다는 점도 같이 본다. **ECR에 있는 것은 상태가 아니라 캐시다** —
같은 커밋 SHA로 다시 빌드하면 복원된다(#184가 `force_delete = true`에 `prevent_destroy`를
걸지 않는 이유와 같다). 반대로 EBS 스냅샷은 지우면 끝이라 애초에 만들 수 없게 막았다.

### 남은 위험 — 이 키는 자기 권한을 넓힐 수 있다

**두 경로가 있고, 둘 다 열려 있다.**

`iam:PutRolePolicy`는 `cbnu-frontier-*` 역할에 **임의의 인라인 정책을 붙일 수 있고**, 그 역할을
EC2에 넘길 수 있다. 즉 키가 새면 "관리자 권한 역할을 만들어 인스턴스에 붙이는" 경로가 열려 있다.

**`iam:CreatePolicyVersion`(#297)은 더 짧다.** 이 정책 자체를 다시 쓸 수 있으므로, 키가 새면
`AdministratorAccess`와 같은 내용을 여기에 써넣는 것으로 끝난다. **IAM에는 정책 본문을 제한하는
조건 키가 없어 좁힐 방법이 없다** — `Resource`를 이 정책 하나로 묶은 것이 할 수 있는 전부고,
그 하나가 곧 이 키의 권한 전체다.

그럼에도 연 이유는 **실질 면적 증가분이 작다**는 판단이다. 위 `iam:PutRolePolicy` 경로가 이미
같은 곳에 도달하고, 1인 프로젝트라 정책을 고치는 사람과 스크립트를 돌리는 사람이 같다. 대신
**무엇이 바뀌는지가 눈에 보이게** 만들었다 — 스크립트가 올리기 전에 추가·삭제되는 Sid를 먼저
찍고, 같은 내용이면 올리지 않는다. 되돌리는 길도 그대로다(Policy versions 탭).

**키가 샜다고 의심되면 정책 원복이 아니라 액세스 키 폐기가 먼저다**(아래 "키 관리").

인스턴스가 S3를 읽는 정책을 Terraform이 관리하려면(#149) 피할 수 없는 권한이라 **일단 열어
두고 기록한다.** #185가 앱 인스턴스 역할에 SSM 읽기 인라인 정책을 붙일 때도 같은 권한을 쓴다 —
**이 Issue가 그 면적을 넓히지는 않지만 좁히지도 못한다.** 막으려면 permissions boundary를 강제하는 조건이 필요하고, 그건 사람이
콘솔에서 경계 정책을 하나 더 만들어야 해서 이 Issue 범위 밖이다(#153).

### `SpotServiceLinkedRole` — 왜 이건 넣었나 (#147)

`RunInstances`에 Spot 옵션을 붙이면 계정에 `AWSServiceRoleForEC2Spot` 역할이 있어야 한다.
Spot을 한 번도 쓴 적 없는 계정에는 없고, 없으면 **AWS가 요청자 권한으로 대신 만들려다 실패한다.**

```
AuthFailure.ServiceLinkedRoleCreationNotPermitted:
The provided credentials do not have permission to create the service-linked role
for EC2 Spot Instances.
```

계정당 한 번 쓰고 마는 권한이라 **처음엔 정책에 넣지 않고 사람이 한 번 만드는 쪽으로 갔다가
뒤집었다.** 이유는 두 가지다.

- 이 계정에는 별도 관리자가 없다. **정책에 한 줄 넣는 것과 사람이 관리자 자격증명으로 한 번
  실행하는 것이 같은 콘솔 방문 한 번**이고, 후자는 관리자 키를 새로 만들어야 해서 오히려 넓다.
- **서비스 연결 역할은 권한 상승 경로가 아니다.** 역할에 붙는 정책을 AWS가 정하고 우리가
  바꿀 수 없다. 아래 "남은 위험"에 적힌 `iam:PutRolePolicy`(임의의 인라인 정책을 붙일 수 있다)
  보다 비교할 수 없이 좁은데 그쪽을 열어 두고 이쪽을 막는 건 앞뒤가 안 맞는다.

대신 **두 겹으로 좁혔다.** `Resource`를 그 역할 ARN 하나로, `iam:AWSServiceName` 조건으로
`spot.amazonaws.com`으로. 다른 서비스의 연결 역할은 이 키로 만들지 못한다.
ARN의 계정 ID 자리가 `*`인 건 이 파일 위쪽 "이름 접두사가 곧 권한 경계다"와 같은 이유다 —
**계정 ID를 저장소에 커밋하지 않는다.** 역할 경로가 서비스별로 고정돼 있어 `*`로도 충분히 좁다.

역할이 이미 있는 계정이면 이 Statement는 쓰이지 않는다. 지우지는 않는다 — state를 잃고
다른 계정에 다시 세울 때 같은 자리에서 막힌다.

### 왜 `AdministratorAccess`가 아닌가

이 키는 3개월간 로컬 디스크에 평문으로 남고, 12월에 공개 저장소를 파생시키는 일정이다
(`CONVENTIONS.md` 7절). 키가 새더라도 **예산 알림 외에는 건드릴 수 없어야** 한다.
비용 방어가 평가 지표(K-5)인 과제에서 무제한 키를 두는 건 앞뒤가 안 맞는다.

### 권한이 모자라면

`apply`가 `AccessDenied`로 실패하면 **권한을 통째로 넓히지 말고**, 에러가 지목한 액션만
이 파일에 추가하고 콘솔에서 정책을 갱신한다. 어떤 액션이 왜 필요한지 남는 게 요점이다.

**정책을 고칠 때마다 사람이 콘솔을 한 번씩 열어야 하므로**, 에이전트는 `terraform plan`을
먼저 돌려 부족한 액션을 **모아서** 보고한다. 한 번에 하나씩 올리지 않는다.

---

## `github-actions-role.json`

#184의 CI가 ECR에 이미지를 push할 신원이다. **위 Terraform 키와는 완전히 다른 신원이고,
서로의 권한이 겹치지 않는다** — Terraform은 그릇만 만들고 CI는 내용만 넣는다.

**액세스 키가 아니라 OIDC를 쓴다.** 키를 GitHub Secret에 넣으면 사람 단계는 짧아지지만
**만료가 없는 장기 자격증명이 하나 더 생긴다.** 이 저장소는 12월에 공개 저장소를 파생시키는
일정이라(`CONVENTIONS.md` 7절) 살아 있는 키의 개수를 늘리지 않는 쪽이 맞다. OIDC 토큰은
워크플로우 실행 단위로 발급되고 끝나면 사라진다.

**이 파일은 정책 문서 두 개를 담고 있다. 파일 전체를 그대로 붙여넣지 않는다.**

| 키 | 어디에 붙여넣나 |
| --- | --- |
| `TrustPolicy` | 역할 생성 시 "Custom trust policy". **`<ACCOUNT_ID>`를 자기 계정 ID로 바꿔야 한다** — 신뢰 정책의 `Federated` principal은 와일드카드를 못 쓰는데, 계정 ID는 저장소에 커밋하지 않기 때문이다(위 "이름 접두사가 곧 권한 경계다"와 같은 이유) |
| `PermissionPolicy` | 역할에 붙일 관리형 정책 `cbnu-frontier-github-actions-ecr-push` |

| Sid | 왜 필요한가 |
| --- | --- |
| `GitHubOidcAssumeRole` | GitHub이 발급한 OIDC 토큰으로만 이 역할을 맡을 수 있다. **`sub` 조건을 `repo:person3113/260901-cbnu-frontier-rag-finops:*`로 좁혔다** — 이 저장소의 워크플로우가 아니면 못 맡는다. `aud` 조건(`sts.amazonaws.com`)까지 같이 건 이유는 아래 "왜 `sub`만으로는 부족한가" |
| `EcrAuthToken` | `docker login`에 쓸 토큰을 받는다. **이 액션만은 리소스 수준 권한을 지원하지 않아** `Resource`가 `*`다 — 리포지토리 단위로 좁힐 방법이 없다. 대신 리전 조건을 걸었고, **토큰을 받아도 실제로 무엇을 할 수 있는지는 아래 `EcrPush`가 정한다** |
| `EcrPush` | 레이어 업로드(`InitiateLayerUpload` · `UploadLayerPart` · `CompleteLayerUpload`)와 매니페스트 등록(`PutImage`). `BatchCheckLayerAvailability`는 **이미 있는 레이어를 다시 안 올리게 하는 것**이라 #184가 ECR을 고른 이유(레이어 증분) 자체다. `BatchGetImage` · `GetDownloadUrlForLayer`는 빌드 캐시를 레지스트리에서 되읽을 때 쓴다. **`cbnu-frontier-*`와 서울 리전으로 이중으로 좁혔다** |

### GitHub 역할에서 일부러 뺀 것

| 뺀 것 | 왜 |
| --- | --- |
| `ecr:CreateRepository` · `ecr:DeleteRepository` | **리포지토리는 Terraform이 만든다.** CI가 만들 수 있으면 IaC 밖에 리소스가 생겨 `destroy`로 원복되지 않는다(가역성 조건 1) |
| `ecr:BatchDeleteImage` · `ecr:PutLifecyclePolicy` | 세대 상한은 Terraform이 건 수명주기 정책이 정한다. CI가 이미지를 지울 수 있으면 **측정 회차가 가리키는 커밋 SHA 태그가 사라질 수 있다** — #184의 "그때 무엇으로 떴는지"가 설명 불가능해진다 |
| EC2 · S3 · IAM 전부 | **배포는 CI가 하지 않는다.** 인스턴스 부팅이 pull해서 띄운다(ADR-003 · `CONVENTIONS.md` 6절 "CI에서 안 도는 것"). CI에 배포 권한을 주면 그 경계가 흐려진다 |
| SSM Parameter Store | 파라미터는 Terraform이 선언하고 인스턴스가 읽는다. **CI는 비밀값을 볼 이유가 없다** |
| `ecr:GetAuthorizationToken`의 리전 무제한 | 다른 리전 ECR에 push하면 `Ec2Manage`의 리전 가드레일 밖에 스토리지가 생긴다 |

### `sub`에 붙은 `@숫자`는 무엇인가 — immutable subject claims (#184)

**오타가 아니다.** 이 저장소는 GitHub의 **immutable subject claims**가 켜져 있어, 토큰의 `sub`가
소유자·저장소 이름 뒤에 **각각의 숫자 ID를 달고** 나간다.

```bash
gh api repos/person3113/260901-cbnu-frontier-rag-finops/actions/oidc/customization/sub
# {"use_default":true,"use_immutable_subject":true,
#  "sub_claim_prefix":"repo:person3113@112764753/260901-cbnu-frontier-rag-finops@1355335726"}
```

| | 값 |
| --- | --- |
| 실제 `sub` (`main` push) | `repo:person3113@112764753/260901-cbnu-frontier-rag-finops@1355335726:ref:refs/heads/main` |
| 처음 적었던 조건 (#183) | `repo:person3113/260901-cbnu-frontier-rag-finops:*` — **안 걸린다** |
| 지금 조건 | `repo:person3113@112764753/260901-cbnu-frontier-rag-finops@1355335726:*` |

**2026-09-11에 실제로 걸렸다.** #184의 첫 `main` push가
`Could not assume role with OIDC: Not authorized to perform sts:AssumeRoleWithWebIdentity`로
멈췄다. 이 메시지는 **토큰 검증은 통과했다는 뜻이다** — 공급자를 못 찾거나 audience가 다르면
`InvalidIdentityToken`이 뜬다. 즉 신뢰 정책의 조건만 못 맞춘 경우이고, 원인 후보가 하나로 좁혀진다.

이름이 아니라 ID로 거는 것이 **오히려 안전하다.** 저장소나 계정 이름을 바꾸면 예전 이름을
누군가 다시 차지할 수 있는데, 이름 기준 조건은 그 새 주인의 워크플로우에도 걸린다.
ID는 재사용되지 않는다. **숫자 ID는 비밀값이 아니다** — 계정 ID와 달리 커밋해도 된다.

> **이 설정을 끄지 않는다.** 끄면 위 `sub`가 옛 형태로 돌아가 조건이 다시 어긋나고,
> 이름 기준으로 되돌아가는 건 위 문단의 이유로 더 나쁘다.

### 왜 `sub`만으로는 부족한가

`sub` 조건만 걸고 `aud`를 빼면, **`aud`가 다른 토큰도 통과한다.** GitHub은 워크플로우가
요청한 audience 값을 그대로 토큰에 넣어 주므로, 조건이 없으면 이 저장소에 워크플로우를 추가할
수 있는 쪽이 임의의 audience로 토큰을 만들어 쓸 수 있다. AWS가 권장하는 값은
`sts.amazonaws.com`이고 `aws-actions/configure-aws-credentials`의 기본값도 그것이다.

`sub`를 `ref:refs/heads/main`까지 좁히지 않은 건 **PR 브랜치에서도 이미지를 빌드해 볼 여지를
남기기 위해서다.** 이 저장소는 private이고 협업자가 없으므로 `repo:...:*`가 곧
"내가 이 저장소에 push할 수 있다"와 같다.

**저장소를 공개로 돌리기 전에는 반드시 `ref:refs/heads/main`으로 좁힌다**(`CONVENTIONS.md` 7절
"12월 제출 시점"). 공개 저장소는 아무나 PR을 열 수 있고, `pull_request_target`처럼 **base
저장소 신원으로 도는 트리거를 쓰는 워크플로우가 하나라도 생기면** 그 실행의 `sub`도 같은
`repo:` 접두사를 갖는다. 지금은 그런 워크플로우가 없지만, 그 사실이 정책의 방어선이 되면 안 된다.

## 설정 절차 (사람)

### 1. 루트로 로그인해 billing 접근을 켠다

**이걸 빼먹으면 IAM 권한이 맞아도 예산 API가 거부된다.** AWS Budgets는 billing 데이터라
계정 차원의 스위치가 따로 있고, 기본값이 꺼짐인 계정이 있다.

```
루트 로그인 → 우측 상단 계정명 → Account
→ "IAM user and role access to billing information" → Edit → Activate
```

### 2. 정책 생성

```
IAM → Policies → Create policy → JSON 탭
→ infra/iam/terraform-agent-policy.json 내용 붙여넣기
→ 이름: cbnu-frontier-terraform
```

### 3. 사용자 생성 + 정책 연결

```
IAM → Users → Create user
→ 이름: cbnu-frontier-terraform
→ "Provide user access to the AWS Management Console" 체크 해제 (CLI 전용)
→ Permissions: Attach policies directly → cbnu-frontier-terraform 선택
```

### 4. 액세스 키 발급

```
생성된 사용자 → Security credentials → Create access key
→ Use case: Command Line Interface (CLI)
```

### 5. 로컬에 설정 — **별도 터미널에서**

> ⚠️ **이 명령을 Claude Code 세션의 `!` 프리픽스로 돌리지 않는다.**
> `aws configure`는 입력한 시크릿 키를 화면에 그대로 출력하므로, 그 값이 에이전트
> 컨텍스트와 대화 기록에 남는다. 별도 터미널 창에서 직접 실행한다.

```bash
aws configure
# AWS Access Key ID     : (4번에서 받은 값)
# AWS Secret Access Key : (4번에서 받은 값)
# Default region name   : ap-northeast-2
# Default output format : json
```

### 6. 확인

```bash
aws sts get-caller-identity
```

계정 ID와 사용자 ARN이 나오면 끝이다. **이후 `apply`는 에이전트가 한다.**

## Spot 서비스 연결 역할 생성 — 계정당 한 번

**Spot 인스턴스를 처음 띄우기 전에 한 번만 한다.** 위 `SpotServiceLinkedRole`의 후속 절차다.
정책을 갱신한 뒤라면 **에이전트가 그대로 실행한다.** 사람 손이 필요한 건 정책 갱신뿐이다.

```bash
aws iam create-service-linked-role --aws-service-name spot.amazonaws.com
```

이미 있으면 아래가 나온다. **에러가 아니라 정상이고, 이 경우 할 일이 없다.**

```
InvalidInput: Service role name AWSServiceRoleForEC2Spot has been taken in this account
```

> `iam:GetRole`이 이 정책에 없어서 **존재 여부를 조회로는 확인하지 못한다.**
> 만들어 보고 위 메시지가 나오는지로 판단한다. 조회 한 번을 위해 `GetRole`을
> 넓히지 않았다 — 만들기를 시도하는 것과 결과가 같다.

**원복은 하지 않는다.** 이 역할은 과금이 없고, 지우면 실행 중인 Spot 인스턴스 관리가 깨진다.
과제가 끝나 계정을 정리할 때 함께 지운다.

---

## GitHub Actions OIDC 역할 등록 (사람) — 계정당 한 번

**#184의 CI가 돌기 전에 한 번 한다.** 위 `github-actions-role.json`의 후속 절차다.
IAM 신원과 권한을 만드는 일이라 에이전트가 하지 않는다(`AGENTS.md` 1절).
**전부 무과금이다** — OIDC 공급자 · 역할 · 정책에는 요금이 없다.

### 1. OIDC 자격증명 공급자 등록

```
IAM → Identity providers → Add provider → OpenID Connect
→ Provider URL : https://token.actions.githubusercontent.com
→ "Get thumbprint" 클릭
→ Audience     : sts.amazonaws.com
→ Add provider
```

이미 있으면 `EntityAlreadyExists`가 뜬다. **에러가 아니라 정상이고, 이 경우 2번으로 넘어간다.**

### 2. 권한 정책 생성

```
IAM → Policies → Create policy → JSON 탭
→ infra/iam/github-actions-role.json 의 "PermissionPolicy" 값만 붙여넣기
   (바깥 { "PermissionPolicy": ... } 껍데기는 빼고 그 안의 { "Version": ..., "Statement": [...] })
→ 이름: cbnu-frontier-github-actions-ecr-push
```

### 3. 역할 생성 + 정책 연결

```
IAM → Roles → Create role → Custom trust policy
→ github-actions-role.json 의 "TrustPolicy" 값만 붙여넣기
→ <ACCOUNT_ID>를 자기 계정 ID로 치환  (aws sts get-caller-identity 로 확인)
→ Next → Permissions: cbnu-frontier-github-actions-ecr-push 선택
→ 이름: cbnu-frontier-github-actions
```

### 3-1. 이미 만들어 둔 역할의 신뢰 정책을 고칠 때 (#184)

`github-actions-role.json`의 `TrustPolicy`가 바뀌면 콘솔의 역할도 같이 고쳐야 한다.
**역할도 정책도 새로 만들지 않는다.** 신뢰 관계만 교체한다.

**CLI로는 안 된다.** `aws iam update-assume-role-policy`는
`cbnu-frontier-terraform` 사용자에게 `iam:UpdateAssumeRolePolicy`가 없어 `AccessDenied`로 막힌다
(2026-09-12 확인). 한 줄 고치자고 그 사용자에게 IAM 쓰기를 붙이면 상시 권한이 넓어지므로
**일회성 변경은 콘솔에서 한다.**

```
IAM → Roles → cbnu-frontier-github-actions → Trust relationships 탭
→ Edit trust policy
→ github-actions-role.json 의 "TrustPolicy" 값으로 전체 교체
→ <ACCOUNT_ID>를 자기 계정 ID로 치환  (aws sts get-caller-identity)
→ Update policy
```

확인은 **워크플로우를 다시 돌려서** 한다 — 콘솔에는 "이 신뢰 정책이 실제로 통하는지"를
보여 주는 화면이 없다.

```bash
gh run list --branch main --limit 1        # 실패한 회차 번호 확인
gh run rerun <번호> --failed
```

### 4. 역할 ARN을 GitHub 저장소 변수로 등록

**Secret이 아니라 Variable이다.** 역할 ARN은 비밀값이 아니고, 그 역할을 맡을 수 있는지는
위 신뢰 정책이 정한다. 다만 계정 ID가 들어 있어 **저장소에는 커밋하지 않는다** —
워크플로우는 `${{ vars.AWS_ROLE_ARN }}`으로 읽는다.

```
GitHub 저장소 → Settings → Secrets and variables → Actions → Variables 탭
→ New repository variable
→ 이름 : AWS_ROLE_ARN
→ 값   : arn:aws:iam::<ACCOUNT_ID>:role/cbnu-frontier-github-actions
```

### 5. 확인

역할이 실제로 맡아지는지는 **#184의 워크플로우가 처음 돌 때** 확인된다. 그 전에 콘솔에서
확인할 수 있는 것은 공급자·역할·정책 세 개가 만들어졌다는 사실까지다.

**원복은 콘솔에서 역할·정책·공급자를 지우는 것이다.** IaC가 아니라 `destroy`가 없다 —
이 파일 첫 문단의 닭-달걀 구간과 같은 이유다.

---

## 정책 갱신 절차 — 이미 만들어 둔 뒤

`terraform-agent-policy.json`이 바뀌면 콘솔의 정책도 같이 갱신해야 한다.
**사용자도 키도 새로 만들지 않는다.** 정책 하나만 새 버전으로 올린다.

**#297부터는 스크립트가 한다.**

```powershell
# 무엇이 바뀌는지만 본다
powershell -ExecutionPolicy Bypass -File scripts\ops\update-iam-policy.ps1 -WhatIfOnly

# 올린다. 같은 내용이면 올리지 않고 끝난다
powershell -ExecutionPolicy Bypass -File scripts\ops\update-iam-policy.ps1
```

> WARNING: **최초 1회는 사람이 콘솔에서 해야 한다.** 그 스크립트를 인가하는
> `IamSelfPolicyUpdate` Statement 자체가 콘솔에 올라가 있어야 스크립트가 돌기 때문이다 —
> 닭-달걀이다. **#297 이전의 키를 쓰고 있다면 아래 절차를 한 번 거친 뒤에 스크립트로 넘어간다.**

```
IAM → Policies → cbnu-frontier-terraform → Permissions 탭
→ Edit → JSON 탭 → 기존 내용을 지우고 이 저장소의 JSON 전체로 교체
→ Next → Save changes ("Set as default version" 체크된 상태로)
```

갱신 후 확인 — **같은 사용자를 가리켜야 한다.** 바뀌었으면 키를 잘못 건드린 것이다.

```bash
aws sts get-caller-identity
cd infra/terraform && terraform plan
```

**ECR·SSM Statement를 올린 뒤에는 이 둘도 같이 본다.** 아직 리소스가 없어도 돌아야 한다 —
확인하려는 건 리소스의 존재가 아니라 **권한이 붙었는지**다.

```bash
aws ecr describe-repositories --repository-names cbnu-frontier-api --region ap-northeast-2
# RepositoryNotFoundException  ← 통과다. 인가는 됐고 리포지토리만 아직 없다

aws ssm get-parameters-by-path --path /cbnu-frontier/ --region ap-northeast-2
# {"Parameters": []}           ← 통과다

aws ssm get-parameter --name /cbnu-frontier/probe --region ap-northeast-2
# ParameterNotFound            ← 통과다. 위와 같은 논리

aws ssm describe-parameters --region ap-northeast-2 --max-results 1
# {"Parameters": [...]} 또는 []  ← 통과다. 이게 거부되면 apply가 read 단계에서 깨진다
```

**`CloudWatchMetricsReadOnly`를 올린 뒤에는 이걸 본다(#233).** 이번엔 리소스(인스턴스)가
이미 있으므로 값이 실제로 나와야 통과다 — `NotFound`가 아니라 **데이터포인트**를 확인한다.

```bash
aws cloudwatch get-metric-statistics --namespace AWS/EC2 --metric-name NetworkOut \
  --dimensions Name=InstanceId,Value=<앞단 인스턴스 ID> \
  --start-time $(date -u -d '-1 hour' +%FT%TZ) --end-time $(date -u +%FT%TZ) \
  --period 300 --statistics Average --region ap-northeast-2
# {"Datapoints": [...]}  ← 통과다. 인스턴스가 그 구간에 떠 있지 않았다면 빈 배열이 나올 수 있다
```

**`SsmStartShellSession`을 올린 뒤에는 이걸 본다(#165).** 여기도 인스턴스가 실제로 떠 있어야
확인되고, **Session Manager 플러그인이 설치돼 있어야** 세션이 열린다(`scripts/ops/README.md`).

```bash
# 앱 인스턴스가 SSM 관리 대상으로 등록됐는지부터 본다. 등록은 앞단 NAT을 타서 1~2분 늦다
aws ssm describe-instance-information --region ap-northeast-2 \
  --filters Key=InstanceIds,Values=<앱 인스턴스 ID> \
  --query 'InstanceInformationList[0].PingStatus'
# "Online"  ← 통과다. 빈 값이면 아직 등록 전이거나 앞단이 꺼져 있다

aws ssm start-session --target <앱 인스턴스 ID> --region ap-northeast-2
# 셸 프롬프트가 뜨면 통과다. AccessDeniedException이면 정책이 아직 안 올라갔다

# 프롬프트가 떴는지 밖에서도 확인된다 — 세션이 기록으로 남는다
aws ssm describe-sessions --region ap-northeast-2 --state Active
```

**`AccessDeniedException`의 `on resource:` 뒤를 읽는다.** `instance/...`면 태그 조건 문제이고
(인스턴스에 `Purpose` 태그가 맞게 붙었는지), `document/...`면 `SsmSessionDocuments` 쪽이다
(#301). 둘은 고치는 자리가 다르다.

**`AccessDenied`가 아니면 통과다.** 리소스가 아직 없으므로 `NotFound` 계열이 정상 결과이고,
"빈 목록"이 나오길 기대하면 안 된다. 확인하려는 건 리소스의 존재가 아니라 인가다.

이 두 명령의 모양에는 각각 이유가 있다. **둘 다 2026-09-11에 실제로 걸려 본 것이다.**

| 명령 | 왜 이 모양인가 |
| --- | --- |
| `ecr describe-repositories` | **`--repository-names`로 이름을 준다.** 이름 없이 부르는 목록 조회는 `repository/*`에 대해 인가되므로 **설계상 항상 거부된다** — `EcrManage`가 `repository/cbnu-frontier-*`로 좁혀져 있기 때문이다. 통과시키려면 `repository/*`를 열어야 하는데, 그러면 접두사가 권한 경계라는 규약이 깨진다. **Terraform은 이름 없는 목록 조회를 하지 않으므로 좁힌 채로 둔다** |
| `ssm get-parameters-by-path` | **경로 끝에 슬래시를 붙인다.** `--path /cbnu-frontier`는 ARN이 `parameter/cbnu-frontier`가 되어 정책의 `parameter/cbnu-frontier/*`에 **안 걸린다.** 슬래시를 붙이면 `parameter/cbnu-frontier/`가 되고, IAM의 `*`는 빈 문자열도 매칭하므로 통과한다. 정책이 아니라 명령이 틀린 경우다 |

> ⚠️ **Git Bash에서는 SSM 경로가 망가진다.** MSYS가 `/cbnu-frontier`를 Windows 경로로 바꿔
> `parameter/C:/Program Files/Git/cbnu-frontier`로 나간다. **PowerShell에서 돌리거나**
> `MSYS_NO_PATHCONV=1`을 앞에 붙인다. 이걸 모르면 권한 문제로 오진하게 된다.

원복은 콘솔에서 한다. IAM 정책은 버전이 남으므로 **Policy versions 탭에서 이전 버전을
default로 되돌리면 끝이다.**

## 키 관리

- `~/.aws/credentials`는 평문이다. 저장소 안으로 복사하지 않는다.
- 과제가 끝나면(12월 이후) **액세스 키를 삭제한다.** 안 쓰는 키가 남아 있는 게 제일 위험하다.
- 키가 노출됐다고 의심되면 즉시 IAM에서 비활성화하고 새로 발급한다.
