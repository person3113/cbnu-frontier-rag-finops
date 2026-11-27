# infra/terraform — AWS 리소스 정의

이 디렉터리가 **AWS에 무엇이 존재하는지에 대한 기준**이다.
콘솔에서 손으로 만든 리소스는 여기 없으므로 `destroy`로 지워지지 않는다. 그래서 만들지 않는다.
(`_docs/updatable/CONVENTIONS.md` 1절 가역성 조건)

## 도구 분담

| 도구 | 역할 |
| --- | --- |
| **Terraform** | 리소스의 **정의**. VPC·SG·EC2·예산이 무엇인지 선언하고 `destroy` 한 줄로 원복한다 |
| **AWS CLI** | **운영 액션**. 인스턴스 기동·정지, 비용 조회, 측정 전후 확인 |

온디맨드 기동·정지([ADR-003](../../_docs/decisions/ADR-003-on-demand-deployment.md))는 선언 대상이
아니라 운영 액션이고, 사람이 부르는 것은 `scripts/ops/`의 스크립트다.

**다만 인스턴스의 생성·삭제 자체는 Terraform이 한다.** 이 스택의 인스턴스는 Spot `one-time`이라
**정지가 곧 terminate = 리소스 삭제**이기 때문이다. AWS CLI로 지우면 Terraform state에 없어진
인스턴스가 남아 다음 `apply`가 어긋나고, 반대로 CLI로 만들면 그 인스턴스는 state 밖이라
`destroy`로 안 지워진다 — 가역성 조건 1·2를 정면으로 깬다. 그래서 분담이 이렇게 된다.

| 단계 | 담당 |
| --- | --- |
| 인스턴스를 만들고 없앤다 | Terraform (`apply -var <이름>_instance_enabled=...`) |
| 그걸 한 줄로 부른다 | `scripts/ops/start-stack.ps1` · `stop-stack.ps1` |
| 떴는지 기다리고 상태를 본다 | AWS CLI (`ec2 wait` · `describe-*` · `s3 cp`) |

`terraform apply`를 **직접 손으로** 쳐서 껐다 켜지는 않는다는 뜻이다. 그건 스크립트 몫이다.

## 현재 들어 있는 것

| 파일 | 리소스 | 월 비용 | Issue |
| --- | --- | --- | --- |
| `budget.tf` | AWS Budgets 월별 예산 + 임계 알림 4개 | 0원 (2개까지 무료, 1개 사용) | #15 |
| `anomaly.tf` | Cost Anomaly Detection 모니터 + 일간 이메일 구독 | 0원 | #15 |
| `spot-probe.tf` | Spot 확인용 `t4g.small` 1대 — **기본 꺼짐** | 0원 (꺼져 있을 때) | #147 |
| `network.tf` | VPC · Public/Private Subnet · IGW · 라우트 테이블 · SG · S3 Gateway 엔드포인트 | **0원 (전부 무과금)** | #18 |
| `edge.tf` | 앞단 인스턴스 `t4g.small` Spot + Nginx·NAT 겸용 — **기본 꺼짐** | 0원 (꺼져 있을 때) | #18 |
| `egress-probe.tf` | Private 아웃바운드 확인용 `t4g.small` 1대 — **기본 꺼짐** | 0원 (꺼져 있을 때) | #18 |
| `backend.tf` | 리소스 없음 — state를 담는 S3 버킷을 가리킨다 (버킷은 CLI로 만든다) | 10원 이하 | #148 |
| `s3-state.tf` | 워크로드 상태 보존 S3 버킷 — **`prevent_destroy`가 걸린다** | 50원 이하 | #149 |
| `iam.tf` | 인스턴스 역할 2종 — 앱·브로커용(상태 버킷·SSM 파라미터·ECR)과 발생기용(상태 버킷·SSM 세션) | 0원 | #149 · #185 · #208 |
| `app.tf` | 앱 인스턴스 `m7i-flex.large` Spot + 루트 EBS 22 GB — **기본 꺼짐** | 0원 (꺼져 있을 때) | #150 |
| `ai.tf` | AI 인스턴스 `c7i-flex.large` Spot + 루트 EBS 16 GB — **앱과 한 몸**(`app_instance_enabled`를 따른다). FastAPI · Chroma (ADR-034) | 0원 (꺼져 있을 때) · 켜면 약 16~37원/시 | #341 |
| `broker.tf` | 브로커 인스턴스 `c7i-flex.large` Spot + 루트 EBS 12 GB — **Kafka 단독 · 기본 꺼짐** | 0원 (꺼져 있을 때) | #197 |
| `loadgen.tf` | 부하 발생기 `c7i-flex.large` Spot **2대** + 루트 EBS 12 GB x 2 — **측정 회차에만 · 기본 꺼짐** | 0원 (꺼져 있을 때) | #208 |
| `obs.tf` | 시계열 관측 `t4g.small` Spot 1대 + 루트 EBS 8 GB — Prometheus · Grafana. **진단 회차에만 · 기본 꺼짐 · 판정 회차에는 안 띄운다** (ADR-039) | 0원 (꺼져 있을 때) · 켜면 약 6원/시 | #414 |
| `ecr.tf` | 앱 이미지 리포지토리 2개 + 세대 상한 수명주기 정책 — **끌 수 없다** | 아래 참고 | #184 |
| `ssm.tf` | 앱 런타임 비밀값·배포 설정 파라미터 (`/cbnu-frontier/app/`) | 0원 (표준 티어는 무과금) | #185 |

`versions.tf`의 프로바이더 두 개 중 기본(`ap-northeast-2`)이 `network.tf`부터 실제로 쓰인다.
부하 인스턴스는 #36에서 이 망 위에 올라간다.

> **인스턴스 타입은 Free Tier 적격 목록 안에서만 고른다.** 이 계정은 무료 플랜이라
> `t3.large`·`t3.medium`·`c7g.large`는 `RunInstances`가 `InvalidParameterCombination`으로
> 거부한다. 근거와 대체 표는
> [ADR-023](../../_docs/decisions/ADR-023-free-tier-eligible-instance-types.md).

### `ecr.tf` — 유일하게 끌 수 없는 과금 항목

**인스턴스를 다 내려도 남는다.** 다른 파일은 전부 "꺼 두면 0원"인데 이미지 스토리지는 그렇지
않다 — `destroy`하지 않는 한 매달 나간다. **월별 비용 집계(`scripts/ops/collect-aws-cost.ps1`)에
처음 보이는 상시 항목**이라 K-6의 "온디맨드 대비 절감" 서술에서 어느 쪽으로 세는지 #40이 정리한다.

일반 이미지는 세대 수로 제한한다. 리포지토리와 **수명주기 정책을 같은 `for_each`로 묶어** 둘이
따로 존재할 수 없게 했다. #472부터 **측정 digest의 `measure-` 태그를 우선 보호**하고,
일반 최근 3세대 정리는 그보다 낮은 우선순위로 적용한다.

| | 값 |
| --- | --- |
| 남기는 세대 | 일반 최근 **3** (`local.ecr_retained_image_count`) + 보호된 측정 digest |
| ECR 실측 (1세대, 2026-09-12) | `cbnu-frontier-api` 182 MiB · `cbnu-frontier-ai` 447 MiB — 합 **629 MiB** |
| 현재 월 비용 | 0.61 GiB × $0.10/GB-월 = **$0.06 ≈ 90원** |
| 일반 3세대 산정 | 1.85 GiB = **$0.19 ≈ 270원** |
| 측정 이미지 추가 보존(#472) | 2026-11-12 API 213,288,316 + AI 471,913,836바이트 = 한 쌍 약 **103원/월** |
| 보존 가드 | 보존 이미지 + 일반 3세대가 **20 GiB 이하**(레이어 공유 무시), 월 **$2.15 ≈ 3,221원**(환율 1,500원 가정, 세금 제외) |

**세대당 0.61 GiB는 예상의 절반이다.** 산정 당시엔 로컬 이미지(`frontier-api:local` 629 MB ·
`frontier-ai:local` 2.19 GB)에서 압축률을 어림해 세대당 1.3~1.5 GB로 잡았는데, 실제로 올라간 건
그보다 작았다 — `ai`의 2.19 GB 중 대부분이 압축이 잘 되는 파이썬 패키지였다.
세대 사이에 바뀌는 건 앱 레이어뿐이고 베이스 레이어는 공유되므로 실제 저장량은 단순 합보다 작다.
보존 workflow는 기존 보호 digest와 새 대상의 합에 일반 3세대 최대 크기를 더해 예산을 계산한다.
한도를 넘으면 새 태그 추가를 거부한다. 기존 증빙을 자동 삭제하지 않는다.

ECR에는 retain action이 없어 `measure-` 규칙의 `imageCountMoreThan`은 **1,000,000**으로 둔다.
서비스 기본 리포지토리 이미지 한도보다 큰 수이며 실질적으로 프로젝트 기간에 만료시키지 않는다.
높은 우선순위의 태그 조건에 맞는 이미지는 낮은 규칙이 지울 수 없다는
[AWS 평가 규칙](https://docs.aws.amazon.com/AmazonECR/latest/userguide/LifecyclePolicies.html)을 따른다.
가격은 [ECR 공식 요금](https://aws.amazon.com/ecr/pricing/)의 $0.10/GB·월을 적용한다.
보호 범위는 수명주기 정리다. 명시적인 저장소 `destroy`·태그 삭제·이미지 삭제까지 막지는 않는다.

**측정 manifest 준비 순서(#472):** Terraform 정책을 먼저 적용한다. 아래 workflow는
기존 GitHub Actions 역할로만 태그를 쓰므로 로컬 AWS 신원의 권한을 추가할 필요가 없다.

```powershell
# 이미지가 이미 ECR에 있는 앱 커밋 SHA를 지정한다. 완료된 run ID를 보고 기다린 뒤 artifact를 받는다.
gh workflow run preserve-measurement.yml -f image_tag=<앱-SHA>
gh run list --workflow preserve-measurement.yml --limit 3
gh run watch <run-ID> --exit-status
gh run download <run-ID> -n measurement-images-<앱-SHA> -D <작업-폴더>

# digest별 보존 태그와 실제 AI pip freeze --all을 받아 새 manifest에 고정한다.
apps/ai/.venv/Scripts/python.exe scripts/measure/diag_manifest.py build `
  --out _docs/reports/raw/<새-manifest>.json --image-tag <앱-SHA> `
  --chunk-dir <청크-폴더> --image-record <작업-폴더>/measurement-images.json
```

manifest에는 실제 전체 패키지 목록도 들어가므로 artifact 만료 후에도 근거가 남는다.
`build`는 보존 태그·원래 SHA 태그의 digest와 적용된 정책을 다시 읽고 누락을 거부한다.
과거 manifest는 덮지 않는다. 잠금 후 이미지가 달라지면 새 manifest 아래에서 기준 조건부터 다시 잰다.

**같은 리전 pull은 전송 무료다.** 레이어 본체는 `network.tf`의 S3 Gateway 엔드포인트로 나가고,
ECR API 호출만 앞단 NAT을 탄다(ADR-021 — NAT 겸용이라 추가 요금이 없다).

이미지를 넣는 것은 Terraform이 아니라 `.github/workflows/ci.yml`의 `image` job이다.
**두 신원의 권한이 겹치지 않는다** — Terraform은 그릇만 만들고 CI는 내용만 넣는다
([`infra/iam/README.md`](../iam/README.md)).

```bash
terraform output ecr_repository_urls      # #186의 user-data가 읽는 값
aws ecr describe-images --repository-name cbnu-frontier-ai --region ap-northeast-2   --query 'sum(imageDetails[].imageSizeInBytes)'    # 실제 스토리지 사용량(바이트)
```

### `app.tf` — 켜야 과금이 시작된다

**손으로 켜지 않는다.** `scripts/ops/start-stack.ps1`이 앞단과 함께 켠다 —
Private Subnet의 기본 경로가 앞단 ENI를 가리키므로 앞단 없이 앱만 켜면 밖으로 못 나간다.

```bash
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/start-stack.ps1   # 앞단 + 앱
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/stop-stack.ps1    # 둘 다 원복
```

시간당 약 $0.0316(44원)이다 — `m7i-flex.large` Spot. 루트 EBS 22 GB는 인스턴스가 사는 동안만
붙는다(`delete_on_termination`).

부팅 스크립트(`app-user-data.sh.tftpl`)가 상태 버킷에서 수집 원본을 되살리고 결과를
`s3://<상태 버킷>/boot/<인스턴스 ID>.json`에 쓴다. **이 인스턴스는 Public IP도 SSH도 SSM도
없어서 그게 유일한 확인 경로다.** 인스턴스 태그를 쓰지 않는 이유는 그 파일 머리말에 있다 —
태그는 앞단 NAT을 타고, `terraform apply`가 되돌린다.

### `broker.tf` — Kafka만 도는 한 대

**손으로 켜지 않는다.** `scripts/ops/start-stack.ps1 -WithBroker`가 앞단·앱과 함께 켠다.
**기본은 꺼짐이다** — 2차 큐(`impl=kafka`) 회차와 시연에만 필요하다.

```bash
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/start-stack.ps1 -WithBroker
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/stop-stack.ps1    # 셋 다 원복
```

시간당 약 $0.0109(15원)이다 — `c7i-flex.large` Spot. **추가 비용이 아니다**: ADR-003의 11월
구성이 이미 앱 1대 + 브로커 1대이고, ADR-023이 타입을 바꾸면서 단가가 내려갔다.

- **보안그룹을 새로 만들지 않는다.** 앱 인스턴스와 같은 SG를 쓰고, 앱 -> 브로커 방향은
  `network.tf`의 `app_self` 규칙이 이미 열어 놨다.
- **IAM 역할도 새로 만들지 않는다.** 하는 일이 "compose 파일 받기 · 부팅 기록 쓰기"라
  앱 인스턴스 프로파일과 권한 범위가 같다(`iam.tf`).
- **`RECOMMENDATION_DISPATCH_IMPL=kafka`는 별개 스위치다.** 브로커만 띄우고 arm을 안 바꾸면
  1차 큐로 돌면서 브로커 요금만 내는 회차가 된다 — 아래 `ssm.tf` 절의 `app_arm_knobs`.
- 광고 주소(`10.20.10.20:29092`)가 틀리면 **로컬에서는 되고 배포에서만 안 된다.** 근거는
  [`infra/compose/docker-compose.broker.yml`](../compose/docker-compose.broker.yml).

### `loadgen.tf` — 부하 발생기 2대, 측정 회차에만

**손으로 켜지 않는다.** `scripts/ops/start-loadgen.ps1`이 켜고 `stop-loadgen.ps1`이 내린다.
**스택 기동과 따로다** — 앱·브로커는 개발·시연에도 뜨지만 발생기는 회차에만 뜬다.

```bash
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/start-loadgen.ps1
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/loadgen-ui.ps1     # 콘솔 (SSM 포트 포워딩)
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/stop-loadgen.ps1   # 2대 원복
```

시간당 약 $0.0239(34원)이다 — `c7i-flex.large` Spot 2대, 7일 평균 $0.011931/시 기준
(2026-09-15 조회). **회차 60시간이면 약 2,300원**이고 산정 내역은
[`CONVENTIONS.md` 1절](../../_docs/updatable/CONVENTIONS.md)에 있다.

- **x86이다.** `c7g`(Graviton)를 안 쓴 것은 사양 판단이 아니라 이미지 제약이다 —
  `ngrinder/controller`·`ngrinder/agent`가 `linux/amd64` 단일 매니페스트다
  (`docker manifest inspect`로 확인, 2026-09-15).
- **이미지 태그는 `3.5.8`이다. 최신(`3.5.9`)으로 올리지 않는다** — 그쪽은 `ExposedPorts`가
  깨져 있어 compose가 컨테이너를 만들지 못한다
  ([`infra/compose/README.md`](../compose/README.md)).
- **구성은 Controller 1 + Agent 1이고 2대를 넘기지 않는다.** `loadgen.tf`의 `for_each`가 도는
  map에 대수가 박혀 있다 — 늘리려면 비용을 다시 산정해야 한다.
- **보안그룹을 새로 만들지 않는다.** 앱·브로커와 같은 SG다. 격리해야 하는 것은 **CPU**이고
  (그래서 인스턴스를 나눴다) 망 경계는 "Private 안인가 밖인가" 하나다(`network.tf`).
- **IAM 역할은 새로 만든다.** 여기만 다르다 — 발생기는 ECR pull도 파라미터 읽기도 필요 없어서,
  앱 프로파일을 쓰면 안 쓰는 권한 두 개를 들고 도는 인스턴스가 된다. 세션 권한은 #165 이후
  양쪽에 다 붙어 있고, **발생기는 포트 포워딩·앱은 셸**이라는 구분은 역할이 아니라 로컬 키 쪽
  정책이 짓는다(`infra/iam/terraform-agent-policy.json`).
- **`ssm:StartSession`은 콘솔 정책에도 있어야 한다.** `infra/iam/terraform-agent-policy.json`에
  Statement 3개를 더했고, **사람이 콘솔에서 다시 붙여넣어야** `loadgen-ui.ps1`이 돈다.
- Controller 주소(`10.20.10.30:80`)가 틀리면 **agent가 자기 바이너리를 못 받아 조용히 재시작을
  반복한다.** 근거는 [`infra/compose/docker-compose.loadgen.yml`](../compose/docker-compose.loadgen.yml).

### `obs.tf` — 시계열 관측 1대, 진단 회차에만 (#414)

**판정 회차(1차 · 2차)에는 켜지 않는다**([ADR-039](../../_docs/decisions/ADR-039-timeseries-observability-outside-in-diagnostic-rounds.md) 결정 3 ·
`contracts/load-test.md` 10절). 1차에는 없었고 2차에만 넣으면 입력 동일성이 깨진다. 켠 회차는 진단 회차다.

```bash
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/start-obs.ps1   # 이미지 pull · 기동까지 기다린다
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/obs-ui.ps1      # Grafana (SSM 포트 포워딩, 로컬 13000)
powershell -ExecutionPolicy Bypass -File ../../scripts/ops/stop-obs.ps1    # 원복
```

- **앱 · AI를 밖에서 5초 주기로 긁는다.** 대상 주소는 `network.tf`의 고정 사설 IP(`app_private_ip` ·
  `ai_private_ip`)에서 렌더링된다 — 두 곳에 적지 않는다. 앱 · AI 코드와 Nginx의 `/actuator` 404 정책은
  그대로다.
- **보안 그룹을 따로 둔다**(`aws_security_group.obs`). 앱 SG에 넣으면 `app_self`가 전 포트를 열어 주는데,
  관측이 읽는 것은 8080 · 8000 둘뿐이다. 인바운드가 없어 Grafana도 망에서는 안 닿는다.
- **arm64다.** `prom/prometheus` · `grafana/grafana`가 `linux/arm64` 매니페스트를 가진다(2026-10-05 확인).
  없었다면 타입을 다시 정했을 것이다(#208 선례).
- **IAM 역할은 새로 만든다**(`obs_instance`). 같은 권한이어도 발생기 프로파일을 재사용하면 한쪽을 줄일 때
  다른 쪽이 깨진다. **`ssm:StartSession` 태그 조건에 `prometheus-grafana`를 더했다 —
  `scripts/ops/update-iam-policy.ps1`로 정책을 올려야** `obs-ui.ps1`이 열린다(#297).
- **`start-stack.ps1` · `stop-stack.ps1 -KeepEdge` · `restart-stack.ps1`은 obs의 현재 상태를 그대로 넘긴다.**
  빼면 변수 기본값(false)이 적용돼 떠 있는 obs가 내려가고 시계열이 사라진다(발생기와 같은 규칙).
- **Prometheus 시리즈 수 · 보존 상한은 가정이다.** `sample_limit` 20,000 · 보존 2일 · 용량 1 GB는 아직 재지
  않았다. 첫 진단 회차에서 `scrape_samples_scraped`와 obs 자신의 CPU를 보고 조정한다.

### `ssm.tf` — 비밀값은 사람이 한 번 넣는다

**Terraform은 자리만 만든다.** 값을 코드에 적으면 state(S3)에 평문으로 들어가므로,
`SecureString` 네 개(`POSTGRES_PASSWORD` · `JWT_SECRET` · `GEMINI_API_KEY` · `OPENAI_API_KEY`)는
`__UNSET__` placeholder로 선언하고 `lifecycle { ignore_changes = [value] }`를 건다.
**apply 뒤에 사람이 한 번 넣는다:**

```bash
aws ssm put-parameter --region ap-northeast-2 --type SecureString --overwrite   --name /cbnu-frontier/app/JWT_SECRET --value '<값>'

# 이름만 확인한다 — 값을 터미널에 찍지 않는다
aws ssm get-parameters-by-path --region ap-northeast-2   --path /cbnu-frontier/app --query 'Parameters[].Name'
```

> ⚠️ **Git Bash에서는 위 명령이 깨진다.** MSYS가 `/cbnu-frontier/...`를 Windows 경로로 바꿔
> `parameter/C:/Program Files/Git/cbnu-frontier/app/...`로 나가고, 그러면 권한 문제로 오진하게
> 된다. **PowerShell에서 돌리거나** `MSYS_NO_PATHCONV=1`을 앞에 붙인다
> (`infra/iam/README.md`에 같은 함정이 적혀 있다).

**`ignore_changes` 때문에 `plan`은 값이 들어왔는지 보지 못한다.** 대신 부팅이 본다 — 값이
placeholder 그대로면 `boot/<인스턴스 ID>.json`에 남는다(#186). 확인 경로를 일부러 둘로 나눈
것이고, `plan`을 영구히 더럽히지 않으려는 선택이다(#154 · #156).

배포 설정(`IMAGE_TAG` · 회차 arm 노브)은 반대로 **Terraform이 값까지 관리한다.** 비밀이 아니고,
어느 arm으로 떴는지가 apply 인자로 남아야 회차 기록과 대조된다:

```bash
terraform apply -var app_image_tag=<커밋 SHA> \
  -var 'app_arm_knobs={LLM_PROVIDER="stub",EMBEDDING_BACKEND="stub"}'

# 2차 큐 회차 — 브로커(#197)가 같이 떠 있어야 한다
terraform apply -var edge_instance_enabled=true -var app_instance_enabled=true \
  -var broker_instance_enabled=true \
  -var 'app_arm_knobs={LLM_PROVIDER="stub",EMBEDDING_BACKEND="stub",RECOMMENDATION_DISPATCH_IMPL="kafka"}'
```

**브로커 접속 주소와 파티션 수는 arm 노브가 아니다**(#197). 둘 다 두 인스턴스가 어긋나면 안 되는
값이라 Terraform이 직접 넣는다 — `RECOMMENDATION_DISPATCH_KAFKA_BOOTSTRAP_SERVERS`는
`broker.tf`의 고정 주소이고, `RECOMMENDATION_DISPATCH_PARALLELISM`은 변수
`dispatch_parallelism` 하나가 앱의 컨슈머 동시성과 브로커의 토픽 파티션 수로 같이 나간다.

파라미터 이름의 마지막 마디는 컨테이너 환경변수 이름과 글자까지 같다. 로컬 쪽 같은 이름은
저장소 루트 `.env`에 있다(`.env.example` · `infra/compose/README.md`).

### `network.tf` — 항상 켜 둔다

**여기 있는 리소스는 전부 무과금이다.** 그래서 토글이 없고, `apply`하면 그냥 생긴다.
매번 지웠다 만들면 서브넷·SG ID가 바뀌어 #150의 기동 스크립트가 그때마다 깨진다.

망 구조와 아웃바운드 수단의 근거는
[ADR-021](../../_docs/decisions/ADR-021-private-egress-nat-instance.md)과
[`ARCHITECTURE.md` 1절](../../_docs/updatable/ARCHITECTURE.md)에 있다. 요약하면,
**Private의 `0.0.0.0/0`은 앞단 인스턴스의 ENI를 가리키고 S3만 Gateway 엔드포인트로 빠진다.**
NAT Gateway(월 46,000원)는 쓰지 않는다.

### `edge.tf` — 켜야 과금이 시작된다

```bash
terraform apply -var edge_instance_enabled=true     # 앞단 기동
terraform output edge_public_ip                     # 시연·확인용 주소 (기동마다 바뀐다)
curl http://<위 주소>/healthz                        # 200 "edge ok"
terraform apply -var edge_instance_enabled=false    # 원복
```

시간당 약 $0.011(16원)이다 — `t4g.small` Spot $0.0059 + Public IPv4 $0.005.
**끄면 Private의 기본 경로도 함께 사라진다.** 나갈 곳이 없는데 경로만 남으면 블랙홀이 된다.

### `egress-probe.tf` — Private에서 밖이 되는지 확인할 때만

망 구성을 바꾼 뒤 아웃바운드가 여전히 되는지 보는 용도다. 앞단과 **함께** 켠다.

```bash
terraform apply -var edge_instance_enabled=true -var egress_probe_enabled=true
aws ec2 describe-instances --region ap-northeast-2   --filters "Name=tag:Purpose,Values=private-egress-probe"   --query "Reservations[].Instances[].Tags[?starts_with(Key,'Probe')]"
terraform apply    # 둘 다 기본값이 false라 인자 없이 내려간다
```

`ProbeSeenIp`가 **앞단의 Public IP와 같아야** 앞단을 경유해 나간 것이다. 다르면 어딘가로 샜다.
확인 원본은 [`260909-vpc-egress-verification.md`](../../_docs/reports/raw/260909-vpc-egress-verification.md).

### `spot-probe.tf` — 켜서 확인하고 바로 끈다

무료 플랜에서 Spot이 뜨는지 확인하는 일회성 프로브다([ADR-003](../../_docs/decisions/ADR-003-on-demand-deployment.md)의
미검증 위험). `spot_probe_enabled`가 기본 `false`라 **그냥 `apply`하면 아무것도 생기지 않는다.**

```bash
terraform apply -var spot_probe_enabled=true    # t4g.small Spot 1대
aws ec2 describe-instances --region ap-northeast-2 \
  --filters "Name=tag:Purpose,Values=spot-capacity-probe" \
  --query 'Reservations[].Instances[].{S:State.Name,L:InstanceLifecycle}' --output text
terraform apply -var spot_probe_enabled=false   # 확인 즉시 원복
```

> ⚠️ **내릴 때 `terraform destroy`를 쓰지 않는다.** 대상을 지정하지 않은 `destroy`는 이
> 디렉터리의 리소스를 **전부** 지운다. 프로브만 지우려다 예산과 이상 탐지까지 날아가고,
> 그게 K-5의 1차 방어선이다. 실제로 #147에서 한 번 지워졌다
> ([원본 6절](../../_docs/reports/raw/260909-spot-probe-ap-northeast-2.md)).

`InstanceLifecycle`이 `spot`인지 `running`과 함께 본다. 상태만 보면 온디맨드로 조용히 대체
기동된 경우를 못 걸러내고, 그러면 확인한 것이 아무것도 없게 된다.

**선행 조건이 하나 있다.** 계정에 Spot 서비스 연결 역할이 없으면
`AuthFailure.ServiceLinkedRoleCreationNotPermitted`로 막힌다. 계정당 한 번 만들면 되고
절차는 [`../iam/README.md`](../iam/README.md)의 "Spot 서비스 연결 역할 생성"에 있다.

조회 결과 원본은 [`_docs/reports/raw/260909-spot-probe-ap-northeast-2.md`](../../_docs/reports/raw/260909-spot-probe-ap-northeast-2.md)에 있다.

## state

**S3 백엔드를 쓴다** — `s3://cbnu-frontier-tfstate-69e9f54b/infra/terraform.tfstate`.
버저닝이 켜져 있고 잠금은 S3 네이티브 lock(`use_lockfile`)이다. 정의는 `backend.tf`,
근거는 [ADR-022](../../_docs/decisions/ADR-022-terraform-state-backend.md).

**state를 잃으면 `destroy`가 안 되고, 그 순간 "원복 한 줄" 전제가 깨진다.** 지금 state에는
과금 리소스가 들어 있고(#18의 망, 곧 #22의 EC2·EBS) 로컬 파일은 노트북 한 대에만 있었다.
그래서 옮겼다. 월 비용은 10원 이하다.

> ⚠️ `*.tfstate`는 `.gitignore`에 있다. **절대 커밋하지 않는다** — 평문이다.
> 이전 뒤에도 `terraform.tfstate`가 로컬에 남아 있는데 **더 이상 진실이 아니다.**
> 진실은 S3에 있다.

### 버킷은 Terraform이 만들지 않는다

자기 state를 담을 곳을 자기가 만들 수는 없다(닭-달걀). **AWS CLI로 만든다 — 콘솔이 아니다.**
이름은 `cbnu-frontier-`로 시작해야 한다. `../iam/terraform-agent-policy.json`의
`S3StateBucket` Statement가 `Resource`를 그 범위로 좁혀 놨다(#146).

```bash
B=cbnu-frontier-tfstate-69e9f54b
aws s3api create-bucket --bucket $B --region ap-northeast-2   --create-bucket-configuration LocationConstraint=ap-northeast-2
aws s3api put-bucket-versioning --bucket $B --versioning-configuration Status=Enabled
aws s3api put-public-access-block --bucket $B --public-access-block-configuration   "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"
```

기본 암호화(SSE-S3)는 새 버킷에 자동으로 붙는다. 확인만 한다 — `aws s3api get-bucket-encryption --bucket $B`.

### 원복 — 로컬 state로 되돌리기

```bash
# 1. backend.tf를 지운다 (또는 backend 블록을 주석 처리)
rm backend.tf
# 2. state를 로컬로 되가져온다
terraform init -migrate-state
terraform state list          # 리소스가 그대로인지 확인한 뒤에만 다음으로 간다
# 3. 버킷을 비우고 지운다 (버저닝이 켜져 있어 --force로 버전까지 지운다)
aws s3 rb s3://cbnu-frontier-tfstate-69e9f54b --force
```

**3번을 2번 확인 전에 하지 않는다.** 순서가 바뀌면 되돌릴 대상이 사라진다.

### `apply`가 `Still creating...`에서 안 끝날 때 — Spot 용량 부족 (#293 · #307)

**`ap-northeast-2d`에 Spot 용량이 없으면 `RunInstances`가 `InsufficientInstanceCapacity`로
떨어진다.** SDK가 이걸 재시도 대상으로 보기 때문에 콘솔에는 그동안
`Still creating... [NNmNNs elapsed]`만 찍히고, **밖에서는 멈춘 것과 구분되지 않는다.**
2026-09-21에 앞단 `t4g.small`로 27분(#293), 같은 날 앱 인스턴스로 **53분 30초**(#276)를
그렇게 보냈다.

**#307부터 기다리는 시간이 유한하다.** `versions.tf`의 프로바이더가 `max_retries = 5`
(`var.aws_max_retries`)로 재시도를 끊어 같은 비율이면 약 4분 안에 에러로 떨어진다.
`start-stack.ps1`은 그 에러를 알아보고 아래 탈출구를 화면에 적어 준다. 아래의 수동 확인 절차는
**그 신호가 없던 회차를 되짚거나, `start-stack.ps1`을 거치지 않고 직접 `apply`할 때** 쓴다.

확인하는 법 — **AWS 쪽에 아무것도 안 생겼으면 이 경우다.**

```bash
aws ec2 describe-instances --region ap-northeast-2 \
  --query 'Reservations[].Instances[].[InstanceId,State.Name]' --output text
aws ec2 describe-spot-instance-requests --region ap-northeast-2 --output json
```

둘 다 비어 있는데 `apply`가 계속 돌고 있으면 용량 부족이다. 확실히 하려면 로그를 켠다:

```bash
TF_LOG=DEBUG TF_LOG_PATH=./tf.log terraform apply ...
grep -c InsufficientInstanceCapacity tf.log
```

빠져나가는 법 — **온디맨드로 띄운다.** 시간당 약 142원이 더 나가고(앞단 22원 + 앱 120원),
**이 회차는 `K-6` 절감률 근거로 쓰지 않는다.**

```powershell
powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1 -OnDemand
# 또는: terraform apply -var use_spot=false ...
```

AZ를 옮기는 선택지도 있다 — `network.tf`의 `local.az` 하나만 바꾼다. 서브넷은 무과금이라
재생성 비용이 없다. 다만 `2d`가 네 타입 모두 최저 Spot 단가이므로(260909-spot-probe 3절)
옮긴 회차도 비용이 달라진다.

**온디맨드로 띄운 회차는 부팅 기록이 스스로 밝힌다**(#307). `boot/<인스턴스 ID>.json`의
`lifecycle` 필드가 IMDS에서 읽은 실제 기동 방식(`spot` / `on-demand`)이고,
`start-stack.ps1` · `restart-stack.ps1`이 그 값을 화면에도 찍는다. `K-6`의 절감률 89.0%는
Spot 할인이 한 축이라(ADR-003) **온디맨드 회차의 지출을 Spot 회차와 같은 표에 놓지 않는다** —
`_docs/reports/raw/260921-embedding-instance-bench.md`가 그 선례다.

돌고 있는 `apply`를 죽이면 락이 남는다 — 아래 절로 이어진다.

### 락이 남았을 때

비정상 종료로 `.tflock`이 남으면 다음 실행이 막힌다. 에러가 락 ID를 알려 준다.

```bash
terraform force-unlock <에러에 찍힌 LOCK ID>
```

**다른 사람이 돌리고 있는지 확인하고 쓴다.** 1인 프로젝트라 사실상 항상 내가 남긴 것이다.

## 실행

전제: `terraform` **1.11 이상** 설치, AWS 자격증명 설정.
**`init`부터 자격증명이 필요하다** — 백엔드가 S3라 초기화가 버킷을 읽는다(위 "state" 절).

**자격증명 발급은 사람이 한다** (`AGENTS.md` 1절 — IAM 키 발급은 에이전트 금지).
절차와 최소 권한 정책은 [`../iam/README.md`](../iam/README.md)에 있다.
**키가 발급된 뒤의 `apply`·`destroy`는 에이전트가 한다.**

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # alert_email을 본인 주소로 수정
terraform init
terraform plan       # 무엇이 생기는지 먼저 본다
terraform apply
```

원복:

```bash
terraform destroy
```

### 예외 하나 — 상태 보존 S3 버킷 (`s3-state.tf`, #149)

**`destroy`가 지우지 못하는 리소스가 하나 있다.** 수집 원본과 Chroma 인덱스를 담는 상태
버킷이고, `lifecycle { prevent_destroy = true }`가 걸려 있다. TourAPI 개발계정 일 1,000콜에서
10,000건 수집이 10일이라, **오타 한 번으로 지워지면 안 되기 때문이다.**
근거는 [ADR-014](../../_docs/decisions/ADR-014-on-demand-state-persistence.md).

그냥 `destroy`를 돌리면 **plan 단계에서 거부되고 아무것도 지워지지 않는다.**

```
Error: Instance cannot be destroyed
  on s3-state.tf line 19:
Resource aws_s3_bucket.state has lifecycle.prevent_destroy set, ...
```

정말 지워야 하면 두 단계다.

```bash
# 1. s3-state.tf의 lifecycle { prevent_destroy = true } 를 false로 바꾸거나 지운다
# 2. 버킷을 비운다 — S3는 비어 있지 않은 버킷을 지우지 못한다
aws s3 rm s3://$(terraform output -raw state_bucket_name) --recursive
# 3. destroy
terraform destroy
```

**"손으로 만든 리소스"와는 다르다** — 코드에 선언돼 있고 state에 있으며 원복 절차가 여기 있다.

버킷에 무엇을 올리고 내리는지는 [`scripts/ops/README.md`](../../scripts/ops/README.md)의
"상태 스냅샷·복원" 절에 있다. **`backend.tf`가 가리키는 state 버킷과는 다른 버킷이다** —
저쪽은 Terraform 자신의 state를, 여기는 워크로드의 상태를 담는다.

### 이상 탐지 모니터는 apply 전에 import한다

DIMENSIONAL/SERVICE 모니터는 **계정당 1개**만 허용되므로, 이미 하나 있는 상태에서 그냥
`apply`하면 실패한다:

```
ValidationException: Limit exceeded on dimensional spend monitor creation
```

state를 새로 만드는 상황(로컬 state 유실 포함)이면 `apply` 전에 기존 것을 붙인다.
ARN에 계정 ID가 들어가 저장소에 적어두지 않으므로 조회해서 쓴다.

```bash
aws ce get-anomaly-monitors --region us-east-1 \
  --query 'AnomalyMonitors[?MonitorType==`DIMENSIONAL`].MonitorArn' --output text
terraform import aws_ce_anomaly_monitor.services <위에서 나온 ARN>
```

> 원래는 AWS가 계정 생성 시 만들어 둔 `Default-Services-Monitor`를 붙이는 절차였다.
> #147의 `destroy` 사고로 그게 지워지고 우리가 만든 모니터가 그 자리를 대신하고 있어,
> **지금 위 조회가 돌려주는 ARN은 우리 모니터다.** 절차는 그대로 유효하다.
> 딸려 있던 `Default-Services-Subscription`은 모니터를 잃고 비어 있다 — 과금은 없고
> 우리 구독은 정상이다.

## 주의: 크레딧과 통화

- **`cost_types.include_credit = false`를 바꾸지 않는다.** 계정에 크레딧이 남아 있어
  기본값(`true`)으로 두면 집계액이 0에 가깝게 나오고 알림이 영영 울리지 않는다.
- 월별 상한의 원본은 `_docs/updatable/CONVENTIONS.md` 1절이고 **원화**다. 여기서는
  `krw_per_usd`로 환산만 한다. **상한을 바꿀 땐 문서를 고치고 `monthly_limits_krw`를 맞춘다.**
  코드에만 고치면 두 곳이 어긋난다.
- `budget_currency`는 계정 결제 통화와 일치해야 한다. 다르면 `apply`가 실패한다.
