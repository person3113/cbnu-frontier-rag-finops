# 부하 발생기 인스턴스(#208) — Private Subnet에 nGrinder Controller 1대 · Agent 1대.
#
# 상위(호출자): scripts/ops/start-loadgen.ps1 (terraform apply -var loadgen_instances_enabled=true)
# 하위(협력 모듈): network.tf(Private Subnet · app SG · 고정 사설 IP 둘), edge.tf(NAT 경로),
#                  iam.tf(발생기 전용 역할 — 상태 버킷 + SSM 세션), loadgen-user-data.sh.tftpl(부팅 시 배포),
#                  infra/compose/docker-compose.loadgen.yml(배치 파일)
# 워크플로우 단계: 앞단 기동(edge.tf) -> 앱·브로커 기동 -> [발생기 기동] -> 시나리오 실행(별도 Issue)
#
# BUSINESS: **발생기를 측정 대상 밖으로 뺀다**(ARCHITECTURE.md 1절). 앱·브로커 인스턴스에
#           nGrinder를 얹으면 발생기가 측정 대상의 2 vCPU를 나눠 쓰고, 그 순간 `K-1`~`K-3`이
#           무엇을 잰 값인지 설명할 수 없다. 2026-09-07 자문에서 나온 "노트북으로 돌리면
#           과부하를 제대로 못 준다"는 지적에 대한 답이 이 구성이다.
#
# **x86이다.** `c7g`(Graviton)를 쓰지 않은 것은 사양 판단이 아니라 이미지 제약이다 —
# `docker manifest inspect`가 `ngrinder/controller`·`ngrinder/agent`를 단일 매니페스트
# `linux/amd64`로만 돌려준다(2026-09-15 확인, ARCHITECTURE.md 1절이 "#35 착수 전에 확인"으로
# 남겨 둔 항목). 시간당 단가 차이는 `K-6`에 영향이 없다.
#
# 쓰는 태그가 최신(`3.5.9`)이 아닌 이유는 별개 문제다 — infra/compose/docker-compose.loadgen.yml.
#
# 기본이 꺼짐인 것은 edge.tf·app.tf·broker.tf와 같은 규약이다. `terraform apply`를 인자 없이
# 돌리면 아무것도 뜨지 않는다 — 온디맨드 원칙(ADR-003)이 코드 기본값에 박혀 있어야 실수로
# 상시 가동이 되지 않는다. **발생기는 그중에서도 가장 짧게 뜬다**(측정 회차에만).
#
# NOTE: 내릴 때 `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이 디렉터리의
#       예산·이상탐지까지 지운다(#147에서 실제로 그랬다).
#       `scripts/ops/stop-loadgen.ps1` 또는 `apply -var loadgen_instances_enabled=false`로 내린다.

variable "loadgen_instances_enabled" {
  description = <<-EOT
    부하 발생기 인스턴스 2대를 띄울지 여부. 기본은 꺼짐이다.

    켜면 `c7i-flex.large` Spot **2대** + 루트 EBS 12 GB x 2가 과금되기 시작한다
    (2026-09-15 실단가: ap-northeast-2d 7일 평균 $0.011931/시, 최고 $0.0139/시).
    **측정 회차 60시간 기준 약 2,200원**이고 산정 근거는 CONVENTIONS.md 1절에 있다.

    **앞단 인스턴스가 함께 떠 있어야 한다** — Private Subnet의 기본 경로가 앞단 ENI를
    가리키므로(network.tf), 앞단이 꺼져 있으면 Docker도 nGrinder 이미지도 받지 못하고
    **SSM 세션도 붙지 않는다**(SSM 엔드포인트가 NAT을 탄다, ADR-021).

    **측정 대상도 함께 떠 있어야 의미가 있다.** 발생기만 켜면 쏠 곳이 없는 채로 요금만 나간다.
  EOT
  type        = bool
  default     = false
}

variable "arrival_runner_enabled" {
  description = "#485 고정 유입률 작업 서비스. 기존 KPI/nGrinder는 기본false를 유지한다."
  type        = bool
  default     = false
}

output "arrival_runner_enabled" {
  description = "실제 Agent 태그에서 읽는다. 다른 target apply의 기본값으로 상태가 바뀌지 않는다."
  value       = try(aws_instance.loadgen["agent"].tags.ArrivalRunner, "false")
}

locals {
  arrival_files = {
    "arrival_worker.py"  = "${path.module}/../../scripts/measure/arrival_worker.py"
    "arrival_collect.py" = "${path.module}/../../scripts/measure/arrival_collect.py"
    "arrival_assets.py"  = "${path.module}/../../scripts/measure/arrival_assets.py"
  }
  arrival_revision = sha256(join("", [for name in sort(keys(local.arrival_files)) : filesha256(local.arrival_files[name])]))
  # 두 인스턴스가 같은 파일을 받아 프로파일로 갈린다(docker-compose.loadgen.yml 머리말).
  loadgen_compose_files = {
    "docker-compose.loadgen.yml" = "${path.module}/../compose/docker-compose.loadgen.yml"
  }

  # 배치 파일이 바뀌면 인스턴스를 다시 만든다. **앱·브로커와 나눠 두는 이유**는 한쪽 파일을
  # 고쳤을 때 다른 인스턴스까지 재생성되지 않게 하는 것이다 — 재생성은 회차 중이라면 측정을
  # 버리는 일이다(broker.tf와 같은 규약).
  loadgen_compose_revision = filemd5("${path.module}/../compose/docker-compose.loadgen.yml")

  # 두 인스턴스에 같은 값으로 들어간다. **Controller 쪽도 이 값을 받는다** — 자기 주소라
  # 쓰지 않을 것 같지만, compose는 `--profile`로 서비스를 고르기 **전에** 파일 전체를
  # 보간하므로 agent 서비스의 `:?`가 Controller 인스턴스에서도 평가된다(로컬에서 실제로
  # 그랬다). broker-user-data가 더미 비밀값을 채운 것과 같은 사정이다.
  loadgen_controller_host = local.loadgen_controller_private_ip

  # 역할별로 달라지는 것은 셋뿐이다 — 프로파일 · 사설 IP · Name 태그.
  loadgen_roles = {
    controller = {
      profile    = "controller"
      private_ip = local.loadgen_controller_private_ip
    }
    agent = {
      profile    = "agent"
      private_ip = local.loadgen_agent_private_ip
    }
  }
}

# NOTE: 인스턴스가 꺼져 있어도 올려 둔다(`count` 없음). app.tf·broker.tf와 같은 이유다 —
#       "파일은 아직 안 올라갔다"는 상태는 밖에서 부팅 실패로만 보인다.
resource "aws_s3_object" "loadgen_compose" {
  for_each = local.loadgen_compose_files

  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/${each.key}"
  source = each.value

  etag = filemd5(each.value)

  tags = {
    Issue = "208"
  }
}

resource "aws_s3_object" "arrival_assets" {
  for_each = local.arrival_files
  bucket   = aws_s3_bucket.state.bucket
  key      = "${local.deploy_prefix}/arrival/${each.key}"
  source   = each.value
  etag     = filemd5(each.value)
  tags     = { Issue = "485" }
}

# AMI 조회를 app.tf·broker.tf와 합치지 않는 이유는 그쪽 `count`가 각자의 토글에 걸려 있어서다 —
# 합치면 **발생기만 띄우는 회차에 AMI 조회가 0건이 되어 apply가 인덱스 오류로 죽는다.**
data "aws_ami" "loadgen_al2023_x86_64" {
  count       = var.loadgen_instances_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_instance" "loadgen" {
  # **2대를 넘기지 않는다.** `for_each`가 `local.loadgen_roles`를 도는 한 대수는 코드에
  # 박혀 있고, 늘리려면 비용을 다시 산정해야 한다(#208 "위험·미결정").
  for_each = var.loadgen_instances_enabled ? local.loadgen_roles : {}

  ami = data.aws_ami.loadgen_al2023_x86_64[0].id

  # BUSINESS: **브로커와 같은 타입을 쓴다.** 무료 플랜 계정이라 Free Tier 적격 타입만 기동되고
  #           (ADR-023), `c7i-flex.large`는 2 vCPU · 4 GiB로 **NHN 운영 기준 agent 1대 = VUser
  #           2,000**에 그대로 맞는다(ARCHITECTURE.md 1절). 목표 VUser 1,000에는 agent 한 대로
  #           여유가 있다 — 그래서 2대가 Controller 1 + Agent 1이고, agent 2대가 아니다.
  instance_type = "c7i-flex.large"
  subnet_id     = aws_subnet.private.id

  # agent가 붙을 Controller 주소를 고정하려는 것이다. 참조로 이으면 apply 순서가
  # controller -> agent로 고정되고, Controller 재생성이 agent 재생성을 부른다(network.tf).
  private_ip = each.value.private_ip

  # 앱·브로커와 같은 SG다. 발생기 -> 앞단(Nginx) 방향은 `edge_nat_forward`가, 발생기끼리는
  # `app_self`가 이미 열어 놨다(network.tf). **규칙을 새로 추가하지 않는다.**
  #
  # NOTE: 발생기가 측정 대상과 같은 SG에 있는 것은 격리 실패가 아니다 — 격리해야 하는 것은
  #       **CPU**이고(그래서 인스턴스를 나눴다) 망 경계는 "Private 안인가 밖인가" 하나다.
  vpc_security_group_ids = [aws_security_group.app.id]

  # 앱·브로커와 **다른 프로파일**을 쓴다(iam.tf). 발생기에 필요한 것은 배치 파일 읽기와
  # SSM 세션이고, ECR pull이나 SSM Parameter Store 읽기는 필요 없다. 반대로 앱 인스턴스에
  # 세션 권한을 주는 것은 #165의 몫이라 여기서 하지 않는다.
  iam_instance_profile = aws_iam_instance_profile.loadgen_instance.name

  # 붙으면 "IP는 끝까지 하나"(ARCHITECTURE.md 1절)가 깨지고, in-use IPv4 $0.005/시가 이
  # 인스턴스 Spot 단가의 40%로 조용히 얹힌다. **2대라 그 몫도 두 배다.**
  # Controller 콘솔은 SSM 포트 포워딩으로 닿는다(scripts/ops/loadgen-ui.ps1).
  associate_public_ip_address = false

  # NOTE: `credit_specification`이 없다. `c7i-flex`는 버스터블이 아니라 CPU 크레딧 개념 자체가
  #       없고, 블록을 넣으면 apply가 거부된다(broker.tf와 같은 사정, ADR-023 3절).
  #
  #       **대신 flex 고유의 기준 CPU 40% 특성이 발생기에서는 위험 요인이다** — 발생기가
  #       그 선을 넘겨 오래 돌면 스로틀이 걸려 부하가 조용히 줄어든다. 회차마다 CPU를
  #       기록하는 이유가 이것이다(scripts/ops/loadgen-vitals.ps1).

  # 종료 기반 Spot이다(app.tf·broker.tf와 같은 규약, ADR-014). **발생기에는 보존할 상태가
  # 없다** — 회차 결과는 콘솔에서 내려받아 `_docs/reports/raw/`에 남긴다.
  #
  # NOTE: **회수가 측정 중에 나면 그 회차는 버리고 다시 돌린다**(#208 "위험·미결정").
  #       부분 데이터를 이어 붙이지 않는다 — 발생기가 중간에 사라진 구간은 대상이 아니라
  #       발생기의 부재를 잰 값이다.
  # NOTE: `dynamic`인 것은 **Spot 용량이 없을 때 온디맨드로 빠져나갈 구멍**이다(#293).
  #       `use_spot`이 false면 블록 자체가 사라져 온디맨드로 뜬다. 기본은 true라
  #       인자를 안 주면 지금과 똑같다. 언제 끄는지는 variables.tf에 적혀 있다.
  dynamic "instance_market_options" {
    for_each = var.use_spot ? [1] : []

    content {
      market_type = "spot"

      spot_options {
        instance_interruption_behavior = "terminate"
        spot_instance_type             = "one-time"
      }
    }
  }

  # AL2023 루트 + Docker + nGrinder 이미지(Controller 779 MB · Agent 247 MB, 로컬 실측) +
  # war 압축 해제본과 테스트 로그의 몫이다. 브로커와 같은 12 GB로 맞췄다 —
  # 앞단 8 + 앱 22 + 브로커 12 + 여기 24 = 66 GB로, ADR-003이 11월에 잡은 80 GB 안이다.
  root_block_device {
    volume_size           = 12
    volume_type           = "gp3"
    delete_on_termination = true
  }

  user_data_base64 = base64gzip(templatefile("${path.module}/loadgen-user-data.sh.tftpl", {
    region        = var.region
    state_bucket  = aws_s3_bucket.state.bucket
    deploy_prefix = local.deploy_prefix

    # 이 인스턴스가 무엇으로 뜨는지. compose의 `--profile` 인자가 된다.
    loadgen_profile = each.value.profile

    # agent가 붙을 Controller 주소. **Controller 인스턴스도 같은 값을 받는다**(위 locals 주석).
    controller_host = local.loadgen_controller_host

    # 배치 파일이 바뀌면 인스턴스를 다시 만든다. app.tf·broker.tf와 같은 장치로,
    # 안 넣으면 apply가 S3 객체만 갈아치우고 떠 있는 발생기는 옛 배치로 계속 돈다.
    compose_revision       = local.loadgen_compose_revision
    arrival_runner_enabled = tostring(var.arrival_runner_enabled)
    arrival_revision       = var.arrival_runner_enabled ? local.arrival_revision : "disabled"
  }))

  user_data_replace_on_change = true

  # 기본 경로가 먼저 붙어야 Docker와 nGrinder 이미지를 받을 수 있고, 배치 파일이 먼저
  # 버킷에 있어야 부팅이 받아 갈 수 있다.
  depends_on = [aws_route.private_nat, aws_s3_object.loadgen_compose, aws_s3_object.arrival_assets]

  tags = {
    Name          = "${local.project}-loadgen-${each.key}"
    ArrivalRunner = tostring(var.arrival_runner_enabled && each.key == "agent")
    Issue         = "208"
    Purpose       = "ngrinder-${each.key}"
    Tier          = "private"
  }
}

output "loadgen_instance_ids" {
  description = <<-EOT
    발생기 인스턴스 ID 두 개(`controller` · `agent`). 켜지 않았으면 빈 map이다.

    Controller 콘솔은 이 ID로 연다:
      powershell -ExecutionPolicy Bypass -File scripts\\ops\\loadgen-ui.ps1

    부팅 결과는 상태 버킷의 `boot/<인스턴스 ID>.json`으로 돌아온다:
      aws s3 cp s3://$(terraform output -raw state_bucket_name)/boot/<id>.json -
  EOT
  value       = { for role, instance in aws_instance.loadgen : role => instance.id }
}

output "loadgen_controller_url" {
  description = <<-EOT
    SSM 포트 포워딩을 띄운 뒤 브라우저로 여는 주소. **인스턴스를 켜지 않아도 값이 있다** —
    주소가 상수라서다(network.tf의 `loadgen_controller_private_ip`).

    포워딩 없이 이 주소로 바로 닿지 않는다. 그게 정상이다 — 발생기에는 Public IP가 없고
    앞단 Nginx에도 경로를 얹지 않았다(docker-compose.loadgen.yml 머리말).
  EOT
  value       = "http://localhost:18080 (scripts/ops/loadgen-ui.ps1 실행 중일 때)"
}
