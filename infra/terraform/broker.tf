# 브로커 인스턴스(#197) — Private Subnet에서 **Kafka만** 도는 자리.
#
# 상위(호출자): scripts/ops/start-stack.ps1 (terraform apply -var broker_instance_enabled=true)
# 하위(협력 모듈): network.tf(Private Subnet · app SG · broker_private_ip), edge.tf(NAT 경로),
#                  iam.tf(상태 버킷 접근 프로파일), broker-user-data.sh.tftpl(부팅 시 배포),
#                  infra/compose/docker-compose.broker.yml(배치 파일), ssm.tf(앱 쪽이 읽을 접속 주소)
# 워크플로우 단계: 앞단 기동(edge.tf) -> 앱 인스턴스 기동(app.tf) -> [브로커 기동] -> Spring이 EXTERNAL 리스너로 붙는다
#
# BUSINESS: **`K-7`이 재는 대상이 이 인스턴스 위에 혼자 있어야 한다**(ARCHITECTURE.md 7절
#           "왜 브로커 인스턴스에는 Kafka만 두나"). 브로커를 앱 인스턴스에 얹으면 네트워크
#           홉은 사라지지만 CPU·I/O가 무엇의 몫인지 나눌 수 없게 된다. **홉을 남기고 CPU를
#           분리하는 쪽을 택했고, 그 비대칭은 #38 리포트의 해석 조건이다.**
#
# 기본이 꺼짐인 것은 edge.tf·app.tf와 같은 규약이다. `terraform apply`를 인자 없이 돌리면
# 아무것도 뜨지 않는다 — 온디맨드 원칙(ADR-003)이 코드 기본값에 박혀 있어야 실수로 상시
# 가동이 되지 않는다.
#
# NOTE: 내릴 때 `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이
#       디렉터리의 예산·이상탐지까지 지운다(#147에서 실제로 그랬다).
#       `scripts/ops/stop-stack.ps1` 또는 `apply -var broker_instance_enabled=false`로 내린다.

variable "broker_instance_enabled" {
  description = <<-EOT
    브로커 인스턴스를 띄울지 여부. 기본은 꺼짐이다.

    켜면 `c7i-flex.large` Spot 1대 + 루트 EBS 12 GB가 과금되기 시작한다(약 $0.0109/시 + EBS).
    **추가 비용은 없다** — ADR-003의 11월 구성이 이미 앱 1대 + 브로커 1대이고, ADR-023이
    타입을 바꾸면서 브로커 단가는 $0.0169 -> $0.0109/시로 내려갔다.

    **앞단 인스턴스가 함께 떠 있어야 한다** — Private Subnet의 기본 경로가 앞단 ENI를
    가리키므로(network.tf), 앞단이 꺼져 있으면 이 인스턴스는 Docker도 Kafka 이미지도 받지
    못한다. 세 변수를 함께 켜는 것이 `scripts/ops/start-stack.ps1`이다.
  EOT
  type        = bool
  default     = false
}

variable "dispatch_parallelism" {
  description = <<-EOT
    `K-7`의 대응축(3 -> 6 -> 12). **Kafka 토픽의 파티션 수와 Spring 컨슈머 동시성이 이 값
    하나를 같이 읽는다**(contracts/queue.md 6절 · 10절).

    두 인스턴스에 같은 값을 넣는 자리가 Terraform인 이유는, 배포 쪽 `.env`가 한쪽은 SSM
    (앱, ssm.tf)에서 다른 한쪽은 user-data(브로커, 이 파일)에서 만들어지기 때문이다.
    값을 두 곳에 손으로 적으면 **어긋난 회차가 수치에만 나타난다.**

    **파티션 수는 줄일 수 없다.** 더 작은 값으로 회차를 돌리려면 브로커를 다시 만들어
    빈 토픽에서 시작한다 — 온디맨드라 그게 정상 절차다(ARCHITECTURE.md 9절).
  EOT
  type        = number
  default     = 3
}

# ---- 저장소의 compose 파일을 인스턴스로 나르는 경로 ----
#
# 수단은 앱 인스턴스와 같다(app.tf의 S3 전달 경로). **공통 파일(`docker-compose.yml`)은
# app.tf가 이미 같은 키로 올리고 있어서 여기서 다시 올리지 않는다** — 같은 객체를 두 리소스가
# 관리하면 apply마다 서로를 덮어쓴다. 아래 `depends_on`이 그 객체를 기다린다.
locals {
  broker_compose_files = {
    "docker-compose.broker.yml" = "${path.module}/../compose/docker-compose.broker.yml"
  }

  # 앱 인스턴스의 Spring이 붙는 주소다. **포트가 9092가 아니라 29092인 것**은 브로커가 컨테이너
  # 네트워크 밖의 클라이언트에게 EXTERNAL 리스너를 쓰기 때문이다(docker-compose.broker.yml).
  # 인스턴스가 꺼져 있어도 값이 성립한다 — 주소가 상수라서다(network.tf).
  broker_bootstrap_servers = "${local.broker_private_ip}:29092"

  # 브로커가 실제로 쓰는 파일 두 개의 해시다. **앱 쪽 `compose_revision`과 나눠 두는 이유**는
  # 한쪽 파일을 고쳤을 때 다른 인스턴스까지 재생성되지 않게 하는 것이다 — 재생성은 회차
  # 중이라면 측정을 버리는 일이다.
  broker_compose_revision = md5(join("", [
    filemd5("${path.module}/../compose/docker-compose.yml"),
    filemd5("${path.module}/../compose/docker-compose.broker.yml"),
  ]))

  # BUSINESS: **Kafka 스냅샷 에이전트도 base64로 싣지 않고 S3로 내린다**(#286). app.tf의
  #           `snapshot_agent_*`와 같은 경로·같은 이유다 — 스크립트를 user_data에 넣으면 상한에
  #           걸리고, 리비전만 넣어 두면 스크립트가 바뀔 때 인스턴스가 다시 만들어진다. 앱 쪽
  #           에이전트와 **파일을 나눈 이유**는 수명이다 — 한쪽을 고쳤다고 다른 인스턴스(회차 중일 수
  #           있다)가 재생성되면 그 점은 버려진다.
  kafka_snapshot_agent_path     = "${path.module}/../../scripts/measure/kafka-snapshot-agent.sh"
  kafka_snapshot_agent_revision = filemd5(local.kafka_snapshot_agent_path)
}

# NOTE: 인스턴스가 꺼져 있어도 올려 둔다(`count` 없음). app.tf의 같은 리소스와 같은 이유다 —
#       "파일은 아직 안 올라갔다"는 상태는 밖에서 부팅 실패로만 보인다.
resource "aws_s3_object" "broker_compose" {
  for_each = local.broker_compose_files

  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/${each.key}"
  source = each.value

  etag = filemd5(each.value)

  tags = {
    Issue = "197"
  }
}

# Kafka 스냅샷 에이전트(#286). 브로커에는 SSH도 SSM 셸도 `ssm:SendCommand`도 없어서(ADR-028 ·
# ADR-033) Kafka CLI의 출력을 밖으로 내는 길이 이 에이전트뿐이다. 인스턴스가 꺼져 있어도 올려 둔다 —
# 위 `broker_compose`와 같은 이유다.
resource "aws_s3_object" "broker_snapshot_agent" {
  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/kafka-snapshot-agent.sh"
  source = local.kafka_snapshot_agent_path
  etag   = filemd5(local.kafka_snapshot_agent_path)

  tags = {
    Issue = "286"
  }
}

# c7i-flex도 x86_64다. app.tf의 같은 조회와 합치지 않는 이유는 그쪽 `count`가
# `app_instance_enabled`에 걸려 있어서다 — 합치면 **브로커만 띄우는 회차에 AMI 조회가 0건이
# 되어 apply가 인덱스 오류로 죽는다.** edge.tf와 spot-probe.tf가 arm64 조회를 따로 둔 것과
# 같은 이유다.
data "aws_ami" "broker_al2023_x86_64" {
  count       = var.broker_instance_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_instance" "broker" {
  count = var.broker_instance_enabled ? 1 : 0

  ami = data.aws_ami.broker_al2023_x86_64[0].id

  # BUSINESS: **`t3.medium`을 쓸 수 없다.** 무료 플랜 계정이라 Free Tier 적격 타입만 기동되고
  #           (ADR-023), 대체로 고른 `c7i-flex.large`는 4 GiB · 2 vCPU로 ARCHITECTURE.md 7절
  #           브로커 표의 메모리 예산이 그대로 맞는다. 단가는 ADR-003 산정치보다 내려갔다.
  #           **여기서 사양을 올리지 않는다** — 페이지 캐시 몫이 모자라면 인스턴스를 늘리는
  #           대신 배치를 옮기는 쪽을 검토한다(ADR-010).
  instance_type = "c7i-flex.large"
  subnet_id     = aws_subnet.private.id

  # 앱 인스턴스의 Spring이 붙을 주소다. 고정하는 이유는 network.tf의 `broker_private_ip`
  # 주석에 있다 — 참조로 잇는 순간 apply 순서가 고정되고 브로커 재생성이 앱 설정을 흔든다.
  private_ip = local.broker_private_ip

  # 앱 인스턴스와 같은 SG다. 앱 -> 브로커 방향은 `app_self` 규칙이 이미 열어 놨고
  # (network.tf), 경계는 "Private 안인가 밖인가"이지 Private 안의 세부 구획이 아니다.
  # **규칙을 새로 추가하지 않는다** — 추가하면 Private 안에서만 도는 트래픽에 규칙이 늘어난다.
  vpc_security_group_ids = [aws_security_group.app.id]

  # 상태 버킷에 붙는 수단이다. **앱 인스턴스와 같은 프로파일을 쓴다**(iam.tf) — 이 인스턴스가
  # 버킷에서 받는 것은 compose 파일이고 쓰는 것은 부팅 기록이라, 앱과 권한 범위가 같다.
  # 역할을 새로 만들면 IAM 리소스가 하나 늘고 그건 사람이 하는 일에 가까워진다(AGENTS.md 1절).
  iam_instance_profile = aws_iam_instance_profile.app_instance.name

  # 붙으면 "IP는 끝까지 하나"(ARCHITECTURE.md 1절)가 깨지고, in-use IPv4 $0.005/시가 이
  # 인스턴스 Spot 단가의 절반으로 조용히 얹힌다. 밖으로 나가는 길은 앞단 NAT뿐이다.
  associate_public_ip_address = false

  # NOTE: `credit_specification`이 없다. `c7i-flex`는 버스터블이 아니라 CPU 크레딧 개념 자체가
  #       없고, 블록을 넣으면 apply가 거부된다 — app.tf의 `m7i-flex`와 같은 사정이다(ADR-023 3절).
  #       대신 flex 고유의 기준 CPU 40% 특성이 `K-7`의 해석 조건으로 들어간다.

  # 종료 기반 Spot이다(app.tf와 같은 규약, ADR-014). **브로커는 보존할 상태가 없다** —
  # Kafka 토픽과 오프셋은 회차마다 빈 상태에서 시작하는 편이 `K-7` 입력 동일성에 유리하다
  # (ARCHITECTURE.md 9절). 그래서 회수 = terminate가 이 인스턴스에서는 더 단순하다.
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

  # AL2023 루트 + Docker + Kafka 이미지(약 0.4 GB) + 로그 세그먼트의 몫이다. 별도 데이터
  # 볼륨은 만들지 않는다 — 브로커 볼륨은 보존 대상이 아니다(ADR-014 · ARCHITECTURE.md 9절).
  # 앞단 8 + 앱 22 + 여기 12 = 42 GB로, ADR-003이 11월에 잡은 80 GB 안이다.
  root_block_device {
    volume_size           = 12
    volume_type           = "gp3"
    delete_on_termination = true
  }

  # NOTE: app.tf와 달리 회수 감시 스크립트를 싣지 않는다. 그 스크립트가 하는 일은 통지를 받고
  #       **상태를 S3로 올리는 것**인데(#151), 여기에는 올릴 상태가 없다. 회수되면 측정 회차가
  #       무효가 되는 것이 대응이고(그 절차는 #22), 스크립트를 얹으면 지울 것 없는 디스크를
  #       올리는 경로가 하나 늘어난다.
  user_data_base64 = base64gzip(templatefile("${path.module}/broker-user-data.sh.tftpl", {
    region        = var.region
    state_bucket  = aws_s3_bucket.state.bucket
    deploy_prefix = local.deploy_prefix

    # Kafka가 부트스트랩 응답으로 되돌려줄 주소다. **이 값이 틀리면 로컬에서는 되고 배포에서만
    # 안 된다** — 근거는 docker-compose.broker.yml의 `KAFKA_ADVERTISED_LISTENERS` 주석이다.
    advertised_host = local.broker_private_ip

    # 토픽 파티션 수. 앱 쪽 컨슈머 동시성과 같은 값이어야 하고(contracts/queue.md 6절),
    # 같은 변수에서 나가는 것이 그 보장이다(ssm.tf).
    dispatch_parallelism = var.dispatch_parallelism

    # compose 파일이 바뀌면 인스턴스를 다시 만든다. 해시를 user_data에 넣어
    # `user_data_replace_on_change`가 걸리게 하는 것이 그 장치다 — app.tf와 같은 이유로,
    # 안 넣으면 apply가 S3 객체만 갈아치우고 떠 있는 브로커는 옛 배치로 계속 돈다.
    compose_revision = local.broker_compose_revision

    # 에이전트 스크립트가 바뀌면 인스턴스를 다시 만든다. 본문은 S3에서 받고(위 객체) 리비전만
    # 여기 넣는다 — app.tf의 `snapshot_agent_revision`과 같은 방식이다.
    kafka_snapshot_agent_revision = local.kafka_snapshot_agent_revision
  }))

  user_data_replace_on_change = true

  # 기본 경로가 먼저 붙어야 Docker와 Kafka 이미지를 받을 수 있고, compose 파일이 먼저 버킷에
  # 있어야 부팅이 받아 갈 수 있다. 공통 파일은 app.tf가 올린다(위 locals 주석).
  depends_on = [
    aws_route.private_nat,
    aws_s3_object.broker_compose,
    aws_s3_object.app_compose,
    aws_s3_object.broker_snapshot_agent,
  ]

  tags = {
    Name    = "${local.project}-broker"
    Issue   = "197"
    Purpose = "kafka-broker"
    Tier    = "private"
  }
}

output "broker_instance_id" {
  description = <<-EOT
    브로커 인스턴스 ID. 켜지 않았으면 null이다.

    부팅 결과는 상태 버킷의 `boot/<인스턴스 ID>.json`으로 돌아온다 — 앱 인스턴스와 같이
    접속 수단이 없어 이게 유일한 확인 경로다:
      aws s3 cp s3://$(terraform output -raw state_bucket_name)/boot/<id>.json -
  EOT
  value       = var.broker_instance_enabled ? aws_instance.broker[0].id : null
}

output "broker_bootstrap_servers" {
  description = <<-EOT
    앱 인스턴스의 Spring이 쓰는 부트스트랩 주소. **인스턴스를 켜지 않아도 값이 있다** —
    주소가 상수라서다(network.tf의 `broker_private_ip`).

    포트가 9092가 아니라 29092인 이유는 docker-compose.broker.yml의 `ports` 주석에 있다.
  EOT
  value       = local.broker_bootstrap_servers
}
