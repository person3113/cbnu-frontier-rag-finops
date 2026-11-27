# AI 인스턴스(#341) — Private Subnet에서 FastAPI와 Chroma가 도는 자리.
#
# 상위(호출자): scripts/ops/start-stack.ps1 (terraform apply -var app_instance_enabled=true)
# 하위(협력 모듈): network.tf(Private Subnet · app SG · ai_private_ip), edge.tf(NAT 경로),
#                  iam.tf(앱과 같은 인스턴스 프로파일), ssm.tf(앱과 같은 `.env`), ecr.tf(ai 이미지),
#                  ai-user-data.sh.tftpl(부팅 시 배포 · 벡터 복원), infra/compose/docker-compose.ai.yml(배치 파일)
# 워크플로우 단계: 앞단 기동(edge.tf) -> [AI 인스턴스] ∥ 앱 인스턴스(app.tf) -> Spring이 `ai_private_ip:8000`으로 부른다
#
# BUSINESS: **왜 떼어 내나**(ADR-034). 앱 인스턴스(2 vCPU)에서 AI 경로 CPU 천장(약 160~215 TPS)이
#           arm A 스레드 천장(약 177 TPS)과 같은 자리였다(#335). 같이 두면 #35가 스레드 전략이 아니라
#           CPU를 잰다. 4 vCPU로 올리는 길은 무료 플랜이라 막혀 있다(ADR-023).
#
# BUSINESS: **켜고 끄는 스위치가 따로 없다 — `app_instance_enabled`를 따른다.** 앱 compose에서 `ai`를
#           뺐으므로(docker-compose.app.yml) AI 인스턴스 없는 앱은 추천 요청에 전부 실패한다.
#           스위치를 두면 "앱만 뜬 스택"이라는 깨진 조합이 인자 하나로 만들어진다. 대가로 스택이
#           떠 있는 동안에는 시연 · 개발 때도 시간당 약 16원이 더 붙는다(CONVENTIONS.md 1절).
#
# NOTE: 내릴 때 `terraform destroy`를 쓰지 않는다(app.tf와 같은 이유 — 예산까지 지운다).
#       `scripts/ops/stop-stack.ps1`이 `app_instance_enabled=false`로 두 인스턴스를 같이 내린다.

locals {
  ai_compose_files = {
    "docker-compose.ai.yml" = "${path.module}/../compose/docker-compose.ai.yml"
  }

  # 앱 쪽 `compose_revision`과 나눠 두는 이유는 broker.tf와 같다 — 한쪽 파일을 고쳤을 때 다른
  # 인스턴스까지 재생성되지 않게 한다.
  ai_compose_revision = md5(join("", [
    filemd5("${path.module}/../compose/docker-compose.yml"),
    filemd5("${path.module}/../compose/docker-compose.ai.yml"),
  ]))

  # BUSINESS: **측정 작업(`app_measure_job`)이 어느 인스턴스에서 돌지를 여기서 가른다.** 변수를 둘로
  #           나누지 않은 이유는 start-stack.ps1의 `-MeasureJob` 하나로 충분해서다 — 작업마다 붙어야
  #           할 대상이 정해져 있다. `embedding-bench`는 Chroma 옆에서 적재를 재야 하므로 여기만이다.
  #           **`ai-capacity`는 두 인스턴스 모두다**(#344) — 발생기 · 프로브는 앱 쪽, 코퍼스 확인과
  #           ai · chroma 컨테이너 CPU는 이쪽이다. 같은 에이전트를 AI 쪽에서는 `--role ai`로 띄운다.
  ai_measure_jobs  = ["embedding-bench", "ai-capacity"]
  app_measure_jobs = ["ai-capacity"]
  ai_measure_job   = contains(local.ai_measure_jobs, var.app_measure_job) ? var.app_measure_job : ""
  app_measure_job  = contains(local.app_measure_jobs, var.app_measure_job) ? var.app_measure_job : ""
  ai_measure_job_args = (
    local.ai_measure_job == "" ? "" :
    local.ai_measure_job == "ai-capacity" ? "--role ai ${var.app_measure_job_args}" :
    var.app_measure_job_args
  )
}

# 인스턴스가 꺼져 있어도 올려 둔다(`count` 없음). app.tf의 같은 리소스와 같은 이유다.
resource "aws_s3_object" "ai_compose" {
  for_each = local.ai_compose_files

  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/${each.key}"
  source = each.value
  etag   = filemd5(each.value)

  tags = {
    Issue = "341"
  }
}

# app.tf의 조회와 합치지 않는다. 지금은 같은 `count` 조건이지만, 합치면 두 인스턴스의 AMI가
# 한 조회에 묶여 한쪽만 다시 만들 때도 같은 판본을 강요한다 — broker.tf가 따로 둔 것과 같은 규약이다.
data "aws_ami" "ai_al2023_x86_64" {
  count       = var.app_instance_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_instance" "ai" {
  count = var.app_instance_enabled ? 1 : 0

  ami = data.aws_ami.ai_al2023_x86_64[0].id

  # BUSINESS: **`c7i-flex.large`(2 vCPU · 4 GiB, Free Tier 적격)다.** 메모리는 FastAPI 1.5 +
  #           Chroma 0.5 GiB라 4 GiB로 충분하고, 앱과 같은 `m7i-flex.large`(8 GiB)를 쓸 이유가 없다.
  #           CPU는 2 vCPU로 같다 — 이 분리가 사는 것은 코어 수가 아니라 **앱과 나눠 쓰지 않는 것**이다.
  instance_type = "c7i-flex.large"
  subnet_id     = aws_subnet.private.id

  # Spring이 붙을 주소다. 고정하는 이유는 network.tf의 `ai_private_ip` 주석에 있다.
  private_ip = local.ai_private_ip

  # 앱과 같은 SG다. Spring -> 8000, FastAPI -> 앱의 Redis 6379~6381이 `app_self` 하나로 열린다.
  vpc_security_group_ids = [aws_security_group.app.id]

  # 앱과 같은 프로파일이다 — S3(`deploy/` · `rag/` · `boot/`), SSM 읽기, ECR pull로 범위가 같다.
  # 역할을 새로 만들면 IAM 리소스가 늘고 그건 사람이 하는 일에 가까워진다(AGENTS.md 1절).
  iam_instance_profile = aws_iam_instance_profile.app_instance.name

  associate_public_ip_address = false

  # NOTE: `credit_specification`이 없다. `c7i-flex`는 버스터블이 아니다(broker.tf와 같은 사정, ADR-023 3절).

  # 종료 기반 Spot이다(app.tf와 같은 규약, ADR-014). 용량이 없을 때의 탈출구도 같다(#293).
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

  # AL2023 루트 + Docker + ai 이미지(로컬 임베딩 모델 포함) + chroma 이미지 + 벡터 스냅샷의 몫이다.
  # 앱 몫(22 GB)은 그대로 둔다 — 줄이면 앱 인스턴스가 재생성되고, 여유를 재 본 적이 없다.
  root_block_device {
    volume_size           = 16
    volume_type           = "gp3"
    delete_on_termination = true
  }

  user_data_base64 = base64gzip(templatefile("${path.module}/ai-user-data.sh.tftpl", {
    region            = var.region
    state_bucket      = aws_s3_bucket.state.bucket
    deploy_prefix     = local.deploy_prefix
    ssm_path          = local.ssm_app_prefix
    unset_placeholder = local.ssm_unset_placeholder
    ecr_ai_url        = aws_ecr_repository.app["ai"].repository_url

    # FastAPI가 붙을 Redis의 호스트다(docker-compose.ai.yml `CACHE_REDIS_NODES`).
    app_host = local.app_private_ip

    # compose 파일이 바뀌면 인스턴스를 다시 만든다(app.tf의 `compose_revision`과 같은 장치).
    compose_revision = local.ai_compose_revision

    measure_job      = local.ai_measure_job
    measure_job_args = local.ai_measure_job_args
  }))

  user_data_replace_on_change = true

  # 공통 파일은 app.tf가 올린다(broker.tf와 같다).
  # SSM 노브가 먼저 바뀌어야 부팅이 이번 회차의 arm으로 `.env`를 만든다(#344 — `-ArmKnobs`).
  depends_on = [
    aws_route.private_nat,
    aws_s3_object.ai_compose,
    aws_s3_object.app_compose,
    aws_ssm_parameter.app_config,
  ]

  tags = {
    Name    = "${local.project}-ai"
    Issue   = "341"
    Purpose = "ai-workload"
    Tier    = "private"
  }
}

output "ai_instance_id" {
  description = <<-EOT
    AI 인스턴스 ID. 앱을 켜지 않았으면 null이다.

    부팅 결과는 상태 버킷의 `boot/<인스턴스 ID>.json`으로 돌아온다(`role: ai`):
      aws s3 cp s3://$(terraform output -raw state_bucket_name)/boot/<id>.json -
  EOT
  value       = var.app_instance_enabled ? aws_instance.ai[0].id : null
}

output "ai_base_url" {
  description = "앱의 Spring이 부르는 AI 서버 주소. 주소가 상수라 인스턴스를 켜지 않아도 값이 있다(network.tf)."
  value       = "http://${local.ai_private_ip}:8000"
}
