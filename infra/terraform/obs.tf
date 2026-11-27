# 시계열 관측 인스턴스(#414) — Prometheus · Grafana 한 대. 앱 · AI 지표를 **밖에서** 5초 주기로 긁는다.
#
# 상위(호출자): scripts/ops/start-obs.ps1 (terraform apply -var obs_instance_enabled=true)
# 하위(협력 모듈): network.tf(Private Subnet · `obs` SG · 고정 사설 IP · 스크레이프 인바운드),
#                  edge.tf(NAT 경로), iam.tf(관측 전용 역할 — 상태 버킷 + SSM 세션),
#                  obs-user-data.sh.tftpl(부팅 시 배포),
#                  infra/compose/docker-compose.obs.yml · infra/compose/obs/(배치 · 설정 · 대시보드)
# 워크플로우 단계: 앞단 · 앱 · AI 기동 -> [관측 기동 · 이미지 pull] -> 진단 회차 실행 -> 관측 정지
#
# BUSINESS: **측정 대상에도 발생기에도 얹지 않는다**(ADR-039 결정 2). AI 호스트 CPU가 이미 최대
#           97~101%(2 vCPU)고 발생기 `c7i-flex`는 기준 CPU 40%를 넘기면 스로틀이 걸려 부하가 조용히
#           줄어든다(ARCHITECTURE.md 1절). 그래서 별도 인스턴스가 지표 엔드포인트를 읽기만 한다 —
#           대상 쪽에 늘어나는 것은 그 엔드포인트의 렌더링뿐이다.
#
# **판정 회차(1차 `K-1`~`K-3` · 2차 `K-7`)에는 띄우지 않는다**(ADR-039 결정 3 · contracts/load-test.md
# 10절). 1차에는 없었고 2차에만 넣으면 입력 동일성이 깨진다. 이 인스턴스가 뜬 회차는 진단 회차이고
# `K-*` 증빙으로 인용하지 않는다. 기본이 꺼짐인 것이 그 약속을 코드 기본값에 박아 둔 것이다.
#
# **arm64다.** `prom/prometheus` · `grafana/grafana`가 다중 아키텍처 매니페스트로 `linux/arm64`를
# 제공한다(2026-10-05 `docker manifest inspect` 확인 — ADR-039가 구현 Issue 첫 단계로 정한 확인).
# nGrinder가 amd64뿐이라 발생기 타입을 바꿨던 선례(#208)가 여기서는 해당하지 않는다.
#
# NOTE: 내릴 때 `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이 디렉터리의
#       예산 · 이상탐지 · 망까지 지운다(#147). `scripts/ops/stop-obs.ps1`로 내린다.

variable "app_management_port" {
  description = "Actuator 포트. 기존 KPI는8080, 분리 관측 진단은8081이며 SSM·수집기·SG가 같이 사용한다."
  type        = number
  default     = 8080

  validation {
    condition     = contains([8080, 8081], var.app_management_port)
    error_message = "관측 포트는 기존8080 또는 분리8081이어야 한다."
  }
}

variable "obs_instance_enabled" {
  description = <<-EOT
    시계열 관측 인스턴스(`t4g.small` Spot 1대)를 띄울지 여부. 기본은 꺼짐이다.

    켜면 `t4g.small` Spot + 루트 EBS 8 GB가 과금되기 시작한다(2026-10-05 조회: ap-northeast-2d
    7일 Spot 평균 $0.00410/시, 최고 $0.0042/시). **진단 회차 60~120시간 기준 약 430~860원**이다
    (ADR-039 추정 570~1,150원은 단가를 조회하기 전 값이다 — 산식은 PR 본문).

    **앞단 인스턴스가 함께 떠 있어야 한다** — 이미지 pull · Docker 설치 · SSM 세션이 전부 앞단 NAT을 탄다.
    **판정 회차에는 켜지 않는다**(위 머리말).
  EOT
  type        = bool
  default     = false
}

locals {
  # 배치 파일 원본은 저장소 파일 하나씩이다(app.tf와 같은 규약). 인스턴스 위 경로는 키 그대로다 —
  # `/opt/obs/<키>`. compose 파일이 `./grafana/...`로 이 경로를 바인드 마운트한다.
  obs_static_files = {
    "docker-compose.obs.yml"                          = "${path.module}/../compose/docker-compose.obs.yml"
    "grafana/provisioning/datasources/prometheus.yml" = "${path.module}/../compose/obs/grafana-datasource.yml"
    "grafana/provisioning/dashboards/dashboards.yml"  = "${path.module}/../compose/obs/grafana-dashboards.yml"
    "grafana/dashboards/obs-overview.json"            = "${path.module}/../compose/obs/dashboards/obs-overview.json"
  }

  # BUSINESS: **스크레이프 대상 주소는 이 파일이 아니라 network.tf의 상수에서 온다.** 두 곳에 적으면
  #           한쪽만 고쳐져 "obs는 떠 있는데 아무것도 안 긁힌다"가 되고, 그건 회차가 끝난 뒤에야 보인다.
  obs_files = merge(
    { for key, source in local.obs_static_files : key => file(source) },
    {
      "prometheus.yml" = templatefile("${path.module}/../compose/obs/prometheus.yml.tftpl", {
        app_target = "${local.app_private_ip}:${var.app_management_port}"
        ai_target  = "${local.ai_private_ip}:8000"
      })
    }
  )

  # 파일 내용이 바뀌면 값이 바뀐다. user_data에 들어가 인스턴스 재생성을 트리거한다 — 안 넣으면
  # apply가 S3 객체만 갈아치우고 떠 있는 인스턴스는 옛 설정으로 계속 돈다(broker.tf · loadgen.tf와 같다).
  obs_revision = md5(join("", [for key in sort(keys(local.obs_files)) : md5(local.obs_files[key])]))
}

# NOTE: 인스턴스가 꺼져 있어도 올려 둔다(`count` 없음). app.tf · loadgen.tf와 같은 이유다 —
#       "파일은 아직 안 올라갔다"는 상태는 밖에서 부팅 실패로만 보인다.
resource "aws_s3_object" "obs_files" {
  for_each = local.obs_files

  bucket  = aws_s3_bucket.state.bucket
  key     = "${local.deploy_prefix}/obs/${each.key}"
  content = each.value

  etag = md5(each.value)

  tags = {
    Issue = "414"
  }
}

# AMI 조회를 edge.tf와 합치지 않는 이유는 그쪽 `count`가 앞단 토글에 걸려 있어서다 — 합치면 **관측만
# 띄우는 회차에 AMI 조회가 0건이 되어 apply가 인덱스 오류로 죽는다**(loadgen.tf의 같은 자리 주석).
data "aws_ami" "obs_al2023_arm64" {
  count       = var.obs_instance_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-arm64"]
  }
}

resource "aws_instance" "obs" {
  count = var.obs_instance_enabled ? 1 : 0

  ami = data.aws_ami.obs_al2023_arm64[0].id

  # BUSINESS: **`t4g.small`(2 vCPU · 2 GiB)다.** 시리즈 수가 작고(앱 · AI 둘뿐) 보존이 일 단위라
  #           Prometheus 몫 0.64 GiB · Grafana 0.38 GiB로 들어간다(docker-compose.obs.yml).
  #           Kafka 클라이언트 지표처럼 시리즈가 늘어 포화하면 이 타입을 다시 본다 — ADR-039 "남은 위험"의
  #           대응은 시리즈 수 상한(`sample_limit`)과 CloudWatch CPU 기록이다.
  instance_type = "t4g.small"
  subnet_id     = aws_subnet.private.id

  # 고정이다. 어디서도 이 주소를 참조하지 않지만 콘솔 스크립트 · 문서가 켜기 전에도 말할 수 있다.
  private_ip = local.obs_private_ip

  # **`app` SG가 아니라 `obs` SG다**(network.tf). 앱 · AI의 8080 · 8000만 읽도록 좁혔고, 인바운드가 없다.
  vpc_security_group_ids = [aws_security_group.obs.id]

  iam_instance_profile = aws_iam_instance_profile.obs_instance.name

  # 붙으면 "IP는 끝까지 하나"(ARCHITECTURE.md 1절)가 깨지고 in-use IPv4 $0.005/시가 이 인스턴스
  # Spot 단가를 웃돈다. Grafana 콘솔은 SSM 포트 포워딩으로 닿는다(scripts/ops/obs-ui.ps1).
  associate_public_ip_address = false

  # 버스터블이라 크레딧 모드를 명시한다(앞단과 같은 규약, CONVENTIONS.md 가역성 조건 6). 5초 스크레이프가
  # baseline(t4g 20%)을 넘길 일은 없지만, 넘겼을 때 스로틀로 **스크레이프 간격이 조용히 벌어지는** 쪽이
  # 시계열 도구에서는 가장 나쁘다.
  credit_specification {
    cpu_credits = "unlimited"
  }

  # 종료 기반 Spot이다(ADR-014). **보존할 상태가 없다** — 시계열은 회차가 끝나면 사라지는 진단 자료이고,
  # 남길 것은 스크린샷이나 내보낸 값을 `_docs/reports/raw/`에 옮겨 적는다.
  #
  # NOTE: **회수가 회차 중에 나면 그 구간은 시계열에 구멍이 난다.** 판정 회차가 아니므로 회차를 버리지
  #       않고, 구멍이 있었다는 사실을 원본 옆에 적는다.
  # NOTE: `dynamic`인 것은 Spot 용량이 없을 때 온디맨드로 빠져나갈 구멍이다(#293, variables.tf).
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

  # ADR-039가 정한 8 GB다. AL2023 루트 약 3 GB + Docker + 두 이미지(Prometheus 약 0.3 · Grafana 약 0.5 GB)
  # + TSDB. TSDB는 `--storage.tsdb.retention.size=1GB`로 상한을 건다(docker-compose.obs.yml) — 상한이
  # 없으면 시리즈가 늘 때 디스크가 먼저 차서 Prometheus가 죽는다.
  root_block_device {
    volume_size           = 8
    volume_type           = "gp3"
    delete_on_termination = true
  }

  user_data_base64 = base64gzip(templatefile("${path.module}/obs-user-data.sh.tftpl", {
    region        = var.region
    state_bucket  = aws_s3_bucket.state.bucket
    deploy_prefix = local.deploy_prefix

    # 받을 파일 목록(`/opt/obs/<키>`). 객체 키가 아니라 접두사 아래의 상대 경로다.
    obs_files = sort(keys(local.obs_files))

    # 배치가 바뀌면 인스턴스를 다시 만든다.
    obs_revision = local.obs_revision

    # 부팅 기록에 남겨 밖에서 "무엇을 긁으려 떴나"를 본다.
    app_target = "${local.app_private_ip}:${var.app_management_port}"
    ai_target  = "${local.ai_private_ip}:8000"
  }))

  user_data_replace_on_change = true

  # 기본 경로가 먼저 붙어야 Docker와 이미지를 받을 수 있고, 배치 파일이 먼저 버킷에 있어야 부팅이 받아 간다.
  #
  # NOTE: **SG 규칙 셋을 여기에 건다.** 인스턴스는 SG만 참조하고 규칙은 참조하지 않아서, `start-obs.ps1`의
  #       `-target=aws_instance.obs`가 규칙을 계획에 넣지 못한다. egress 규칙이 없으면 Terraform이 지운 기본
  #       전체 허용 때문에 이미지 pull이 안 되고, 앱 SG의 인바운드 규칙이 없으면 스크레이프가 막힌다 —
  #       둘 다 인스턴스는 멀쩡히 뜨고 **아무것도 안 긁히는** 실패라 늦게 보인다.
  depends_on = [
    aws_route.private_nat,
    aws_s3_object.obs_files,
    aws_vpc_security_group_egress_rule.obs_all,
    aws_vpc_security_group_ingress_rule.app_scrape_from_obs_app,
    aws_vpc_security_group_ingress_rule.app_scrape_from_obs_ai,

    # 역할 정책 둘도 같은 이유다 — 프로파일은 역할만 참조해서 정책이 계획에 안 들어온다. 없으면 부팅이 S3에서
    # 배치 파일을 못 받고 `failed-files`로 끝난다.
    aws_iam_role_policy.obs_instance_state,
    aws_iam_role_policy.obs_instance_ssm_session,
  ]

  tags = {
    Name    = "${local.project}-obs"
    Issue   = "414"
    Purpose = "prometheus-grafana"
    Tier    = "private"
  }
}

output "obs_instance_id" {
  description = <<-EOT
    관측 인스턴스 ID. 켜지 않았으면 null이다.

    Grafana 콘솔은 이 ID로 연다:
      powershell -ExecutionPolicy Bypass -File scripts\\ops\\obs-ui.ps1

    부팅 결과는 상태 버킷의 `boot/<인스턴스 ID>.json`으로 돌아온다:
      aws s3 cp s3://$(terraform output -raw state_bucket_name)/boot/<id>.json -
  EOT
  value       = var.obs_instance_enabled ? aws_instance.obs[0].id : null
}

output "obs_grafana_url" {
  description = <<-EOT
    SSM 포트 포워딩을 띄운 뒤 브라우저로 여는 주소. 포워딩 없이는 닿지 않는다 — Public IP가 없고
    `obs` SG에 인바운드가 없으며 앞단 Nginx에도 경로를 얹지 않았다.
  EOT
  value       = "http://localhost:13000 (scripts/ops/obs-ui.ps1 실행 중일 때)"
}
