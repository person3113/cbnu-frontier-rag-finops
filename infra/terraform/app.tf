# 앱 인스턴스(#150) — Private Subnet에서 도는 워크로드의 자리.
#
# 상위(호출자): scripts/ops/start-stack.ps1 (terraform apply -var app_instance_enabled=true)
# 하위(협력 모듈): network.tf(Private Subnet · app SG), edge.tf(NAT 경로 · 앞단이 먼저 떠야 한다),
#                  iam.tf(상태 버킷 · SSM · ECR 접근 프로파일), app-user-data.sh.tftpl(부팅 시 복원·배포),
#                  scripts/ops/spot-interruption-watch.sh(회수 감시, #151),
#                  ssm.tf(런타임 설정·비밀값), ecr.tf(이미지), infra/compose/(배치 파일)
# 워크플로우 단계: 앞단 기동(edge.tf) -> [앱 인스턴스 기동] -> 상태 복원 · 회수 감시 · 컨테이너 배포 -> 앞단 프록시(#187)
#
# 기본이 꺼짐인 것은 edge.tf·spot-probe.tf와 같은 규약이다. `terraform apply`를 인자 없이
# 돌리면 아무것도 뜨지 않는다 — 온디맨드 원칙(ADR-003)이 코드 기본값에 박혀 있어야
# 실수로 상시 가동이 되지 않는다.
#
# NOTE: 내릴 때 `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이
#       디렉터리의 예산·이상탐지까지 지운다(#147에서 실제로 그랬다).
#       `scripts/ops/stop-stack.ps1` 또는 `apply -var app_instance_enabled=false`로 내린다.

variable "app_instance_enabled" {
  description = <<-EOT
    앱 인스턴스를 띄울지 여부. 기본은 꺼짐이다.

    켜면 `m7i-flex.large` Spot 1대 + 루트 EBS 22 GB가 과금되기 시작한다(약 $0.0316/시 + EBS).
    **AI 인스턴스(ai.tf, `c7i-flex.large` + EBS 16 GB, 약 $0.0111~0.0266/시)도 같이 뜬다**(#341) —
    앱 compose에 `ai`가 없어 AI 인스턴스 없는 앱은 추천이 전부 실패한다.
    **앞단 인스턴스가 함께 떠 있어야 한다** — Private Subnet의 기본 경로가 앞단 ENI를
    가리키므로(network.tf), 앞단이 꺼져 있으면 이 인스턴스는 부팅 스크립트조차 밖으로
    나가지 못한다. 두 변수를 함께 켜는 것이 `scripts/ops/start-stack.ps1`이다.
  EOT
  type        = bool
  default     = false
}

# ---- 저장소의 compose 파일을 인스턴스로 나르는 경로 (#186) ----
#
# BUSINESS: **user-data에 실을 수 없어서 S3를 쓴다.** 감시 스크립트만으로 이미 16 KB 상한에
#           부딪혔고(아래 user_data_base64의 NOTE), compose 파일 두 개는 base64로 23 KB가
#           더 붙는다. S3는 Gateway 엔드포인트라(network.tf) 이 다운로드만은 앞단 NAT을
#           거치지 않고, 인스턴스 역할에 이미 GetObject가 있다(iam.tf).
#           **지금은 인스턴스로 가는 저장소 파일이 전부 이 경로를 지난다** — compose 두 개,
#           회차 스냅샷 에이전트(#210), 회수 감시 스크립트(#230).
#
# **객체의 원본은 저장소 파일 하나다.** `source`로 직접 올리므로 여기에 내용을 옮겨 적지
# 않는다 — 두 벌이 되는 순간 인스턴스에서 도는 배치와 저장소에서 리뷰하는 배치가 달라진다.
# 같은 이유로 broker(#197) · edge(#187) compose 파일도 이 목록에 추가하는 것으로 끝난다.
locals {
  deploy_prefix = "deploy"

  app_compose_files = {
    "docker-compose.yml"     = "${path.module}/../compose/docker-compose.yml"
    "docker-compose.app.yml" = "${path.module}/../compose/docker-compose.app.yml"
  }

  # 파일 내용이 바뀌면 값이 바뀐다. 이 값이 user_data에 들어가 인스턴스 재생성을 트리거한다.
  compose_revision = md5(join("", [for file_path in values(local.app_compose_files) : filemd5(file_path)]))

  # BUSINESS: **회차 스냅샷 에이전트도 base64로 싣지 않는다**(#210). user_data가 이미 상한의
  #           92%라(아래 WARNING) 스크립트 하나를 더 실으면 apply가 거부된다. compose 파일과
  #           같은 S3 경로로 내리고, 리비전만 user_data에 넣어 재생성을 트리거한다.
  snapshot_agent_path     = "${path.module}/../../scripts/measure/round-snapshot-agent.sh"
  snapshot_agent_revision = filemd5(local.snapshot_agent_path)

  # BUSINESS: **회수 감시 스크립트도 같은 경로로 내렸다**(#230). 이게 마지막으로 남아 있던
  #           base64 탑재였고, 7,605 바이트짜리 스크립트가 10,140자 base64로 부풀어 **압축
  #           후에도 5,984 바이트**를 차지했다. 걷어내기 전 user_data가 상한의 99%였다(아래
  #           WARNING).
  #           **S3 다운로드는 앞단 NAT을 타지 않으므로**(Gateway 엔드포인트, network.tf) 감시
  #           기동이 NAT 대기 앞에 있던 순서는 그대로다 — 순서를 바꾸지 않는 것이 이 변경의 조건이다.
  watch_script_path     = "${path.module}/../../scripts/ops/spot-interruption-watch.sh"
  watch_script_revision = filemd5(local.watch_script_path)
}

# NOTE: 인스턴스가 꺼져 있어도 올려 둔다(`count` 없음). 객체 5 KB의 보관비는 0에 가깝고,
#       기동 스크립트가 `apply` 한 번으로 켜지는 구성에서 "파일은 아직 안 올라갔다"는
#       상태를 만들지 않는 편이 낫다 — 그 상태는 부팅 실패로만 보인다.
resource "aws_s3_object" "app_compose" {
  for_each = local.app_compose_files

  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/${each.key}"
  source = each.value

  # 내용이 바뀌었는지를 Terraform이 알아보게 한다. 없으면 파일을 고쳐도 apply가 아무 일도
  # 하지 않는다.
  etag = filemd5(each.value)

  tags = {
    Issue = "186"
  }
}

# 회차 스냅샷 에이전트(#210). compose 파일과 같은 경로·같은 이유로 S3를 거친다.
resource "aws_s3_object" "app_snapshot_agent" {
  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/round-snapshot-agent.sh"
  source = local.snapshot_agent_path
  etag   = filemd5(local.snapshot_agent_path)

  tags = {
    Issue = "210"
  }
}

# 회수 감시 스크립트(#151). base64 탑재를 걷어내고 같은 경로로 내렸다(#230).
resource "aws_s3_object" "app_watch_script" {
  bucket = aws_s3_bucket.state.bucket
  key    = "${local.deploy_prefix}/spot-interruption-watch.sh"
  source = local.watch_script_path
  etag   = filemd5(local.watch_script_path)

  tags = {
    Issue = "230"
  }
}

# m7i-flex는 x86_64다. edge.tf의 t4g(arm64)와 AMI 계열이 달라 조회를 공유할 수 없다.
#
# BUSINESS: **`t3.large`를 쓸 수 없다.** 이 계정은 무료 플랜이라 Free Tier 적격 타입만
#           기동되고, `t3.large`는 RunInstances가 InvalidParameterCombination으로 거부한다
#           (ADR-023). 대체로 고른 `m7i-flex.large`는 8 GiB · 2 vCPU로 ARCHITECTURE.md
#           7절의 메모리 예산이 그대로 맞고, `ap-northeast-2d` Spot $0.0316/시가 ADR-003이
#           `t3.large`로 잡았던 산정치 $0.0320/시와 거의 같아 예산 전망도 바뀌지 않는다.
#
#           이것으로 ARCHITECTURE.md 7절이 "9월엔 올릴 애플리케이션이 없어 t3.large가
#           과하다. 사양을 낮출지는 #22에서 판단한다"로 남긴 항목도 닫힌다. **더 낮추지
#           않는다** — 10월에 타입을 되돌리면 측정 회차 간 호스트 동일성(K-7의 입력
#           동일성) 전제가 깨지고, 아낄 수 있는 금액은 9월 60시간분 몇백 원이다.
data "aws_ami" "app_al2023_x86_64" {
  count       = var.app_instance_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_instance" "app" {
  count = var.app_instance_enabled ? 1 : 0

  ami           = data.aws_ami.app_al2023_x86_64[0].id
  instance_type = "m7i-flex.large"
  subnet_id     = aws_subnet.private.id

  # 앞단 Nginx가 `proxy_pass`할 주소다(#187). **고정하지 않으면 앞단이 앱을 Terraform 참조로
  # 알아야 하고, 그 순간 apply 순서가 app -> edge로 뒤집힌다** — 근거는 network.tf의
  # `app_private_ip` 주석에 있다. 재생성돼도 같은 주소로 돌아오므로 앞단 설정은 그대로다.
  private_ip = local.app_private_ip

  vpc_security_group_ids = [aws_security_group.app.id]

  # 상태 버킷에 붙는 수단이다. 액세스 키를 심지 않는 이유는 iam.tf 머리말에 있다.
  iam_instance_profile = aws_iam_instance_profile.app_instance.name

  # 붙으면 "IP는 끝까지 하나"(ARCHITECTURE.md 1절)가 깨지고, in-use IPv4가 $0.005/시라
  # 이 인스턴스 Spot 단가의 절반이 조용히 얹힌다. 밖으로 나가는 길은 앞단 NAT뿐이다.
  associate_public_ip_address = false

  # NOTE: `credit_specification`이 없다. CONVENTIONS.md 가역성 조건 6이 요구하는 항목이지만
  #       **`m7i-flex`는 버스터블(T 계열)이 아니라 CPU 크레딧 개념 자체가 없다**
  #       (describe-instance-types의 BurstablePerformanceSupported = false). 블록을 넣으면
  #       apply가 거부된다. 조건 6이 막으려던 것 — 크레딧 소진 후 baseline으로 떨어져 부하
  #       테스트 회차 간 결과가 달라지는 것 — 은 소진될 크레딧이 없으므로 발생하지 않는다.
  #       대신 flex 고유의 특성(기준 40% · 버스트 100%)이 K-7의 해석 조건으로 들어간다.
  #       ADR-023 3절.

  # BUSINESS: **종료 기반 Spot이다** — `persistent` + `stop`을 쓰지 않는다. 회수 = terminate가
  #           이 프로젝트의 전제이고(ADR-014), 그 전제 위에서 상태를 S3 밖에 두는 설계가
  #           성립한다. `stop`으로 회수받으면 루트 볼륨이 살아남아 꺼진 동안에도 EBS가
  #           계속 과금되고, "없어졌다 다시 생긴다"가 아니라 "껐다 켠다"가 되어 복원 경로가
  #           평소에 안 돌게 된다. 안 도는 복구 경로는 필요할 때도 안 돈다.
  #           max_price를 비워 두면 온디맨드 가격이 상한이 된다. 회수 빈도가 `<5%`로 최저
  #           구간이라(260909-spot-probe 4절) 상한을 따로 걸 이유가 없다.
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

  # ARCHITECTURE.md 7절 9월분 EBS 30 GB는 **총량이고 앞단 8 GB를 포함한다.** 앱 몫은 22 GB다.
  # 별도 데이터 볼륨은 만들지 않는다 — 상태 보존은 S3 스냅샷이 맡는다(ADR-014, #76).
  root_block_device {
    volume_size           = 22
    volume_type           = "gp3"
    delete_on_termination = true
  }

  # NOTE: `user_data`가 아니라 `user_data_base64` + `base64gzip`이다. **user_data 상한이
  #       16 KB인데 감시 스크립트를 base64로 실으면서 넘었다**(약 17.8 KB — 주석이 한글이라
  #       UTF-8에서 한 글자가 3바이트다). cloud-init이 gzip 페이로드를 알아서 풀기 때문에
  #       압축해서 보낸다. 줄일 곳을 주석에서 찾지 않은 이유는, 인스턴스에서 도는 것과
  #       저장소에서 리뷰하는 것이 달라지면 안 되기 때문이다.
  #
  # **이제 이 스크립트에 실리는 것은 값뿐이다**(#230). 감시 스크립트도 에이전트도 S3를 지나고,
  # user_data에는 리비전 해시만 들어가 내용이 바뀌면 인스턴스가 다시 만들어진다.
  #
  # WARNING: **감시 스크립트를 걷어내기 직전에는 압축 후 16,217 바이트였다 — 상한의 99.0%,
  #          여유 167 바이트다**(2026-09-21 실측, 원문 33,948 바이트). 걷어낸 뒤가
  #          **9,837 바이트 · 60.0%**다(#341에서 벡터 복원을 AI 인스턴스로 옮기고 다시 잰 값이다). **여유가 다시 1 KB 아래로
  #          내려가면 주석이 아니라 탑재물을 의심한다** — 저장소 파일을 user_data에 싣는
  #          순간 같은 자리로 돌아온다. 실을 것이 생기면 `deploy/` S3 경로에 한 줄 더한다.
  #
  #          측정 방법: `terraform plan -var app_instance_enabled=true -out=p` 후
  #          `terraform show -json p`의 `user_data_base64`를 base64 디코드한 길이가 이 값이다.
  user_data_base64 = base64gzip(templatefile("${path.module}/app-user-data.sh.tftpl", {
    region       = var.region
    state_bucket = aws_s3_bucket.state.bucket
    state_dir    = "/opt/state"

    # 감시 스크립트(#151)의 본문이 아니라 리비전이다(#230). 본문은 위 aws_s3_object가 올리고
    # 부팅이 받는다. 리비전을 넣는 이유는 compose_revision과 같다 — 스크립트만 갈아치우고
    # 떠 있는 인스턴스가 옛 판본으로 계속 감시하는 상태를 만들지 않는다.
    watch_script_revision = local.watch_script_revision

    # 아래는 배포 단계(#186)가 쓰는 값이다. compose 파일 자체는 여기 싣지 않는다 —
    # 위 NOTE의 16 KB 상한에 걸린다. 대신 아래 aws_s3_object가 올리고 부팅이 받는다.
    deploy_prefix     = local.deploy_prefix
    ssm_path          = local.ssm_app_prefix
    unset_placeholder = local.ssm_unset_placeholder
    ecr_api_url       = aws_ecr_repository.app["api"].repository_url
    ecr_ai_url        = aws_ecr_repository.app["ai"].repository_url

    # BUSINESS: **compose 파일이 바뀌면 인스턴스를 다시 만든다.** 해시를 user_data에 넣어
    #           `user_data_replace_on_change`가 걸리게 하는 것이 그 장치다. 안 넣으면 apply가
    #           S3 객체만 갈아치우고 떠 있는 인스턴스는 옛 배치로 계속 도는데, 그 상태는
    #           밖에서 구분되지 않는다. 값은 부팅 기록에도 남아 "무엇으로 떴는지"가 된다.
    compose_revision = local.compose_revision

    # 같은 이유로 회차 스냅샷 에이전트의 리비전도 넣는다(#210). 스크립트만 갈아치우고 떠 있는
    # 인스턴스가 옛 판본으로 계속 도는 상태를 만들지 않는다.
    snapshot_agent_revision = local.snapshot_agent_revision

    # 배포 뒤에 돌릴 측정 작업(#339). 본문이 아니라 이름과 인자만 싣는다 — 에이전트는 S3에서 받는다.
    # 어느 작업이 앱 몫인지는 ai.tf의 `app_measure_jobs`가 정한다(#341 · #344).
    measure_job      = local.app_measure_job
    measure_job_args = local.app_measure_job == "" ? "" : var.app_measure_job_args

    # Spring이 부를 AI 인스턴스 주소(#341). 상수라 AI 인스턴스를 참조하지 않는다(network.tf).
    ai_host             = local.ai_private_ip
    app_management_port = var.app_management_port
  }))

  # user_data가 바뀌면 부팅 절차가 바뀐 것이므로 인스턴스를 다시 만든다. 재부팅으로는
  # 반영되지 않고, Spot이라 재생성이 정상 시나리오다.
  user_data_replace_on_change = true

  # 기본 경로가 먼저 붙어야 부팅 스크립트가 S3 밖의 것을 받을 수 있고, `deploy/`의 파일이
  # 먼저 버킷에 있어야 부팅이 받아 갈 수 있다. 순서가 뒤집히면 복원·감시·배포가 "실패"로
  # 기록되는데 원인은 망이 아직 안 열린 것 또는 파일이 아직 안 올라간 것뿐이다.
  depends_on = [
    aws_route.private_nat,
    aws_s3_object.app_compose,
    aws_s3_object.app_snapshot_agent,
    aws_s3_object.app_watch_script,
    # SSM 노브가 먼저 바뀌어야 부팅이 이번 회차의 arm으로 `.env`를 만든다(#344 — `-ArmKnobs`).
    aws_ssm_parameter.app_config,
  ]

  tags = {
    Name    = "${local.project}-app"
    Issue   = "150"
    Purpose = "app-workload"
    Tier    = "private"
  }
}

output "app_instance_id" {
  description = <<-EOT
    앱 인스턴스 ID. 켜지 않았으면 null이다.

    부팅 결과는 상태 버킷의 `boot/<인스턴스 ID>.json`으로 돌아온다 — 부팅 중에 볼 수 있는
    경로는 이것뿐이다:
      aws s3 cp s3://$(terraform output -raw state_bucket_name)/boot/<id>.json -

    뜬 뒤에 안을 들여다보는 것은 SSM 셸이다(#165) — `aws ssm start-session --target <이 값>`.
    사용법은 scripts/ops/README.md의 "인스턴스 셸 접속".
  EOT
  value       = var.app_instance_enabled ? aws_instance.app[0].id : null
}

output "app_private_ip" {
  description = "앱 인스턴스의 Private IPv4. 앞단 Nginx가 proxy_pass할 대상이 된다(#34)."
  value       = var.app_instance_enabled ? aws_instance.app[0].private_ip : null
}
