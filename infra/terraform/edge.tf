# 앞단 인스턴스(#18) — 이 프로젝트의 유일한 Public IPv4를 갖는 리소스.
#
# 상위(호출자): terraform apply -var edge_instance_enabled=true
# 하위(협력 모듈): network.tf(Public Subnet · edge SG · Private 라우트 테이블 · app_private_ip),
#                  iam.tf(`edge_instance` — 회수 기록 쓰기만, #167),
#                  edge-user-data.sh.tftpl(NAT 켜기 + Nginx 기동),
#                  infra/compose/docker-compose.edge.yml · nginx/(user_data에 실려 가는 배치)
# 워크플로우 단계: 망 분리(network.tf) -> [앞단 기동] -> Private 아웃바운드 개통 -> 앱 인스턴스(#150)
#
# 여기만 과금된다. network.tf의 리소스는 전부 무과금이라 켜 두지만, 인스턴스는
# 온디맨드 원칙(ADR-003)대로 기본이 꺼짐이다. `terraform apply`를 실수로 돌려도
# 아무것도 뜨지 않는다 — spot-probe.tf와 같은 규약이다.
#
# NOTE: 내릴 때 `terraform destroy`를 쓰지 않는다. 대상을 지정하지 않은 destroy는 이
#       디렉터리의 예산·이상탐지까지 지운다(#147에서 실제로 그랬다).
#       `apply -var edge_instance_enabled=false`로 내린다.

variable "edge_instance_enabled" {
  description = <<-EOT
    앞단 인스턴스를 띄울지 여부. 기본은 꺼짐이다.

    켜면 Public IPv4 1개 + `t4g.small` Spot 1대가 과금되기 시작한다(합계 약 $0.011/시,
    시간당 16원). 개발·시연·측정이 끝나면 `apply -var edge_instance_enabled=false`로 내린다.

    끄면 Private Subnet의 기본 경로(0.0.0.0/0)도 함께 사라진다. 나갈 곳이 없는데 경로만
    남으면 블랙홀이 되기 때문이다.
  EOT
  type        = bool
  default     = false
}

# t4g는 Graviton(arm64)이라 x86 AMI로는 기동 자체가 안 된다.
# SSM 파라미터 대신 describe-images를 쓰는 건 에이전트 정책에 ssm:GetParameter가 없어서다.
#
# spot-probe.tf에 같은 조회가 하나 더 있다. 합치지 않는 이유는 그쪽이 기본 VPC에서 도는
# 일회성 프로브라 이 파일의 수명과 무관하게 통째로 지워질 물건이기 때문이다.
data "aws_ami" "edge_al2023_arm64" {
  count       = var.edge_instance_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-arm64"]
  }
}

resource "aws_instance" "edge" {
  count = var.edge_instance_enabled ? 1 : 0

  ami           = data.aws_ami.edge_al2023_arm64[0].id
  instance_type = "t4g.small"
  subnet_id     = aws_subnet.public.id

  vpc_security_group_ids = [aws_security_group.edge.id]

  # 회수 기록 한 줄을 상태 버킷에 남기는 권한만 있다(#167 · iam.tf `edge_instance`).
  # 앱 프로파일을 붙이지 않는 이유는 iam.tf에 있다 — 여기는 Public IP를 가진 유일한 자리다.
  iam_instance_profile = aws_iam_instance_profile.edge_instance.name

  # 이 프로젝트에서 Public IPv4를 갖는 유일한 지점이다(ARCHITECTURE.md 1절).
  # Elastic IP를 쓰지 않는다 — 유휴 EIP는 붙어 있지 않아도 과금되고, 온디맨드로
  # 껐다 켜는 구성에서는 꺼져 있는 시간이 대부분이다. 주소가 기동마다 바뀌는 건
  # 시연 직전에 output으로 확인하면 되는 문제다.
  associate_public_ip_address = true

  # NAT의 필수 조건이다. 켜져 있으면 자기 IP가 아닌 패킷을 EC2가 버려서, 포워딩 규칙이
  # 맞아도 Private에서 나가는 트래픽이 전부 사라진다.
  source_dest_check = false

  # 버스터블 크레딧 모드를 명시한다(CONVENTIONS.md 가역성 조건 6). 전 요청이 지나는
  # 프록시라 여기가 baseline(t4g 20%)으로 떨어지면 큐가 아니라 프록시를 잰 값이 된다.
  credit_specification {
    cpu_credits = "unlimited"
  }

  # max_price를 비워 두면 온디맨드 가격이 상한이 된다. 회수 빈도가 `<5%`로 최저 구간이라
  # (260909-spot-probe 4절) 앞단을 온디맨드로 올릴 근거가 없다.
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

  # ARCHITECTURE.md 7절의 앞단 8 GB. 별도 데이터 볼륨은 만들지 않는다(ADR-014).
  root_block_device {
    volume_size           = 8
    volume_type           = "gp3"
    delete_on_termination = true
  }

  # NOTE: `user_data`가 아니라 `user_data_base64` + `base64gzip`이다(app.tf와 같은 이유).
  #       #187이 compose 파일과 Nginx 설정을 그대로 실으면서 **원문이 16,129 바이트가 됐다 —
  #       상한 16,384 바이트의 98%다**(2026-09-12 실측. 주석이 한글이라 한 글자가 UTF-8
  #       3바이트다). 평문으로 두면 주석 한 줄에 apply가 거부된다. cloud-init이 gzip
  #       페이로드를 알아서 풀어 주므로 압축해서 보내고, 그러면 약 6.8 KB(42%)로 여유가 생긴다.
  #       #167이 감시 설치 단계를 더한 뒤 약 8.1 KB(49%)다(2026-09-26).
  #
  # **저장소 파일을 file()로 읽는다.** 내용을 여기 옮겨 적으면 인스턴스에서 도는 배치와
  # 저장소에서 리뷰하는 배치가 두 벌이 된다(app.tf의 S3 전달 경로와 같은 규약이고, 앞단만
  # 수단이 다른 이유는 부팅 스크립트 머리말에 있다).
  user_data_base64 = base64gzip(templatefile("${path.module}/edge-user-data.sh.tftpl", {
    private_subnet_cidr = local.private_subnet_cidr

    # 앱 인스턴스의 고정 사설 IP + Spring 포트. **`aws_instance.app`을 참조하지 않는다** —
    # 참조하면 edge가 app에 의존해 apply 순서가 뒤집힌다(network.tf `app_private_ip` 주석).
    app_upstream = "${local.app_private_ip}:8080"

    # `chomp`인 이유: 부팅 스크립트의 heredoc이 이미 자기 줄바꿈을 하나 넣는다. 그대로 넣으면
    # 인스턴스 위 파일이 저장소 파일보다 빈 줄 하나만큼 길어져 두 파일을 대조할 때 걸린다.
    edge_compose        = chomp(file("${path.module}/../compose/docker-compose.edge.yml"))
    nginx_conf_template = chomp(file("${path.module}/../compose/nginx/nginx.conf.template"))

    # 회수 감시(#167). 앱과 **같은 S3 객체**를 받는다(app.tf `app_watch_script`).
    # NOTE: compose처럼 user_data에 싣지 않는 이유는 크기다. 한글 주석이 많아 압축이 잘 안 돼,
    #       실으면 압축 후 약 7.0 KB → 11.3 KB로 상한의 69%가 된다(2026-09-26 실측). 대신
    #       iam.tf `edge_instance`가 **그 키 하나만** 읽는다. 리비전을 넣는 이유는 app.tf와 같다 —
    #       스크립트가 바뀌면 user_data가 바뀌어 인스턴스가 다시 만들어진다.
    state_bucket          = aws_s3_bucket.state.bucket
    region                = var.region
    watch_script_key      = aws_s3_object.app_watch_script.key
    watch_script_revision = local.watch_script_revision
  }))

  # user_data가 바뀌면 기동 스크립트가 바뀐 것이므로 인스턴스를 다시 만든다.
  # 재부팅으로는 반영되지 않고, Spot이라 재생성이 정상 시나리오다.
  user_data_replace_on_change = true

  # 부팅이 감시 스크립트를 받아 가려면 객체가 먼저 버킷에 있어야 한다. 위의 `.key` 참조만으로도
  # 순서가 생기지만, 앱 쪽(app.tf)과 같은 이유를 같은 모양으로 적어 둔다.
  depends_on = [aws_s3_object.app_watch_script]

  tags = {
    Name    = "${local.project}-edge"
    Issue   = "18"
    Purpose = "edge-nginx-nat"
    Tier    = "public"
  }
}

# Private의 기본 경로. 앞단 ENI를 가리키므로 앞단이 꺼지면 이 경로도 함께 사라진다.
resource "aws_route" "private_nat" {
  count = var.edge_instance_enabled ? 1 : 0

  route_table_id         = aws_route_table.private.id
  destination_cidr_block = "0.0.0.0/0"
  network_interface_id   = aws_instance.edge[0].primary_network_interface_id
}

output "edge_public_ip" {
  description = "앞단 인스턴스의 Public IPv4. 켜지 않았으면 null이다. 시연 URL의 호스트가 된다."
  value       = var.edge_instance_enabled ? aws_instance.edge[0].public_ip : null
}

output "edge_instance_id" {
  description = "앞단 인스턴스 ID. 켜지 않았으면 null이다."
  value       = var.edge_instance_enabled ? aws_instance.edge[0].id : null
}
