# Private Subnet에서 외부 통신이 되는지 확인하는 일회성 프로브(#18 완료 조건).
#
# 상위(호출자): terraform apply -var edge_instance_enabled=true -var egress_probe_enabled=true
# 하위(협력 모듈): network.tf(Private Subnet · app SG), edge.tf(NAT 경로),
#                  egress-probe-user-data.sh.tftpl(확인 결과를 자기 태그에 기록)
# 워크플로우 단계: 앞단 기동 -> [Private 아웃바운드 확인] -> 결과 기록 후 원복 -> #150 앱 인스턴스
#
# 기본값이 꺼짐(count = 0)인 이유는 spot-probe.tf와 같다. 확인은 끝났고 결과는
# _docs/reports/raw/에 있다. 정의를 지우면 망 구성을 바꿀 때마다 다시 써야 하므로
# 남기되, 실수로 apply해도 아무것도 생기지 않게 둔다.
#
# NOTE: 앞단이 꺼져 있으면 Private에 기본 경로가 없어 이 프로브는 아무것도 확인하지 못한다.
#       두 변수를 함께 켠다.

variable "egress_probe_enabled" {
  description = <<-EOT
    Private Subnet 아웃바운드 확인용 인스턴스를 만들지 여부. 기본은 꺼짐이다.

    `edge_instance_enabled = true`와 함께 켠다. 확인이 끝나면 이 값만 false로 되돌린다.
    `t4g.small` Spot 1대이고 몇 분이면 끝나므로 비용은 반올림 아래다.
  EOT
  type        = bool
  default     = false
}

# 프로브가 자기 자신에 태그를 달기 위한 역할. 권한이 ec2:CreateTags 하나뿐이라
# 이 역할을 훔쳐도 태그밖에 못 단다.
#
# NOTE: 인스턴스 역할에 permissions boundary를 강제하는 건 #153의 범위다. 이 역할은
#       확인 직후 사라지므로 그 Issue를 기다리지 않는다.
resource "aws_iam_role" "egress_probe" {
  count = var.egress_probe_enabled ? 1 : 0

  # 에이전트 IAM 정책이 cbnu-frontier-* 이름만 만들 수 있게 좁혀져 있다(infra/iam/README.md).
  name = "cbnu-frontier-egress-probe"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "egress_probe_tag_self" {
  count = var.egress_probe_enabled ? 1 : 0

  name = "tag-self"
  role = aws_iam_role.egress_probe[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "ec2:CreateTags"
      Resource = "arn:aws:ec2:${var.region}:*:instance/*"
    }]
  })
}

resource "aws_iam_instance_profile" "egress_probe" {
  count = var.egress_probe_enabled ? 1 : 0

  name = "cbnu-frontier-egress-probe"
  role = aws_iam_role.egress_probe[0].name
}

data "aws_ami" "egress_probe_al2023_arm64" {
  count       = var.egress_probe_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-arm64"]
  }
}

resource "aws_instance" "egress_probe" {
  count = var.egress_probe_enabled ? 1 : 0

  ami           = data.aws_ami.egress_probe_al2023_arm64[0].id
  instance_type = "t4g.small"
  subnet_id     = aws_subnet.private.id

  vpc_security_group_ids = [aws_security_group.app.id]
  iam_instance_profile   = aws_iam_instance_profile.egress_probe[0].name

  # 이게 붙으면 확인 자체가 무의미해진다. Public IP가 있으면 NAT을 안 거치고도 나간다.
  associate_public_ip_address = false

  credit_specification {
    cpu_credits = "unlimited"
  }

  instance_market_options {
    market_type = "spot"

    spot_options {
      instance_interruption_behavior = "terminate"
      spot_instance_type             = "one-time"
    }
  }

  root_block_device {
    volume_size           = 8
    volume_type           = "gp3"
    delete_on_termination = true
  }

  user_data = templatefile("${path.module}/egress-probe-user-data.sh.tftpl", {
    region = var.region
  })

  # 기본 경로가 먼저 붙어야 부팅 스크립트가 밖으로 나갈 수 있다. 순서가 뒤집히면
  # NAT이 정상인데도 "실패"로 보인다.
  depends_on = [aws_route.private_nat]

  tags = {
    Name    = "${local.project}-egress-probe"
    Issue   = "18"
    Purpose = "private-egress-probe"
    Tier    = "private"
  }
}

output "egress_probe_instance_id" {
  description = <<-EOT
    확인용 인스턴스 ID. 켜지 않았으면 null이다.

    결과는 인스턴스 태그에 붙는다:
      aws ec2 describe-instances --region ap-northeast-2 --instance-ids <id> \
        --query 'Reservations[].Instances[].Tags[?starts_with(Key, `Probe`)]'
  EOT
  value       = var.egress_probe_enabled ? aws_instance.egress_probe[0].id : null
}
