# 무료 플랜 계정에서 Spot 인스턴스 요청이 실제로 승인되는지 확인하는 일회성 프로브(#147).
#
# 상위(호출자): terraform apply -var spot_probe_enabled=true
# 하위(협력 모듈): versions.tf(ap-northeast-2 프로바이더), variables.tf(공통 태그)
# 워크플로우 단계: 예산 가드레일(budget.tf) -> [Spot 기동 가능성 확인] -> #18 VPC 구성
#
# ADR-003이 "무료 플랜에서 Spot이 제한될 가능성"을 미검증 위험으로 남겨 뒀고, 막히면 K-6의
# 근거 한 축(Spot 할인)이 사라진다. 인프라를 다 짜고 나서 알면 늦어서 여기서 먼저 찔러본다.
#
# 기본값이 꺼짐(count = 0)인 이유: 확인은 끝났고 결과는 `_docs/reports/raw/`에 있다. 정의를
# 지우면 재확인할 때 다시 써야 하므로 남기되, 실수로 apply해도 아무것도 생기지 않게 둔다.

variable "spot_probe_enabled" {
  description = <<-EOT
    Spot 확인용 인스턴스를 만들지 여부. 기본은 꺼짐이다.

    켜서 `running`을 확인했으면 `apply -var spot_probe_enabled=false`로 내린다.
    `terraform destroy`를 쓰지 않는다 — 이 디렉터리의 예산·이상탐지까지 함께 지워진다.
  EOT
  type        = bool
  default     = false
}

# 기본 VPC를 쓴다. 망 구성은 #18의 몫이고 이 프로브는 "Spot 요청이 승인되는가" 하나만 본다.
# 프로젝트 원칙은 "콘솔 수동 생성 금지"이지 "AWS가 만들어 둔 것도 쓰지 말라"가 아니다.
data "aws_vpc" "default" {
  count   = var.spot_probe_enabled ? 1 : 0
  default = true
}

data "aws_subnets" "default" {
  count = var.spot_probe_enabled ? 1 : 0

  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default[0].id]
  }
}

# t4g는 Graviton(arm64)이라 x86 AMI로는 기동 자체가 안 된다.
# SSM 파라미터 대신 describe-images를 쓰는 건 에이전트 정책에 ssm:GetParameter가 없어서다.
data "aws_ami" "al2023_arm64" {
  count       = var.spot_probe_enabled ? 1 : 0
  most_recent = true
  owners      = ["amazon"]

  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-arm64"]
  }
}

# 인바운드를 열지 않는다. 확인 대상은 "Spot 요청이 승인되고 running에 도달하는가"이지
# 접속이 아니다. SSH를 열면 키페어와 IP 노출이 따라붙는데 둘 다 이 Issue의 범위가 아니다.
resource "aws_security_group" "spot_probe" {
  count = var.spot_probe_enabled ? 1 : 0

  name        = "${local.project}-spot-probe"
  description = "Egress only. Spot capacity probe (#147), destroyed right after the check."
  vpc_id      = data.aws_vpc.default[0].id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "spot_probe" {
  count = var.spot_probe_enabled ? 1 : 0

  ami           = data.aws_ami.al2023_arm64[0].id
  instance_type = "t4g.small"
  subnet_id     = data.aws_subnets.default[0].ids[0]

  vpc_security_group_ids = [aws_security_group.spot_probe[0].id]

  # 기본 서브넷은 퍼블릭 IP를 자동 할당한다. 명시적으로 끈다 — in-use Public IPv4는
  # $0.005/시로 이 프로브에서 t4g.small Spot 단가에 맞먹는 비중이고, running 확인에는
  # 필요하지 않다. "IP는 끝까지 하나"(ARCHITECTURE.md 1절)와도 어긋나지 않는다.
  associate_public_ip_address = false

  # max_price를 비워 두면 온디맨드 가격이 상한이 된다. 상한을 낮게 잡으면 "무료 플랜 제약"이
  # 아니라 "입찰가 미달"로 실패해서, 이 프로브가 확인하려던 것을 확인하지 못한다.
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

  tags = {
    Name    = "${local.project}-spot-probe"
    Issue   = "147"
    Purpose = "spot-capacity-probe"
  }
}

output "spot_probe_instance_id" {
  description = "확인용 인스턴스 ID. 켜지 않았으면 null이다."
  value       = var.spot_probe_enabled ? aws_instance.spot_probe[0].id : null
}
