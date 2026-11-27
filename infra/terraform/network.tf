# 이 프로젝트의 모든 워크로드가 올라갈 VPC 망 정의(#18).
#
# 상위(호출자): terraform apply
# 하위(협력 모듈): versions.tf(ap-northeast-2 프로바이더), variables.tf(공통 태그),
#                  edge.tf(앞단 인스턴스 — Private의 기본 경로가 여기를 가리킨다)
# 워크플로우 단계: 예산 가드레일(budget.tf) -> [망 분리] -> 앞단 인스턴스(edge.tf) -> 앱 인스턴스(#150)
#
# 이 파일의 리소스는 **전부 무과금이다**(VPC · 서브넷 · IGW · 라우트 테이블 · SG ·
# S3 Gateway 엔드포인트). 그래서 항상 켜 둔다 — 과금되는 것은 edge.tf의 인스턴스뿐이고,
# 그쪽만 토글로 껐다 켠다. 망을 매번 만들었다 지우면 서브넷 ID가 바뀌어 #150의
# 기동 스크립트가 그때마다 깨진다.
#
# 아웃바운드 수단을 앞단 인스턴스 NAT 겸용으로 정한 근거는
# ADR-021(_docs/decisions/ADR-021-private-egress-nat-instance.md)이다.
# NAT Gateway는 월 46,000원이라 9월 상한 20,000원을 혼자 넘긴다(CONVENTIONS.md 1절).

variable "availability_zone" {
  description = "워크로드 AZ. 기존 서브넷과 같은 값으로 실행하며 측정 계획에 고정한다(#483)."
  type        = string
  default     = "ap-northeast-2d"
  validation {
    condition     = can(regex("^ap-northeast-2[abcd]$", var.availability_zone))
    error_message = "서울 리전 가용영역을 지정한다."
  }
}

locals {
  vpc_cidr = "10.20.0.0/16"

  # 기본 VPC(172.31.0.0/16)·Docker 브리지(172.17.0.0/16)와 겹치지 않는 대역을 골랐다.
  # 로컬 compose 스택과 AWS 스택이 같은 노트북에서 동시에 뜰 수 있어서다.
  public_subnet_cidr  = "10.20.0.0/24"
  private_subnet_cidr = "10.20.10.0/24"

  # BUSINESS: **앱 인스턴스의 사설 IP를 상수로 고정한다**(#187). 앞단 Nginx가 프록시할 주소를
  #           알아야 하는데, `aws_instance.app.private_ip`를 참조하면 edge가 app에 의존하게 되어
  #           **apply 순서가 app -> edge로 뒤집힌다.** 그러면 앱이 부팅하는 동안 NAT이 아직
  #           없어 `natWaitSeconds`가 길어지고, 그 값은 K-6 증빙의 재기동 시간에 그대로 들어간다.
  #           상수로 두면 두 인스턴스가 서로를 모른 채 어느 순서로든 뜬다.
  #
  # `.0`~`.3`과 `.255`는 AWS가 예약한다. 여유를 두고 `.10`에서 시작한다 — 11월의 브로커·부하
  # 인스턴스도 주소를 고정할 일이 생기면 이 아래로 붙인다.
  app_private_ip = "10.20.10.10"

  # BUSINESS: **브로커 주소도 상수로 고정한다**(#197). 위와 같은 이유다 — 앱 인스턴스의 Spring이
  #           붙을 주소를 `aws_instance.broker.private_ip`로 참조하면 **apply 순서가
  #           broker -> app으로 고정되고**, 브로커만 다시 만드는 회차마다 앱 인스턴스의 SSM
  #           값이 따라 바뀐다(ssm.tf). 상수로 두면 두 인스턴스가 서로를 모른 채 어느 순서로든
  #           뜨고, 브로커를 재생성해도 앱 쪽 설정은 그대로다.
  broker_private_ip = "10.20.10.20"

  # BUSINESS: **부하 발생기 두 대의 주소도 상수다**(#208). 여기서는 이유가 하나 더 있다 —
  #           nGrinder agent는 Controller의 주소를 **기동 인자로 받아**(`ngrinder/agent`
  #           이미지의 `run.sh`가 `http://<주소>/agent/download`로 자기 바이너리를 받는다)
  #           Terraform 참조로 이으면 **apply 순서가 controller -> agent로 고정된다.**
  #           그러면 Controller를 다시 만드는 회차마다 agent도 함께 재생성되고, 재생성은
  #           측정 중이라면 그 회차를 버리는 일이다(broker_private_ip와 같은 논리).
  loadgen_controller_private_ip = "10.20.10.30"
  loadgen_agent_private_ip      = "10.20.10.31"

  # BUSINESS: **AI 인스턴스 주소도 상수다**(#341 · ADR-034). 앱의 Spring이 FastAPI를,
  #           AI의 FastAPI가 앱의 Redis를 **서로** 부른다. 참조로 이으면 순환이 되고, 한쪽만
  #           이어도 apply 순서가 고정돼 AI만 다시 만드는 회차마다 앱까지 재생성된다.
  ai_private_ip = "10.20.10.40"

  # BUSINESS: **관측 인스턴스 주소도 상수다**(#414 · ADR-039). 어느 쪽도 이 주소를 참조하지 않지만
  #           (obs가 앱 · AI를 **긁을 뿐** 앱 · AI는 obs를 모른다) Grafana 콘솔 스크립트와 문서가
  #           인스턴스를 켜기 전에도 같은 주소를 말할 수 있어야 해서 `.50`에 고정한다.
  obs_private_ip = "10.20.10.50"

  # AZ를 하나만 쓴다. 네 인스턴스 타입 모두 `2d`가 최저 Spot 단가이고 배치 점수도 3점이라
  # 가격과 가용성이 어긋나지 않는다(_docs/reports/raw/260909-spot-probe-ap-northeast-2.md 3·4절).
  #
  # 다중 AZ로 가지 않는 이유는 셋이다. ① 이 시스템은 온디맨드 시연·측정용이지 HA 대상이
  # 아니다(ADR-003). ② NAT 겸용 앞단 인스턴스가 한 대뿐이라 다른 AZ의 인스턴스는 AZ를 건너
  # 나가게 되고 $0.01/GB가 붙는다. ③ 관리형 로드밸런서를 쓰지 않으므로 다중 AZ가 사 주는
  # 것이 없다(ARCHITECTURE.md 1절).
  #
  # Spot 용량이 `2d`에서 안 잡히면 이 값 하나만 바꾼다. 서브넷은 무과금이라 재생성 비용이 없다.
  az = var.availability_zone
}

resource "aws_vpc" "main" {
  cidr_block = local.vpc_cidr

  # 인스턴스가 서로를 프라이빗 DNS 이름으로 찾게 한다. #150의 compose 배치가
  # 앞단 -> 앱 방향으로 붙을 때 IP를 하드코딩하지 않기 위해서다.
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name  = "${local.project}-vpc"
    Issue = "18"
  }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name  = "${local.project}-igw"
    Issue = "18"
  }
}

# ---- Public Subnet — 앞단 인스턴스 한 대만 들어간다 ----

resource "aws_subnet" "public" {
  vpc_id            = aws_vpc.main.id
  cidr_block        = local.public_subnet_cidr
  availability_zone = local.az

  # 서브넷 수준의 자동 할당을 끈다. Public IPv4는 in-use $0.005/시로 앞단 `t4g.small`
  # Spot 단가($0.0059/시)에 맞먹어서, 여기 뭔가 하나 더 뜨는 순간 "IP는 끝까지 하나"
  # (ARCHITECTURE.md 1절)가 조용히 깨진다. 필요한 인스턴스가 스스로 켜게 한다.
  map_public_ip_on_launch = false

  tags = {
    Name  = "${local.project}-public-${local.az}"
    Issue = "18"
    Tier  = "public"
  }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = {
    Name  = "${local.project}-rt-public"
    Issue = "18"
  }
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

# ---- Private Subnet — Spring · FastAPI · Chroma · Redis · Kafka · nGrinder ----

resource "aws_subnet" "private" {
  vpc_id            = aws_vpc.main.id
  cidr_block        = local.private_subnet_cidr
  availability_zone = local.az

  map_public_ip_on_launch = false

  tags = {
    Name  = "${local.project}-private-${local.az}"
    Issue = "18"
    Tier  = "private"
  }
}

# 기본 경로가 없는 라우트 테이블이다. 0.0.0.0/0은 edge.tf가 앞단 인스턴스를 켤 때만 붙는다
# (aws_route.private_nat). 앞단이 꺼져 있으면 Private은 인터넷으로 나가지 못하고,
# 그게 정상 상태다 — 나갈 곳이 없는데 경로만 남아 있으면 블랙홀이 된다.
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name  = "${local.project}-rt-private"
    Issue = "18"
  }
}

resource "aws_route_table_association" "private" {
  subnet_id      = aws_subnet.private.id
  route_table_id = aws_route_table.private.id
}

# S3만 앞단을 거치지 않고 직접 나간다. Gateway 엔드포인트는 **시간당 요금도 데이터 요금도
# 없다.** 상태 스냅샷 복원(ADR-014)이 수백 MB를 받는 경로라, 이걸 NAT 겸용 앞단
# `t4g.small`의 NIC로 밀어 넣으면 재기동 시간이 앞단 사양에 묶인다.
#
# 인터페이스 엔드포인트(SSM 등)는 시간당 과금이라 만들지 않는다(#150 "위험·미결정").
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]

  tags = {
    Name  = "${local.project}-vpce-s3"
    Issue = "18"
  }
}

# ---- 보안 그룹 ----

# 앞단 인스턴스용. 두 가지 역할이 한 SG에 겹쳐 있다 — 공개 진입점(Nginx)과 Private의
# 아웃바운드 경유지(NAT). 그래서 인바운드가 두 종류다.
resource "aws_security_group" "edge" {
  name        = "${local.project}-edge"
  description = "Edge instance: public entrypoint (nginx) and NAT for the private subnet"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name  = "${local.project}-sg-edge"
    Issue = "18"
  }
}

resource "aws_vpc_security_group_ingress_rule" "edge_http" {
  security_group_id = aws_security_group.edge.id
  description       = "Public entrypoint. The only port open to the internet."

  cidr_ipv4   = "0.0.0.0/0"
  ip_protocol = "tcp"
  from_port   = 80
  to_port     = 80
}

# NAT으로 전달되는 패킷은 앞단 ENI에 **인바운드로** 도착한다(출발지 = Private IP).
# 이 규칙이 없으면 포워딩 이전에 SG에서 잘린다. 돌아오는 응답은 SG가 상태를 기억하므로
# 별도 규칙이 필요 없다.
resource "aws_vpc_security_group_ingress_rule" "edge_nat_forward" {
  security_group_id = aws_security_group.edge.id
  description       = "Traffic from the private subnet, masqueraded out by this instance"

  cidr_ipv4   = local.private_subnet_cidr
  ip_protocol = "-1"
}

resource "aws_vpc_security_group_egress_rule" "edge_all" {
  security_group_id = aws_security_group.edge.id
  description       = "Outbound for itself and for everything it masquerades"

  cidr_ipv4   = "0.0.0.0/0"
  ip_protocol = "-1"
}

# Private Subnet의 인스턴스용(#150의 앱 인스턴스, 11월의 브로커·부하 인스턴스).
# 인바운드는 앞단 SG에서 오는 것만 받는다 — CIDR이 아니라 SG를 참조해서, 앞단 IP가
# Spot 재기동으로 바뀌어도 규칙을 고칠 일이 없게 한다.
resource "aws_security_group" "app" {
  name        = "${local.project}-app"
  description = "Private workloads: reachable only from the edge instance"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name  = "${local.project}-sg-app"
    Issue = "18"
  }
}

resource "aws_vpc_security_group_ingress_rule" "app_from_edge" {
  security_group_id = aws_security_group.app.id
  description       = "Everything comes through the edge instance"

  referenced_security_group_id = aws_security_group.edge.id
  ip_protocol                  = "-1"
}

# 같은 SG에 속한 인스턴스끼리는 열어 둔다. 11월에 앱 -> 브로커(Kafka), 부하 -> 앱
# 방향이 생기고 그때마다 규칙을 추가하면 Private 안에서만 도는 트래픽에 규칙이 늘어난다.
# 경계는 "Private 안인가 밖인가"이지 Private 안의 세부 구획이 아니다.
resource "aws_vpc_security_group_ingress_rule" "app_self" {
  security_group_id = aws_security_group.app.id
  # NOTE: 설명 문자열에 부등호를 쓰지 않는다. AWS가 SG 규칙 description에 허용하는
  #       문자 집합에 없어 InvalidParameterValue로 거부된다.
  # NOTE: AI 인스턴스(#341)도 같은 SG라 Spring -> FastAPI(8000) · FastAPI -> Redis(6379~6381)가
  #       이 규칙 하나로 열린다. 규칙을 따로 만들지 않는다 — 위 주석의 경계 원칙 그대로다.
  #       description 문자열은 바꾸지 않는다. 바꾸면 규칙이 교체되며 잠깐 끊긴다.
  description = "Private workloads talk to each other (spring, fastapi, redis, kafka)"

  referenced_security_group_id = aws_security_group.app.id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "app_all" {
  security_group_id = aws_security_group.app.id
  description       = "Outbound via the edge instance (NAT) and the S3 gateway endpoint"

  cidr_ipv4   = "0.0.0.0/0"
  ip_protocol = "-1"
}

# ---- 관측 인스턴스(obs) — 밖에서 긁는 쪽 (#414 · ADR-039) ----

# BUSINESS: **`app` SG에 넣지 않고 따로 둔다.** `app_self`가 같은 SG끼리 모든 포트를 열어 두므로
#           `app`에 넣으면 코드 한 줄 없이도 되지만, 그러면 관측 인스턴스가 앱 · AI · 브로커의
#           **전 포트**를 읽을 수 있게 된다. 관측이 읽어야 하는 것은 지표 엔드포인트 둘뿐이고,
#           그 둘만 아래에서 연다. 인바운드가 없는 SG라 Grafana 콘솔도 망에서는 안 닿는다
#           (SSM 포트 포워딩으로만 연다 — scripts/ops/obs-ui.ps1).
resource "aws_security_group" "obs" {
  name        = "${local.project}-obs"
  description = "Observability instance: scrapes metrics from the app and ai instances, no inbound"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name  = "${local.project}-sg-obs"
    Issue = "414"
  }
}

# 이미지 pull · Docker 설치 · SSM 세션이 전부 앞단 NAT을 타는 아웃바운드다. 앞단 쪽은
# `edge_nat_forward`가 Private CIDR 전체를 받으므로 규칙이 더 필요 없다.
resource "aws_vpc_security_group_egress_rule" "obs_all" {
  security_group_id = aws_security_group.obs.id
  description       = "Outbound via the edge instance (NAT), the S3 gateway endpoint and scrape targets"

  cidr_ipv4   = "0.0.0.0/0"
  ip_protocol = "-1"
}

# 앱 인스턴스의 Spring(`/actuator/prometheus`)과 AI 인스턴스의 FastAPI(`/internal/metrics`)다.
# 두 인스턴스가 같은 `app` SG라 규칙 둘로 양쪽이 열린다. **Nginx의 `/actuator` 404 정책은 그대로다**
# (#187) — 이 경로는 앞단을 거치지 않고 VPC 안에서 직접 닿는다.
resource "aws_vpc_security_group_ingress_rule" "app_scrape_from_obs_app" {
  security_group_id = aws_security_group.app.id
  description       = "Metrics scrape from obs to spring"

  referenced_security_group_id = aws_security_group.obs.id
  ip_protocol                  = "tcp"
  from_port                    = var.app_management_port
  to_port                      = var.app_management_port
}

resource "aws_vpc_security_group_ingress_rule" "app_scrape_from_obs_ai" {
  security_group_id = aws_security_group.app.id
  description       = "Metrics scrape from obs to fastapi"

  referenced_security_group_id = aws_security_group.obs.id
  ip_protocol                  = "tcp"
  from_port                    = 8000
  to_port                      = 8000
}
