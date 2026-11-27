# 인프라(IaC) 레이어의 진입점. Terraform·프로바이더 버전과 리전을 고정한다.
#
# 상위(호출자): 사람이 실행하는 `terraform apply` (CI 없음 — ADR-003 온디맨드 원칙)
# 하위(협력 모듈): budget.tf(예산 알림), anomaly.tf(이상 탐지), network.tf(VPC)
# 워크플로우 단계: state 위치 확정(backend.tf) -> [프로바이더 정의] -> 리소스 선언 -> apply
#
# 리전이 둘인 이유: Billing/Cost Explorer 계열 API는 글로벌 서비스라 us-east-1
# 엔드포인트로만 호출된다. 실제 워크로드(VPC·EC2)는 ap-northeast-2에 올라가므로
# 기본 프로바이더는 서울로 두고, 과금 관련 리소스만 aliased 프로바이더를 쓴다.

terraform {
  # 1.11 이상인 이유: backend.tf가 쓰는 S3 네이티브 lock(use_lockfile)은 1.10에서 들어와
  # 1.11에서 DynamoDB 락을 대체했다. 하한을 낮게 잡으면 락 없이 조용히 진행되는 버전이 섞인다.
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}

# 워크로드용 — 아직 리소스는 없다. #18(VPC)·#22(Spot EC2)에서 채운다.
provider "aws" {
  region = var.region

  # BUSINESS: **Spot 용량 부족을 몇 분 안에 드러내기 위한 값이다**(#307). 기본값 25로 두면
  #           `RunInstances`가 `InsufficientInstanceCapacity`를 53분간 조용히 재시도한다
  #           (#276 회차 실측). 근거와 트레이드오프는 variables.tf의 변수 설명에 있다.
  #
  # 과금용 프로바이더(아래)에는 걸지 않는다. Budgets·Cost Explorer는 인스턴스를 만들지
  # 않으므로 이 문제가 없고, 오히려 호출 상한이 빡빡한 쪽이라 재시도 여유를 남긴다.
  max_retries = var.aws_max_retries

  default_tags {
    tags = local.common_tags
  }
}

# 과금용 — AWS Budgets, Cost Anomaly Detection 전용.
provider "aws" {
  alias  = "billing"
  region = "us-east-1"

  default_tags {
    tags = local.common_tags
  }
}
