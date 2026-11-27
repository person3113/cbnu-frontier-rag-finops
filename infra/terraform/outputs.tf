# apply 결과를 눈으로 확인하기 위한 출력값. 다른 모듈이 참조하지 않는다.
#
# 상위(호출자): terraform output
# 하위(협력 모듈): budget.tf, anomaly.tf
# 워크플로우 단계: apply -> [결과 확인] -> 제출 체크리스트에 기록

output "budget_name" {
  description = "생성된 예산 이름. AWS 콘솔 Billing > Budgets에서 이 이름으로 찾는다."
  value       = aws_budgets_budget.monthly_guardrail.name
}

output "monthly_limits_usd" {
  description = "원화 상한을 환산한 실제 적용 금액. CONVENTIONS.md 1절 표와 대조한다."
  value       = local.monthly_limits_usd
}

output "anomaly_subscription_arn" {
  description = "이상 탐지 구독 ARN."
  value       = aws_ce_anomaly_subscription.daily_email.arn
}

# 아래 넷은 #150(앱 인스턴스)·#29(브로커)·#35(부하 발생기)가 인스턴스를 올릴 때 참조한다.
# 망은 항상 켜져 있으므로(network.tf) 이 값들은 앞단 인스턴스를 껐다 켜도 바뀌지 않는다.

output "vpc_id" {
  description = "워크로드 VPC ID."
  value       = aws_vpc.main.id
}

# scripts/ops/의 기동·정지 스크립트가 `aws --region`에 넘길 값. 스크립트에 상수로 적으면
# var.region과 두 곳이 되고, 리전을 옮길 때 한쪽만 바뀐다.
output "region" {
  description = "워크로드 리전. 과금 리소스(us-east-1)와는 무관하다."
  value       = var.region
}

output "public_subnet_id" {
  description = "앞단 인스턴스만 들어가는 Public Subnet."
  value       = aws_subnet.public.id
}

output "private_subnet_id" {
  description = "Spring · FastAPI · Chroma · Redis · Kafka · nGrinder가 들어갈 Private Subnet."
  value       = aws_subnet.private.id
}

output "app_security_group_id" {
  description = "Private 워크로드용 보안 그룹. 앞단에서 오는 것과 같은 그룹끼리만 받는다."
  value       = aws_security_group.app.id
}

# 아래 둘은 #149의 상태 보존 경로다. 스냅샷·복원 스크립트(`scripts/ops/`)가 버킷 이름을
# 여기서 읽고, 인스턴스 프로파일은 #150의 앱 인스턴스가 붙인다.

output "state_bucket_name" {
  description = "수집 원본·정제본과 Chroma 인덱스를 담는 상태 버킷. prevent_destroy가 걸려 있다."
  value       = aws_s3_bucket.state.bucket
}

output "app_instance_profile_name" {
  description = "인스턴스가 상태 버킷에 붙을 때 쓰는 인스턴스 프로파일. 액세스 키를 심지 않는다."
  value       = aws_iam_instance_profile.app_instance.name
}

# 아래는 #184의 이미지 배포 경로다. #186의 user-data가 이 URL로 `docker pull`한다.
# URL에 계정 ID가 들어 있으므로 값을 문서에 옮겨 적지 않는다 — 읽는 쪽이 output을 부른다.

output "ecr_repository_urls" {
  description = "앱 이미지 리포지토리 URL. 키는 apps/ 아래 디렉터리 이름과 같다."
  value       = { for key, repo in aws_ecr_repository.app : key => repo.repository_url }
}

# 아래는 #185의 런타임 설정 경로다. #186의 user-data가 이 경로를 일괄 조회해 `.env`를 만든다.

output "app_parameter_path" {
  description = <<-EOT
    앱 런타임 설정·비밀값이 들어가는 SSM 경로 접두사. 파라미터 이름의 마지막 마디가
    컨테이너 환경변수 이름과 같다.

    사람이 비밀값을 넣을 때와 들어갔는지 확인할 때 쓴다:
      aws ssm put-parameter --region $(terraform output -raw region) --type SecureString --overwrite \
        --name $(terraform output -raw app_parameter_path)/JWT_SECRET --value '<값>'
      aws ssm get-parameters-by-path --region $(terraform output -raw region) \
        --path $(terraform output -raw app_parameter_path) --query 'Parameters[].Name'
  EOT
  value       = local.ssm_app_prefix
}
