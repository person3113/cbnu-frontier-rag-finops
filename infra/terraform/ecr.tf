# 앱 이미지를 담는 ECR 리포지토리 2개와 세대 상한 수명주기 정책(#184).
#
# 상위(호출자): terraform apply. 만들어진 리포지토리에 .github/workflows/ci.yml의 image job이 push한다
# 하위(협력 모듈): outputs.tf(리포지토리 URL 노출), network.tf(레이어 본체가 나가는 S3 Gateway 엔드포인트)
# 워크플로우 단계: 망 확보(network.tf) -> [이미지 보관소 선언] -> CI가 push -> 인스턴스 부팅이 pull(#186)
#
# BUSINESS: 앱 인스턴스에서 직접 빌드하지 않는다. `m7i-flex.large`(2 vCPU · 8 GiB)의 메모리는
#           ARCHITECTURE.md 7절이 이미 컨테이너별로 배분해 놨고, 거기에 Gradle 빌드를 얹으면
#           그 예산이 무의미해진다. S3 tar(`docker save`/`load`)가 아니라 ECR인 이유는 **레이어
#           증분**이다 — 재배포마다 약 2.8 GB를 통째로 다시 받으면 그대로 온디맨드 기동 시간이 된다.
#
# NOTE: 리포지토리 이름이 `cbnu-frontier-`로 시작해야 한다. ../iam/terraform-agent-policy.json의
#       EcrManage와 ../iam/github-actions-role.json의 EcrPush가 Resource를 그 접두사로 좁혀 놨다.
#       local.project(`cbnu-frontier-rag-finops`)를 접두사로 쓰지 않는 이유는 이미지 참조가
#       user-data와 compose 파일에 그대로 박히는 문자열이라 짧아야 하기 때문이다.

locals {
  # 키는 apps/ 아래 디렉터리 이름과 같다. CI의 매트릭스가 같은 키를 쓴다.
  ecr_repositories = {
    api = "cbnu-frontier-api"
    ai  = "cbnu-frontier-ai"
  }

  # BUSINESS: 세대 상한을 상수로 못 박는다. 상한이 없으면 **스토리지 비용이 커밋 수의 함수가
  #           된다** — 세대당 약 1.3~1.5 GB(압축 레이어 기준)라 열 번 머지하면 15 GB다.
  #           3으로 두는 이유는 "직전 배포로 되돌릴 수 있는 최소"다 — 지금 뜬 것, 그 직전,
  #           그리고 되돌리는 중에 새로 빌드되는 것까지 세 개.
  ecr_retained_image_count = 3
}

resource "aws_ecr_repository" "app" {
  for_each = local.ecr_repositories

  name = each.value

  # NOTE: 측정 이미지는 재빌드로 복구할 수 없는 증빙이다(#472). 수명주기에서는 보호하지만
  #       프로젝트 종료 시 명시적인 destroy까지 막지는 않는다. destroy 전 증빙 보존을 확인한다.
  force_delete = true

  # `latest`를 매번 덮어쓰므로 MUTABLE이다. 불변으로 두면 두 번째 push가 거부된다.
  # 되돌릴 때 기대는 것은 `latest`가 아니라 아래 커밋 SHA 태그다.
  image_tag_mutability = "MUTABLE"

  # NOTE: 기본 스캔은 무료라 켜 둔다. 다만 **결과를 배포 게이트로 삼지 않는다** — 취약점 대응은
  #       12월까지의 범위가 아니다(#184 범위 제외). 켜 두는 이유는 나중에 볼 기록이 남아서다.
  image_scanning_configuration {
    scan_on_push = true
  }

  tags = {
    Issue = "184"
  }
}

# 세대 상한. 리포지토리와 같이 만들어지지 않으면 "정책 없이 만든" 상태가 되므로
# for_each를 리포지토리에 직접 걸어 둘이 항상 짝을 이루게 한다.
resource "aws_ecr_lifecycle_policy" "app" {
  for_each = aws_ecr_repository.app

  repository = each.value.name

  # BUSINESS: 측정 태그에 맞는 이미지는 낮은 우선순위 규칙이 지울 수 없다(AWS 평가 규칙).
  #           ECR에 retain action이 없어 보호 규칙의 한도는 서비스의 리포지토리 한도보다 크게 둔다.
  #           비용은 태그를 붙이기 전 preserve-measurement workflow가 20 GiB 이내인지 확인한다.
  policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Protect measurement evidence from ordinary cleanup (#472)."
        selection = {
          tagStatus     = "tagged"
          tagPrefixList = ["measure-"]
          countType     = "imageCountMoreThan"
          countNumber   = 1000000
        }
        action = {
          type = "expire"
        }
      },
      {
        rulePriority = 2
        description  = "Keep the ${local.ecr_retained_image_count} most recent images (#184)."
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = local.ecr_retained_image_count
        }
        action = {
          type = "expire"
        }
      },
    ]
  })
}
