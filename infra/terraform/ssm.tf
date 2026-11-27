# 앱 인스턴스가 읽을 런타임 비밀값과 배포 설정을 담는 SSM Parameter Store 선언(#185).
#
# 상위(호출자): terraform apply. 값을 읽는 것은 #186의 app-user-data.sh.tftpl이다
# 하위(협력 모듈): iam.tf(앱 인스턴스 역할에 이 경로 읽기 권한), ecr.tf(IMAGE_TAG가 가리키는 리포지토리),
#                  outputs.tf(경로 접두사 노출), ../../.env.example(로컬 쪽 같은 이름)
# 워크플로우 단계: 이미지 보관소 선언(ecr.tf) -> [설정·비밀값 자리 확보] -> 인스턴스 부팅이 읽어 .env 생성(#186)
#
# BUSINESS: **로컬은 저장소 루트의 `.env`, 배포는 이 파라미터들이다.** 앱 인스턴스에는 `.env`가
#           없고 넣을 경로도 없는데, compose는 `POSTGRES_PASSWORD`·`JWT_SECRET`을 `:?`로 요구해서
#           값이 없으면 컨테이너가 아예 뜨지 않는다(infra/compose/README.md). 그 둘을 잇는 자리다.
#
#           Secrets Manager가 아니라 Parameter Store인 이유는 요금이다 — 표준 티어는 저장·조회가
#           무과금이고, Secrets Manager는 비밀당 월 $0.40이라 4개면 월 약 2,200원이다. 3개월 과제에서
#           얻는 것(자동 교체·교차 계정 공유)이 하나도 필요하지 않다.
#
# NOTE: SSM API에는 VPC 엔드포인트를 만들지 않는다(ADR-021). 앱 인스턴스의 조회는 **앞단 NAT을
#       타고 나간다.** 부팅 초반에는 앞단이 아직 준비 중일 수 있으므로, #186이 파라미터 조회를
#       `app-user-data.sh.tftpl`의 `NAT_WAITED` 대기 **뒤에** 둔다. 앞에 두면 조용히 실패한다.

locals {
  # 이름 규칙: `/cbnu-frontier/app/<환경변수 이름>`.
  #
  # **마지막 마디가 컨테이너에 들어가는 환경변수 이름과 글자까지 같다.** 그래서 #186의 user-data가
  # `get-parameters-by-path --recursive --with-decryption`으로 받아 `이름=값` 줄로 그대로 적으면
  # `.env`가 된다. 파라미터 이름과 환경변수를 잇는 매핑 표를 두지 않는 이유다 — 표가 생기는 순간
  # 한쪽만 바뀌어도 조용히 빈 값이 주입된다.
  #
  # 접두사가 local.project(`cbnu-frontier-rag-finops`)가 아닌 이유는 ecr.tf와 같다 —
  # ../iam/terraform-agent-policy.json의 SsmParameterManage가 Resource를
  # `parameter/cbnu-frontier/*`로 좁혀 놨다(#183).
  ssm_app_prefix = "/cbnu-frontier/app"

  # BUSINESS: **비밀값의 실제 값은 Terraform이 관리하지 않는다.** 코드에 적으면 state(S3)에
  #           평문으로 들어가고, 저장소에 적으면 비밀 스캔(#19)이 막는다. 그래서 선언만 하고
  #           값은 사람이 `aws ssm put-parameter --overwrite`로 한 번 넣는다(Issue #185 "사람이 하는 것").
  #
  #           이 표식은 **부팅이 "값이 아직 안 들어왔다"를 알아볼 수 있게 하는 약속**이다.
  #           빈 문자열을 쓸 수 없어서(SSM이 거부한다) 눈에 띄는 문자열을 쓴다. #186의 user-data가
  #           이 값을 발견하면 `boot/<인스턴스 ID>.json`에 기록한다 — 빈 비밀번호로 조용히 뜨는
  #           것보다 낫다는 점에서 compose의 `:?` 규약과 같은 논리다.
  ssm_unset_placeholder = "__UNSET__"

  # 사람이 값을 넣어야 하는 것들. 이름은 compose가 참조하는 환경변수 이름 그대로다
  # (infra/compose/docker-compose.yml).
  ssm_secret_parameters = {
    POSTGRES_PASSWORD = "회원 도메인 PostgreSQL 비밀번호 (#106)"
    JWT_SECRET        = "JWT 서명 키. 32바이트 이상 (#107, ADR-008)"
    GEMINI_API_KEY    = "Google AI Studio Gemini API 키 (#83)"
    OPENAI_API_KEY    = "OpenAI API 키. 폴백 프로바이더 (#83, ADR-004)"
  }
}

variable "app_image_tag" {
  description = <<-EOT
    앱 인스턴스가 ECR에서 pull할 이미지 태그. 기본은 `latest`다.

    **회차 기록이 기대는 것은 커밋 SHA 쪽이다**(CONVENTIONS.md 6절) — 온디맨드로 매번 새로 뜨는
    인스턴스가 "그때 무엇으로 떴는지"를 나중에 설명할 수 있어야 한다. 회차를 돌릴 때는
    `terraform apply -var app_image_tag=<SHA>`로 고정한다.

    갱신 방식은 인스턴스 재생성이다(#186) — 이 값을 바꾸고 인스턴스를 다시 만든다.
  EOT
  type        = string
  default     = "latest"
}

variable "app_arm_knobs" {
  description = <<-EOT
    측정 회차의 arm을 고르는 노브. 이 값들이 회차의 **입력**이다(ARCHITECTURE.md 8절).

    기본값은 compose 파일의 기본값과 같다(gemini / local). 같은 값을 여기 한 번 더 적는 이유는,
    배포 쪽 `.env`가 SSM에서 만들어지기 때문에 **어느 arm으로 떴는지가 `terraform apply` 인자로
    남아야** 회차 기록과 대조할 수 있어서다. 로컬은 저장소 루트 `.env`가 같은 역할을 한다.

    예: 부하 회차는 `-var 'app_arm_knobs={LLM_PROVIDER="stub",EMBEDDING_BACKEND="stub"}'`.
    스텁인 줄 알고 돌린 실호출 1회가 약 40만 원이다(infra/compose/README.md).

    **큐 회차(#35)는 여기에 넷을 더 준다**(#334, contracts/load-test.md 3절) —
    `RETRIEVAL_MAX_DISTANCE="2.0"` · `CACHE_WRITE_ENABLED="false"` ·
    `RECOMMENDATION_CACHE_LOOKUP_ENABLED="false"`, arm D만 `SPRING_THREADS_VIRTUAL_ENABLED="true"`.
    이 맵의 키는 어떤 것이든 앱 · AI 두 인스턴스의 `.env`에 같은 줄로 들어가고, compose가 그 이름을
    컨테이너로 넘긴다(infra/compose/docker-compose.yml). 빠뜨리면 운영값으로 조용히 뜨고,
    `round_snapshot.py --phase before`가 멈춘다.

    컨테이너가 실제로 무엇으로 떴는지는 이 변수가 아니라 `/internal/metrics`의
    `recommendation_llm_config_info` · `recommendation_embedding_config_info`에서 확인한다.
  EOT
  type        = map(string)

  default = {
    LLM_PROVIDER      = "gemini"
    EMBEDDING_BACKEND = "local"
  }
}

# 비밀값 — 선언만 하고 값은 밖에서 들어온다.
resource "aws_ssm_parameter" "app_secret" {
  for_each = local.ssm_secret_parameters

  name        = "${local.ssm_app_prefix}/${each.key}"
  description = each.value
  type        = "SecureString"
  value       = local.ssm_unset_placeholder

  # 계정 기본 키(`alias/aws/ssm`)를 쓴다. 고객 관리형 키를 만들면 키당 월 $1(약 1,400원)이
  # 붙고, 얻는 것은 키 정책을 따로 쓸 수 있는 것뿐이라 1인 프로젝트에서 값이 없다.
  key_id = "alias/aws/ssm"

  # WARNING: 이걸 빼면 사람이 넣은 실제 값을 **다음 apply가 placeholder로 되돌린다.**
  #          대가로 `plan`은 값이 들어왔는지 못 본다 — 그건 부팅 기록(#186)이 본다.
  #          #154·#156의 "항상 dirty"를 반대편에서 다시 만들지 않으려고 확인 경로를 나눈 것이다.
  lifecycle {
    ignore_changes = [value]
  }

  # BUSINESS: **prevent_destroy를 걸지 않는다.** 비밀값은 사람이 다시 넣을 수 있는 것이지
  #           s3-state.tf의 10일치 수집처럼 복구 불가능한 상태가 아니다.

  tags = {
    Issue = "185"
  }
}

# 배포 설정 — 값을 Terraform이 관리한다. 비밀이 아니라 회차마다 사람이 바꾸는 노브라
# state에 남는 편이 오히려 증빙이다.
#
# BUSINESS: **브로커 접속 주소와 파티션 수를 여기 같이 넣는다**(#197). 둘 다 사람이 바꾸는
#           노브가 아니라 **두 인스턴스가 어긋나면 안 되는 값**이다 —
#           `RECOMMENDATION_DISPATCH_KAFKA_BOOTSTRAP_SERVERS`는 브로커의 고정 사설 IP +
#           EXTERNAL 포트이고(broker.tf), `RECOMMENDATION_DISPATCH_PARALLELISM`은 앱의 컨슈머
#           동시성과 브로커의 토픽 파티션 수가 같이 읽는 하나의 값이다
#           (contracts/queue.md 6절 · 10절). 어긋난 회차는 수치에만 나타나므로 값이 나가는
#           자리를 Terraform 하나로 둔다. 변수 `dispatch_parallelism`의 선언은 broker.tf다.
resource "aws_ssm_parameter" "app_config" {
  for_each = merge(var.app_arm_knobs, {
    IMAGE_TAG                                       = var.app_image_tag
    MANAGEMENT_SERVER_PORT                          = tostring(var.app_management_port)
    RECOMMENDATION_DISPATCH_KAFKA_BOOTSTRAP_SERVERS = local.broker_bootstrap_servers
    RECOMMENDATION_DISPATCH_PARALLELISM             = tostring(var.dispatch_parallelism)
  })

  name  = "${local.ssm_app_prefix}/${each.key}"
  type  = "String"
  value = each.value

  tags = {
    Issue = "185"
  }
}
