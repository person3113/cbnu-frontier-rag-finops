# 인프라 전 구성이 공유하는 입력값과 파생 상수를 모아둔 곳.
#
# 상위(호출자): versions.tf, budget.tf, anomaly.tf
# 하위(협력 모듈): 없음 (말단)
# 워크플로우 단계: 프로바이더 정의 -> [입력값 해석] -> 리소스 선언
#
# 월별 예산 상한의 원본은 `_docs/updatable/CONVENTIONS.md` 1절이며 원화로 적혀 있다.
# 여기서는 그 원화 값을 그대로 두고 USD로 환산만 한다. 문서 값을 USD로 미리 고쳐
# 적으면 두 곳이 어긋나고, 어느 쪽이 SSOT인지 알 수 없게 된다.

variable "region" {
  description = "워크로드 리전. 과금 리소스는 이 값과 무관하게 us-east-1을 쓴다."
  type        = string
  default     = "ap-northeast-2"
}

variable "alert_email" {
  description = "예산·이상탐지 알림 수신 주소. terraform.tfvars에 넣고 커밋하지 않는다."
  type        = string
}

variable "use_spot" {
  description = <<-EOT
    인스턴스를 Spot으로 띄울지 여부. **기본은 Spot이고, 끄는 것은 예외다**(#293).

    끄면 앞단·앱·브로커·부하생성기가 온디맨드로 뜬다. 시간당 차이는
    `t4g.small` +$0.0157 · `m7i-flex.large` +$0.0861로, 20분짜리 확인 회차는 약 47원이다.

    **용량이 없을 때만 쓴다.** `ap-northeast-2d`에 Spot 용량이 없으면 `RunInstances`가
    `InsufficientInstanceCapacity`로 떨어지는데, **프로바이더가 실패로 끝내지 않고
    조용히 재시도해서** 콘솔에는 `Still creating...`만 나온다(실측 27분, #293). 밖에서는
    멈춘 것과 구분되지 않으므로, 그 상태를 확인했을 때의 탈출구가 이 스위치다.

    **켠 회차는 기록에 남긴다.** `K-6`의 절감률 89.0%는 Spot 할인이 한 축이라
    (ADR-003), 온디맨드 회차의 비용을 Spot 회차와 같은 표에 그냥 놓으면 안 된다.
    확인은 손으로 하지 않아도 된다 — 부팅 기록의 `lifecycle`이 IMDS에서 읽은 실제 값이다(#307).

    **기다리는 시간은 이제 유한하다**(#307). `aws_max_retries`가 재시도를 끊어 주므로
    `Still creating...`이 무한정 이어지지 않고 몇 분 안에 `InsufficientInstanceCapacity`로
    떨어진다. 그 에러를 보고 이 스위치를 켜면 된다.
  EOT
  type        = bool
  default     = true
}

variable "aws_max_retries" {
  description = <<-EOT
    AWS API 호출 한 번을 최대 몇 번까지 재시도할지. **프로바이더 기본값은 25이고, 낮춘 것이다**(#307).

    낮춘 이유는 처리량이 아니라 **관측 가능성**이다. Spot 용량이 없으면 `RunInstances`가
    `InsufficientInstanceCapacity`를 돌려주는데 SDK가 이걸 재시도 대상으로 보고 25번을 다
    채운다. 실측으로 **53분 30초 동안 `Still creating...`만 찍히고** 그제서야 실패했다
    (#276 회차, 2026-09-21). 밖에서는 "느린 것"과 "용량이 없는 것"이 구분되지 않아서
    탈출구(`use_spot=false`)를 언제 써야 하는지 알 수가 없었다.

    같은 비율이면 5회는 약 4분이다. **재시도가 사 주던 것은 스로틀링 내성**인데, 이 저장소는
    1인 프로젝트에 리소스가 40개 남짓이라 EC2 API 스로틀링에 걸릴 호출량이 아니다.
    걸린다면 그건 실제로 알아야 할 신호이므로 조용히 삼키는 쪽이 더 나쁘다.

    **과금 리소스를 만들지 않는다.** 재시도 중에는 인스턴스가 하나도 생기지 않아 지출이 0원이고,
    줄이는 것은 사람이 기다리는 시간뿐이다.
  EOT
  type        = number
  default     = 5
}

variable "krw_per_usd" {
  description = <<-EOT
    원화 상한을 USD로 바꾸는 환율. ADR-003의 NAT Gateway 산출($32.85 ≈ 46,000원)에서
    역산한 값이라 문서와 일관된다. 실제 청구 환율과는 다르므로 정확한 정산이 아니라
    "이 선을 넘으면 멈춘다"는 트립와이어 용도다.
  EOT
  type        = number
  default     = 1400
}

variable "budget_currency" {
  description = <<-EOT
    AWS Budgets에 넘길 통화. 계정의 결제 통화와 반드시 일치해야 하며, 다르면
    apply가 실패한다. 결제 통화를 KRW로 바꾼 계정이면 "KRW"로 두고 krw_per_usd를
    1로 설정한다.
  EOT
  type        = string
  default     = "USD"
}

variable "monthly_limits_krw" {
  description = <<-EOT
    과제 기간의 월별 예산 상한(원). 키는 해당 월의 1일(UTC 기준 시작일).
    출처: `_docs/updatable/CONVENTIONS.md` 1절 "월별 상한" 표. ADR-047에 따라
    11월에 예비비10,000원을 배정해 소계160,000원, 미배정 예비비140,000원이다.
    K-5 총 상한300,000원은 유지한다.
  EOT
  type        = map(number)

  default = {
    "2026-09-01_00:00" = 20000
    "2026-10-01_00:00" = 30000
    "2026-11-01_00:00" = 50000
    "2026-12-01_00:00" = 60000
  }
}

variable "post_project_limit_krw" {
  description = <<-EOT
    과제 종료(2026-12-16) 이후 달의 상한(원). 그때는 지출이 0이어야 정상이므로
    상한이 아니라 트립와이어다. 리소스를 안 내렸거나 뭔가 남아서 돌면 즉시 알림이 온다.
    12월 수준으로 두면 조용히 새는 걸 못 잡는다.
  EOT
  type        = number
  default     = 1400 # 약 US$1
}

variable "budget_plan_start_month" {
  description = "예산 계획의 시작월(YYYY-MM-01). 기본은 plan 실행 시점의 UTC 현재월이며, 명시값은 일정 계산 검증용이다."
  type        = string
  default     = null

  validation {
    condition     = var.budget_plan_start_month == null ? true : can(regex("^[0-9]{4}-(0[1-9]|1[0-2])-01$", var.budget_plan_start_month))
    error_message = "budget_plan_start_month는 YYYY-MM-01 형식이어야 한다."
  }
}

locals {
  project = "cbnu-frontier-rag-finops"

  common_tags = {
    Project   = local.project
    ManagedBy = "terraform"
  }

  # AWS Budgets 수정은 현재월부터12개월이어야 한다. 과거 시작월을 다시 보내면 거부된다.
  # plantimestamp는 plan에서 확정되므로 timestamp와 달리 for_each 키가 미지수가 되지 않는다.
  budget_plan_month = coalesce(var.budget_plan_start_month, formatdate("YYYY-MM", plantimestamp()))
  budget_plan_year  = tonumber(substr(local.budget_plan_month, 0, 4))
  budget_plan_index = tonumber(substr(local.budget_plan_month, 5, 2)) - 1
  budget_periods = [
    for offset in range(12) : format(
      "%04d-%02d-01_00:00",
      local.budget_plan_year + floor((local.budget_plan_index + offset) / 12),
      (local.budget_plan_index + offset) % 12 + 1
    )
  ]

  all_limits_krw = {
    for month in local.budget_periods :
    month => lookup(var.monthly_limits_krw, month, var.post_project_limit_krw)
  }

  # AWS Budgets는 금액을 문자열로 받는다. 소수 둘째 자리까지만 유효하다.
  #
  # `%.2f`로만 끝내면 `terraform plan`이 영구히 더러워진다 (#154 · #156).
  # 과제 종료 후 트립와이어는 1,400원 / 1,400 = US$1.00인데, **AWS가 이걸 "1.0"으로
  # 정규화해서 돌려준다.** 우리가 보낸 "1.00"과 글자가 달라 매 plan이 planned_limit
  # 블록을 통째로 교체하려 든다. 금액은 어느 쪽이든 US$1이라 과금에는 영향이 없지만,
  # plan이 항상 "1 to change"면 진짜 드리프트를 못 알아본다.
  #
  # 프로바이더에도 `suppressEquivalentBudgetLimitAmount`(decimal 비교)가 달려 있지만
  # `planned_limit`은 TypeSet이라 소용이 없다 — 집합 원소의 해시를 원본 문자열로
  # 잡기 때문에, 필드 단위 비교에 도달하기 전에 원소가 통째로 add/remove로 갈린다.
  # SDKv2의 알려진 한계이고, 같은 뿌리의 정규화 문제가 업스트림에도 열려 있다
  # (hashicorp/terraform-provider-aws#47487 — 큰 금액이 지수 표기로 깨지는 건).
  #
  # 그래서 **AWS가 돌려줄 형태로 미리 맞춰서 보낸다.** 소수 둘째 자리가 0이면
  # 한 자리만 떨어뜨린다 ("1.00" -> "1.0", "20.10" -> "20.1", "14.29"는 그대로).
  # 관측된 12개 값이 모두 이 규칙과 일치한다.
  #
  # `lifecycle { ignore_changes = [planned_limit] }`는 쓰지 않는다. 표기 잡음과 함께
  # **상한을 실제로 바꿨을 때의 diff까지 지운다.** 예산은 CONVENTIONS.md 1절이 K-5의
  # 1차 방어선으로 두는 자리라 그 신호를 죽이면 안 된다.
  # 원화 상한(CONVENTIONS.md 1절)이 SSOT라는 전제도 그대로다 — 여기서 바꾸는 건 표기뿐이다.
  monthly_limits_usd = {
    for start, krw in local.all_limits_krw :
    start => replace(format("%.2f", krw / var.krw_per_usd), "/0$/", "")
  }

  # 예산 자체의 과거 시작일은 유지한다. 갱신하는 planned_limit 구간과 분리한다.
  first_period = sort(keys(var.monthly_limits_krw))[0]
}

variable "app_measure_job" {
  description = <<-EOT
    앱 인스턴스가 **배포를 마친 뒤 부팅 스크립트로 돌릴 측정 작업**(#339). 비우면 아무것도 안 돈다.

    값이 `<job>`이면 부팅이 `s3://<상태 버킷>/measure/<job>/assets/<job>-agent.sh`를 받아
    root로 한 번 실행한다. 자산은 `scripts/ops/run-<job>.ps1`이 미리 올린다.

    **`ssm:SendCommand`를 여는 대신 이 길을 택했다**(ADR-033). 무엇을 돌렸는지가
    `terraform apply` 인자와 부팅 기록(`measureJob`)에 남아 "인스턴스는 부팅 스크립트대로만
    뜬다"(ADR-014)가 그대로 성립한다. 값을 바꾸면 user_data가 바뀌어 인스턴스가 다시 만들어진다.
  EOT
  type        = string
  default     = ""

  validation {
    condition     = contains(["", "ai-capacity", "embedding-bench"], var.app_measure_job)
    error_message = "app_measure_job은 \"\" · \"ai-capacity\" · \"embedding-bench\" 중 하나다."
  }
}

variable "app_measure_job_args" {
  description = "측정 에이전트에 그대로 넘길 인자. 셸에 들어가므로 영숫자 · 공백 · `,._=-`만 받는다(#339)."
  type        = string
  default     = ""

  validation {
    condition     = can(regex("^[A-Za-z0-9 ,._=-]*$", var.app_measure_job_args))
    error_message = "app_measure_job_args에는 영숫자 · 공백 · `,._=-`만 쓴다."
  }
}
