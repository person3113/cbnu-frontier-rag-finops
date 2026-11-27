# 예산 가드레일을 실제로 발동시키는 리소스. K-5(3개월 30만 원)의 1차 방어선이다.
#
# 상위(호출자): terraform apply
# 하위(협력 모듈): variables.tf(월별 상한·환율), versions.tf(billing 프로바이더)
# 워크플로우 단계: 입력값 해석 -> [예산·임계 알림 선언] -> 이상 탐지(anomaly.tf)
#
# 월마다 상한이 다르지만 예산은 하나만 만든다. AWS Budgets는 2개까지 무료이고,
# planned_limit으로 기간별 상한을 한 예산 안에 넣을 수 있어 무료 한도를 아낀다.
# 남는 한 자리는 #16(LLM API 프로바이더 확정) 이후 유료 API 예산용으로 남겨둔다.

resource "aws_budgets_budget" "monthly_guardrail" {
  provider = aws.billing

  name        = "${local.project}-monthly"
  budget_type = "COST"
  time_unit   = "MONTHLY"

  # 예산의 원래 시작일은 유지하고 planned_limit만 현재월부터12개월로 갱신한다.
  time_period_start = local.first_period

  dynamic "planned_limit" {
    for_each = local.monthly_limits_usd

    content {
      start_time = planned_limit.key
      amount     = planned_limit.value
      unit       = var.budget_currency
    }
  }

  # 크레딧을 비용에서 빼면 안 된다. 계정에 US$130 크레딧이 남아 있어서, 기본값
  # (include_credit = true)으로 두면 실제로 자원을 태워도 집계액이 0에 가깝게 나오고
  # 알림이 영영 울리지 않는다. CONVENTIONS.md 1절 "비용은 크레딧 차감 전 gross로
  # 집계한다"와도 같은 이유다 — 크레딧으로 냈다고 0원으로 적으면 K-5·K-6 증빙이 깨진다.
  cost_types {
    include_credit = false
    include_refund = false
  }

  # 50% - 확인만 한다. 80% - CONVENTIONS.md 1절에 따라 이후 지출을 멈춘다.
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }

  # ACTUAL 알림은 이미 쓴 돈을 알려준다. 이 이슈의 문제의식이 "사후 인지는 늦다"이므로,
  # 상한 초과가 예상되는 시점에 먼저 울리는 FORECASTED를 하나 둔다. 초과 전에 오는
  # 알림은 이것뿐이다.
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }
}
