# 월 상한 수정 시 과거월 계획을 보내 AWS가 거부했던 회귀를 고정한다(#474).
# 상위: terraform test. 하위: 모의 AWS provider와 variables.tf의 월별 계획.
# 외부 리소스 없이 현재월12개·연도 경계·과제 종료 후 트립와이어를 검증한다.
mock_provider "aws" {
  # 실제 provider가 정책 JSON을 검사하므로 모의 data도 JSON 객체를 돌려줘야 한다.
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"ec2.amazonaws.com\"},\"Action\":\"sts:AssumeRole\"}]}"
    }
  }
}
mock_provider "aws" {
  alias = "billing"
}

variables {
  alert_email = "noreply@example.invalid"
}

run "november_budget_update" {
  command = plan
  variables {
    budget_plan_start_month = "2026-11-01"
  }
  assert {
    condition     = length(local.all_limits_krw) == 12 && local.budget_periods[0] == "2026-11-01_00:00" && local.budget_periods[11] == "2027-10-01_00:00"
    error_message = "11월 갱신은 11월~다음10월의12개월이어야 한다."
  }
  assert {
    condition     = local.all_limits_krw["2026-11-01_00:00"] == 50000 && local.all_limits_krw["2026-12-01_00:00"] == 60000 && local.all_limits_krw["2027-01-01_00:00"] == 1400
    error_message = "승인된11/12월 상한과 종료 후 트립와이어를 유지해야 한다."
  }
  assert {
    condition     = local.first_period == "2026-09-01_00:00" && !contains(keys(local.all_limits_krw), "2026-09-01_00:00")
    error_message = "예산 최초 시작일은 보존하지만 과거월 계획은 전송하지 않는다."
  }
}

run "december_year_boundary" {
  command = plan
  variables {
    budget_plan_start_month = "2026-12-01"
  }
  assert {
    condition     = length(local.all_limits_krw) == 12 && local.budget_periods[1] == "2027-01-01_00:00" && local.budget_periods[11] == "2027-11-01_00:00"
    error_message = "12월 다음 달을1월로 넘기고 정확히12개월을 보내야 한다."
  }
}

run "after_project" {
  command = plan
  variables {
    budget_plan_start_month = "2027-01-01"
  }
  assert {
    condition     = length(local.all_limits_krw) == 12 && alltrue([for amount in values(local.all_limits_krw) : amount == 1400])
    error_message = "과제 종료 후의12개월은 모두 트립와이어여야 한다."
  }
}
