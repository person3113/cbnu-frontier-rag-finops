# 예산 임계와 무관하게 "평소와 다른 지출"을 잡는 2차 방어선.
#
# 상위(호출자): terraform apply
# 하위(협력 모듈): variables.tf(알림 주소), versions.tf(billing 프로바이더)
# 워크플로우 단계: 예산 임계 알림(budget.tf) -> [이상 탐지] -> 끝
#
# 예산 알림만으로는 부족한 이유: 월 상한의 50%에 닿기 전에도 잘못된 리소스 하나가
# 조용히 돌 수 있다. NAT Gateway를 실수로 켜면 월 46,000원이지만 9월 상한 20,000원의
# 50% 알림은 며칠 뒤에야 울린다. 이상 탐지는 서비스별 급증을 그 전에 잡는다.
# 비용은 0원이다.

# 이 모니터는 Terraform이 만든 게 아니라 **기존 리소스를 import한 것**이다.
# AWS가 계정 생성 시 `Default-Services-Monitor`를 자동으로 만들어 두는데,
# DIMENSIONAL/SERVICE 모니터는 계정당 1개만 허용돼서 새로 만들면
# `Limit exceeded on dimensional spend monitor creation`으로 실패한다.
#
# state를 잃고 다시 만들 때도 apply 전에 import가 먼저다. 절차는 README 참고.
resource "aws_ce_anomaly_monitor" "services" {
  provider = aws.billing

  name              = "${local.project}-services"
  monitor_type      = "DIMENSIONAL"
  monitor_dimension = "SERVICE"
}

resource "aws_ce_anomaly_subscription" "daily_email" {
  provider = aws.billing

  name = "${local.project}-anomaly-daily"

  # IMMEDIATE 빈도는 SNS 구독자만 지원한다. 이메일은 DAILY/WEEKLY만 가능한데,
  # SNS를 끼우면 토픽 구독 확인 메일을 사람이 눌러야 해서 자동화가 끊긴다.
  # 하루 지연은 감수하고 DAILY + 이메일로 간다.
  frequency = "DAILY"

  monitor_arn_list = [aws_ce_anomaly_monitor.services.arn]

  subscriber {
    type    = "EMAIL"
    address = var.alert_email
  }

  # 기본 임계는 US$100이라 이 계정에서는 사실상 절대 울리지 않는다.
  # 9월 상한이 US$14 수준이므로 US$5(약 7,000원)로 낮춘다.
  threshold_expression {
    dimension {
      key           = "ANOMALY_TOTAL_IMPACT_ABSOLUTE"
      match_options = ["GREATER_THAN_OR_EQUAL"]
      values        = ["5"]
    }
  }
}
