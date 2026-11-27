# 관측 포트 하나가 SSM·Prometheus·관측 전용SG에 일관되게 반영되는지 검사한다.
# 실제 AWS나 권한은 만들지 않고 mock provider로 두 입력값을 검증한다.
mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"ec2.amazonaws.com\"},\"Action\":\"sts:AssumeRole\"}]}"
    }
  }
}
mock_provider "aws" {
  alias = "billing"
  mock_resource "aws_ce_anomaly_monitor" {
    defaults = {
      arn = "arn:aws:ce::123456789012:anomalymonitor/00000000-0000-0000-0000-000000000000"
    }
  }
}
variables {
  alert_email = "noreply@example.invalid"
}
run "isolated_management_port" {
  command = apply
  variables {
    app_management_port = 8081
  }
  assert {
    condition     = aws_ssm_parameter.app_config["MANAGEMENT_SERVER_PORT"].value == "8081" && aws_vpc_security_group_ingress_rule.app_scrape_from_obs_app.from_port == 8081 && strcontains(local.obs_files["prometheus.yml"], "10.20.10.10:8081")
    error_message = "관측8081은 컨테이너 설정·스크레이프·관측SG에 함께 적용돼야 한다."
  }
  assert {
    condition     = aws_vpc_security_group_ingress_rule.app_scrape_from_obs_app.referenced_security_group_id == aws_security_group.obs.id
    error_message = "관측 포트는 obs SG만 접근한다."
  }
}
run "legacy_port_unchanged" {
  command = apply
  assert {
    condition     = aws_ssm_parameter.app_config["MANAGEMENT_SERVER_PORT"].value == "8080" && aws_vpc_security_group_ingress_rule.app_scrape_from_obs_app.from_port == 8080 && strcontains(local.obs_files["prometheus.yml"], "10.20.10.10:8080")
    error_message = "기존 KPI·일반 실행의 기본 관측8080을 유지해야 한다."
  }
}
