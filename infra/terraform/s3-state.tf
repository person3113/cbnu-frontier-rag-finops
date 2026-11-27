# 인스턴스 수명 밖에 상태를 두는 S3 버킷(#149). 수집 원본·정제본과 Chroma 인덱스가 여기 산다.
#
# 상위(호출자): terraform apply, scripts/ops/snapshot-state.ps1 · restore-state.ps1
# 하위(협력 모듈): iam.tf(인스턴스가 이 버킷을 읽고 쓰는 역할), outputs.tf(버킷 이름 노출)
# 워크플로우 단계: 망 구성(network.tf) -> [상태 보관소 확보] -> 인스턴스 기동(#150) -> 복원
#
# 근거는 ADR-014. 요약하면, 인스턴스가 전부 Spot이고 Spot 회수는 종료(terminate)라 루트
# 볼륨이 함께 사라진다. TourAPI 개발계정 일 1,000콜에서 10,000건 상세 수집이 산술적으로
# 10일이라 **재수집은 복구 수단이 될 수 없고**, 그래서 상태가 인스턴스 밖에 있어야 한다.
#
# 이 파일이 backend.tf와 다른 버킷을 만든다는 점에 주의한다. backend.tf는 Terraform 자신의
# state를 담고(닭-달걀이라 CLI로 만든다), 여기는 **워크로드의 상태**를 담는다. 둘을 합치면
# state 백엔드를 갈아탈 때 10일치 수집이 같이 딸려 다닌다.

# 버킷 이름은 전역 유일해야 해서 계정 ID를 접미사로 붙인다. 값을 코드에 적지 않고 런타임에
# 읽는 이유는 ADR-014대로 계정 ID를 저장소에 커밋하지 않기 위해서다.
data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "state" {
  # NOTE: 이름이 `cbnu-frontier-`로 시작해야 한다. ../iam/terraform-agent-policy.json의
  #       S3StateBucket Statement가 Resource를 그 접두사로 좁혀 놨다(#146). 안 지키면
  #       apply가 AccessDenied로 멈추고, 고치려면 사람이 콘솔을 한 번 더 열어야 한다.
  bucket = "${local.project}-state-${data.aws_caller_identity.current.account_id}"

  # BUSINESS: `terraform destroy` 한 줄에 10일치 수집이 날아가지 않게 막는다(ADR-014 4절).
  #           원복은 두 단계다 — 이 줄을 내리고 destroy. 절차는 README.md의
  #           "예외 하나 — 상태 보존 S3 버킷" 절에 있다.
  #           **가역성 조건의 목적은 "지울 수 있게 하는 것"이지 "실수로 지워지게 하는 것"이 아니다.**
  lifecycle {
    prevent_destroy = true
  }

  tags = {
    Name    = "${local.project}-state"
    Issue   = "149"
    Purpose = "workload-state-snapshot"
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket = aws_s3_bucket.state.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# SSE-S3는 새 버킷에 자동으로 붙지만 명시해 둔다. 기본값에 기대면 "암호화돼 있다"가
# 코드 어디에도 안 적혀 있어서, 나중에 확인할 때 콘솔을 열게 된다.
resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id

  # 스냅샷은 수십~수백 MB라 aws-cli가 멀티파트로 올린다. 업로드가 중간에 끊기면 남은 조각이
  # 객체 목록에 안 보이면서 저장 용량으로는 과금된다. ADR-014가 1 GB 상한으로 월 50원을
  # 계산해 둔 근거를 조용히 깨는 자리라 여기서 치운다.
  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}
