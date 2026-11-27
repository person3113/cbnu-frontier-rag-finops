# 워크로드 인스턴스가 상태 버킷 · 런타임 설정 · 앱 이미지 · SSM 세션에 붙을 수 있게 하는
# IAM 역할과 인스턴스 프로파일 (#149 · #165 · #185 · #186 · #208).
#
# **역할이 셋이다.** 앱·브로커가 쓰는 `app_instance`, 부하 발생기가 쓰는 `loadgen_instance`,
# 앞단이 쓰는 `edge_instance`로 나뉘고, 나눈 이유는 파일 아래쪽 #208 · #167 절에 적혀 있다.
#
# 상위(호출자): terraform apply. 만들어진 인스턴스 프로파일은 #150의 앱 인스턴스,
#               #208의 발생기 인스턴스, #167의 앞단 인스턴스가 각각 붙인다
# 하위(협력 모듈): s3-state.tf(권한 대상 버킷), ssm.tf(권한 대상 파라미터 경로),
#                  ecr.tf(권한 대상 이미지 리포지토리), outputs.tf(프로파일 이름 노출)
# 워크플로우 단계: 상태 보관소·설정·이미지 자리 확보(s3-state.tf · ssm.tf · ecr.tf) -> [접근 권한 부여] -> 인스턴스 기동 -> 복원·배포
#
# **인스턴스에 액세스 키를 심지 않는다.** 온디맨드 재기동마다 인스턴스가 새로 생기는 구성이라
# (ADR-003 · ADR-014) 키를 심으면 그 키가 AMI나 user-data에 남는다. 인스턴스 프로파일은
# 임시 자격증명을 메타데이터로 내려주므로 저장소에도 이미지에도 비밀값이 안 남는다.
#
# NOTE: 이 파일이 만드는 역할·프로파일 이름도 `cbnu-frontier-`로 시작해야 한다.
#       ../iam/terraform-agent-policy.json의 IamInstanceProfile · IamPassRoleToEc2
#       Statement가 Resource를 그 접두사로 좁혀 놨다(#146).

data "aws_iam_policy_document" "app_instance_trust" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "app_instance" {
  name               = "${local.project}-app-instance"
  description        = "State bucket access for on-demand workload instances (#149, ADR-014)."
  assume_role_policy = data.aws_iam_policy_document.app_instance_trust.json

  tags = {
    Issue = "149"
  }
}

data "aws_iam_policy_document" "app_instance_state" {
  # 목록 조회는 버킷 ARN에 걸린다. 복원 스크립트가 벡터 스냅샷이 있는지 확인할 때 쓴다.
  statement {
    sid       = "ListStateBucket"
    actions   = ["s3:ListBucket", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.state.arn]
  }

  # BUSINESS: **DeleteObject를 주지 않는다.** 이 역할이 붙는 인스턴스는 Spot이고 스크립트가
  #           자동으로 도는 자리라, 지우기 권한이 있으면 10일치 수집이 버그 하나에 사라질 수
  #           있다. 덮어쓰기는 PutObject로 되고, 정리가 필요하면 사람이 로컬 자격증명으로 한다.
  statement {
    sid = "ReadWriteStateObjects"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      # 스냅샷이 수십~수백 MB라 aws-cli가 멀티파트로 올린다. 실패한 업로드를 스스로
      # 정리하지 못하면 조각이 남아 s3-state.tf의 만료 규칙이 돌 때까지 과금된다.
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.state.arn}/*"]
  }
}

resource "aws_iam_role_policy" "app_instance_state" {
  name   = "${local.project}-state-access"
  role   = aws_iam_role.app_instance.id
  policy = data.aws_iam_policy_document.app_instance_state.json
}

resource "aws_iam_instance_profile" "app_instance" {
  name = "${local.project}-app-instance"
  role = aws_iam_role.app_instance.name

  tags = {
    Issue = "149"
  }
}

# ---- SSM Parameter Store 읽기 (#185) ----
#
# ssm.tf가 선언한 런타임 설정·비밀값을 부팅 스크립트가 읽는 수단이다. 여기서도 액세스 키를
# 심지 않는다 — 같은 인스턴스 프로파일에 인라인 정책을 하나 더 붙일 뿐이다.
data "aws_iam_policy_document" "app_instance_ssm" {
  # BUSINESS: **경로를 `/cbnu-frontier/app`으로 좁힌다.** `ssm:*`이나 `Resource: "*"`로 열면
  #           이 인스턴스가 계정의 다른 파라미터까지 읽게 되는데, 이 인스턴스에서 도는 것은
  #           부팅 스크립트와 컨테이너라 사람이 매번 보지 않는다. 쓰기(PutParameter)도 주지
  #           않는다 — 값을 넣는 것은 사람이고(#185), 인스턴스는 읽기만 하면 된다.
  statement {
    sid     = "ReadAppParameters"
    actions = ["ssm:GetParameter", "ssm:GetParameters", "ssm:GetParametersByPath"]

    # NOTE: ARN이 둘인 이유는 GetParametersByPath가 **조회하는 경로 자체**를 대상으로 인가되기
    #       때문이다. 아래 `/*`만 두면 개별 조회(GetParameter)는 되는데 경로 일괄 조회가 거부된다.
    resources = [
      "arn:aws:ssm:${var.region}:${data.aws_caller_identity.current.account_id}:parameter${local.ssm_app_prefix}",
      "arn:aws:ssm:${var.region}:${data.aws_caller_identity.current.account_id}:parameter${local.ssm_app_prefix}/*",
    ]
  }

  # SecureString을 푸는 데 필요하다. 계정 기본 키(`alias/aws/ssm`)는 ARN이 계정마다 다르고
  # **첫 SecureString이 만들어질 때 AWS가 생성한다** — 별칭을 data로 조회하면 최초 apply에서
  # 아직 없는 것을 읽게 된다. 그래서 ../iam/terraform-agent-policy.json의 SsmKmsDefaultKey와
  # 같은 방식으로, 대상은 열어 두고 **SSM을 거친 호출로만** 조건을 건다.
  statement {
    sid       = "DecryptWithSsmDefaultKey"
    actions   = ["kms:Decrypt"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "kms:ViaService"
      values   = ["ssm.${var.region}.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "app_instance_ssm" {
  name   = "${local.project}-ssm-read"
  role   = aws_iam_role.app_instance.id
  policy = data.aws_iam_policy_document.app_instance_ssm.json
}

# ---- ECR 이미지 pull (#186) ----
#
# 부팅이 `docker compose pull`로 앱 이미지를 받는 수단이다. ecr.tf가 만든 리포지토리 둘이
# 대상이고, 인스턴스는 **받기만 한다** — push는 CI의 역할(../iam/github-actions-role.json)이다.
data "aws_iam_policy_document" "app_instance_ecr" {
  # NOTE: `ecr:GetAuthorizationToken`은 **리포지토리가 아니라 레지스트리 단위 권한이라
  #       Resource를 좁힐 수 없다.** 계정에 리포지토리가 둘뿐이고 아래 Statement가 실제
  #       레이어 접근을 그 둘로 좁히므로, 토큰만으로는 아무것도 받지 못한다.
  statement {
    sid       = "EcrLogin"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  # BUSINESS: **읽기 세 개만 준다.** `ecr:*`로 열면 이 인스턴스가 이미지를 **지울 수도** 있게
  #           되는데, 세대 상한이 3이라(ecr.tf) 되돌릴 이미지를 스스로 날릴 수 있다는 뜻이다.
  #           iam.tf가 S3에 DeleteObject를 주지 않은 것과 같은 규약이다.
  statement {
    sid = "PullAppImages"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:GetDownloadUrlForLayer",
      "ecr:BatchGetImage",
    ]
    resources = [for repo in aws_ecr_repository.app : repo.arn]
  }
}

resource "aws_iam_role_policy" "app_instance_ecr" {
  name   = "${local.project}-ecr-pull"
  role   = aws_iam_role.app_instance.id
  policy = data.aws_iam_policy_document.app_instance_ecr.json
}

# ---- SSM Session Manager 세션 채널 (#208 · #165) ----
#
# BUSINESS: **인스턴스에 들어갈 수단이 이것뿐이다.** 앱·브로커는 Private Subnet에 있고 Public
#           IP도 키페어도 없다 — 컨테이너가 올라온 뒤(#34) `docker logs` 한 줄을 보려면
#           인스턴스를 다시 만들어야 했다(#165). 키페어를 만들면 개인키가 로컬에 남고 저장소에
#           커밋하면 안 되는 물건이 하나 늘며, 앞단을 bastion으로 쓰면 22번을 여는 데다 앞단이
#           Spot이라 재기동마다 주소가 바뀐다.
#
# **문서 하나를 두 역할이 같이 쓴다.** 필요한 액션 집합이 세션 종류와 무관하게 같아서다 —
# 발생기의 포트 포워딩(#208)과 앱·브로커의 셸(#165)은 같은 `ssmmessages` 채널 위에서 돈다.
# 두 벌로 적으면 한쪽만 고쳐지고, 그 차이는 "세션이 안 열린다"로만 보인다.
# **어느 인스턴스에 무엇으로 들어갈 수 있는지는 여기가 아니라 로컬 키 쪽 정책이 정한다**
# (../iam/terraform-agent-policy.json의 SsmStartPortForwardSession · SsmStartShellSession).
#
# NOTE: **관리형 정책 `AmazonSSMManagedInstanceCore`를 붙이지 않고 같은 내용을 인라인으로
#       적는다.** ../iam/terraform-agent-policy.json에 `iam:AttachRolePolicy`가 없어서다
#       (`iam:PutRolePolicy`만 있다). 권한을 넓히는 대신 필요한 액션만 옮겨 적는 쪽이
#       "이름 접두사가 곧 권한 경계다" 규약과도 맞는다 — 관리형 정책은 그 경계 밖이다.
#
# NOTE: **VPC 인터페이스 엔드포인트를 만들지 않는다.** SSM 엔드포인트 3종을 만들면 시간당
#       과금이 붙는다(ADR-021 · network.tf). 세션은 앞단 NAT을 타고 나가므로 **월 비용이
#       0원이고, 앞단이 꺼져 있으면 세션도 안 열린다** — 그게 정상이다.
data "aws_iam_policy_document" "instance_ssm_session" {
  # 에이전트가 자기 등록 정보를 갱신하고 세션 채널을 여는 데 필요한 최소 집합이다.
  # 이 액션들은 **리소스 수준 권한을 지원하지 않아** `Resource`가 `*`여야 한다
  # (`SsmDescribeParameters`와 같은 사정 — 좁히면 항상 거부된다).
  statement {
    sid = "SsmAgentRegistration"
    actions = [
      "ssm:UpdateInstanceInformation",
      "ssmmessages:CreateControlChannel",
      "ssmmessages:CreateDataChannel",
      "ssmmessages:OpenControlChannel",
      "ssmmessages:OpenDataChannel",
    ]
    resources = ["*"]
  }

  # NOTE: `ec2messages:*`를 넣지 않았다. 그쪽은 Session Manager 이전 세대(SSM Agent가
  #       롱폴링으로 명령을 받던 경로)가 쓰는 것이고, **포트 포워딩도 셸도 `ssmmessages`만
  #       쓴다.** `ssm:SendCommand` 계열도 없다 — 이 역할로 명령을 밀어 넣을 수 있게 되면
  #       "인스턴스는 스크립트로만 뜬다"는 전제가 사람 손에 열린다. 사람이 들어가는 통로는
  #       대화형 셸 하나면 된다.
  #
  # NOTE: 세션 로그를 S3·CloudWatch로 남기는 권한(`s3:PutObject`·`logs:*`)도 없다. 1인
  #       프로젝트라 감사 대상이 없고, 필요해지면 별도 Issue다(#165 범위 제외).
}

# 앱·브로커 인스턴스에 셸로 들어가는 수단이다(#165). 두 인스턴스가 같은 프로파일을 쓰므로
# (app.tf · broker.tf) 이 한 줄이 양쪽에 같이 걸린다.
resource "aws_iam_role_policy" "app_instance_ssm_session" {
  name   = "${local.project}-ssm-session"
  role   = aws_iam_role.app_instance.id
  policy = data.aws_iam_policy_document.instance_ssm_session.json
}

# ---- 부하 발생기 전용 역할 (#208) ----
#
# BUSINESS: **앱 인스턴스 프로파일을 재사용하지 않는다.** 발생기는 ECR pull도 SSM Parameter
#           Store 읽기도 필요 없어서, 앱 프로파일을 쓰면 **안 쓰는 권한 두 개를 들고 도는**
#           인스턴스가 된다. 세션 권한 자체는 #165 이후 양쪽에 다 붙어 있다.
#
# NOTE: **"발생기는 포트 포워딩, 앱·브로커는 셸"이라는 구분은 더 이상 없다**(#301).
#       세션 문서는 인스턴스 태그 조건으로 좁힐 수 없어서 — `ssm:resourceTag/*`는 문서
#       리소스를 평가할 때 채워지지 않는다 — 조건 없는 Statement로 뺐고, 그 순간 둘 다
#       양쪽에서 쓸 수 있게 됐다. 실측과 근거는 ../iam/README.md "세션 문서는 별도 Statement다".
#
# 신뢰 정책은 앱 쪽과 같다 — EC2가 맡는 역할이라는 점은 다르지 않다.
resource "aws_iam_role" "loadgen_instance" {
  name               = "${local.project}-loadgen-instance"
  description        = "nGrinder load generators: compose files from S3 and SSM Session Manager (#208)."
  assume_role_policy = data.aws_iam_policy_document.app_instance_trust.json

  tags = {
    Issue = "208"
  }
}

# 배치 파일을 받고 부팅 기록을 올리는 수단이다. 앱 인스턴스와 **같은 정책 문서**를 쓴다 —
# 대상 버킷도 액션도 같고, `DeleteObject`를 주지 않는 이유도 같다(위 `ReadWriteStateObjects`).
resource "aws_iam_role_policy" "loadgen_instance_state" {
  name   = "${local.project}-state-access"
  role   = aws_iam_role.loadgen_instance.id
  policy = data.aws_iam_policy_document.app_instance_state.json
}

# ---- SSM Session Manager — 발생기 쪽 부착 (#208) ----
#
# BUSINESS: **Controller 웹 콘솔에 닿는 유일한 경로다.** 앞단 Nginx에 경로를 얹는 대안은
#           앞단의 80 포트가 `0.0.0.0/0`이라(network.tf) 기본 계정(admin/admin)의 콘솔을
#           그대로 인터넷에 여는 일이 된다. 포트 포워딩은 **앞단 설정을 한 줄도 건드리지
#           않고**, 발생기를 내리면 그대로 사라진다(#208 가역성 조건).
#
# 정책 문서는 앱 쪽과 **같은 것**을 쓴다(위 `instance_ssm_session`). 발생기가 포트 포워딩만
# 하고 앱이 셸을 여는 차이는 인스턴스 권한이 아니라 로컬 키 쪽 정책이 만든다.
resource "aws_iam_role_policy" "loadgen_instance_ssm_session" {
  name   = "${local.project}-ssm-session"
  role   = aws_iam_role.loadgen_instance.id
  policy = data.aws_iam_policy_document.instance_ssm_session.json
}

resource "aws_iam_instance_profile" "loadgen_instance" {
  name = "${local.project}-loadgen-instance"
  role = aws_iam_role.loadgen_instance.name

  tags = {
    Issue = "208"
  }
}

# ---- 관측 인스턴스 전용 역할 (#414) ----
#
# BUSINESS: **발생기 프로파일을 재사용하지 않는다.** 필요한 것은 같다(배치 파일 읽기 · 부팅 기록 쓰기 ·
#           SSM 세션)지만, 역할 설명이 "nGrinder 발생기"인 프로파일을 관측이 붙이면 나중에 한쪽의
#           권한을 줄일 때 다른 쪽이 같이 깨진다. 정책 문서는 둘 다 같은 것을 쓴다 — 두 벌로 적으면
#           한쪽만 고쳐진다(`instance_ssm_session` 주석).
resource "aws_iam_role" "obs_instance" {
  name               = "${local.project}-obs-instance"
  description        = "Observability instance: compose files from S3 and SSM Session Manager (#414)."
  assume_role_policy = data.aws_iam_policy_document.app_instance_trust.json

  tags = {
    Issue = "414"
  }
}

resource "aws_iam_role_policy" "obs_instance_state" {
  name   = "${local.project}-state-access"
  role   = aws_iam_role.obs_instance.id
  policy = data.aws_iam_policy_document.app_instance_state.json
}

# Grafana 콘솔에 닿는 유일한 경로다(SSM 포트 포워딩). 앞단 Nginx에 경로를 얹지 않는다.
resource "aws_iam_role_policy" "obs_instance_ssm_session" {
  name   = "${local.project}-ssm-session"
  role   = aws_iam_role.obs_instance.id
  policy = data.aws_iam_policy_document.instance_ssm_session.json
}

resource "aws_iam_instance_profile" "obs_instance" {
  name = "${local.project}-obs-instance"
  role = aws_iam_role.obs_instance.name

  tags = {
    Issue = "414"
  }
}

# ---- 앞단 전용 역할 — 회수 기록만 (#167) ----
#
# BUSINESS: **앞단 회수를 관측하는 경로가 이것뿐이다.** 앞단은 상태가 없어 올릴 것이 없고,
#           남기는 것은 `interruptions/`의 회수 기록 한 줄이다(ARCHITECTURE.md 7절 재판정 조건 ①).
#           사후 조회(`describe-spot-instance-requests`)는 대안이 못 된다 — **요청이 닫히고 4시간
#           뒤 AWS가 지운다.** 사람이 그 안에 조회하지 않으면 회수가 있었다는 사실 자체가 사라진다.
#
# BUSINESS: **앱 프로파일을 재사용하지 않는다.** 앞단은 이 프로젝트에서 Public IPv4를 가진 유일한
#           인스턴스라(edge.tf), 여기가 뚫리면 앱 역할의 버킷 읽기·SSM 비밀값·ECR이 같이 열린다.
#           그래서 권한을 **`interruptions/` 아래 쓰기와 감시 스크립트 한 파일 읽기**로 좁힌다 —
#           목록도 다른 키 읽기도 없어, 이 자격증명으로는 수집 원본 한 바이트도 못 본다.
resource "aws_iam_role" "edge_instance" {
  name               = "${local.project}-edge-instance"
  description        = "Edge instance: write-only Spot interruption records to the state bucket (#167)."
  assume_role_policy = data.aws_iam_policy_document.app_instance_trust.json

  tags = {
    Issue = "167"
  }
}

data "aws_iam_policy_document" "edge_instance_interruptions" {
  statement {
    sid       = "WriteInterruptionRecords"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.state.arn}/interruptions/*"]
  }

  # 부팅이 감시 스크립트를 받는 수단이다(edge.tf가 user_data에 싣지 않는 이유는 거기 있다).
  # `deploy/*`로 열지 않는다 — 앱 compose 파일도 거기 있고, 앞단이 읽을 이유가 없다.
  statement {
    sid       = "ReadWatchScript"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.state.arn}/${aws_s3_object.app_watch_script.key}"]
  }
}

resource "aws_iam_role_policy" "edge_instance_interruptions" {
  name   = "${local.project}-interruption-record"
  role   = aws_iam_role.edge_instance.id
  policy = data.aws_iam_policy_document.edge_instance_interruptions.json
}

resource "aws_iam_instance_profile" "edge_instance" {
  name = "${local.project}-edge-instance"
  role = aws_iam_role.edge_instance.name

  tags = {
    Issue = "167"
  }
}
