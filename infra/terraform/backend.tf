# Terraform state의 보관 위치 정의(#148). 리소스를 만들지 않고 state가 어디 있는지만 정한다.
#
# 상위(호출자): terraform init — 모든 terraform 명령이 이 블록을 먼저 읽는다
# 하위(협력 모듈): 없음. 백엔드는 프로바이더보다 앞서 평가되므로 versions.tf와 무관하게 동작한다
# 워크플로우 단계: [state 위치 확정] -> 프로바이더 초기화(versions.tf) -> plan/apply
#
# 로컬 state를 버리고 S3로 옮긴 이유는 ADR-022(_docs/decisions/ADR-022-terraform-state-backend.md).
# 요약하면, 이 스택에 과금되는 EC2·EBS가 들어온 뒤로는 state 파일 하나가 사라지면
# Terraform이 리소스를 인식하지 못해 destroy가 막히고 과금이 남는다(K-5).
#
# 버킷은 Terraform이 만들지 않는다 — 자기 state를 담을 곳을 자기가 만들 수는 없다(닭-달걀).
# AWS CLI로 먼저 만들었고 생성·원복 명령은 README.md "state" 절에 있다.
#
# 이름에 계정 ID를 넣지 않은 이유: 백엔드 블록은 변수도 data 소스도 못 쓰므로 값이 그대로
# 커밋된다. ADR-014가 계정 ID를 저장소에 두지 않기로 했으므로, 전역 유일성은 임의 접미사로
# 확보한다. 접두사 `cbnu-frontier-`는 infra/iam/terraform-agent-policy.json의
# S3StateBucket Statement가 Resource를 그 범위로 좁혀 놔서 반드시 지켜야 한다(#146).

terraform {
  backend "s3" {
    bucket = "cbnu-frontier-tfstate-69e9f54b"
    key    = "infra/terraform.tfstate"
    region = "ap-northeast-2"

    encrypt = true

    # S3 네이티브 lock. DynamoDB 락 테이블을 만들지 않는 이유는 1인 프로젝트라
    # 동시 실행이 없고, 리소스를 하나 더 늘리면 그만큼 원복 대상이 늘기 때문이다.
    use_lockfile = true
  }
}
