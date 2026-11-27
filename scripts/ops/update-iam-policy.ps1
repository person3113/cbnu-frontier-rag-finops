<#
이 스크립트는 저장소의 `infra/iam/terraform-agent-policy.json`을 IAM 관리형 정책의
**새 기본 버전**으로 올린다. 콘솔에 사람이 붙여넣던 절차를 대신한다(#297).

상위(호출자): 사람 또는 에이전트 — 정책 JSON을 고친 PR을 머지한 직후
하위(협력 모듈): aws-cli(iam), infra/iam/terraform-agent-policy.json(원본)
워크플로우 단계: 정책 JSON 수정 -> [콘솔 정책 갱신] -> terraform apply · 새 권한을 쓰는 명령

BUSINESS: **콘솔에 있는 것이 진짜고 저장소 JSON은 사본이다.** 사본만 고치고 끝내면
          "머지는 됐는데 그 기능만 AccessDeniedException"인 구간이 생기고, 그 구간은
          권한 문제로 보이지 않는다 — #208 · #233 · #165에서 세 번 반복됐다.

NOTE: **이 스크립트가 도는 것 자체가 권한 상승 경로다**(`IamSelfPolicyUpdate`). 자기
      정책을 다시 쓸 수 있는 키는 사실상 관리자와 같고, IAM에는 정책 본문을 제한하는
      조건 키가 없어 좁힐 방법이 없다. 받아들인 근거와 되돌리는 방법은
      `infra/iam/README.md`의 "남은 위험" 절에 있다.

WARNING: **최초 1회는 이 스크립트로 못 한다.** `IamSelfPolicyUpdate` Statement 자체가
         콘솔에 올라가 있어야 이 스크립트가 인가되기 때문이다. 그 한 번은 사람이
         콘솔에서 붙여넣는다(같은 README의 "정책 갱신 절차").
#>

[CmdletBinding()]
param(
    # 갱신 대상 관리형 정책 이름. `IamSelfPolicyUpdate`의 Resource가 이 이름 하나로 좁혀져 있다.
    [string]$PolicyName = "cbnu-frontier-terraform",

    # 올릴 JSON. 비워 두면 저장소의 원본을 쓴다.
    #
    # NOTE: 기본값을 여기서 `$PSScriptRoot`로 만들지 않는다. Windows PowerShell 5.1이
    #       `-File`로 부를 때 param 블록에서는 그 변수가 아직 비어 있어 Join-Path가 죽는다.
    #       본문에서 채운다.
    [string]$PolicyFile = "",

    # 올리지 않고 무엇이 바뀌는지만 본다.
    [switch]$WhatIfOnly
)

$ErrorActionPreference = "Stop"

if (-not $PolicyFile) { $PolicyFile = Join-Path $PSScriptRoot "..\..\infra\iam\terraform-agent-policy.json" }
$policyPath = (Resolve-Path $PolicyFile).Path
$accountId = (& aws sts get-caller-identity --query Account --output text)
if ($LASTEXITCODE -ne 0) { throw "AWS 자격증명을 읽지 못했다. aws configure를 확인한다." }
$policyArn = "arn:aws:iam::${accountId}:policy/$PolicyName"

# 올리기 전에 JSON이 유효한지 본다. IAM은 깨진 JSON을 MalformedPolicyDocument로 거부하는데,
# 그 메시지만으로는 어디가 깨졌는지 안 보인다.
$raw = Get-Content $policyPath -Raw
try { $parsed = $raw | ConvertFrom-Json }
catch { throw "정책 JSON이 깨졌다: $policyPath`n$_" }

# ---- 프리플라이트 (#299) ----
#
# BUSINESS: **둘 다 콘솔에서야 알게 되면 늦는다.** 자수 초과는 저장 버튼을 눌러야 나오고
#           (#299에서 실제로 그랬다), 와일드카드가 금지 액션을 삼킨 것은 **아무 오류도 내지
#           않는다** — 조용히 권한이 넓어진 채로 올라간다. 올리기 전에 여기서 막는다.

# 관리형 정책은 **공백을 제외하고 6,144자**가 상한이다. Statement를 더하다 보면 넘고,
# 넘으면 압축하거나 정책을 쪼개야 한다(ADR-029).
$IamPolicyCharLimit = 6144
$chars = ($raw -replace '\s', '').Length
if ($chars -gt $IamPolicyCharLimit) {
    throw "정책이 상한을 넘었다: $chars / $IamPolicyCharLimit 자 (공백 제외, $($chars - $IamPolicyCharLimit)자 초과). ADR-029 참고."
}
Write-Host "자수: $chars / $IamPolicyCharLimit (여유 $($IamPolicyCharLimit - $chars))"

# `infra/iam/README.md`의 "일부러 뺀 것" 표에 있는 액션들이다. **와일드카드에 삼켜지지
# 않았는지**를 본다 — 예컨대 `ecr:PutImage*`로 줄이면 `ecr:PutImage`(이미지 push)가 같이
# 열리고, 그러면 "이미지 내용은 CI만 건드린다"는 전제가 소리 없이 무너진다.
$forbidden = @(
    "ec2:CreateNatGateway", "ec2:DeleteNatGateway", "ec2:AllocateAddress", "ec2:AssociateAddress",
    "ec2:CreateSnapshot", "ec2:CreateImage", "ec2:CopySnapshot",
    "ec2:PurchaseScheduledInstances", "ec2:ModifyReservedInstances", "ec2:PurchaseReservedInstancesOffering",
    "ec2:CreateKeyPair", "ec2:ImportKeyPair",
    "ecr:PutImage", "ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload",
    "ecr:BatchDeleteImage", "ecr:SetRepositoryPolicy", "ecr:DeleteRepositoryPolicy",
    "ecr:PutReplicationConfiguration", "ecr:GetAuthorizationToken",
    "iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:CreateUser", "iam:AttachUserPolicy",
    "iam:PutUserPolicy", "iam:CreateAccessKey", "iam:CreateOpenIDConnectProvider", "iam:CreatePolicy",
    "iam:SetDefaultPolicyVersion",
    "ssm:SendCommand", "ssm:StartAutomationExecution",
    "s3:BypassGovernanceRetention"
)
$granted = @(); $parsed.Statement | ForEach-Object { $granted += @($_.Action) }
$hits = foreach ($f in $forbidden) { foreach ($g in $granted) { if ($f -like $g) { "$f  <-  $g" } } }
if ($hits) { throw "일부러 뺀 액션이 매치된다. 와일드카드를 좁힌다:`n" + ($hits -join "`n") }
Write-Host "금지 액션 $($forbidden.Count)개 중 매치 0개."

Write-Host "대상: $policyArn"
Write-Host "원본: $policyPath"

# ---- 지금 올라가 있는 것과 비교 ----
#
# 같은 내용을 또 올리면 버전만 하나 늘고 아무것도 안 바뀐다. 버전 상한이 5개라 그 낭비가
# 곧 "오래된 버전을 지워야 하는" 상태로 이어진다.
$current = & aws iam get-policy --policy-arn $policyArn --query 'Policy.DefaultVersionId' --output text
if ($LASTEXITCODE -ne 0) { throw "정책을 읽지 못했다. IamSelfPolicyUpdate가 콘솔에 올라가 있는지 확인한다 (infra/iam/README.md)." }

$currentDoc = & aws iam get-policy-version --policy-arn $policyArn --version-id $current --query 'PolicyVersion.Document' --output json
$currentNorm = ($currentDoc | ConvertFrom-Json | ConvertTo-Json -Depth 20 -Compress)
$newNorm = (Get-Content $policyPath -Raw | ConvertFrom-Json | ConvertTo-Json -Depth 20 -Compress)

$currentSids = ($currentDoc | ConvertFrom-Json).Statement.Sid
$newSids = (Get-Content $policyPath -Raw | ConvertFrom-Json).Statement.Sid
$added = $newSids | Where-Object { $_ -notin $currentSids }
$removed = $currentSids | Where-Object { $_ -notin $newSids }

if ($currentNorm -eq $newNorm) {
    Write-Host "이미 같은 내용이다 (기본 버전 $current). 올리지 않는다." -ForegroundColor Green
    return
}

if ($added) { Write-Host "추가되는 Sid: $($added -join ', ')" -ForegroundColor Yellow }
if ($removed) { Write-Host "없어지는 Sid: $($removed -join ', ')" -ForegroundColor Yellow }
if (-not $added -and -not $removed) { Write-Host "Sid 목록은 같고 내용만 바뀐다." -ForegroundColor Yellow }

if ($WhatIfOnly) { Write-Host "-WhatIfOnly라 여기서 멈춘다."; return }

# ---- 버전 자리 비우기 ----
#
# NOTE: 관리형 정책은 **버전을 5개까지만** 들고 있을 수 있고, 꽉 차면 CreatePolicyVersion이
#       LimitExceeded로 거부된다. 기본 버전은 지울 수 없으므로 **가장 오래된 비기본 버전**만
#       지운다. 되돌릴 자리를 남기려고 한도에 닿았을 때만 지운다 — 매번 지우면 원복 대상이
#       직전 하나로 줄어든다.
$versions = & aws iam list-policy-versions --policy-arn $policyArn --query 'Versions[].{Id:VersionId,Default:IsDefaultVersion,Created:CreateDate}' --output json | ConvertFrom-Json
if ($versions.Count -ge 5) {
    $oldest = $versions | Where-Object { -not $_.Default } | Sort-Object Created | Select-Object -First 1
    Write-Host "버전이 5개라 가장 오래된 비기본 버전($($oldest.Id))을 지운다."
    & aws iam delete-policy-version --policy-arn $policyArn --version-id $oldest.Id
    if ($LASTEXITCODE -ne 0) { throw "오래된 버전을 지우지 못했다." }
}

# ---- 새 기본 버전으로 올린다 ----
#
# NOTE: `--policy-document file://`로 파일을 그대로 넘긴다. 문자열로 넘기면 PowerShell의
#       따옴표 처리가 JSON을 건드려 IAM이 Invalid JSON으로 거부한다
#       (collect-aws-cost.ps1이 Cost Explorer 필터에서 같은 이유로 파일을 쓴다).
& aws iam create-policy-version --policy-arn $policyArn --policy-document "file://$policyPath" --set-as-default | Out-Null
if ($LASTEXITCODE -ne 0) { throw "새 버전을 만들지 못했다." }

$new = & aws iam get-policy --policy-arn $policyArn --query 'Policy.DefaultVersionId' --output text
Write-Host "기본 버전이 $current -> $new 로 바뀌었다." -ForegroundColor Green

# NOTE: 원복은 콘솔에서 한다 — `iam:SetDefaultPolicyVersion`을 일부러 안 받았다. 되돌리는
#       일은 "방금 올린 것이 잘못됐다"를 사람이 판단한 뒤의 행동이라, 그 판단을 건너뛸 수
#       있는 권한을 키에 두지 않는다. IAM -> Policies -> $PolicyName -> Policy versions 탭에서
#       $current 를 default로 되돌리면 끝이다.
Write-Host "되돌리려면 콘솔의 Policy versions 탭에서 $current 를 default로 바꾼다."
