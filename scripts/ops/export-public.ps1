<#
이 스크립트는 12월 제출용 공개 저장소의 내용물을 이 private 저장소에서 골라 로컬 폴더에 만든다.

상위(호출자): 사람 — `powershell -ExecutionPolicy Bypass -File scripts\ops\export-public.ps1`
하위(협력 모듈): git archive, tar, gitleaks 8.30.1(.gitleaks.toml), aws-cli(계정 ID 조회)
워크플로우 단계: (private 개발) -> [공개본 만들기 · 스캔] -> 사람이 확인 -> gh repo create --public --push
                 (이미 공개했으면) -> [-UpdateFrom 으로 공개 저장소 위에 새 커밋] -> git push

공개 범위는 `_docs/updatable/CONVENTIONS.md` 7절 표가 원본이다. 여기 `$PublicPaths`는 그 표를 옮긴 것이다.

- **private 히스토리를 가져가지 않는다.** 처음에는 커밋 하나짜리 새 저장소를 만든다. 히스토리를 걸러 옮기면
  커밋 메시지와 지운 파일의 옛 판본이 같이 나가는데, 그 안에 내부 문서 이름·면담 기록이 섞여 있다.
  활동 증빙으로서의 히스토리는 이 private 저장소에 그대로 남는다.
- **갱신은 공개 저장소 위에 커밋을 쌓는다**(`-UpdateFrom <공개 저장소 URL>`). 공개본을 새로 만들어
  다시 올리면 force push가 필요해서다. 공개 저장소를 clone해 그 `.git`만 가져오고 내용물은 새로 고른
  것으로 갈아끼우므로, private에서 지운 파일은 공개본에서도 지워진다.
- **AWS 계정 ID를 가린다.** 비밀값은 아니지만 측정 원본 로그 · IAM 문서 · 버킷 이름에 100곳 가까이
  박혀 있어, 공개 저장소에서 공격 표면을 넓힐 이유가 없다.
- 커밋된 내용(HEAD)만 내보낸다. 작업 트리의 미커밋 파일은 섞이지 않는다.

NOTE: push는 하지 않는다. 공개는 되돌릴 수 없어서(캐시·포크) 사람이 결과를 보고 직접 올린다.
#>

[CmdletBinding()]
param(
    # 공개본을 만들 폴더. 이미 있으면 지우고 다시 만든다.
    [string]$OutDir = (Join-Path ([System.IO.Path]::GetTempPath()) "frontier-public"),

    # 비우면 지금 자격증명의 계정 ID를 쓴다. 저장소에 적어 둘 수 없는 값이라 기본값을 두지 않는다.
    [string]$AccountId,

    [string]$Mask = "000000000000",

    # 이미 만든 공개 저장소 URL. 주면 그 히스토리 위에 새 커밋 하나를 쌓는다.
    [string]$UpdateFrom
)

$ErrorActionPreference = "Stop"
$repoRoot = (git -C $PSScriptRoot rev-parse --show-toplevel).Trim()

$PublicPaths = @(
    "apps", "infra", "scripts",
    "_docs/updatable/SPEC.md", "_docs/updatable/ARCHITECTURE.md",
    "_docs/updatable/contracts", "_docs/updatable/generated",
    "_docs/reports",
    ".github/workflows",
    ".gitignore", ".gitattributes", ".env.example", ".gitleaks.toml", "ruff.toml",
    # 결과보고서 hwpx 변환처럼 교과 행정용이라 _docs/admin과 같이 뺀다.
    ":(exclude)scripts/admin"
)

if (-not $AccountId) {
    $AccountId = (aws sts get-caller-identity --query Account --output text).Trim()
}
if ($AccountId -notmatch '^\d{12}$') { throw "계정 ID 형식이 아니다: '$AccountId'" }

if (Test-Path $OutDir) { Remove-Item -Recurse -Force $OutDir }
New-Item -ItemType Directory -Force $OutDir | Out-Null

$tarPath = Join-Path ([System.IO.Path]::GetTempPath()) "frontier-public.tar"
git -C $repoRoot archive --format=tar -o $tarPath HEAD -- @PublicPaths
if ($LASTEXITCODE -ne 0) { throw "git archive 실패" }
# PATH에 Git의 GNU tar가 먼저 있으면 `C:`를 원격 호스트로 읽는다. Windows 내장 tar를 쓴다.
& (Join-Path $env:SystemRoot "System32\tar.exe") -xf $tarPath -C $OutDir
if ($LASTEXITCODE -ne 0) { throw "tar 풀기 실패" }
Remove-Item $tarPath

# 내부 문서를 시작점으로 안내하는 README 대신 공개용 README를 둔다.
Copy-Item (Join-Path $PSScriptRoot "public-README.md") (Join-Path $OutDir "README.md")
Remove-Item (Join-Path $OutDir "scripts/ops/public-README.md")

# 바이트를 Latin-1로 1:1 대응시켜 바꾼다. 인코딩을 해석하면 BOM · 줄바꿈 · 깨진 바이트가 바뀐다.
$latin1 = [System.Text.Encoding]::GetEncoding(28591)
$masked = 0
Get-ChildItem -Recurse -File $OutDir | ForEach-Object {
    $bytes = [System.IO.File]::ReadAllBytes($_.FullName)
    $text = $latin1.GetString($bytes)
    if ($text.Contains($AccountId)) {
        [System.IO.File]::WriteAllBytes($_.FullName, $latin1.GetBytes($text.Replace($AccountId, $Mask)))
        $masked++
    }
}
Write-Host "계정 ID를 가린 파일: $masked"

$left = Get-ChildItem -Recurse -File $OutDir | Select-String -SimpleMatch $AccountId -List
if ($left) { throw "계정 ID가 남았다: $($left.Path -join ', ')" }

$privateHead = (git -C $repoRoot rev-parse --short HEAD).Trim()
if ($UpdateFrom) {
    $clone = Join-Path ([System.IO.Path]::GetTempPath()) "frontier-public-clone"
    if (Test-Path $clone) { Remove-Item -Recurse -Force $clone }
    git clone -q --no-checkout $UpdateFrom $clone
    if ($LASTEXITCODE -ne 0) { throw "공개 저장소 clone 실패: $UpdateFrom" }
    Move-Item (Join-Path $clone ".git") (Join-Path $OutDir ".git")
    Remove-Item -Recurse -Force $clone
    git -C $OutDir add -A
    if (-not (git -C $OutDir status --porcelain)) {
        Write-Host "공개본에 바뀐 것이 없다. 커밋하지 않는다."
        return
    }
    git -C $OutDir commit -q -m "공개본 갱신 — private $privateHead 기준" -m "CONVENTIONS.md 7절 공개 범위만 다시 골랐다."
}
else {
    git -C $OutDir init -q -b main
    git -C $OutDir add -A
    git -C $OutDir commit -q -m "공개본 — 개신프론티어 RAG 추천 서비스 병목 분석 · FinOps" -m "private 저장소 $privateHead 에서 CONVENTIONS.md 7절 공개 범위만 골랐다."
}
if ($LASTEXITCODE -ne 0) { throw "공개본 커밋 실패" }

# 파일 그대로와 커밋 둘 다 본다. --redact를 떼지 않는다(CONVENTIONS.md 7절).
$config = Join-Path $repoRoot ".gitleaks.toml"
gitleaks dir $OutDir --config $config --redact --no-banner
if ($LASTEXITCODE -ne 0) { throw "gitleaks dir 탐지 — 공개하지 않는다" }
gitleaks git $OutDir --config $config --redact --no-banner
if ($LASTEXITCODE -ne 0) { throw "gitleaks git 탐지 — 공개하지 않는다" }

$count = (git -C $OutDir ls-files | Measure-Object).Count
Write-Host ""
$commits = (git -C $OutDir rev-list --count HEAD).Trim()
Write-Host "공개본 준비 끝: $OutDir (파일 $count 개, 커밋 $commits 개)"
Write-Host "확인한 뒤 올린다:"
if ($UpdateFrom) {
    Write-Host "  git -C `"$OutDir`" push origin main"
}
else {
    Write-Host "  gh repo create <이름> --public --source `"$OutDir`" --push"
}
