<#
이 스크립트는 스냅샷·복원 두 스크립트가 공유하는 값 해석기다. 자체적으로는 아무것도 하지 않는다.

상위(호출자): scripts/ops/snapshot-state.ps1, scripts/ops/restore-state.ps1 (dot-source) ·
              회차 스크립트 run-*-round.ps1 · run-ai-capacity.ps1(버킷 · 원본 날짜 접두사)
하위(협력 모듈): terraform output(버킷 이름), apps/ai app/config.py(임베딩 모델·리비전), docker
워크플로우 단계: (스냅샷·복원 양쪽의 첫 단계) [버킷·버전 경로 확정] -> 업로드 또는 다운로드

NOTE: 버킷 이름도 임베딩 버전도 여기에 상수로 적지 않는다. 버킷은 terraform이, 임베딩 버전은
      `apps/ai/app/config.py`가 원본이다. 값을 복사해 두면 한쪽이 바뀔 때 스냅샷이 조용히
      다른 경로에 쌓이고, 그건 복원할 때가 되어서야 드러난다.
#>

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path

function Invoke-Native {
    <#
    .SYNOPSIS
    외부 명령을 실행하고 종료 코드가 0이 아니면 즉시 멈춘다.

    .DESCRIPTION
    NOTE: PowerShell은 네이티브 명령이 실패해도 $ErrorActionPreference="Stop"에 걸리지 않는다.
          aws나 docker가 실패한 걸 못 보고 다음 단계로 넘어가면, 복원 스크립트가 "받은 게
          없는데 다 됐다"고 말하게 된다.
    #>
    param(
        [Parameter(Mandatory = $true)][string]$Command,
        [Parameter(Mandatory = $true)][string[]]$Arguments
    )

    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "$Command $($Arguments -join ' ') 가 종료 코드 $LASTEXITCODE 로 실패했다."
    }
}

function Test-NativeSucceeds {
    <#
    .SYNOPSIS
    외부 명령을 조용히 실행하고 성공했는지(종료 코드 0) 여부만 돌려준다.

    .DESCRIPTION
    "있으면 쓰고 없으면 다른 길로 간다" 판정에 쓴다. 실패가 정상 분기인 자리이므로
    Invoke-Native와 달리 예외를 던지지 않는다.

    NOTE: Windows PowerShell 5.1은 $ErrorActionPreference='Stop'에서 네이티브 명령의
          stderr 한 줄을 종료 오류로 승격시킨다. 그래서 호출 동안만 Continue로 내린다 —
          이게 없으면 "객체가 없다"는 정상 응답에 스크립트가 죽는다. PowerShell 7에는
          없는 동작이라 pwsh로만 확인하면 안 잡힌다.
    #>
    param(
        [Parameter(Mandatory = $true)][string]$Command,
        [Parameter(Mandatory = $true)][string[]]$Arguments
    )

    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $Command @Arguments 2>&1 | Out-Null
        return $LASTEXITCODE -eq 0
    }
    finally {
        $ErrorActionPreference = $previous
    }
}

function Get-StateBucket {
    <#
    .SYNOPSIS
    상태 버킷 이름을 확정한다. 인자로 받은 값이 없으면 terraform output에서 읽는다.

    .DESCRIPTION
    계정 ID가 이름에 들어가 저장소에 적어 둘 수 없으므로(ADR-014) 매번 조회한다.
    #>
    param([string]$Bucket)

    if ($Bucket) { return $Bucket }

    $terraformDir = Join-Path $RepoRoot "infra\terraform"

    # Test-NativeSucceeds와 같은 이유로 호출 동안만 Continue로 내린다. terraform은 경고를
    # stderr로 내보내는데, 5.1은 그 한 줄을 종료 오류로 승격시킨다.
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $resolved = (& terraform -chdir="$terraformDir" output -raw state_bucket_name 2>$null)
    }
    finally {
        $ErrorActionPreference = $previous
    }

    if ($LASTEXITCODE -ne 0 -or -not $resolved) {
        throw "버킷 이름을 terraform output에서 읽지 못했다. 자격증명을 확인하거나 -Bucket 으로 직접 준다."
    }
    return $resolved.Trim()
}

function Get-FreeRawStamp {
    <#
    .SYNOPSIS
    회차 원본 이름의 날짜 접두사를 고른다 — 오늘 `yyMMdd`가 비어 있으면 그것, 아니면 `yyMMdd-2`, `-3` ...

    .DESCRIPTION
    BUSINESS: 회차 원본은 `<접두사>-<종류>-<회차키>`라서 같은 날 같은 회차키를 다시 돌면 앞 회차의
              커밋된 원본을 덮어쓴다(#361 — #357이 #355 원본을 덮었다). 회차 시작 전에 한 번 골라
              한 실행의 산출물 전부(파이썬 스크립트 원본 · `<접두사>-ai-capacity-<label>/`)에 같은
              값을 넘긴다. 시작할 때 고르므로 자정을 넘겨도 한 실행의 이름이 갈리지 않는다.

    NOTE: `<접두사>-` 바로 뒤가 숫자인 이름은 세지 않는다. 그렇지 않으면 `260925`를 검사할 때
          `260925-2-...`까지 걸려 접미사가 계속 올라간다. 회차키 뒤 경계를 `.` · `-`로만 봐서
          `cache-s50-vu75`가 `cache-s50-vu75-embstub`에도 걸리지만, 그건 접미사를 하나 더 붙일 뿐이다.

    Args:
        RoundKeys: 이번 실행이 쓸 회차키 전부.
        Label: ai-capacity 표본 폴더의 label.
        Date: 기준 날짜(`yyMMdd`). 비우면 오늘이다.
        RawDir: 원본 폴더. 비우면 `_docs/reports/raw`다.

    Returns:
        아무 원본과도 겹치지 않는 접두사 문자열.
    #>
    param(
        [Parameter(Mandatory = $true)][string[]]$RoundKeys,
        [Parameter(Mandatory = $true)][string]$Label,
        [string]$Date,
        [string]$RawDir
    )

    if (-not $Date) { $Date = Get-Date -Format "yyMMdd" }
    if (-not $RawDir) { $RawDir = Join-Path $RepoRoot "_docs\reports\raw" }

    for ($n = 1; ; $n++) {
        $stamp = if ($n -eq 1) { $Date } else { "$Date-$n" }
        if (Test-Path (Join-Path $RawDir "$stamp-ai-capacity-$Label")) { continue }

        $head = "^" + [regex]::Escape($stamp) + "-[a-z].*-"
        $taken = Get-ChildItem -Path $RawDir -File -Filter "$stamp-*" -ErrorAction SilentlyContinue |
            Where-Object {
                $name = $_.Name
                @($RoundKeys | Where-Object { $name -match ($head + [regex]::Escape($_) + "[.-]") }).Count -gt 0
            } |
            Select-Object -First 1
        if (-not $taken) { return $stamp }
    }
}

function Get-VectorPrefix {
    <#
    .SYNOPSIS
    벡터 스냅샷이 놓일 S3 접두사를 만든다 — `rag/<모델>@<리비전>/<chunkerVersion>`.

    .DESCRIPTION
    BUSINESS: 경로에 버전을 박는 것이 ADR-014의 버전 가드다. 모델이나 리비전이 바뀌면 키가
              달라져 복원이 스냅샷을 못 찾고, 그때는 되살리지 않고 원본에서 재생성한다.
              낡은 벡터를 조용히 되살리는 쪽이 지우는 쪽보다 위험하기 때문이다.

    Args:
        ChunkerVersion: 청킹 규칙 버전. 청킹은 #26에서 들어오므로 그때까지는 호출자 기본값이다.
        EmbeddingModel: 모델 이름. 비우면 apps/ai 설정에서 읽는다.
        EmbeddingRevision: 모델 리비전. 비우면 apps/ai 설정에서 읽는다.

    Returns:
        슬래시로 끝나지 않는 S3 접두사 문자열.
    #>
    param(
        [Parameter(Mandatory = $true)][string]$ChunkerVersion,
        [string]$EmbeddingModel,
        [string]$EmbeddingRevision
    )

    if (-not $EmbeddingModel -or -not $EmbeddingRevision) {
        $resolved = Get-EmbeddingIdentity
        if (-not $EmbeddingModel) { $EmbeddingModel = $resolved.Model }
        if (-not $EmbeddingRevision) { $EmbeddingRevision = $resolved.Revision }
    }

    return "rag/$EmbeddingModel@$EmbeddingRevision/$ChunkerVersion"
}

function Get-EmbeddingIdentity {
    <#
    .SYNOPSIS
    현재 설정된 임베딩 모델과 리비전을 apps/ai 설정에서 읽어 온다.

    .DESCRIPTION
    NOTE: 값을 여기 복사하지 않고 파이썬을 한 번 띄운다. `app/config.py`가 .env까지 반영한
          최종값을 계산하므로, 문자열을 긁는 방식으로는 환경변수 오버라이드를 놓친다.
    #>
    $aiDir = Join-Path $RepoRoot "apps\ai"
    $python = Join-Path $aiDir ".venv\Scripts\python.exe"
    if (-not (Test-Path $python)) { $python = "python" }

    Push-Location $aiDir
    try {
        $lines = & $python -c "from app.config import get_settings; s = get_settings(); print(s.embedding_model); print(s.embedding_revision)"
        if ($LASTEXITCODE -ne 0 -or $lines.Count -lt 2) {
            throw "임베딩 설정을 읽지 못했다. apps/ai 가상환경을 만들거나 -EmbeddingModel · -EmbeddingRevision 으로 직접 준다."
        }
    }
    finally {
        Pop-Location
    }

    return [pscustomobject]@{ Model = $lines[0].Trim(); Revision = $lines[1].Trim() }
}

function Get-ContainersUsingVolume {
    <#
    .SYNOPSIS
    지정한 도커 볼륨을 물고 도는 실행 중 컨테이너 ID 목록을 돌려준다.

    .DESCRIPTION
    BUSINESS: Chroma는 SQLite와 HNSW 바이너리를 같이 쓴다. 도는 중에 tar로 묶으면 둘의 시점이
              어긋난 스냅샷이 만들어지고, **그 스냅샷은 복원할 때까지 멀쩡해 보인다.**
              그래서 스냅샷·복원 전에 잠깐 세운다.
    #>
    param([Parameter(Mandatory = $true)][string]$VolumeName)

    $ids = & docker ps --quiet --filter "volume=$VolumeName"
    if ($LASTEXITCODE -ne 0) { throw "docker ps 가 실패했다. Docker Desktop이 떠 있는지 확인한다." }
    return @($ids | Where-Object { $_ })
}

function Test-DockerVolumeExists {
    param([Parameter(Mandatory = $true)][string]$VolumeName)

    return Test-NativeSucceeds -Command "docker" -Arguments @("volume", "inspect", $VolumeName)
}
