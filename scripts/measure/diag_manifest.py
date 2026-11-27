"""
이 스크립트는 측정 계층에서 **진단·튜닝 회차의 입력을 실행 전에 고정하고, 회차마다 그 입력과
대조하며,
회차 상한을 장부로 지킵니다** (#458).

상위(호출자): `scripts/ops/run-queue-round.ps1 -Diag` · 사람(회차 묶음을 시작하기 전 `build` 한 번)
하위(협력 모듈): aws-cli(ECR 이미지 digest) · git · 저장소의 Terraform · compose · Dockerfile ·
시나리오 파일 ·
                 `round_snapshot.py`가 쓴 `config-<회차키>.json` · `ai-capacity-agent.sh`가 쓴
                 호스트 기록
워크플로우 단계: [build: manifest] -> 회차마다 [budget: 상한 확인] -> 기동 · 가드 ->
                 [budget --record] ->
                 nGrinder -> [check: manifest 대조] -> #459 · #460 · #406 · #461 리포트

BUSINESS: **같은 코드 · 데이터 · 관측 설정이었다는 근거는 실행 전에 있어야 한다**(계약 13절,
          ADR-044).
          #416 이후 A · C · D 비교는 한 manifest 아래에서만 이어 붙인다. 회차가 끝난 뒤 이미지
          #태그를
          보고 "같았을 것"이라고 쓰면 그건 근거가 아니라 사후 설명이다 — 계약 머리말과 같은 이유다.
          manifest는 한 번 쓰면 덮지 않는다. 코드 · 이미지 · 입력이 바뀌면 새 manifest를 만들고
          비교에 쓰는 기준 조건도 그 아래에서 다시 잰다.

BUSINESS: **회차 상한은 실패 · 반복을 포함한다**(#458 "전체 실행 상한"). 그래서
          장부(`diag-ledger.jsonl`)에는
          부하를 걸기 직전에 한 줄을 남기고, 끝났는지 실패했는지와 무관하게 센다.

NOTE: **비용 0원이다.** ECR 조회와 로컬 파일 해시뿐이다. `--skip-aws`면 digest를 비워 두는데,
      그 manifest로는 본회차를 돌리지 못한다(`check`가 digest 대조를 실패로 본다).

실행 방법 (저장소 루트에서):

    # 회차 묶음 시작 전 한 번 — 앱 커밋 SHA 태그와 적재할 청크 폴더를 고정한다
    apps/ai/.venv/Scripts/python.exe scripts/measure/diag_manifest.py build \\
        --out _docs/reports/raw/261103-diag-manifest-m1.json \\
        --image-tag <커밋 SHA> --chunk-dir <청크 폴더> --image-record <measurement-images.json>

    # 회차 상한 확인(러너가 부른다). --record면 장부에 한 줄을 더한다
    apps/ai/.venv/Scripts/python.exe scripts/measure/diag_manifest.py budget --issue 459 \\
        --round-key dx-blocking-t300-vu1000-obs1-imp0-r1

    # 회차 뒤 대조 — 실제 digest · JVM · 청크 · 적재 건수가 manifest와 같은가
    apps/ai/.venv/Scripts/python.exe scripts/measure/diag_manifest.py check \\
        --manifest <manifest> --config <config json> --host-dir <ai-capacity 폴더>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

_MEASURE_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _MEASURE_DIR.parents[1]
DEFAULT_LEDGER = _REPO_ROOT / "_docs" / "reports" / "raw" / "diag-ledger.jsonl"
QUERY_FILE = _MEASURE_DIR / "queries" / "load-queries.txt"
SCENARIO_FILE = _MEASURE_DIR / "ngrinder" / "recommendation-load.groovy"
RUNNER_FILE = _REPO_ROOT / "scripts" / "ops" / "run-queue-round.ps1"
AGENT_FILE = _MEASURE_DIR / "ai-capacity-agent.sh"
TERRAFORM_DIR = _REPO_ROOT / "infra" / "terraform"
COMPOSE_DIR = _REPO_ROOT / "infra" / "compose"
API_DOCKERFILE = _REPO_ROOT / "apps" / "api" / "Dockerfile"
API_APPLICATION_YML = _REPO_ROOT / "apps" / "api" / "src" / "main" / "resources" / "application.yml"

ECR_REPOSITORIES = {"api": "cbnu-frontier-api", "ai": "cbnu-frontier-ai"}
REGION = "ap-northeast-2"

# ---- 실행 상한 (#458 "전체 실행 상한") ----------------------------------------------------------
#
# BUSINESS: **최대치를 채우는 것이 목표가 아니다.** 상한은 실험 설계가 길어질 때 멈추는 자리다.
#           늘려야
#           하면 추가 실행 전에 근거를 들고 사용자에게 묻는다 — 이 표를 고치는 것 자체가 그
#           결정이다.
# NOTE: #502는 본회차 10 + 다리 2 + 예측과 어긋난 조건 재측정 2다(2026-11-24 논의).
ISSUE_ROUND_CAPS = {416: 4, 459: 8, 460: 10, 406: 6, 474: 17, 475: 4, 502: 14}
TOTAL_ROUND_CAP = 63
SMOKE_ROUND_CAP = 12
ROUND_MAX_SECONDS = 1200
ROUND_MAX_REQUESTS = 1_500_000
# 1600건/초 회차가 139만 건이라 누계를 그만큼 연다(#502 12회 + 재측정 2회 ≈ 1,720만 건).
TOTAL_MAX_REQUESTS = 32_000_000
STACK_WALL_CLOCK_HOURS = 45
SMOKE_MAX_SECONDS = 120
SMOKE_MAX_REQUESTS = 1_000
SMOKE_MAX_VUSERS = 10

# think time 수열의 최소값(평균 3,000 - 반폭 500, 계약 4절). 요청 상한은 이 값으로 계산한 **위쪽
# 경계**다 —
# 응답 시간이 0이어도 VUser 하나가 이보다 자주 요청할 수 없다.
THINK_MIN_MS = 2500


def max_requests(vusers: int, duration_sec: int, think_min_ms: int = THINK_MIN_MS) -> int:
    """이 프로파일이 낼 수 있는 요청 수의 위쪽 경계입니다 — 응답 시간 0을 가정합니다."""
    return vusers * duration_sec * 1000 // think_min_ms


def profile_problems(
    *, vusers: int, duration_sec: int, smoke: bool, arrival_rate: int | None = None
) -> list[str]:
    """회차 프로파일이 상한 안인지 봅니다. 비어 있으면 통과입니다.

    BUSINESS: **회차 중 요청 수를 세며 끊지 않고, 시작 전에 경계로 막는다.** 계약 4절
              프로파일(VUser 1,000 ·
              870초)의 경계는 348,000건이라 회차당 50만 건에 닿을 수 없다. 프로파일을 바꾸는 순간
              이 계산이
              먼저 실패한다 — 회차 도중 Controller를 끊는 경로는 원본이 반쪽이 된다.
    """
    problems = []
    seconds_cap, requests_cap = (
        (SMOKE_MAX_SECONDS, SMOKE_MAX_REQUESTS)
        if smoke
        else (ROUND_MAX_SECONDS, ROUND_MAX_REQUESTS)
    )
    if smoke and vusers > SMOKE_MAX_VUSERS:
        problems.append(f"스모크 VUser {vusers} > {SMOKE_MAX_VUSERS}")
    if duration_sec > seconds_cap:
        problems.append(f"회차 길이 {duration_sec}초 > {seconds_cap}초")
    if arrival_rate is not None:
        from arrival_profile import request_bound  # noqa: PLC0415

        try:
            bound = request_bound(arrival_rate, duration_sec)
        except ValueError as error:
            return problems + [str(error)]
    else:
        bound = max_requests(vusers, duration_sec)
    if bound > requests_cap:
        problems.append(f"요청 경계 {bound:,}건 > {requests_cap:,}건")
    return problems


# ---- 장부 ------------------------------------------------------------------------------------


def read_ledger(path: Path) -> list[dict]:
    """장부를 읽습니다. 없으면 빈 목록입니다."""
    if not path.exists():
        return []
    return [
        json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]


def budget_problems(entries: list[dict], *, issue: int, smoke: bool, round_key: str) -> list[str]:
    """한 회차를 더 걸어도 상한 안인지 봅니다. 비어 있으면 통과입니다."""
    problems = []
    if any(entry["roundKey"] == round_key and entry.get("smoke") == smoke for entry in entries):
        problems.append(f"장부에 같은 회차 키가 있다: {round_key} — 반복이면 `-r<N>`을 올린다")
    if smoke:
        used = sum(1 for entry in entries if entry.get("smoke"))
        if used + 1 > SMOKE_ROUND_CAP:
            problems.append(f"스모크 {used}회 사용 — 상한 {SMOKE_ROUND_CAP}회")
        return problems
    if issue not in ISSUE_ROUND_CAPS:
        problems.append(f"상한 표에 없는 이슈다: #{issue} (허용: {sorted(ISSUE_ROUND_CAPS)})")
        return problems
    rounds = [entry for entry in entries if not entry.get("smoke")]
    mine = sum(1 for entry in rounds if entry["issue"] == issue)
    if mine + 1 > ISSUE_ROUND_CAPS[issue]:
        problems.append(f"#{issue} {mine}회 사용 — 상한 {ISSUE_ROUND_CAPS[issue]}회")
    if len(rounds) + 1 > TOTAL_ROUND_CAP:
        problems.append(f"본회차 {len(rounds)}회 사용 — 총 상한 {TOTAL_ROUND_CAP}회")
    requests = sum(int(entry.get("maxRequests", 0)) for entry in rounds)
    if requests > TOTAL_MAX_REQUESTS:
        problems.append(f"요청 경계 누계 {requests:,}건 > {TOTAL_MAX_REQUESTS:,}건")
    return problems


def cmd_budget(args: argparse.Namespace) -> int:
    entries = read_ledger(args.ledger)
    problems = profile_problems(
        vusers=args.vusers,
        duration_sec=args.duration_sec,
        smoke=args.smoke,
        arrival_rate=args.arrival_rate,
    )
    problems += budget_problems(
        entries, issue=args.issue, smoke=args.smoke, round_key=args.round_key
    )
    rounds = [entry for entry in entries if not entry.get("smoke")]
    print(
        f"장부: 본회차 {len(rounds)}/{TOTAL_ROUND_CAP} · "
        f"#{args.issue} {sum(1 for e in rounds if e['issue'] == args.issue)}/"
        f"{ISSUE_ROUND_CAPS.get(args.issue, '?')} · "
        f"스모크 {len(entries) - len(rounds)}/{SMOKE_ROUND_CAP}"
    )
    if problems:
        for problem in problems:
            print(f"[멈춤] {problem}")
        return 3
    if args.record:
        entry = {
            "recordedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "issue": args.issue,
            "roundKey": args.round_key,
            "smoke": args.smoke,
            "stamp": args.stamp,
            "manifest": args.manifest,
            "maxRequests": (args.arrival_rate * args.duration_sec + 1)
            if args.arrival_rate
            else max_requests(args.vusers, args.duration_sec),
        }
        args.ledger.parent.mkdir(parents=True, exist_ok=True)
        with args.ledger.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        print(f"장부에 기록: {args.round_key}")
    else:
        print("상한 안이다 (기록하지 않음 — dry-run)")
    return 0


# ---- manifest --------------------------------------------------------------------------------


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def chunk_record(chunk_dir: Path) -> dict:
    """적재할 청크 파일의 해시와 줄 수입니다 — 줄 수가 실제 적재 건수의 기대값입니다.

    NOTE: 묶음 해시는 `sha256sum chunks/*.jsonl` 출력과 같은 모양(`<해시>  <이름>`)을 이름 순으로
          이은 것의
          해시다. 에이전트가 남기는 `<label>-ai-chunks.sha256`과 파일 단위로 대조할 수 있게 둘 다
          남긴다.
    """
    files = sorted(chunk_dir.glob("*.jsonl"))
    if not files:
        raise SystemExit(f"청크 파일이 없다: {chunk_dir}")
    per_file = {path.name: sha256_file(path) for path in files}
    lines = sum(
        sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())
        for path in files
    )
    combined = "".join(f"{digest}  {name}\n" for name, digest in per_file.items())
    return {
        "dir": str(chunk_dir),
        "files": per_file,
        "combinedSha256": hashlib.sha256(combined.encode("utf-8")).hexdigest(),
        "expectedDocuments": lines,
    }


def first_match(pattern: str, path: Path, default: str | None = None) -> str | None:
    """파일에서 첫 일치의 그룹 1을 돌려줍니다 — 정본 파일의 값을 manifest에 옮깁니다."""
    match = re.search(pattern, path.read_text(encoding="utf-8"), re.MULTILINE)
    return match.group(1) if match else default


def host_types() -> dict[str, str | None]:
    """역할별 인스턴스 타입입니다 — Terraform 파일이 정본입니다."""
    files = {
        "app": "app.tf",
        "ai": "ai.tf",
        "edge": "edge.tf",
        "loadgen": "loadgen.tf",
        "broker": "broker.tf",
        "obs": "obs.tf",
    }
    return {
        role: first_match(r'^\s*instance_type\s*=\s*"([^"]+)"', TERRAFORM_DIR / name)
        for role, name in files.items()
    }


def runner_knob(name: str) -> str | None:
    """러너가 컨테이너로 넘기는 공통 노브 값입니다(`run-queue-round.ps1`의 `$common`)."""
    return first_match(rf'"{name}=([^"]+)"', RUNNER_FILE)


def stats_interval() -> int | None:
    """에이전트 `stats_loop`의 표본 간격(초)입니다 — 다른 `sleep`과 섞이지 않게 함수 안만 봅니다."""
    match = re.search(
        r"stats_loop\(\) \{.*?\n\s*sleep (\d+)", AGENT_FILE.read_text(encoding="utf-8"), re.DOTALL
    )
    return int(match.group(1)) if match else None


def ecr_digest(repository: str, tag: str) -> str | None:
    """ECR에서 태그의 digest를 읽습니다. 없으면 `None`입니다."""
    result = subprocess.run(
        [
            "aws",
            "ecr",
            "describe-images",
            "--region",
            REGION,
            "--repository-name",
            repository,
            "--image-ids",
            f"imageTag={tag}",
            "--query",
            "imageDetails[0].imageDigest",
            "--output",
            "text",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    digest = result.stdout.strip()
    return digest if result.returncode == 0 and digest.startswith("sha256:") else None


def package_record(frozen: str) -> dict:
    """실제 pip freeze --all을 줄 순서·개행에 무관하게 기록하고 해시를 계산합니다."""
    lines = sorted(line.strip() for line in frozen.splitlines() if line.strip())
    if not lines or any(line.startswith("#") for line in lines):
        raise ValueError("실제 pip freeze --all 패키지 목록이 필요하다")
    return {
        "freeze": lines,
        "sha256": hashlib.sha256(("\n".join(lines) + "\n").encode("utf-8")).hexdigest(),
    }


def protected_images(record: dict, image_tag: str) -> dict:
    """CI 이미지 기록과 ECR 보존 상태를 검증하고 누락 시 manifest 생성을 거부합니다."""
    if record.get("imageTag") != image_tag:
        raise ValueError("이미지 기록의 커밋 SHA가 --image-tag와 다르다")
    images = record["images"]
    for role, repository in ECR_REPOSITORIES.items():
        image = images[role]
        digest = image["digest"]
        tag = "measure-" + digest.removeprefix("sha256:")
        if image["repository"] != repository or image["tag"] != image_tag:
            raise ValueError(f"이미지 기록의 저장소·커밋 SHA 불일치: {role}")
        if image.get("preservationTag") != tag or ecr_digest(repository, tag) != digest:
            raise ValueError(f"ECR 보존 태그가 없거나 digest가 다르다: {role}")
        if ecr_digest(repository, image_tag) != digest:
            raise ValueError(f"원래 커밋 SHA 태그가 가리키는 digest가 바뀌었다: {role}")
        result = subprocess.run(
            [
                "aws",
                "ecr",
                "get-lifecycle-policy",
                "--region",
                REGION,
                "--repository-name",
                repository,
                "--output",
                "json",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        rules = json.loads(json.loads(result.stdout)["lifecyclePolicyText"])["rules"]
        protection = next((r for r in rules if r["rulePriority"] == 1), {})
        selection = protection.get("selection", {})
        if (
            selection.get("tagStatus") != "tagged"
            or selection.get("tagPrefixList") != ["measure-"]
            or selection.get("countType") != "imageCountMoreThan"
            or selection.get("countNumber") != 1000000
        ):
            raise ValueError(f"#472 ECR 보존 정책이 적용되지 않았다: {role}")
    packages = images["ai"].get("packages", {})
    if package_record("\n".join(packages.get("freeze", []))) != packages:
        raise ValueError("이미지 기록의 AI 패키지 목록 해시가 다르다")
    return images


def build_manifest(args: argparse.Namespace) -> dict:
    """실행 전에 고정할 값을 모읍니다 — 값의 출처는 전부 저장소의 정본 파일과 ECR입니다."""
    # 순환 import를 피하려고 여기서 읽는다. 프로파일 기본값의 정본은 nGrinder 러너다.
    sys.path.insert(0, str(_MEASURE_DIR))
    import ngrinder_round  # noqa: PLC0415
    import round_abort  # noqa: PLC0415

    head = subprocess.run(
        ["git", "rev-parse", "HEAD"], capture_output=True, text=True, cwd=_REPO_ROOT, check=False
    ).stdout.strip()
    images = {}
    for role, repository in ECR_REPOSITORIES.items():
        images[role] = {
            "repository": repository,
            "tag": args.image_tag,
            "digest": None,
        }
    if not args.skip_aws:
        if not args.image_record:
            raise ValueError(
                "--image-record가 필요하다: preserve-measurement workflow의 artifact를 받는다"
            )
        record = json.loads(Path(args.image_record).read_text(encoding="utf-8"))
        images = protected_images(record, args.image_tag)
    query_text = QUERY_FILE.read_text(encoding="utf-8")
    prometheus = COMPOSE_DIR / "obs" / "prometheus.yml.tftpl"
    obs_compose = COMPOSE_DIR / "docker-compose.obs.yml"
    manifest = {
        "manifestVersion": 2,
        "createdAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "issue": 458,
        "note": args.note,
        "repoHead": head,
        "images": images,
        "inputs": {
            "queries": {
                "file": QUERY_FILE.name,
                "sha256": sha256_file(QUERY_FILE),
                "lines": sum(1 for line in query_text.splitlines() if line.strip()),
            },
            "chunks": chunk_record(Path(args.chunk_dir)),
            "scenarioSha256": sha256_file(SCENARIO_FILE),
            "measurementScripts": {
                name: sha256_file(_MEASURE_DIR / name)
                for name in ("ai-capacity-agent.sh", "connection_smoke.py")
            },
        },
        "profile": {
            "vusers": ngrinder_round.DEFAULT_VUSERS,
            "processes": ngrinder_round.DEFAULT_PROCESSES,
            "durationSec": ngrinder_round.DEFAULT_DURATION_SEC,
            "rampInit": ngrinder_round.DEFAULT_RAMP_INIT,
            "rampStep": ngrinder_round.DEFAULT_RAMP_STEP,
            "rampIntervalMs": ngrinder_round.DEFAULT_RAMP_INTERVAL_MS,
            "thinkMs": 3000,
            "thinkJitterMs": 500,
            "windowSec": [390, 870],
            "maxRequests": max_requests(
                ngrinder_round.DEFAULT_VUSERS, ngrinder_round.DEFAULT_DURATION_SEC
            ),
        },
        "stub": {
            "aiFixedDelay": {
                "enabled": str(args.ai_fixed_delay).lower(),
                "latency_ms": str(args.ai_fixed_delay_ms),
            },
            "LLM_STUB_LATENCY_MS": runner_knob("LLM_STUB_LATENCY_MS"),
            "EMBEDDING_MAX_CONCURRENCY": runner_knob("EMBEDDING_MAX_CONCURRENCY"),
            "RETRIEVAL_MAX_DISTANCE": runner_knob("RETRIEVAL_MAX_DISTANCE"),
        },
        "hosts": {**host_types(), "availabilityZone": args.availability_zone},
        "runtime": {
            "apiBaseImage": first_match(r"^FROM (\S+)\s*$", API_DOCKERFILE),
            "apiMemLimit": first_match(
                r"^\s*api:\r?\n(?:.*?\r?\n)*?\s*mem_limit:\s*(\S+)",
                COMPOSE_DIR / "docker-compose.yml",
            ),
            "apiMaxRamPercentage": first_match(r"MaxRAMPercentage=([\d.]+)", API_DOCKERFILE),
            "waitTimeout": first_match(r"^\s*wait-timeout:\s*(\S+)", API_APPLICATION_YML),
            "aiRequestTimeout": first_match(
                r"^\s*ai-request-timeout:\s*(\S+)", API_APPLICATION_YML
            ),
            "retry": first_match(r"^\s*retry:\s*(\S+)", API_APPLICATION_YML),
            "capacity": first_match(r"^\s*capacity:\s*(\S+)", API_APPLICATION_YML),
            # 추천 경로가 DB를 지나지 않아 Hikari는 기본값(10)이고, AI 호출은 JDK HttpClient 기본
            # 풀(상한 없음)이다.
            "connectionPools": (
                "hikari=default(10, 추천 경로 미사용) · ai-client=JDK HttpClient 기본(상한 없음)"
            ),
            # 실제 JVM은 이미지 digest가 고정하고, 첫 회차의 jvm_info로 `check --pin-jvm`이 채운다.
            "jvmVersion": None,
        },
        "observability": {
            "hostWatch": round_abort.host_watch_contract(),
            "loadgenUserDataSha256": sha256_file(TERRAFORM_DIR / "loadgen-user-data.sh.tftpl"),
            "prometheusImage": first_match(r"image:\s*(prom/prometheus:\S+)", obs_compose),
            "grafanaImage": first_match(r"image:\s*(grafana/grafana:\S+)", obs_compose),
            "scrapeInterval": first_match(r"^\s*scrape_interval:\s*(\S+)", prometheus),
            "scrapeTimeout": first_match(r"^\s*scrape_timeout:\s*(\S+)", prometheus),
            "dockerStatsIntervalSec": stats_interval(),
            "cloudwatchPeriodSec": 300,
            **({"managementPort": args.management_port} if args.management_port else {}),
        },
        "limits": {
            "issueRounds": ISSUE_ROUND_CAPS,
            "totalRounds": TOTAL_ROUND_CAP,
            "roundMaxSeconds": ROUND_MAX_SECONDS,
            "roundMaxRequests": ROUND_MAX_REQUESTS,
            "totalMaxRequests": TOTAL_MAX_REQUESTS,
            "smokeRounds": SMOKE_ROUND_CAP,
            # 2026-11-13 승인: #461 배정 회수·#474 16회 및 추가10h 등록.
            # 과거 manifest는 보존한다.
            "stackWallClockHours": STACK_WALL_CLOCK_HOURS,
        },
    }
    if args.arrival_rate is not None or args.arrival_pilot:
        import arrival_profile  # noqa: PLC0415

        if not args.ai_fixed_delay or args.ai_fixed_delay_ms != 1100:
            raise ValueError("고정 유입률 비교는 AI 고정 지연1100ms가 필요하다")
        manifest["profile"] = arrival_profile.profile(args.arrival_rate, pilot=args.arrival_pilot)
        code = {
            name: sha256_file(_MEASURE_DIR / name)
            for name in ("arrival_worker.py", "arrival_collect.py", "arrival_assets.py")
        }
        ready = (
            json.loads(Path(args.generator_ready).read_text(encoding="utf8"))
            if args.generator_ready
            else None
        )
        manifest["generator"] = arrival_profile.generator(code, ready)
    return manifest


def cmd_build(args: argparse.Namespace) -> int:
    out = Path(args.out)
    if out.exists():
        print(f"[거부] manifest는 덮지 않는다: {out} — 입력이 바뀌었으면 새 이름으로 만든다")
        return 2
    manifest = build_manifest(args)
    missing = [role for role, image in manifest["images"].items() if not image["digest"]]
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"저장: {out}")
    if missing:
        print(f"[경고] digest 없음: {', '.join(missing)} — 이 manifest로는 본회차를 돌리지 않는다")
    return 0


# ---- 대조 ------------------------------------------------------------------------------------


def host_digests(host_dir: Path) -> dict[str, str]:
    """두 호스트의 `host-before.txt`에서 컨테이너 역할별 이미지 digest를 모읍니다.

    NOTE: 에이전트는 `digest=<컨테이너 이름> <저장소>@sha256:...`로 적는다(계정 ID가 든 레지스트리
          주소는 뺀다).
          역할은 compose 컨테이너 이름의 `-api-` · `-ai-` 조각으로 가른다.
    """
    found: dict[str, str] = {}
    for path in sorted(host_dir.rglob("*-host-before.txt")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.startswith("digest="):
                continue
            name, _, ref = line.removeprefix("digest=").partition(" ")
            digest = ref.rpartition("@")[2]
            for role in ECR_REPOSITORIES:
                if f"-{role}-" in name and digest.startswith("sha256:"):
                    found[role] = digest
    return found


def corpus_documents(host_dir: Path) -> int | None:
    """AI 호스트 에이전트가 적재 뒤에 센 `rag_documents` 건수입니다."""
    for path in sorted(host_dir.rglob("*-corpus.txt")):
        match = re.search(
            r"^rag_documents_after=(\d+)", path.read_text(encoding="utf-8"), re.MULTILINE
        )
        if match:
            return int(match.group(1))
    return None


def chunk_hashes(host_dir: Path) -> dict[str, str]:
    """AI 호스트가 `sha256sum`으로 남긴 청크 해시입니다."""
    hashes = {}
    for path in sorted(host_dir.rglob("*-chunks.sha256")):
        for line in path.read_text(encoding="utf-8").splitlines():
            digest, _, name = line.partition("  ")
            if digest:
                hashes[Path(name.strip()).name] = digest
    return hashes


def check_problems(manifest: dict, config: dict, host_dir: Path | None) -> list[str]:
    """회차 원본이 manifest와 어긋나는 자리를 모읍니다. 비어 있으면 같은 조건입니다."""
    problems = []
    if manifest.get("observability", {}).get("hostWatch") is not None:
        problems += watch_problems(manifest)
    before = config.get("before", {})
    management_port = manifest.get("observability", {}).get("managementPort")
    if management_port is not None:
        for phase in ("before", "after"):
            if (
                phase in config
                and config[phase].get("runtime", {}).get("managementPort") != management_port
            ):
                problems.append(f"{phase}: 실제 관측 포트가 manifest와 다르다")
    expected_delay = manifest.get("stub", {}).get("aiFixedDelay")
    if expected_delay is not None:
        for phase in ("before", "after"):
            if phase not in config:
                continue
            applied = config[phase].get("applied", {})
            if applied.get("aiFixedDelay") != expected_delay:
                problems.append(f"{phase}: AI 고정 지연 설정이 manifest와 다르다")
            if expected_delay["enabled"] == "true":
                if (applied.get("aiCircuit") or {}).get("enabled") != "false":
                    problems.append(f"{phase}: AI 고정 지연 회차의 서킷이 꺼져 있지 않다")
    jvm = ((before.get("runtime") or {}).get("jvm") or {}).get("version")
    pinned = manifest["runtime"].get("jvmVersion")
    if not jvm:
        problems.append("config에 jvm_info가 없다 — #458 이전 스냅샷 스크립트로 뜬 회차다")
    elif pinned and jvm != pinned:
        problems.append(f"JVM {jvm} != manifest {pinned}")
    if config.get("before", {}).get("queriesSha256") != manifest["inputs"]["queries"]["sha256"]:
        problems.append("질의 세트 SHA-256이 manifest와 다르다")
    if host_dir is None:
        problems.append("호스트 기록 폴더가 없어 digest · 청크 · 적재 건수를 대조하지 못했다")
        return problems
    digests = host_digests(host_dir)
    for role, image in manifest["images"].items():
        if not image["digest"]:
            problems.append(f"manifest에 {role} digest가 없다 (--skip-aws로 만든 manifest)")
        elif digests.get(role) != image["digest"]:
            problems.append(f"{role} 실제 digest {digests.get(role)} != manifest {image['digest']}")
    if manifest.get("manifestVersion", 1) >= 2:
        expected_packages = manifest["images"]["ai"].get("packages")
        if not expected_packages:
            problems.append("manifest에 AI 패키지 목록이 없다")
        else:
            try:
                recorded = package_record("\n".join(expected_packages["freeze"]))
                files = sorted(host_dir.rglob("*-ai-packages-before.txt"))
                if (
                    recorded != expected_packages
                    or not files
                    or any(
                        package_record(path.read_text(encoding="utf-8")) != expected_packages
                        for path in files
                    )
                ):
                    problems.append("AI 실제 패키지 목록 SHA-256이 manifest와 다르거나 기록이 없다")
            except (KeyError, ValueError):
                problems.append("AI 패키지 목록 기록이 비어 있거나 잘못됐다")
    hashes = chunk_hashes(host_dir)
    if hashes != manifest["inputs"]["chunks"]["files"]:
        problems.append("적재한 청크 해시가 manifest와 다르다 (또는 --fresh-corpus 없이 돌았다)")
    documents = corpus_documents(host_dir)
    expected = manifest["inputs"]["chunks"]["expectedDocuments"]
    if documents != expected:
        problems.append(f"rag_documents {documents} != 청크 줄 수 {expected}")
    return problems


def cmd_check(args: argparse.Namespace) -> int:
    manifest_path = Path(args.manifest)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    config = json.loads(Path(args.config).read_text(encoding="utf-8"))
    host_dir = Path(args.host_dir) if args.host_dir else None
    jvm = ((config.get("before", {}).get("runtime") or {}).get("jvm") or {}).get("version")
    if args.pin_jvm:
        # BUSINESS: JVM은 베이스 이미지 태그(`25-jre`)가 떠다녀 실행 전에 알 수 없다. 이미지
        #           digest가 고정한
        #           값을 첫 회차가 한 번 읽어 manifest에 적고, 뒤 회차는 그 값과 대조한다. 이미
        #           있으면 덮지 않는다.
        if manifest["runtime"].get("jvmVersion"):
            print(f"[거부] JVM은 이미 고정됐다: {manifest['runtime']['jvmVersion']}")
            return 2
        if not jvm:
            print("[거부] config에 jvm_info가 없어 고정할 값이 없다")
            return 2
        manifest["runtime"]["jvmVersion"] = jvm
        manifest["runtime"]["jvmPinnedFrom"] = Path(args.config).name
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"JVM 고정: {jvm}")
    problems = check_problems(manifest, config, host_dir)
    if problems:
        for problem in problems:
            print(f"[불일치] {problem}")
        print("이 회차는 manifest 비교군에 넣지 않는다 — 원본은 보존하고 이유를 리포트에 적는다")
        return 3
    print("manifest와 같은 조건이다")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    sub = parser.add_subparsers(dest="cmd", required=True)

    build = sub.add_parser("build", help="실행 전 manifest를 만든다 (덮지 않는다)")
    build.add_argument("--out", required=True)
    build.add_argument(
        "--image-tag", required=True, help="앱 커밋 SHA 태그. `latest`는 쓰지 않는다"
    )
    build.add_argument("--chunk-dir", required=True)
    build.add_argument(
        "--image-record", help="preserve-measurement workflow의 measurement-images.json"
    )
    build.add_argument("--note", default="")
    build.add_argument("--ai-fixed-delay", action="store_true", help="AI 연산 없는 방식 비교")
    build.add_argument("--ai-fixed-delay-ms", type=int, default=1100)
    build.add_argument("--availability-zone", default="ap-northeast-2d")
    build.add_argument(
        "--management-port",
        type=int,
        choices=(8081,),
        help="요청 포트와 분리한 Actuator 포트(#474, ADR-048). 없으면 기존 8080 공유",
    )
    mode = build.add_mutually_exclusive_group()
    mode.add_argument("--arrival-rate", type=int)
    mode.add_argument("--arrival-pilot", action="store_true")
    build.add_argument(
        "--generator-ready", help="실제 발생기 ready.json. 최종 본회차 manifest에 사용한다"
    )
    build.add_argument("--skip-aws", action="store_true", help="digest를 비운다 — 본회차에 못 쓴다")

    budget = sub.add_parser("budget", help="회차 상한을 확인하고 --record면 장부에 남긴다")
    budget.add_argument("--issue", type=int, required=True)
    budget.add_argument("--round-key", required=True)
    budget.add_argument("--smoke", action="store_true")
    budget.add_argument("--vusers", type=int, default=1000)
    budget.add_argument("--duration-sec", type=int, default=870)
    budget.add_argument("--arrival-rate", type=int)
    budget.add_argument("--record", action="store_true")
    budget.add_argument("--stamp", default="")
    budget.add_argument("--manifest", default="")
    budget.add_argument("--ledger", type=Path, default=DEFAULT_LEDGER)

    check = sub.add_parser("check", help="회차 원본을 manifest와 대조한다")
    check.add_argument("--manifest", required=True)
    check.add_argument("--config", required=True)
    check.add_argument("--host-dir", default="")
    check.add_argument(
        "--pin-jvm", action="store_true", help="첫 회차의 jvm_info로 JVM을 한 번 고정한다"
    )
    watch = sub.add_parser("preflight-watch", help="기동 전 manifest의 호스트 감시 기준을 확인한다")
    watch.add_argument("--manifest", required=True)

    args = parser.parse_args(argv)
    if args.cmd == "build" and args.ai_fixed_delay_ms <= 0:
        parser.error("AI 고정 지연은 0보다 커야 한다 (ADR-045)")
    if args.cmd == "build" and args.image_tag == "latest":
        parser.error("`latest`는 움직이는 태그다 — 커밋 SHA 태그를 쓴다 (ADR-043)")
    return args


def watch_problems(manifest: dict) -> list[str]:
    """실행 시 감시 기준과 발생기 수집기가 실행 전 manifest와 같은지 검사합니다."""
    import round_abort  # noqa: PLC0415

    observability = manifest.get("observability", {})
    problems = []
    if observability.get("hostWatch") != round_abort.host_watch_contract():
        problems.append("호스트 감시 기준이 없거나 현재 코드와 다르다. 새 manifest가 필요하다")
    if observability.get("loadgenUserDataSha256") != sha256_file(
        TERRAFORM_DIR / "loadgen-user-data.sh.tftpl"
    ):
        problems.append("발생기 수집기 코드가 manifest와 다르다. 새 manifest가 필요하다")
    return problems


def cmd_preflight_watch(args: argparse.Namespace) -> int:
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    problems = watch_problems(manifest)
    for problem in problems:
        print(f"[멈춤] {problem}")
    return 3 if problems else 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    return {
        "build": cmd_build,
        "budget": cmd_budget,
        "check": cmd_check,
        "preflight-watch": cmd_preflight_watch,
    }[args.cmd](args)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
