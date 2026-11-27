"""
이 스크립트는 측정 계층에서 **nGrinder 회차를 콘솔 클릭 없이 REST로 돌리고 원본을 받아
옵니다** (#211).

상위(호출자): 사람 또는 에이전트 — Controller 포트 포워딩을 연 상태에서 실행한다
              (`scripts/ops/run-queue-round.ps1`이 arm마다 부른다)
하위(협력 모듈): nGrinder Controller 3.5.8의 웹 API(로그인 쿠키) ·
                 `ngrinder/recommendation-load.groovy` · `queries/load-queries.txt` (큐 회차) ·
                 `ngrinder/recommendation-cache.groovy` · `queries/cache-*` (캐시 회차, #145)
워크플로우 단계: start-stack(-MeasureJob ai-capacity --targets hold) -> round_snapshot before ->
                 [upload -> run -> fetch] -> release -> round_snapshot after -> 판정 리포트(#212)

BUSINESS: **회차 조건은 계약이 정하고, 이 스크립트는 그 값을 콘솔 대신 넣을 뿐이다**
          (`contracts/load-test.md` 4절). 기본값이 곧 1차 본 측정 프로파일이다 — VUser 1,000 ·
          초기 100에서 30초마다 100씩 · 14분 30초. 콘솔에서 손으로 넣으면 회차마다 한 칸씩
          다르게 들어가도 원본에 남지 않지만, 여기서는 **생성 요청 본문을 그대로 원본으로
          저장한다.**

BUSINESS: **결과는 발생기를 내리기 전에 받는다.** 발생기 정지는 terminate라 Controller 안의
          테스트 결과와 로그가 함께 사라진다(`scripts/measure/ngrinder/README.md` 5절).

BUSINESS: **캐시 회차(`--scenario cache`)는 ramp-up 없이 돈다**(`contracts/load-test.md` 12절).
          부하 수준이 곧 축이라 한 회차 안에서 VUser가 움직이면 히트율이 어느 수준의 값인지
          갈리지 않는다. `vusersTotal`은 시나리오가 고유 풀을 나눠 쓰는 간격이라 콘솔 VUser와
          같은 값을 이 스크립트가 넣는다 — 손으로 두 번 적으면 한쪽이 틀린다.

NOTE: **비용 0원이다.** 로컬에서 Controller 웹 API를 부를 뿐이고, 부하 대상의 LLM · 임베딩은
      스텁이다(프리플라이트 가드는 `round_snapshot.py --phase before`가 맡는다).

실행 방법 (저장소 루트에서, 포트 포워딩이 열린 상태):

    apps/ai/.venv/Scripts/python.exe scripts/measure/ngrinder_round.py upload
    apps/ai/.venv/Scripts/python.exe scripts/measure/ngrinder_round.py run \\
        --round-key blocking-a-vu1000 --target-host <edge_public_ip>
    apps/ai/.venv/Scripts/python.exe scripts/measure/ngrinder_round.py fetch --test-id 3 \\
        --round-key blocking-a-vu1000
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import sys
import time
import zipfile
from datetime import datetime
from pathlib import Path

import httpx

_MEASURE_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _MEASURE_DIR.parents[1]

DEFAULT_BASE = "http://localhost:18080"
DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
SCRIPT_FILE = _MEASURE_DIR / "ngrinder" / "recommendation-load.groovy"
QUERY_FILE = _MEASURE_DIR / "queries" / "load-queries.txt"

# 시나리오 -> (스크립트, `resources/`에 같이 올릴 입력 파일들). 입력 파일 해시가 회차 원본에 남는다.
SCENARIOS: dict[str, tuple[Path, tuple[Path, ...]]] = {
    "load": (SCRIPT_FILE, (QUERY_FILE,)),
    "cache": (
        _MEASURE_DIR / "ngrinder" / "recommendation-cache.groovy",
        (
            _MEASURE_DIR / "queries" / "cache-similar.tsv",
            _MEASURE_DIR / "queries" / "cache-unique-pool.txt",
        ),
    ),
}

# 이미지에 박힌 초기 계정. 콘솔은 SSM 포트 포워딩으로만 열려 인터넷에서 닿지 않는다(loadgen-ui.ps1).
NGRINDER_USER = "admin"
NGRINDER_PASS = "admin"

# ---- 1차 본 측정 프로파일 (`contracts/load-test.md` 4절) -----------------------------------------
#
# NOTE: **VUser = 프로세스 × 스레드다.** 1,000을 10 × 100으로 나눈다. 프로세스 하나에 스레드를
#       몰면 JVM 하나가 1,000개 연결을 들고 GC가 회차를 흔든다. ramp-up은 스레드 단위라
#       계약의 "초기 100 · 30초마다 100"이 그대로 들어간다.
DEFAULT_VUSERS = 1000
DEFAULT_PROCESSES = 10
DEFAULT_DURATION_SEC = 870  # ramp-up 4분 30초 + steady 10분
DEFAULT_RAMP_INIT = 100
DEFAULT_RAMP_STEP = 100
DEFAULT_RAMP_INTERVAL_MS = 30_000

# 테스트가 여기 중 하나에 닿으면 더 기다리지 않는다.
TERMINAL_STATUSES = {"FINISHED", "STOP_BY_ERROR", "CANCELED", "UNKNOWN"}


def login(base: str) -> httpx.Client:
    """로그인 쿠키를 가진 클라이언트를 돌려준다.

    Args:
        base: 포트 포워딩된 Controller 주소.

    Returns:
        이후 호출에 그대로 쓰는 세션 클라이언트.

    Raises:
        RuntimeError: 로그인 뒤에도 인증된 API가 로그인 페이지로 돌려보낼 때.
    """
    client = httpx.Client(base_url=base, timeout=60, follow_redirects=False)
    client.get("/login")
    client.post("/form_login", data={"j_username": NGRINDER_USER, "j_password": NGRINDER_PASS})
    probe = client.get("/agent/api")
    if probe.status_code != 200:
        raise RuntimeError(f"로그인 실패: /agent/api -> {probe.status_code}")
    return client


def cmd_upload(args: argparse.Namespace) -> int:
    """시나리오 스크립트와 질의 세트를 Controller 스크립트 저장소 루트에 올린다."""
    client = login(args.base)
    script, inputs = SCENARIOS[args.scenario]
    # NOTE: **질의 세트는 `resources/` 아래에 둔다.** nGrinder는 스크립트와 그 옆의 `lib/` ·
    #       `resources/`만 에이전트로 배포한다 — 같은 폴더 루트에 두면 콘솔에는 보여도 에이전트에는
    #       가지 않아 `@BeforeProcess`에서 멈춘다(#211 스모크 실측).
    for path, folder in ((script, ""), *((f, "resources") for f in inputs)):
        with path.open("rb") as fh:
            resp = client.post(
                f"/script/api/upload/{folder}",
                data={"description": f"{args.scenario} upload"},
                files={"uploadFile": (path.name, fh, "application/octet-stream")},
            )
        print(f"upload {path.name} -> {resp.status_code} {resp.text[:200]}")
        if resp.status_code >= 400:
            return 1
    return 0


def build_perftest(args: argparse.Namespace) -> dict:
    """계약 4절 프로파일로 nGrinder `PerfTest` 생성 본문을 만든다.

    Args:
        args: `run` 하위 명령의 인자.

    Returns:
        `/perftest/api`에 그대로 보낼 JSON 객체.
    """
    if args.vusers % args.processes:
        raise SystemExit(f"VUser {args.vusers}가 프로세스 {args.processes}로 나눠떨어지지 않는다")
    threads = args.vusers // args.processes
    pairs = [
        f"targetUrl=http://{args.target_host}/api/v1/recommendations",
        f"thinkTimeMs={args.think_ms}",
        f"runKey={args.round_key}",
    ]
    if args.scenario == "cache":
        pairs += [
            f"similarPct={args.similar_pct}",
            f"vusersTotal={args.vusers}",
            f"poolOffset={args.pool_offset}",
            f"recyclePool={'true' if args.recycle_pool else 'false'}",
        ]
        issue = "145"
    else:
        pairs.append(f"parallelism={args.parallelism}")
        issue = "211"
    param = ",".join(pairs)
    use_ramp = not args.no_ramp and args.scenario != "cache"
    body = {
        "testName": f"{args.round_key}",
        "tagString": issue,
        "description": f"#{issue} {args.round_key}",
        "status": "READY",
        "scriptName": SCENARIOS[args.scenario][0].name,
        "scriptRevision": -1,
        "targetHosts": args.target_host,
        "agentCount": 1,
        "vuserPerAgent": args.vusers,
        "processes": args.processes,
        "threads": threads,
        "threshold": "D",
        "duration": args.duration_sec * 1000,
        "runCount": 0,
        "samplingInterval": 2,
        "ignoreSampleCount": 0,
        "safeDistribution": False,
        "param": param,
        "region": "NONE",
        "useRampUp": use_ramp,
        "rampUpType": "THREAD",
        # NOTE: **스레드 ramp-up 값은 프로세스당이다.** 합계(계약의 100)를 그대로 넣었더니
        #       10프로세스가 100씩 받아 60초 만에 1,000이 다 들어갔다(#211 첫 arm A, 버린 회차).
        #       합계를 나눠 넣는다.
        "rampUpInitCount": args.ramp_init // args.processes,
        "rampUpInitSleepTime": 0,
        "rampUpStep": args.ramp_step // args.processes,
        "rampUpIncrementInterval": args.ramp_interval_ms,
    }
    return body


def diag_profile_problems(args: argparse.Namespace) -> list[str]:
    """진단 회차(`dx-`)면 회차 길이 · 요청 경계가 상한 안인지 봅니다(#458, 계약 13절).

    NOTE: 판정 회차 키에는 적용하지 않는다 — 과거 회차의 실행 경로를 바꾸지 않는다.
    """
    if not args.round_key.startswith("dx-"):
        return []
    sys.path.insert(0, str(_MEASURE_DIR))
    from diag_manifest import SMOKE_MAX_VUSERS, profile_problems  # noqa: PLC0415

    return profile_problems(
        vusers=args.vusers, duration_sec=args.duration_sec, smoke=args.vusers <= SMOKE_MAX_VUSERS
    )


class RoundWatch:
    """진단 회차 도중 중단 조건을 폴링마다 봅니다(#463, 계약 13절 "중단 조건").

    판정은 `round_abort`의 순수 함수가 하고, 여기서는 표본을 모아 넘기고 감시 원본
    (`<stamp>-watch-<key>.jsonl`)을 한 줄씩 남긴다. 첫 표본 응답은 모양 기록용으로 통째로 남긴다.
    """

    def __init__(self, args: argparse.Namespace, test_id: object, start: float, log_path: Path):
        sys.path.insert(0, str(_MEASURE_DIR))
        import round_abort  # noqa: PLC0415

        self.ra = round_abort
        self.test_id = test_id
        self.start = start
        self.hosts = round_abort.host_sources(args.watch_s3) if args.watch_s3 else []
        self.system_hosts = []
        if getattr(args, "watch_hosts", False):
            prefix = args.watch_s3.rstrip("/")
            label = prefix.rsplit("/", 1)[1]
            self.system_hosts = [
                ("app", f"{prefix}/{label}-host.csv", False),
                ("ai", f"{prefix}/ai/{label}-ai-host.csv", False),
            ]
            self.system_hosts += [
                (name, uri, True)
                for name, uri in (source.split("=", 1) for source in args.loadgen_host_source)
            ]
        self.errors = round_abort.ErrorRateWatch()
        self.force_after = args.force_abort_after_sec
        self.log_path = log_path
        self.raw_saved = False
        if not self.hosts:
            print("[감시] --watch-s3 없음 — 메모리 · 컨테이너 · 수집기 조건은 사람이 본다")

    def _log(self, record: dict) -> None:
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")

    def check(self, client: httpx.Client) -> object | None:
        """이번 폴링에서 중단할 이유가 있으면 `Abort`, 없으면 `None`을 돌려준다."""
        now = time.time()
        sample: dict = {}
        try:
            resp = client.get(f"/perftest/api/{self.test_id}/sample")
            sample = resp.json() if resp.status_code == 200 else {}
        except (httpx.HTTPError, ValueError):
            sample = {}
        if sample and not self.raw_saved:
            self._log({"kind": "sample_shape", "epoch": now, "sample": sample})
            self.raw_saved = True
        totals = self.ra.sample_totals(sample)
        abort = self.errors.observe(now, totals)
        record = {"kind": "poll", "epoch": int(now), "totals": totals}
        # S3 조회를 병렬로 묶고 각 조회에 제한 시간을 둬 감시 자체가 오래 멈추지 않게 한다.
        from concurrent.futures import ThreadPoolExecutor  # noqa: PLC0415

        uris = [uri for _, docker, containers in self.hosts for uri in (docker, containers)]
        uris += [uri for _, uri, _ in self.system_hosts]
        with ThreadPoolExecutor(max_workers=8) as executor:
            texts = dict(zip(uris, executor.map(self.ra.s3_text, uris), strict=True))
        for host, docker_uri, containers_uri in self.hosts:
            docker_text = texts[docker_uri]
            containers_text = texts[containers_uri]
            stats = self.ra.parse_docker_csv(docker_text or "")
            recent = [r for r in stats if r[0] >= self.start]
            record[host] = {
                "latestEpoch": max((r[0] for r in stats), default=None),
                "maxMemRatio": round(max((r[2] for r in recent), default=0.0), 4),
            }
            abort = abort or self.ra.host_abort(
                host, docker_text, containers_text, now=now, start=self.start
            )
        for host, uri, loadgen in self.system_hosts:
            text = texts[uri]
            rows = [
                r for r in self.ra.parse_host_csv(text or "") if self.start <= r.epoch <= now + 15
            ]
            ratios = [
                ratio
                for previous, current in zip(rows, rows[1:], strict=False)
                if (ratio := self.ra.cpu_ratio(previous, current)) is not None
            ]
            record[f"{host}System"] = {
                "uri": uri,
                "latestEpoch": rows[-1].epoch if rows else None,
                "minAvailableRatio": min((r.available / r.memory for r in rows), default=None),
                "maxCpuRatio": max(ratios, default=None),
                "aboveFlexBaseline": loadgen and any(ratio > 0.40 for ratio in ratios),
            }
            if text:
                self.log_path.with_name(f"{self.log_path.stem}-{host}-host.csv").write_text(
                    text, encoding="utf-8"
                )
            abort = abort or self.ra.system_host_abort(
                host, text, now=now, start=self.start, loadgen=loadgen
            )
        if not abort and self.force_after and now - self.start >= self.force_after:
            abort = self.ra.Abort("forced", f"스모크 중단 API 실측 ({self.force_after}초)", now)
        if abort:
            record["abort"] = abort.__dict__
        self._log(record)
        return abort


def stop_test(client: httpx.Client, test_id: object) -> str:
    """실행 중인 테스트를 멈춘다. 응답 본문은 원본에 남긴다(계약 13절).

    3.5.8 실측(#463): `200 {"success": true}`가 오고 상태가 `CANCELED`
    (`Stop requested by user`)로 끝난다. 결과 CSV · 로그는 그 뒤에도 받을 수 있다.
    """
    try:
        resp = client.put(f"/perftest/api/{test_id}", params={"action": "stop"})
        return f"{resp.status_code} {resp.text[:300]}"
    except httpx.HTTPError as exc:
        return f"stop 요청 실패: {type(exc).__name__} — Controller 종료 확인 필요"


def cmd_run(args: argparse.Namespace) -> int:
    """테스트를 만들고 끝날 때까지 기다린 뒤, 생성 본문과 최종 요약을 원본으로 남긴다.

    BUSINESS: **진단 회차(`dx-`)는 도중에 중단 조건을 본다**(#463). 닿으면 stop API로 멈추고,
              중단 이유를 요약 JSON의 `abort`에 남긴 뒤 종료 코드 4로 끝난다 — 러너는 4를
              실패로 보지 않고 원본 수신 · 부하 후 스냅샷을 그대로 이어 간다. 판정 회차의 실행
              경로는 바꾸지 않는다.
    """
    problems = diag_profile_problems(args)
    if getattr(args, "watch_hosts", False):
        sources = getattr(args, "loadgen_host_source", [])
        expected = {"loadgen-controller", "loadgen-agent"}
        valid = [s.split("=", 1) for s in sources if "=" in s]
        if (
            not args.round_key.startswith("dx-")
            or not args.watch_s3
            or len(valid) != 2
            or {s[0] for s in valid} != expected
            or any(not s[1].startswith("s3://") for s in valid)
        ):
            problems.append(
                "--watch-hosts에는 dx- 회차·--watch-s3와 "
                "발생기 controller/agent의 S3 표본 경로가 필요하다"
            )
    if args.force_abort_after_sec and args.vusers > 10:
        problems.append("--force-abort-after-sec는 스모크(VUser ≤ 10)에서만 쓴다")
    if problems:
        for problem in problems:
            print(f"[멈춤] {problem}")
        return 3
    # 감시 없는 본회차를 먼저 만들지 않는다. 기동 후에도 5열의 신선한 표본이 있어야 한다.
    if getattr(args, "watch_hosts", False):
        prefix = args.watch_s3.rstrip("/")
        label = prefix.rsplit("/", 1)[1]
        sources = [f"{prefix}/{label}-host.csv", f"{prefix}/ai/{label}-ai-host.csv"]
        sources += [source.split("=", 1)[1] for source in args.loadgen_host_source]
        import round_abort  # noqa: PLC0415

        now = time.time()
        for uri in sources:
            rows = [
                r
                for r in round_abort.parse_host_csv(round_abort.s3_text(uri) or "")
                if r.epoch <= now + 15
            ]
            if not rows or now - rows[-1].epoch > round_abort.HOST_STALE_SECONDS:
                print(f"[멈춤] 신선한 호스트 표본이 없다: {uri}")
                return 3
    client = login(args.base)
    body = build_perftest(args)
    resp = client.post("/perftest/api", json=body)
    print(f"create -> {resp.status_code} {resp.text[:300]}")
    if resp.status_code >= 400:
        return 1
    test = resp.json()
    test_id = test.get("id")
    print(f"test id={test_id}")

    started = time.time()
    stamp = args.stamp or datetime.now().strftime("%y%m%d")
    watch = None
    if args.round_key.startswith("dx-"):
        watch_log = Path(args.out_dir) / f"{stamp}-watch-{args.round_key}.jsonl"
        watch = RoundWatch(args, test_id, started, watch_log)
    abort = None
    stop_response = None
    last = None
    status_failures = 0
    while True:
        time.sleep(args.poll_sec)
        try:
            st = client.get(f"/perftest/api/{test_id}/status")
            status = _status_name(st.json() if st.status_code == 200 else {})
        except (httpx.HTTPError, ValueError):
            status = None
        status_failures = status_failures + 1 if status is None else 0
        line = f"[{int(time.time() - started):>5}s] status={status}"
        if line != last:
            print(line, flush=True)
            last = line
        if status in TERMINAL_STATUSES:
            break
        if (
            watch
            and abort is None
            and (status_failures >= 3 or time.time() - started > args.duration_sec + args.grace_sec)
        ):
            reason = "collector" if status_failures >= 3 else "deadline"
            abort = watch.ra.Abort(
                reason, "상태 조회 연속 실패 또는 회차 대기 상한 초과", time.time()
            )
            watch._log({"kind": "stop", "abort": abort.__dict__})
            stop_response = stop_test(client, test_id)
        if time.time() - started > args.duration_sec + args.grace_sec:
            print("상한 시간을 넘었다 — 현재 원본을 보존한다")
            break
        if watch and abort is None and status == "TESTING":
            abort = watch.check(client)
            if abort:
                print(f"[중단] {abort.reason}: {abort.detail}", flush=True)
                stop_response = stop_test(client, test_id)
                print(f"stop -> {stop_response}", flush=True)

    try:
        final = client.get(f"/perftest/api/{test_id}").json()
    except (httpx.HTTPError, ValueError) as exc:
        final = {
            "status": "UNKNOWN",
            "lastProgressMessage": f"최종 조회 실패: {type(exc).__name__}",
        }
    out = Path(args.out_dir) / f"{stamp}-ngrinder-{args.round_key}.json"
    record = {"request": body, "result": final}
    if abort:
        record["abort"] = {**abort.__dict__, "stopResponse": stop_response}
    out.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"요약 -> {out}")
    status = _status_name(final)
    print(f"최종 status={status} · {final.get('lastProgressMessage', '')}")
    if abort:
        return 4
    return 0 if status == "FINISHED" else 2


def _status_name(info: dict) -> str | None:
    """`status`가 문자열로도 객체(`{"name": ...}`)로도 오므로 이름만 꺼낸다."""
    status = info.get("status") if isinstance(info, dict) else None
    if isinstance(status, dict):
        return status.get("name")
    return status


def cmd_fetch(args: argparse.Namespace) -> int:
    """부하 결과 CSV와 프로세스 로그를 받아 계약 8절 이름으로 저장하고, `outcome` 줄을 떼어 낸다."""
    client = login(args.base)
    stamp = args.stamp or datetime.now().strftime("%y%m%d")
    out_dir = Path(args.out_dir)

    script, inputs = SCENARIOS[args.scenario]
    csv = client.get(f"/perftest/{args.test_id}/download_csv")
    print(f"csv -> {csv.status_code} {len(csv.content)} B")
    if csv.status_code == 200:
        # 큐 회차는 계약 8절 이름이다. 캐시 회차는 계약 12절 표에 이 파일이 없어
        # 요약 JSON과 같은 머리를 쓴다.
        kind = "queue" if args.scenario == "load" else "ngrinder"
        (out_dir / f"{stamp}-{kind}-{args.round_key}.csv").write_bytes(csv.content)

    logs = client.get(f"/perftest/api/{args.test_id}/logs")
    print(f"logs -> {logs.status_code} {logs.text[:300]}")
    names = logs.json() if logs.status_code == 200 else []
    outcome_lines: list[str] = []
    latency_lines: list[str] = []
    run_params: set[str] = set()
    exact_snapshots: list[dict] = []
    for name in names:
        blob = client.get(f"/perftest/{args.test_id}/download_log/{name}")
        print(f"  log {name} -> {blob.status_code} {len(blob.content)} B")
        if blob.status_code != 200:
            continue
        for text in _log_texts(name, blob.content):
            exact_snapshots.extend(read_exact_snapshots(text))
            outcome, latency = last_csv_snapshot(text)
            outcome_lines += outcome
            latency_lines += latency
            for line in text.splitlines():
                if "RUN_PARAM" in line:
                    run_params.add(re.sub(r"^.*?RUN_PARAM", "RUN_PARAM", line).strip())
    if outcome_lines:
        (out_dir / f"{stamp}-outcome-{args.round_key}.csv").write_text(
            "\n".join(outcome_lines) + "\n", encoding="utf-8"
        )
    print(f"OUTCOME_CSV {len(outcome_lines)}줄")
    # 프로세스마다 머리글이 한 줄씩 섞여 있다. 합산하는 쪽(`summarize`)이 건너뛴다.
    if latency_lines:
        (out_dir / f"{stamp}-latency-{args.round_key}.csv").write_text(
            "\n".join(latency_lines) + "\n", encoding="utf-8"
        )
    print(f"LATENCY_CSV {len(latency_lines)}줄")
    # NOTE: **본 회차 로그에는 `RUN_PARAM`이 대개 없다.** 워커 로그가 약 900KB에서 돌려 쓰여
    #       마지막 조각만 오기 때문이다(#211 실측). `OUTCOME_CSV`는 버킷마다 누적 스냅샷으로
    #       다시 찍혀 마지막 것이 살아남는다(#428).
    #       그래서 입력 동일성은 스크립트 리비전과 로컬 파일 해시로 남긴다 — 같은 리비전으로 돈
    #       스모크의 `RUN_PARAM`이 그 해시를 에이전트 쪽에서 확인한 값이다.
    test = client.get(f"/perftest/api/{args.test_id}").json()
    (out_dir / f"{stamp}-exact-{args.round_key}.json").write_text(
        json.dumps(exact_snapshots, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    lines = sorted(run_params) or ["RUN_PARAM 줄 없음 — 워커 로그 회전으로 앞부분이 잘렸다"]
    lines += [
        f"scriptName={test.get('scriptName')} scriptRevision={test.get('scriptRevision')}",
        f"param={test.get('param')}",
    ]
    lines += [
        f"local_sha256 {f.name}={hashlib.sha256(f.read_bytes()).hexdigest()}"
        for f in (*inputs, script)
    ]
    for p in lines:
        print(p)
    (out_dir / f"{stamp}-runparam-{args.round_key}.txt").write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )
    return 0


def cmd_summarize(args: argparse.Namespace) -> int:
    """원본 셋(요약 JSON · outcome · latency)으로 전체 · 집계 구간의 건수와 백분위를 찍는다.

    BUSINESS: **판정이 아니라 회차 기록용 숫자다**(판정은 #212). 집계 구간은 계약 4절의 실행
              6분 30초~14분 30초이고, 버킷(30초)이 시작 시각 기준이라 경계는 버킷 단위로 잘린다.
    """
    out_dir = Path(args.out_dir)
    stamp = args.stamp
    key = args.round_key
    meta = json.loads((out_dir / f"{stamp}-ngrinder-{key}.json").read_text(encoding="utf-8"))[
        "result"
    ]
    start_sec = int(meta["startTime"]) // 1000
    win = (start_sec + 390, start_sec + 870)

    def in_window(bucket: int) -> bool:
        return win[0] <= bucket < win[1]

    outcomes: dict[str, dict[str, int]] = {"all": {}, "window": {}}
    outcome_path = out_dir / f"{stamp}-outcome-{key}.csv"
    outcome_text = outcome_path.read_text(encoding="utf-8") if outcome_path.exists() else ""
    for line in outcome_text.splitlines():
        parts = line.split(",")
        if len(parts) != 3 or parts[0] == "bucket_epoch_sec":
            continue
        bucket, label, count = int(parts[0]), parts[1], int(parts[2])
        outcomes["all"][label] = outcomes["all"].get(label, 0) + count
        if in_window(bucket):
            outcomes["window"][label] = outcomes["window"].get(label, 0) + count

    hist: dict[str, dict[str, dict[str, int]]] = {"all": {}, "window": {}}
    lat_path = out_dir / f"{stamp}-latency-{key}.csv"
    if lat_path.exists():
        for line in lat_path.read_text(encoding="utf-8").splitlines():
            parts = line.split(",")
            if len(parts) != 4 or parts[0] == "bucket_epoch_sec":
                continue
            bucket, label, le, count = int(parts[0]), parts[1], parts[2], int(parts[3])
            for scope in ("all", "window"):
                if scope == "window" and not in_window(bucket):
                    continue
                for group in ("*", label):
                    h = hist[scope].setdefault(group, {})
                    h[le] = h.get(le, 0) + count

    def percentiles(h: dict[str, int]) -> dict[str, str]:
        order = sorted(h, key=lambda b: float("inf") if b == "+Inf" else float(b))
        total = sum(h.values())
        result, acc = {}, 0
        targets = {"p50": 0.50, "p95": 0.95, "p99": 0.99}
        for bound in order:
            acc += h[bound]
            for name, q in targets.items():
                if name not in result and acc >= q * total:
                    result[name] = f"<={bound}ms"
        result["n"] = str(total)
        return result

    summary = {
        "roundKey": key,
        "testId": meta.get("id"),
        "startTime": meta.get("startTime"),
        "window_epoch_sec": list(win),
        "ngrinder": {k: meta.get(k) for k in ("tps", "peakTps", "meanTestTime", "tests", "errors")},
        "outcome": outcomes,
        "latency": {
            scope: {g: percentiles(h) for g, h in groups.items()} for scope, groups in hist.items()
        },
    }
    exact_path = out_dir / f"{stamp}-exact-{key}.json"
    snapshots = json.loads(exact_path.read_text(encoding="utf-8")) if exact_path.exists() else []
    summary["exact"] = summarize_exact(snapshots, meta, key, win)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def read_exact_snapshots(text: str) -> list[dict]:
    """완료 표시까지 남은 v1 덤프만 읽는다. 잘린 final은 전수 증거가 아니다."""
    snapshots = []
    current = None
    for line in text.splitlines():
        if "CSV_SNAPSHOT_BEGIN " in line:
            current = {"seq": line.split("CSV_SNAPSHOT_BEGIN ", 1)[1].strip(), "rows": []}
        elif "CSV_SNAPSHOT_END " in line:
            if (
                current is not None
                and line.split("CSV_SNAPSHOT_END ", 1)[1].strip() == current["seq"]
                and "identity" in current
            ):
                snapshots.append(current)
            current = None
        elif current is not None and "EXACT_META " in line:
            current["identity"] = line.split("EXACT_META ", 1)[1].strip().split(",")
        elif current is not None and "EXACT_CSV " in line:
            sec, label, count, nanos = line.split("EXACT_CSV ", 1)[1].strip().split(",")
            current["rows"].append([int(sec), label, int(count), int(nanos)])
    return snapshots


def summarize_exact(snapshots: list[dict], meta: dict, key: str, win: tuple[int, int]) -> dict:
    """전 프로세스 final과 Controller 완료 합계를 대조한 뒤 정상 응답 평균을 산출한다.

    로그 중복 다운로드는 프로세스 ID로 제거한다. 전수 확인 실패 시에도 표본 평균과
    사유별 합은 남기되 K-3 판정에는 사용하지 않는다.
    """
    selected = {}
    problems = set()
    for snapshot in snapshots:
        version, run, agent, process = snapshot["identity"]
        if version != "v1" or run != key:
            problems.add("version_or_run_mismatch")
            continue
        identity = (int(agent), int(process))
        previous = selected.get(identity)
        if previous and previous["seq"] == snapshot["seq"] and previous != snapshot:
            problems.add("conflicting_snapshot")

        def rank(s):
            return (s["seq"] == "final", int(s["seq"]) if s["seq"] != "final" else 0)

        if previous is None or rank(snapshot) > rank(previous):
            selected[identity] = snapshot
    agents, processes = meta.get("agentCount"), meta.get("processes")
    expected = (
        {(a, p) for a in range(int(agents)) for p in range(int(processes))}
        if agents and processes
        else set()
    )
    if not expected or set(selected) != expected:
        problems.add("missing_or_unexpected_process")
    if not selected or any(s["seq"] != "final" for s in selected.values()):
        problems.add("missing_final")
    groups: dict[str, dict[str, dict[str, int]]] = {"all": {}, "window": {}}
    for snapshot in selected.values():
        seen = set()
        for sec, label, count, nanos in snapshot["rows"]:
            if not (
                label in {"ANSWERED", "NO_EVIDENCE", "TRANSPORT_ERROR"}
                or label.startswith(("DEGRADED:", "HTTP_"))
            ):
                problems.add("unknown_outcome")
            if (sec, label) in seen or count <= 0 or nanos < 0:
                problems.add("invalid_rows")
            seen.add((sec, label))
            for scope in ("all", "window"):
                if scope == "window" and not win[0] <= sec < win[1]:
                    continue
                value = groups[scope].setdefault(label, {"count": 0, "latency_sum_ns": 0})
                value["count"] += count
                value["latency_sum_ns"] += nanos
    total = sum(v["count"] for v in groups["all"].values())
    tests, errors = meta.get("tests"), meta.get("errors")
    if tests is None or errors is None or total != int(tests) + int(errors):
        problems.add("controller_count_mismatch_or_missing")
    if not snapshots:
        problems.add("legacy_30s_boundary_and_no_exact_sum")
    means = {}
    for scope, labels in groups.items():
        normal = [v for label, v in labels.items() if label in {"ANSWERED", "NO_EVIDENCE"}]
        successful = [
            v
            for label, v in labels.items()
            if label in {"ANSWERED", "NO_EVIDENCE"} or label.startswith("DEGRADED:")
        ]

        def average(values):
            count = sum(v["count"] for v in values)
            return sum(v["latency_sum_ns"] for v in values) / count / 1e6 if count else None

        means[scope] = {
            "normal_count": sum(v["count"] for v in normal),
            "normal_mean_ms": average(normal),
            "including_degraded_mean_ms": average(successful),
        }
    mean = means["window"]["normal_mean_ms"]
    return {
        "schema": "completion-second-v1" if snapshots else "legacy",
        "coverage": "sample" if problems else "census",
        "problems": sorted(problems),
        "processes": [list(identity) for identity in sorted(selected)],
        "by_reason": groups,
        "means": means,
        "k3_below_2000ms": mean < 2000 if mean is not None and not problems else None,
    }


def last_csv_snapshot(text: str) -> tuple[list[str], list[str]]:
    """프로세스 로그 하나에서 끝까지 찍힌 마지막 CSV 스냅샷의 분류 · 지연 줄을 꺼낸다.

    BUSINESS: **스냅샷은 누적이라 하나만 쓴다**(#428). 시나리오가 버킷마다 `CSV_SNAPSHOT_BEGIN` ~
              `CSV_SNAPSHOT_END`로 감싸 찍고, 프로세스가 덤프 도중 죽으면 끝 표시가 없는 덤프가
              남는다 — 그건 버리고 그 앞의 온전한 덤프를 쓴다. 로그 회전으로 시작 표시가 잘린
              덤프도 같은 이유로 버린다.

    Args:
        text: 프로세스 로그 하나의 전문.

    Returns:
        `(OUTCOME_CSV 줄, LATENCY_CSV 줄)`. 표시가 하나도 없는 로그(#428 이전 리비전)는
        태그 줄을 전부 돌려준다.
    """
    legacy: tuple[list[str], list[str]] = ([], [])
    current: tuple[list[str], list[str]] | None = None
    current_seq: str | None = None
    complete: tuple[list[str], list[str]] | None = None
    marked = False
    for line in text.splitlines():
        if "CSV_SNAPSHOT_BEGIN " in line:
            marked = True
            current_seq = line.split("CSV_SNAPSHOT_BEGIN ", 1)[1].strip()
            current = ([], [])
        elif "CSV_SNAPSHOT_END " in line:
            marked = True
            if current is not None and line.split("CSV_SNAPSHOT_END ", 1)[1].strip() == current_seq:
                complete = current
            current = None
        elif "OUTCOME_CSV " in line or "LATENCY_CSV " in line:
            index, tag = (0, "OUTCOME_CSV ") if "OUTCOME_CSV " in line else (1, "LATENCY_CSV ")
            value = line.split(tag, 1)[1]
            legacy[index].append(value)
            if current is not None:
                current[index].append(value)
    if not marked:
        return legacy
    return complete or ([], [])


def _log_texts(name: str, content: bytes) -> list[str]:
    """로그 파일 하나를 텍스트 목록으로 푼다. nGrinder는 에이전트 로그를 zip으로 내려준다."""
    if name.endswith(".zip") or content[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            return [zf.read(n).decode("utf-8", "replace") for n in zf.namelist()]
    return [content.decode("utf-8", "replace")]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument("--base", default=DEFAULT_BASE)
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    sub = parser.add_subparsers(dest="cmd", required=True)

    upload = sub.add_parser("upload")
    upload.add_argument("--scenario", choices=tuple(SCENARIOS), default="load")

    run = sub.add_parser("run")
    run.add_argument("--round-key", required=True)
    run.add_argument("--target-host", required=True)
    run.add_argument("--vusers", type=int, default=DEFAULT_VUSERS)
    run.add_argument("--processes", type=int, default=DEFAULT_PROCESSES)
    run.add_argument("--duration-sec", type=int, default=DEFAULT_DURATION_SEC)
    run.add_argument("--ramp-init", type=int, default=DEFAULT_RAMP_INIT)
    run.add_argument("--ramp-step", type=int, default=DEFAULT_RAMP_STEP)
    run.add_argument("--ramp-interval-ms", type=int, default=DEFAULT_RAMP_INTERVAL_MS)
    run.add_argument(
        "--no-ramp", action="store_true", help="스모크(README 4절)는 ramp-up 없이 돈다"
    )
    run.add_argument("--think-ms", type=int, default=3000)
    run.add_argument("--parallelism", default="unset")
    run.add_argument("--scenario", choices=tuple(SCENARIOS), default="load")
    run.add_argument("--stamp", default="", help="원본 파일 이름의 YYMMDD (기본 오늘)")
    run.add_argument("--similar-pct", type=int, default=None, help="캐시 회차: 0 · 25 · 50 · 75")
    run.add_argument("--pool-offset", type=int, default=0, help="캐시 회차: 고유 풀 시작 위치")
    run.add_argument(
        "--recycle-pool", action="store_true", help="캐시 회차: -embstub 회차 키에서만 쓴다"
    )
    run.add_argument("--poll-sec", type=int, default=20)
    run.add_argument(
        "--watch-hosts",
        action="store_true",
        help="앱·AI·발생기의 호스트 메모리와 발생기 CPU를 감시",
    )
    run.add_argument(
        "--loadgen-host-source",
        action="append",
        default=[],
        help="loadgen-controller=s3://... 또는 loadgen-agent=s3://...",
    )
    run.add_argument(
        "--watch-s3",
        default="",
        help="진단 회차: 측정 에이전트 결과 접두사 s3://<버킷>/measure/ai-capacity/result/<label>",
    )
    run.add_argument(
        "--force-abort-after-sec",
        type=int,
        default=0,
        help="스모크 전용: 이 초가 지나면 중단 경로(stop API)를 강제로 탄다",
    )
    run.add_argument("--grace-sec", type=int, default=600)

    fetch = sub.add_parser("fetch")
    fetch.add_argument("--test-id", required=True)
    fetch.add_argument("--round-key", required=True)
    fetch.add_argument("--stamp", default="")
    fetch.add_argument("--scenario", choices=tuple(SCENARIOS), default="load")

    summarize = sub.add_parser("summarize")
    summarize.add_argument("--round-key", required=True)
    summarize.add_argument("--stamp", required=True)

    args = parser.parse_args()
    if args.cmd == "run" and args.scenario == "cache" and args.similar_pct is None:
        parser.error("캐시 회차는 --similar-pct가 필요하다")
    handler = {
        "upload": cmd_upload,
        "run": cmd_run,
        "fetch": cmd_fetch,
        "summarize": cmd_summarize,
    }[args.cmd]
    return handler(args)


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
