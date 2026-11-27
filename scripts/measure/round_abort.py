"""
이 모듈은 측정 계층에서 **진단 회차 도중 중단 조건에 닿았는지 판정합니다** (#463).

상위(호출자): scripts/measure/ngrinder_round.py `cmd_run` 폴링 루프(`dx-` 회차 키만)
하위(협력 모듈): nGrinder Controller 3.5.8 `/perftest/api/{id}/sample`(누적 Tests · Errors) ·
                 측정 에이전트(`ai-capacity-agent.sh`)가 S3에 30초마다 올리는 `<label>-docker.csv` ·
                 `<label>-containers.csv`(두 호스트) · aws-cli(`s3 cp`)
워크플로우 단계: run-queue-round.ps1 -> ngrinder_round.py run -> [여기서 판정] ->
                 중단이면 stop API -> 원본 수신(fetch)은 그대로 -> 부하 후 스냅샷

BUSINESS: **조건은 계약이 정한다**(`contracts/load-test.md` 13절 "중단 조건").
          HTTP · 전송 에러율 1% **초과**가 60초 지속, 컨테이너 메모리 한도의 90% **이상**이
          60초 지속, OOM · 재시작 · 수집기 실패는 즉시. CPU 100% · 큐 저하로는 멈추지 않는다
          — 관측 대상이다.

BUSINESS: **판정은 시계를 읽지 않는 순수 함수다.** 시각을 인자로 받아야 59초/60초 ·
          1.0%/1.01% 경계를 테스트로 고정할 수 있다(`apps/ai/tests/test_round_abort.py`).
          입출력은 `s3_text` 하나뿐이다.

NOTE: **에러는 nGrinder의 `Errors`다.** 시나리오가 `HTTP_<코드>`에 `setSuccess(false)`, 전송 실패에
      예외를 다시 던져(`recommendation-load.groovy`) Controller가 둘 다 에러로 센다 — 계약 9절의
      에러 정의와 같다. `200` + `DEGRADED`는 에러가 아니다.
"""

from __future__ import annotations

import csv
import io
import re
import subprocess
from collections.abc import Iterable
from dataclasses import dataclass

ERROR_RATE_LIMIT = 0.01  # 초과면 위반
MEMORY_RATIO_LIMIT = 0.90  # 이상이면 위반
SUSTAIN_SECONDS = 60
# 에이전트가 30초마다 올린다. 네 번 연속 빠지면(120초) 표본이 끊긴 것으로 본다.
COLLECTOR_STALE_SECONDS = 120
# Controller 표본 API가 연달아 실패하면 에러율을 판정할 수 없다 — 그것도 수집기 실패다.
NGRINDER_FAIL_LIMIT = 3

# #481: CPU의 짧은 튐과 S3 업로드 지연으로 회차를 오인 중단하지 않는다.
HOST_AVAILABLE_RATIO_LIMIT = 0.05
HOST_MEMORY_SECONDS = 60
LOADGEN_CPU_RATIO_LIMIT = 0.95
LOADGEN_CPU_SECONDS = 120
HOST_STALE_SECONDS = 180
HOST_SAMPLE_MAX_GAP_SECONDS = 15

_UNITS = {
    "b": 1,
    "kib": 1024,
    "mib": 1024**2,
    "gib": 1024**3,
    "tib": 1024**4,
    "kb": 1000,
    "mb": 1000**2,
    "gb": 1000**3,
    "tb": 1000**4,
}
_SIZE = re.compile(r"^\s*([0-9.]+)\s*([a-zA-Z]+)\s*$")


@dataclass(frozen=True)
class Abort:
    """중단 판정 하나. `reason`은 원본 · 로그에서 찾을 고정 문자열이다."""

    reason: str  # error_rate | memory | oom | restart | container_down | collector
    detail: str
    at_epoch: float


# ---- 지속 조건 -------------------------------------------------------------------------------


def sustained_since(since: float | None, now: float, breached: bool | None) -> float | None:
    """위반이 시작된 시각을 갱신합니다.

    Args:
        since: 지금까지 이어진 위반의 시작 시각. 위반 중이 아니면 `None`.
        now: 이번 표본 시각.
        breached: 이번 표본의 위반 여부. `None`은 판정할 표본이 없었다는 뜻이라 상태를 그대로 둔다
            — 그 구간에 완료된 요청이 0건이면 에러율이 정의되지 않는다.
    """
    if breached is None:
        return since
    if not breached:
        return None
    return now if since is None else since


def held(since: float | None, now: float) -> bool:
    """위반이 60초 이상 이어졌는지 봅니다. 59초는 아니고 60초는 맞습니다."""
    return since is not None and now - since >= SUSTAIN_SECONDS


# ---- 에러율 ----------------------------------------------------------------------------------


def error_rate_breached(tests: int, errors: int) -> bool | None:
    """한 구간의 에러율이 1%를 넘는지 봅니다. 완료 0건이면 `None`입니다.

    nGrinder의 `Tests`는 성공 수다. 완료 요청은 `Tests + Errors`다(`summarize_exact`와 같은 분모).
    """
    total = tests + errors
    if total <= 0:
        return None
    return errors / total > ERROR_RATE_LIMIT


def sample_totals(sample: dict) -> tuple[int, int] | None:
    """`/perftest/api/{id}/sample` 응답에서 회차 누적 `(Tests, Errors)`를 꺼냅니다.

    NOTE: **3.5.8 응답 모양은 2026-10-28 스모크로 실측했다**(#463). 최상위는 `agent` · `perf` ·
          `status`이고, `perf.totalStatistics`가 회차 누적 합계다. `Tests` · `Errors`는 실수
          (`26.0`)로 온다. 없으면 테스트별 `cumulativeStatistics`를 더한다. 둘 다 없으면 `None`
          — 판정할 수 없으니 호출자가 수집기 실패로 센다. `lastSampleStatistics`는 표본 하나라
          쓰지 않는다. 원본은 감시 기록(`<stamp>-watch-<key>.jsonl`)의 첫 줄에 남는다.
    """
    perf = sample.get("perf") if isinstance(sample, dict) else None
    if not isinstance(perf, dict):
        return None
    total = perf.get("totalStatistics")
    if isinstance(total, dict) and "Tests" in total and "Errors" in total:
        return int(total["Tests"]), int(total["Errors"])
    rows = perf.get("cumulativeStatistics")
    if isinstance(rows, list) and rows and all(isinstance(r, dict) for r in rows):
        if all("Tests" in r and "Errors" in r for r in rows):
            return sum(int(r["Tests"]) for r in rows), sum(int(r["Errors"]) for r in rows)
    return None


@dataclass
class ErrorRateWatch:
    """폴링마다 누적값의 차이로 그 구간의 에러율을 보고, 위반이 60초 이어지면 중단합니다.

    NOTE: 지속 시간은 **위반을 처음 본 폴링 시각부터** 잰다. 그 구간의 앞부분도 위반이었을 수 있어
          실제 지속은 60초 + 폴링 간격까지 길어질 수 있다 — 일찍 끊기보다 늦게 끊는 쪽이다.
    """

    prev: tuple[int, int] | None = None
    since: float | None = None
    failures: int = 0

    def observe(self, now: float, totals: tuple[int, int] | None) -> Abort | None:
        if totals is None:
            self.failures += 1
            if self.failures >= NGRINDER_FAIL_LIMIT:
                detail = f"nGrinder 표본 {self.failures}회 연속 실패 — 에러율 판정 불가"
                return Abort("collector", detail, now)
            return None
        self.failures = 0
        if self.prev is None:
            self.prev = totals
            return None
        tests, errors = totals[0] - self.prev[0], totals[1] - self.prev[1]
        self.prev = totals
        self.since = sustained_since(self.since, now, error_rate_breached(tests, errors))
        if held(self.since, now):
            last = f"{errors}/{tests + errors}"
            detail = f"에러율 1% 초과가 {now - self.since:.0f}초 지속 (마지막 구간 {last})"
            return Abort("error_rate", detail, now)
        return None


# ---- 메모리 · 컨테이너 ------------------------------------------------------------------------


def parse_size(text: str) -> float:
    """`docker stats`의 크기 문자열(`512MiB` · `1.5GiB` · `800kB`)을 바이트로 바꿉니다."""
    match = _SIZE.match(text)
    if not match or match.group(2).lower() not in _UNITS:
        raise ValueError(f"크기를 읽을 수 없다: {text!r}")
    return float(match.group(1)) * _UNITS[match.group(2).lower()]


def parse_docker_csv(text: str) -> list[tuple[int, str, float]]:
    """에이전트 `<label>-docker.csv`를 `(epoch, 이름, 메모리 비율)`로 읽습니다.

    줄 모양은 `epoch|container|cpu|used / limit`이다.

    머리글 · 깨진 줄은 건너뛴다. 업로드 도중의 마지막 줄이 잘려 올 수 있다.
    """
    rows = []
    for line in text.splitlines():
        parts = line.split("|")
        if len(parts) != 4 or not parts[0].isdigit() or "/" not in parts[3]:
            continue
        used, limit = parts[3].split("/", 1)
        try:
            ratio = parse_size(used) / parse_size(limit)
        except (ValueError, ZeroDivisionError):
            continue
        rows.append((int(parts[0]), parts[1], ratio))
    return rows


def memory_abort(rows: Iterable[tuple[int, str, float]], start_epoch: float) -> Abort | None:
    """회차 시작 뒤 표본에서 한 컨테이너라도 한도의 90% 이상이 60초 이어졌는지 봅니다.

    표본 시각은 에이전트 쪽 epoch이다. 한 번이라도 90% 아래 표본이 끼면 다시 센다.
    """
    since: dict[str, float | None] = {}
    for epoch, name, ratio in sorted(r for r in rows if r[0] >= start_epoch):
        since[name] = sustained_since(since.get(name), epoch, ratio >= MEMORY_RATIO_LIMIT)
        if held(since[name], epoch):
            return Abort(
                "memory",
                f"{name} 메모리 한도의 {ratio:.1%} — 90% 이상이 {epoch - since[name]:.0f}초 지속",
                epoch,
            )
    return None


def parse_containers_csv(text: str) -> list[tuple[int, str, int, bool, str]]:
    """`<label>-containers.csv`(`epoch|container|restart_count|oom_killed|status`)를 읽습니다."""
    rows = []
    for line in text.splitlines():
        parts = line.split("|")
        if len(parts) != 5 or not parts[0].isdigit() or not parts[2].isdigit():
            continue
        rows.append((int(parts[0]), parts[1], int(parts[2]), parts[3] == "true", parts[4]))
    return rows


def container_abort(
    rows: Iterable[tuple[int, str, int, bool, str]], start_epoch: float
) -> Abort | None:
    """OOM · 재시작 · 내려간 컨테이너를 찾습니다. 하나라도 있으면 즉시 중단입니다.

    재시작 기준값은 **회차 시작 직전의 마지막 표본**이다(없으면 시작 뒤 첫 표본).
    회차 전에 이미 있던 재시작으로 끊지 않는다.
    """
    baseline: dict[str, int] = {}
    for epoch, name, restarts, oom, status in sorted(rows):
        if epoch < start_epoch:
            baseline[name] = restarts
            continue
        base = baseline.setdefault(name, restarts)
        if oom:
            return Abort("oom", f"{name} OOMKilled", epoch)
        if restarts > base:
            return Abort("restart", f"{name} 재시작 {base} -> {restarts}", epoch)
        if status != "running":
            return Abort("container_down", f"{name} 상태 {status}", epoch)
    return None


def collector_abort(
    latest_epoch: int | None, now: float, watch_start: float, source: str
) -> Abort | None:
    """에이전트 표본이 120초 넘게 새로 오지 않으면 수집기 실패입니다.

    감시를 시작하고 120초 동안은 파일이 아직 없어도 기다린다(첫 업로드 주기).
    """
    reference = latest_epoch if latest_epoch is not None else watch_start
    if now - reference > COLLECTOR_STALE_SECONDS:
        last = "없음" if latest_epoch is None else f"{now - latest_epoch:.0f}초 전"
        return Abort("collector", f"{source} 표본이 끊겼다 (마지막 {last})", now)
    return None


# ---- 입출력 ----------------------------------------------------------------------------------


def s3_text(uri: str) -> str | None:
    """S3 객체 하나를 텍스트로 받습니다. 없거나 실패하면 `None`입니다(수집기 판정이 처리한다)."""
    try:
        completed = subprocess.run(  # noqa: S603
            [
                "aws",
                "s3",
                "cp",
                uri,
                "-",
                "--only-show-errors",
                "--cli-connect-timeout",
                "5",
                "--cli-read-timeout",
                "10",
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=25,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return completed.stdout if completed.returncode == 0 else None


def host_sources(prefix: str) -> list[tuple[str, str, str]]:
    """측정 에이전트 결과 접두사에서 `(호스트, docker.csv URI, containers.csv URI)`를 만듭니다.

    `prefix`는 `s3://<버킷>/measure/ai-capacity/result/<label>`이다. 앱 쪽은 그 바로 아래, AI 쪽은
    `ai/` 아래에 `<label>-ai-` 접두사로 올린다(`ai-capacity-agent.sh` `FILE_PREFIX`).
    """
    prefix = prefix.rstrip("/")
    label = prefix.rsplit("/", 1)[1]
    return [
        ("app", f"{prefix}/{label}-docker.csv", f"{prefix}/{label}-containers.csv"),
        ("ai", f"{prefix}/ai/{label}-ai-docker.csv", f"{prefix}/ai/{label}-ai-containers.csv"),
    ]


def host_abort(
    host: str, docker_text: str | None, containers_text: str | None, *, now: float, start: float
) -> Abort | None:
    """호스트 하나의 에이전트 표본으로 수집기 · 컨테이너 · 메모리 조건을 차례로 봅니다."""
    stats = parse_docker_csv(docker_text or "")
    states = parse_containers_csv(containers_text or "")
    for source, rows in ((f"{host} docker stats", stats), (f"{host} containers", states)):
        latest = max((r[0] for r in rows), default=None)
        abort = collector_abort(latest, now, start, source)
        if abort:
            return abort
    return container_abort(states, start) or memory_abort(stats, start)


@dataclass(frozen=True)
class HostSample:
    """호스트의 커널 누적값과 가용 메모리입니다. 과거 4열 자료는 새 감시 증거로 쓰지 않습니다."""

    epoch: int
    busy: int
    ticks: int
    available: int
    memory: int


def parse_host_csv(text: str) -> list[HostSample]:
    """호스트 CSV 5열을 읽고 깨진 줄·중복 시각을 제거합니다."""
    rows = {}
    for row in csv.DictReader(io.StringIO(text), delimiter="|"):
        try:
            sample = HostSample(
                *(
                    int(row[k])
                    for k in (
                        "epoch",
                        "cpu_busy_ticks",
                        "cpu_total_ticks",
                        "mem_available_kb",
                        "mem_total_kb",
                    )
                )
            )
        except (ValueError, TypeError, KeyError):
            continue
        if (
            sample.epoch >= 0
            and 0 <= sample.busy <= sample.ticks
            and sample.ticks > 0
            and 0 <= sample.available <= sample.memory
            and sample.memory > 0
        ):
            rows[sample.epoch] = sample
    return sorted(rows.values(), key=lambda row: row.epoch)


def cpu_ratio(previous: HostSample, current: HostSample) -> float | None:
    """인접 커널 tick의 차이로 CPU 비율을 구합니다. 재시작·표본 간격 초과는 판정하지 않습니다."""
    elapsed = current.epoch - previous.epoch
    ticks, busy = current.ticks - previous.ticks, current.busy - previous.busy
    if not 0 < elapsed <= HOST_SAMPLE_MAX_GAP_SECONDS or ticks <= 0 or not 0 <= busy <= ticks:
        return None
    return busy / ticks


def system_host_abort(
    host: str, text: str | None, *, now: float, start: float, loadgen: bool = False
) -> Abort | None:
    """호스트 가용 메모리와 발생기 CPU를 지속 시간으로 판정합니다. 앱·AI CPU는 끊지 않습니다."""
    rows = [r for r in parse_host_csv(text or "") if r.epoch <= now + 15]
    latest = max((r.epoch for r in rows), default=start)
    if now - latest > HOST_STALE_SECONDS:
        return Abort("collector", f"{host} 호스트 표본이 {HOST_STALE_SECONDS}초 넘게 끊겼다", now)
    memory_since = cpu_since = None
    previous = None
    for row in (r for r in rows if r.epoch >= start):
        # 표본이 없는 구간을 위반이 이어졌다는 증거로 쓰지 않는다.
        if previous and row.epoch - previous.epoch > HOST_SAMPLE_MAX_GAP_SECONDS:
            memory_since = cpu_since = None
        memory_since = sustained_since(
            memory_since, row.epoch, row.available / row.memory <= HOST_AVAILABLE_RATIO_LIMIT
        )
        if memory_since is not None and row.epoch - memory_since >= HOST_MEMORY_SECONDS:
            return Abort(
                "host_memory", f"{host} 가용 메모리 5% 이하 {HOST_MEMORY_SECONDS}초 지속", row.epoch
            )
        ratio = cpu_ratio(previous, row) if previous else None
        if ratio is None:
            cpu_since = None
        elif loadgen:
            cpu_since = sustained_since(cpu_since, previous.epoch, ratio >= LOADGEN_CPU_RATIO_LIMIT)
            if cpu_since is not None and row.epoch - cpu_since >= LOADGEN_CPU_SECONDS:
                return Abort(
                    "loadgen_cpu", f"{host} CPU 95% 이상 {LOADGEN_CPU_SECONDS}초 지속", row.epoch
                )
        previous = row
    return None


def host_watch_contract() -> dict:
    """새 manifest에 기록할 감시 경계를 반환합니다. 실행 상한과 제품 정책은 바꾸지 않습니다."""
    return {
        "version": 1,
        "hostAvailableRatio": HOST_AVAILABLE_RATIO_LIMIT,
        "hostMemorySeconds": HOST_MEMORY_SECONDS,
        "loadgenCpuRatio": LOADGEN_CPU_RATIO_LIMIT,
        "loadgenCpuSeconds": LOADGEN_CPU_SECONDS,
        "hostStaleSeconds": HOST_STALE_SECONDS,
        "sampleMaxGapSeconds": HOST_SAMPLE_MAX_GAP_SECONDS,
    }
