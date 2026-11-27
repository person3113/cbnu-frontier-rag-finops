"""진단 호스트 감시의 오인 중단 방지와 실제 러너 중단·원본 경로를 검사합니다 (#481).

상위: pytest. 하위: round_abort, ngrinder_round, PowerShell 설정 헬퍼.
단계: 커널 표본 재생 -> 지속 조건 -> stop 요청 -> 종료 이유 보존. AWS/LLM은 호출하지 않습니다.
"""

import importlib.util
import json
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / "measure" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def ra():
    return load("round_abort")


def host_csv(epochs, *, cpu=95, available=500):
    return "epoch|cpu_busy_ticks|cpu_total_ticks|mem_available_kb|mem_total_kb\n" + "\n".join(
        f"{t}|{cpu * t}|{100 * t}|{available}|1000" for t in epochs
    )


def test_host_memory_requires_sixty_seconds_and_ignores_pre_round(ra):
    text = host_csv(range(1000, 1060, 3), available=50)
    assert ra.system_host_abort("app", text, now=1059, start=1000) is None
    assert (
        ra.system_host_abort(
            "app", text + "\n1060|100700|106000|50|1000", now=1060, start=1000
        ).reason
        == "host_memory"
    )
    assert ra.system_host_abort("app", text, now=1060, start=1060) is None


@pytest.mark.parametrize("cpu", [40, 90, 94])
def test_cpu_below_95_does_not_stop_loadgen(ra, cpu):
    assert (
        ra.system_host_abort(
            "loadgen-agent",
            host_csv(range(1000, 1301, 3), cpu=cpu),
            now=1300,
            start=1000,
            loadgen=True,
        )
        is None
    )


def test_cpu_requires_120_seconds_and_never_stops_target_cpu(ra):
    text = host_csv(range(1000, 1121, 3))
    assert (
        ra.system_host_abort("loadgen-agent", text, now=1120, start=1000, loadgen=True).reason
        == "loadgen_cpu"
    )
    assert (
        ra.system_host_abort(
            "loadgen-agent", host_csv(range(1000, 1120, 3)), now=1119, start=1000, loadgen=True
        )
        is None
    )
    assert ra.system_host_abort("app", text, now=1120, start=1000) is None


def test_recovery_gaps_and_counter_reset_do_not_bridge_cpu_saturation(ra):
    # 한 표본만 낮아져도 지속 구간이 끊긴다. 누적값은 계속 증가한다.
    rows = [(t, 95 * t, 100 * t) for t in range(1000, 1121, 3)]
    rows = [(t, busy - (10 if t >= 1060 else 0), ticks) for t, busy, ticks in rows]
    text = "epoch|cpu_busy_ticks|cpu_total_ticks|mem_available_kb|mem_total_kb\n" + "\n".join(
        f"{t}|{b}|{n}|500|1000" for t, b, n in rows
    )
    assert ra.system_host_abort("loadgen-agent", text, now=1120, start=1000, loadgen=True) is None
    sparse = host_csv([1000, 1060, 1120], available=50)
    assert ra.system_host_abort("app", sparse, now=1120, start=1000) is None
    assert (
        ra.cpu_ratio(
            ra.HostSample(1000, 900, 1000, 500, 1000), ra.HostSample(1003, 1, 2, 500, 1000)
        )
        is None
    )


def test_missing_corrupt_old_and_future_samples_fail_as_collector(ra):
    for text in (
        None,
        "broken",
        host_csv([900]),
        host_csv([3000]),
        host_csv([1000]).replace("mem_total_kb", "old_column"),
    ):
        assert ra.system_host_abort("ai", text, now=1181, start=1000).reason == "collector"
    assert ra.system_host_abort("ai", None, now=1180, start=1000) is None


def test_kernel_parser_ignores_partial_and_impossible_rows(ra):
    text = host_csv([1000]) + "\n1003|1|2|\n1006|1|2|500|0\n1009|4|2|500|1000"
    assert len(ra.parse_host_csv(text)) == 1


def test_round_cpu_abort_sends_stop_and_saves_evidence(ra, monkeypatch, tmp_path):
    nr = load("ngrinder_round")
    clock = [1000]
    stops = []

    class Response:
        status_code = 200
        text = "ok"

        def __init__(self, value):
            self.value = value

        def json(self):
            return self.value

    class Client:
        def post(self, *args, **kwargs):
            return Response({"id": 7})

        def get(self, url):
            if url.endswith("sample"):
                return Response({"perf": {"totalStatistics": {"Tests": 10, "Errors": 0}}})
            return Response({"status": "CANCELED" if stops else "TESTING"})

        def put(self, url, params):
            stops.append((url, params))
            return Response({"success": True})

    def source(uri):
        if uri.endswith("containers.csv"):
            return f"{clock[0]}|api|0|false|running"
        if uri.endswith("docker.csv"):
            return f"{clock[0]}|api|1%|100MiB / 1GiB"
        return host_csv(range(1000, clock[0] + 1, 3), cpu=95 if "/loadgen/" in uri else 100)

    monkeypatch.setattr(ra, "s3_text", source)
    monkeypatch.setattr(nr.time, "time", lambda: clock[0])
    monkeypatch.setattr(nr.time, "sleep", lambda _: clock.__setitem__(0, clock[0] + 123))
    monkeypatch.setattr(nr, "login", lambda _: Client())
    monkeypatch.setattr(nr, "diag_profile_problems", lambda _: [])
    monkeypatch.setattr(nr, "build_perftest", lambda _: {})
    args = SimpleNamespace(
        round_key="dx-blocking-t1600-vu10-obs1-imp0-r1",
        watch_hosts=True,
        watch_s3="s3://b/result/run",
        loadgen_host_source=[
            "loadgen-controller=s3://b/loadgen/c/host.csv",
            "loadgen-agent=s3://b/loadgen/a/host.csv",
        ],
        force_abort_after_sec=0,
        vusers=10,
        base="unused",
        stamp="test",
        out_dir=tmp_path,
        poll_sec=20,
        duration_sec=870,
        grace_sec=600,
    )
    assert nr.cmd_run(args) == 4
    assert stops == [("/perftest/api/7", {"action": "stop"})]
    saved = json.loads((tmp_path / f"test-ngrinder-{args.round_key}.json").read_text())
    assert saved["abort"]["reason"] == "loadgen_cpu"
    assert saved["abort"]["stopResponse"].startswith("200")
    assert list(tmp_path.glob("*loadgen-agent-host.csv"))


def test_missing_host_evidence_refuses_before_test_creation(ra, monkeypatch, tmp_path):
    nr = load("ngrinder_round")
    monkeypatch.setattr(nr, "diag_profile_problems", lambda _: [])
    monkeypatch.setattr(nr, "login", lambda _: pytest.fail("감시 표본 없이 로그인/부하 생성 금지"))
    monkeypatch.setattr(ra, "s3_text", lambda _: None)
    args = SimpleNamespace(
        round_key="dx-blocking-t1600-vu10-obs1-imp0-r1",
        watch_hosts=True,
        watch_s3="s3://b/result/run",
        loadgen_host_source=[
            "loadgen-controller=s3://b/loadgen/c/host.csv",
            "loadgen-agent=s3://b/loadgen/a/host.csv",
        ],
        force_abort_after_sec=0,
        vusers=10,
    )
    assert nr.cmd_run(args) == 3


@pytest.mark.skipif(not shutil.which("bash"), reason="Bash 필요")
@pytest.mark.parametrize(
    "filename",
    ["scripts/measure/ai-capacity-agent.sh", "infra/terraform/loadgen-user-data.sh.tftpl"],
)
def test_real_kernel_sampling_awk_does_not_count_guest_twice(filename, tmp_path, ra):
    source = (ROOT / filename).read_text(encoding="utf-8")
    command = re.search(r"(?m)^ +awk -v now=[\s\S]*?^\s*/proc/stat >> [^\n]*", source).group()
    assert len(command.splitlines()) <= 6
    memory = tmp_path / "meminfo"
    memory.write_text("MemTotal: 1000 kB\nMemAvailable: 51 kB\n")
    stats = tmp_path / "stat"
    stats.write_text("cpu 100 20 30 800 20 5 5 20 50 10\n")
    output = tmp_path / "host.csv"
    command = command.replace("/proc/meminfo", shlex.quote(memory.as_posix())).replace(
        "/proc/stat", shlex.quote(stats.as_posix())
    )
    preamble = (
        f"OUT_DIR={shlex.quote(tmp_path.as_posix())}; FILE_PREFIX=test; "
        f"file={shlex.quote(output.as_posix())}; now=1000; "
    )
    # Windows의 이름 검색은 PATH보다 System32의 WSL bash를 먼저 고를 수 있다.
    result = subprocess.run(
        [shutil.which("bash"), "-c", preamble + command], capture_output=True, timeout=10
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    if filename.startswith("scripts"):
        output = tmp_path / "test-host.csv"
    values = output.read_text().strip().split("|")
    assert list(map(int, values[1:])) == [180, 1000, 51, 1000]


def test_manifest_pins_host_watch_and_collector_code(ra):
    dm = load("diag_manifest")
    observability = {
        "hostWatch": ra.host_watch_contract(),
        "loadgenUserDataSha256": dm.sha256_file(
            ROOT / "infra/terraform/loadgen-user-data.sh.tftpl"
        ),
    }
    assert dm.watch_problems({"observability": observability}) == []
    assert dm.watch_problems({})
    observability["hostWatch"]["loadgenCpuSeconds"] = 1
    assert dm.watch_problems({"observability": observability})


@pytest.mark.skipif(not shutil.which("powershell"), reason="Windows PowerShell 필요")
@pytest.mark.parametrize(
    "enabled,latency,circuit,accepted",
    [
        ("true", "1100", "false", True),
        ("true", "1100", "true", False),
        ("true", "1000", "false", False),
        ("false", "1100", "false", False),
    ],
)
def test_fixed_delay_preflight_checks_actual_mode_delay_and_circuit(
    enabled, latency, circuit, accepted
):
    helper = (ROOT / "scripts/ops/queue-round-config.ps1").as_posix()
    command = (
        f". '{helper}'; $a = @{{aiFixedDelay=@{{enabled='{enabled}';latency_ms='{latency}'}};"
        f"aiCircuit=@{{enabled='{circuit}'}}}}; "
        "try { Assert-FixedDelayConfig $a $true 1100; exit 0 } catch { exit 3 }"
    )
    result = subprocess.run(
        ["powershell", "-NoProfile", "-Command", command], capture_output=True, timeout=30
    )
    assert result.returncode == (0 if accepted else 3)
