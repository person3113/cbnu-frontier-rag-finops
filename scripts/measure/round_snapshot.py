"""
이 스크립트는 측정 계층에서 **부하 회차의 스냅샷을 부하 전·후 같은 명령으로** 뜹니다 (#210).

상위(호출자): 사람이 직접 실행한다. 회차 절차의 첫 단계와 마지막 단계에 각각 한 번씩 돈다
하위(협력 모듈): 앱 `/actuator/prometheus` · AI `/internal/metrics` · aws-cli(s3 · cloudwatch) ·
                 terraform output(인스턴스 ID) · `round-snapshot-agent.sh`(배포: 앱 인스턴스) ·
                 `kafka-snapshot-agent.sh`(배포: 브로커 인스턴스, #286) ·
                 `docker exec`(로컬 모드의 Kafka CLI, #286)
워크플로우 단계: [부하 전 스냅샷 · 프리플라이트] -> nGrinder 회차(#209) -> [부하 후 스냅샷] ->
                 판정 리포트(#35)

BUSINESS: **`impl=kafka` 회차에는 앱·AI 지표에 없는 상태가 있다**(#286) — 토픽이 몇 개 파티션으로
          만들어졌는지, 컨슈머 그룹에 누가 붙어 파티션을 배정받았는지, `max.poll.records`가 몇으로
          떴는지. 브로커를 내리면 로그도 그룹 상태도 같이 사라져 회차가 끝난 뒤엔 되짚을 수 없다.
          그리고 #196이 찾은 조용한 실패(`__consumer_offsets` 누락 -> 아무 그룹도 조인 못 함)를
          **부하를 걸기 전에** 여기서 잡는다. `impl`이 `kafka`가 아니면 이 확장은 통째로 스킵하고
          실패하지 않는다 — 같은 스크립트가 양쪽 회차를 돌아야 1차·2차 원본의 형식이 같다.

BUSINESS: **빠뜨린 항목은 회차가 끝난 뒤엔 되짚을 수 없다.** 크레딧 잔량도 대기 레지스트리
          크기도 그 시점에만 존재한다. 손으로 curl을 치는 절차로 두면 회차마다 다른 항목이
          빠지고, 그러면 `K-7`이 비교하는 두 회차가 같은 조건이었다는 근거가 남지 않는다
          (`contracts/load-test.md` 7절, `ARCHITECTURE.md` 8절).

BUSINESS: **프리플라이트 가드가 이 스크립트의 핵심이다.** 스텁인 줄 알고 돌린 실호출 회차가
          약 399,000원이다(ADR-004, #175 · #177). 그래서 `--phase before`가 스텁 여부와 arm
          노브를 **측정 원본에서** 확인하고, 어긋나면 종료 코드 3으로 멈춘다 — 부하를 걸기
          전에 멈추는 것이 목적이라 경고만 찍고 0을 돌려주지 않는다.

NOTE: **비용 0원이다.** 받는 것은 두 서버의 지표 본문과 CloudWatch 기본 지표(5분 주기)뿐이고,
      LLM도 호출하지 않는다. 상세 모니터링(1분)은 과금 대상이라 켜지 않았다.

NOTE: **CloudWatch는 `--phase after`에서만 뜬다.** 기본 모니터링이 5분 주기라 부하 전 시점에는
      회차 구간의 데이터포인트가 아직 없고, after 한 번이 회차 구간 전체를 덮는다. 그래서
      계약 8절의 CloudWatch 파일 이름에도 `before`/`after` 토큰이 없다. **부하 종료 후
      5~10분을 기다린 뒤 after를 뜬다** — 종료 직후에는 마지막 구간이 아직 안 올라와 있다.

실행 방법 (저장소 루트에서):

    # 로컬 스택 회차 (예비 회차 #119 · 단일 호스트)
    apps/ai/.venv/Scripts/python.exe scripts/measure/round_snapshot.py \
        --round-key blocking-a-vu1000 --phase before

    # 배포 스택 회차 (본 측정 #35 · #36). 인스턴스가 S3로 올린 것을 받아 온다
    apps/ai/.venv/Scripts/python.exe scripts/measure/round_snapshot.py \
        --round-key inmemory-c-vu1000 --phase after --mode deploy

    # Kafka 회차 — impl이 kafka면 위 항목에 Kafka 가드와 `kafka-<회차키>-*.json`이 더해진다
    apps/ai/.venv/Scripts/python.exe scripts/measure/round_snapshot.py \
        --round-key kafka-c-vu1000 --phase before
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

_REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_OUT_DIR = _REPO_ROOT / "_docs" / "reports" / "raw"
DEFAULT_QUERY_FILE = Path(__file__).resolve().parent / "queries" / "load-queries.txt"
TERRAFORM_DIR = _REPO_ROOT / "infra" / "terraform"

LOCAL_API_BASE = "http://localhost:8080"
LOCAL_AI_BASE = "http://localhost:8000"

# 배포 모드에서 인스턴스 측 에이전트와 주고받는 S3 접두사. 요청과 결과를 나눈 이유는
# 인스턴스 역할에 DeleteObject가 없어서다(`infra/terraform/iam.tf`) — 요청 파일이 남으므로
# "이 요청이 처리됐는가"를 삭제가 아니라 **결과 쪽 nonce 일치**로 판정한다.
S3_REQUEST_PREFIX = "snapshots/request"
S3_RESULT_PREFIX = "snapshots/result"

# 배포 모드에서 결과를 기다리는 기본 상한. 에이전트 폴링 주기가 15초라 그 배수로 둔다.
DEFAULT_DEPLOY_TIMEOUT_SECONDS = 360

# CloudWatch 조회 구간의 기본 길이. 회차 하나(기동 + 워밍업 + 본 측정)를 덮는 값이고
# `scripts/ops/loadgen-vitals.ps1`과 같은 기준이다.
DEFAULT_CLOUDWATCH_HOURS_BACK = 3

# 기본 모니터링 주기. 이 값보다 짧은 구간은 데이터포인트가 아예 없다.
CLOUDWATCH_PERIOD_SECONDS = 300


# Tomcat이 스레드 풀이 없을 때 스레드 지표 자리에 넣는 "해당 없음" 값. arm D에서만 본다.
VIRTUAL_THREAD_SENTINEL = -1

# ---- arm 표 (`contracts/load-test.md` 3절) --------------------------------------------------
#
# BUSINESS: **회차 키가 곧 기대값의 인덱스다.** 스냅샷이 arm 표와 다른 값으로 떴는데 파일
#           이름에 `-a-`가 붙어 있으면 그 이름이 거짓말을 하고, 리포트는 그 거짓말을 그대로
#           옮긴다. 그래서 이름에서 기대값을 끌어내 측정 원본과 대조한다.
#
# NOTE: `queue_knobs=False`인 arm에서는 `parallelism` · `capacity` · `retry` · `dlq_capacity`
#       라벨이 **비어 있어야** 한다. `blocking`에는 큐가 없어 읽는 코드가 없고, `0`으로 채우면
#       리포트에서 "용량 0인 큐"로 읽힌다(#213, 계약 3절).
#
# NOTE: **arm D(가상 스레드, ADR-031)에서 Tomcat 스레드 지표는 사라지지 않고 `-1`로 뜬다.**
#       요청 실행기가 ThreadPoolExecutor가 아니라 VirtualThreadExecutor라 셀 풀이 없고,
#       Tomcat이 그 자리에 "해당 없음" 센티넬을 넣는다 — 실측으로 확인했다(#316,
#       `VirtualThreadArmTest`). 그래서 arm D의 기대값은 `200`도 `400`도 아닌 `-1`이고,
#       원본에는 그 숫자가 아니라 `"absent"`를 적는다. `-1`을 그대로 남기면 리포트의 평균에
#       음수가 섞인다.
ARM_TABLE: dict[str, dict[str, object]] = {
    "a": {"tomcat_threads_max": 200, "queue_knobs": False, "thread_pool": True},
    "b": {"tomcat_threads_max": 400, "queue_knobs": False, "thread_pool": True},
    "c": {"tomcat_threads_max": 200, "queue_knobs": True, "thread_pool": True},
    "d": {
        "tomcat_threads_max": VIRTUAL_THREAD_SENTINEL,
        "queue_knobs": False,
        "thread_pool": False,
    },
}

# 큐 회차의 검색 거리 상한(`RETRIEVAL_MAX_DISTANCE`, 계약 3절). 코사인 거리의 최대값이라 스텁
# 임베딩으로도 검색이 늘 근거 5건을 채운다. 운영값(0.38)으로 뜨면 전 요청이 `NO_EVIDENCE`로 끝나
# LLM 스텁 지연(1.1초)이 한 번도 안 걸린다(#119). arm과 무관하게 네 arm이 같은 값이다.
QUEUE_ROUND_RETRIEVAL_MAX_DISTANCE = 2.0

# 스레드 지표가 의미를 잃었을 때 원본에 적는 값. `0`으로 적으면 "놀고 있었다"로 읽히고
# `-1`을 그대로 적으면 집계에 음수가 섞인다 — 크레딧 지표에 이미 쓰는 규칙과 같다(계약 7절).
ABSENT = "absent"

# 회차 키가 허용하는 큐 구현체. 계약 8절의 `<impl>` 자리와 같은 목록이다.
KNOWN_IMPLS = ("blocking", "inmemory", "kafka")

ROUND_KEY_PATTERN = re.compile(
    r"^(?P<impl>[a-z]+)-(?P<arm>[a-z])-vu(?P<vusers>\d+)(?:-p(?P<parallelism>\d+))?$"
)

# ---- 진단·튜닝 회차 키 (`contracts/load-test.md` 13절, #458) ----------------------------------
#
# BUSINESS: **arm 문자 대신 노브 값을 이름에 싣는다.** A 탐색(#459)은 스레드 200~800, C 탐색(#460)은
#           워커 12~384를 돈다. 위 arm 키는 arm마다 고정값이라(`a`=200 · `b`=400) 그 이름으로 300을
#           돌리면 이름이 거짓말을 하고, 과거 판정 회차의 `-a-`·`-b-`와도 섞인다. 그래서 접두
#           `dx-`로
#           비교군을 가르고 스레드 · 워커 · 관측 · 개선 · 반복 번호를 전부 이름에 둔다.
#
# NOTE: `t<N>`은 `SERVER_TOMCAT_THREADS_MAX`, `tvirt`는 가상 스레드(옛 arm D)다. `-p<N>`은 큐
#       구현에서만
#       붙고 빠지면 안 된다 — 빠진 큐 회차는 기본값 3인지 잊은 것인지 이름만으로 갈리지 않는다.
DIAG_ROUND_KEY_PATTERN = re.compile(
    r"^dx-(?P<impl>[a-z]+)-t(?P<threads>\d+|virt)(?:-p(?P<parallelism>\d+))?"
    r"-(?:vu(?P<vusers>\d+)|rps(?P<arrival_rate>[1-9]\d*))-obs(?P<obs>[01])-imp(?P<improved>[01])-r(?P<rep>\d+)$"
)

# 진단 회차에서 키에 없는 큐 노브의 고정값(#458 — C 탐색은 워커만 움직인다).
DIAG_INMEMORY_CAPACITY = 10

# CloudWatch에서 인스턴스별로 나눠 받는 지표. 크레딧 둘은 **버스터블(T) 계열에서만** 나온다 —
# 없으면 "재지 않았다"가 아니라 "이 타입은 내지 않는다"로 기록해야 한다(계약 7절).
CLOUDWATCH_METRICS = ("CPUUtilization", "CPUCreditBalance", "CPUSurplusCreditBalance")

# terraform output 이름과 계약 8절의 `<host>` 토큰을 잇는 표. 온디맨드 기동이라 인스턴스 ID가
# 회차마다 바뀌므로 ID를 스크립트에 박지 않는다(#210 위험 항목).
CLOUDWATCH_HOSTS: dict[str, str] = {
    "edge": "edge_instance_id",
    "app": "app_instance_id",
    "ai": "ai_instance_id",
    "broker": "broker_instance_id",
    "obs": "obs_instance_id",
}

# 앞단이 이 CPU를 넘겼으면 그 회차는 큐가 아니라 프록시를 잰 값이다(`ARCHITECTURE.md` 1절).
# `t4g.small`의 기준 CPU는 20%지만, 판정 기준은 "포화했나"라서 버스트 구간을 포함해 본다.
EDGE_SATURATION_PERCENT = 80.0

# 브로커도 같은 기준으로 본다. 브로커가 먼저 포화하면 그 점은 파티션 병렬성이 아니라 **브로커를 잰
# 값**이다(`load-test.md` 6절 "12에서 브로커가 먼저 포화할 수 있다"). `c7i-flex`는 기준 CPU가 40%인
# flex 계열이라 이 값도 버스트 구간을 포함해 "포화했나"만 본다.
BROKER_SATURATION_PERCENT = 80.0

# ---- Kafka 회차 확장 (#286) ------------------------------------------------------------------
#
# NOTE: 이름 · 값은 `contracts/queue.md` 6절(Kafka 전용 키 · 컨슈머 값 넷)과 10절(Kafka 브로커 값)이
#       정본이다. `application.yml`을 읽지 않고 상수로 둔 이유는, 이 스크립트가 **설정 파일이 아니라
#       측정 원본**에서 확인하는 자리라서다 — 앱이 다른 이름으로 떴다면 그것이 가드에 걸려야 한다.
KAFKA_COMMAND_TOPIC = "recommendation-command"
KAFKA_REPLY_TOPIC = "recommendation-result"
KAFKA_DLQ_TOPIC = "recommendation-dlq"
KAFKA_OFFSETS_TOPIC = "__consumer_offsets"
KAFKA_CONSUMER_GROUP = "recommendation-api"
# reply 토픽을 읽는 그룹은 요청 그룹 + 이 접미사다
# (`RecommendationReplyConsumer.REPLY_GROUP_SUFFIX`).
KAFKA_REPLY_GROUP_SUFFIX = "-reply"

# `parallelism`이 arm 기준값일 때의 값. 회차 키에 `-p<K>`가 없으면 이 값이다
# (`load-test.md` 6절, 8절).
BASELINE_PARALLELISM = 3

# 컨슈머 값 넷(`queue.md` 6절). 앱이 `DispatchConfig`에서 계산해 넣는 값이라
# **앱에서 직접 읽는 수단이
# 없다** — 같은 식으로 여기서 계산해 원본에 "계산값"이라고 적는다(`load-test.md` 7절).
KAFKA_MAX_POLL_INTERVAL_MS = 300_000
KAFKA_SESSION_TIMEOUT_MS = 45_000
KAFKA_HEARTBEAT_INTERVAL_MS = 3_000

# 브로커 컨테이너 안에서 CLI를 돌릴 때의 힙. **컨테이너 환경의 `KAFKA_HEAP_OPTS`
# (`-Xms1g -Xmx1g`)를 CLI가 물려받으면 컨테이너 상한(1.5 GiB)에서 브로커 힙 위에 1 GiB가
# 더 잡혀 브로커가 OOM으로 죽는다.**
KAFKA_CLI_HEAP = "-Xms32m -Xmx128m"
KAFKA_CLI_DIR = "/opt/kafka/bin"
KAFKA_CLI_BOOTSTRAP = "localhost:9092"
KAFKA_CLI_TIMEOUT_SECONDS = 60

# 로컬 모드에서 브로커 컨테이너를 찾는 라벨. 컨테이너 이름은 프로젝트 이름이 붙어 배치마다
# 달라지지만
# 서비스 라벨은 고정이고, `kafka-init`은 서비스 이름이 달라 걸리지 않는다.
KAFKA_SERVICE_LABEL = "com.docker.compose.service=kafka"

# 배포 모드에서 브로커 인스턴스의 에이전트와 주고받는 S3 접두사. 앱 에이전트의 접두사와 **나눈다** —
# 같은 접두사를 두 에이전트가 폴링하면 서로의 요청을 처리해 결과를 덮어쓴다.
S3_KAFKA_REQUEST_PREFIX = "snapshots/kafka-request"
S3_KAFKA_RESULT_PREFIX = "snapshots/kafka-result"

# 부하 전 가드 요청. 가드 4번째 줄(`process > 0`)을 판정하려면 유휴 브로커에 요청이 지나가야 한다.
DEFAULT_GUARD_REQUESTS = 3
GUARD_REQUEST_TIMEOUT_SECONDS = 20
GUARD_FALLBACK_QUERY = "충북에서 가볼 만한 곳을 추천해 줘"
RECOMMEND_PATH = "/api/v1/recommendations"


@dataclass(frozen=True)
class RoundKey:
    """회차 키를 이루는 네 조각입니다 — 파일 이름과 기대값이 모두 여기서 나옵니다."""

    raw: str
    impl: str
    arm: str
    vusers: int
    parallelism: int | None
    # 아래는 진단 회차(`dx-`, 계약 13절)에서만 채운다. 판정 회차 키에는 이 조각이 없다.
    diag: bool = False
    threads: int | None = None
    virtual: bool = False
    obs: bool | None = None
    improved: bool | None = None
    rep: int | None = None
    arrival_rate: int | None = None


@dataclass
class Check:
    """프리플라이트 확인 한 줄입니다 — `fatal`이면 부하를 걸기 전에 멈춥니다."""

    name: str
    expected: str
    actual: str
    ok: bool
    fatal: bool
    note: str = ""


@dataclass
class Snapshot:
    """한 시점에 받은 두 서버의 지표 본문과 파싱 결과입니다."""

    api_text: str
    ai_text: str
    source: str
    api: dict[str, list[tuple[dict[str, str], float]]] = field(default_factory=dict)
    ai: dict[str, list[tuple[dict[str, str], float]]] = field(default_factory=dict)
    api_metrics_url: str = "http://localhost:8080/actuator/prometheus"


# ---- 프로메테우스 텍스트 파싱 ----------------------------------------------------------------
#
# NOTE: `fault_injection_scenarios.py`에도 같은 파서가 있다. 한 곳으로 모으지 않은 이유는
#       `scripts/`가 패키지가 아니라서다 — 테스트가 스크립트를 `importlib`로 파일 경로에서
#       올리므로(`apps/ai/tests/`), 공용 모듈을 만들면 그 import 경로가 테스트에서 끊긴다.


def parse_metrics(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """스크레이프 본문을 `이름 -> [(라벨, 값)]`으로 풉니다 — 가드와 발췌의 공통 입력입니다.

    Args:
        text: `/actuator/prometheus` 또는 `/internal/metrics`의 응답 본문.

    Returns:
        메트릭 이름별 샘플 목록. 주석(`#`)과 빈 줄은 버린다.
    """
    parsed: dict[str, list[tuple[dict[str, str], float]]] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        head, _, raw_value = line.rpartition(" ")
        if not head:
            continue
        try:
            value = float(raw_value)
        except ValueError:
            continue
        name, labels = _split_labels(head)
        parsed.setdefault(name, []).append((labels, value))
    return parsed


def _split_labels(head: str) -> tuple[str, dict[str, str]]:
    """`name{a="1",b="2"}`를 이름과 라벨 사전으로 나눕니다."""
    if "{" not in head:
        return head, {}
    name, _, rest = head.partition("{")
    labels: dict[str, str] = {}
    for pair in rest.rstrip("}").split(","):
        key, _, value = pair.partition("=")
        if key:
            labels[key.strip()] = value.strip().strip('"')
    return name, labels


def metric_value(
    metrics: dict[str, list[tuple[dict[str, str], float]]],
    name: str,
    **labels: str,
) -> float | None:
    """라벨이 일치하는 첫 샘플의 값을 돌려줍니다. 없으면 `None`입니다."""
    for sample_labels, value in metrics.get(name, []):
        if all(sample_labels.get(key) == want for key, want in labels.items()):
            return value
    return None


def gauge_value(
    metrics: dict[str, list[tuple[dict[str, str], float]]], prefix: str
) -> float | None:
    """이름이 정확히 같거나 **그 접두로 시작하는** 첫 샘플의 값을 돌려줍니다.

    NOTE: Micrometer는 게이지 이름 뒤에 기본 단위를 붙인다 — `tomcat.threads.config.max`가
          `tomcat_threads_config_max_threads`로 뜬다. 접두까지만 고정하는 이유는
          `MetricsExposureTest`도 같은 이유로 접두만 확인하기 때문이다.
    """
    # 관리 포트를 분리하면 커넥터가 둘이다. 요청8080의 풀을 관측용 풀과 섞지 않는다.
    if prefix.startswith("tomcat_"):
        for name, samples in metrics.items():
            if name.startswith(prefix):
                for labels, value in samples:
                    if labels.get("name", "").endswith("-8080"):
                        return value
    exact = metric_value(metrics, prefix)
    if exact is not None:
        return exact
    for name, samples in metrics.items():
        if name.startswith(prefix) and samples:
            return samples[0][1]
    return None


def sum_samples(
    metrics: dict[str, list[tuple[dict[str, str], float]]], name: str, **labels: str
) -> float | None:
    """라벨이 일치하는 샘플 전부의 합입니다 — heap 영역 · GC 원인처럼 나뉜 값을 하나로 봅니다."""
    values = [
        value
        for sample_labels, value in metrics.get(name, [])
        if all(sample_labels.get(key) == want for key, want in labels.items())
    ]
    return sum(values) if values else None


def info_labels(
    metrics: dict[str, list[tuple[dict[str, str], float]]], name: str
) -> dict[str, str]:
    """`*_config_info` 계열에서 **라벨 전체**를 꺼냅니다 — 값이 아니라 라벨이 정보입니다.

    NOTE: Micrometer는 값을 `1.0`으로, prometheus_client의 `Info`는 이름 뒤에 `_info`를
          붙여 노출한다. 두 서버의 형식 차이를 여기서 흡수한다.
    """
    samples = metrics.get(name) or metrics.get(f"{name}_info") or []
    return dict(samples[0][0]) if samples else {}


# ---- 회차 키와 기대값 ------------------------------------------------------------------------


def parse_diag_round_key(raw: str) -> RoundKey:
    """진단 회차 키를 파싱합니다 — 계약 13절 형식입니다.

    `dx-<impl>-t<N|virt>[-p<K>]-vu<N>-obs<0|1>-imp<0|1>-r<N>`

    Raises:
        ValueError: 형식 · 조합이 틀렸을 때. 가상 스레드는 `blocking`에서만, `-p`는 큐 구현에서만
        쓴다.
    """
    match = DIAG_ROUND_KEY_PATTERN.match(raw)
    if not match:
        raise ValueError(
            f"진단 회차 키 형식이 아니다: {raw!r} "
            "(예: dx-blocking-t300-vu1000-obs1-imp0-r1 · dx-inmemory-t200-p48-vu1000-obs1-imp0-r1)"
        )
    impl = match.group("impl")
    if impl not in KNOWN_IMPLS:
        raise ValueError(f"모르는 큐 구현체다: {impl!r} (허용: {', '.join(KNOWN_IMPLS)})")
    virtual = match.group("threads") == "virt"
    parallelism = match.group("parallelism")
    if virtual and impl != "blocking":
        raise ValueError(
            "가상 스레드(tvirt)는 blocking에서만 쓴다 — 옛 arm D와 같은 조건이다 (계약 3절)"
        )
    if impl == "blocking" and parallelism:
        raise ValueError("blocking에는 큐가 없다 — `-p`를 붙이지 않는다 (계약 3절 '해당 없음')")
    if impl != "blocking" and not parallelism:
        raise ValueError(f"{impl} 진단 회차는 `-p<워커 수>`가 있어야 한다 (계약 13절)")
    threads = None if virtual else int(match.group("threads"))
    if threads is not None and threads <= 0:
        raise ValueError("스레드 수는 1 이상이다")
    return RoundKey(
        raw=raw,
        impl=impl,
        arm="dx",
        vusers=int(match.group("vusers") or 0),
        parallelism=int(parallelism) if parallelism else None,
        diag=True,
        threads=threads,
        virtual=virtual,
        obs=match.group("obs") == "1",
        improved=match.group("improved") == "1",
        rep=int(match.group("rep")),
        arrival_rate=int(match.group("arrival_rate")) if match.group("arrival_rate") else None,
    )


def arm_spec(round_key: RoundKey) -> dict[str, object]:
    """이 회차의 기대값을 돌려줍니다 — 판정 회차는 arm 표, 진단 회차는 키에 실린 값입니다."""
    if not round_key.diag:
        return ARM_TABLE[round_key.arm]
    return {
        "tomcat_threads_max": VIRTUAL_THREAD_SENTINEL if round_key.virtual else round_key.threads,
        "queue_knobs": round_key.impl != "blocking",
        "thread_pool": not round_key.virtual,
    }


def parse_round_key(raw: str) -> RoundKey:
    """회차 키를 파싱합니다 — 계약 8절의 `<impl>-<arm>-vu<N>[-p<K>]` 형식입니다.

    `dx-`로 시작하면 진단 회차 키(계약 13절)로 넘깁니다.

    Raises:
        ValueError: 형식이 맞지 않거나 모르는 구현체·arm일 때. **추측해서 진행하지 않는다** —
            이름이 틀리면 산출물 전체가 다른 회차의 것으로 섞인다.
    """
    if raw.startswith("dx-"):
        return parse_diag_round_key(raw)
    match = ROUND_KEY_PATTERN.match(raw)
    if not match:
        raise ValueError(
            f"회차 키 형식이 아니다: {raw!r} (예: blocking-a-vu1000 · kafka-c-vu1000-p6)"
        )
    impl = match.group("impl")
    arm = match.group("arm")
    if impl not in KNOWN_IMPLS:
        raise ValueError(f"모르는 큐 구현체다: {impl!r} (허용: {', '.join(KNOWN_IMPLS)})")
    if arm not in ARM_TABLE:
        raise ValueError(f"arm 표에 없는 arm이다: {arm!r} (허용: {', '.join(ARM_TABLE)})")
    parallelism = match.group("parallelism")
    return RoundKey(
        raw=raw,
        impl=impl,
        arm=arm,
        vusers=int(match.group("vusers")),
        parallelism=int(parallelism) if parallelism else None,
    )


def diag_queue_checks(
    dispatch: dict[str, str], round_key: RoundKey, *, before: bool
) -> list[Check]:
    """진단 회차의 큐 노브를 키와 대조합니다 — 이름의 `-p48`이 실제 48로 떴는지입니다(계약 13절).

    BUSINESS: 판정 회차에서는 이 대조를 러너(`run-queue-round.ps1`)가 config를 다시 읽어 했다. 진단
              회차는 워커 수가 축이라 같은 판정을 가드로 올려, 어긋나면 원본 이름이 거짓말을 하기
              전에 멈춘다.
    """
    checks = [
        Check(
            name="recommendation_dispatch_config_info{parallelism}",
            expected=str(round_key.parallelism),
            actual=dispatch.get("parallelism") or "(없음)",
            ok=dispatch.get("parallelism") == str(round_key.parallelism),
            fatal=before,
            note="키의 워커 수와 다르면 탐색 곡선의 한 점이 다른 값으로 찍힌다 (계약 13절)",
        )
    ]
    if round_key.impl == "inmemory":
        capacity = dispatch.get("capacity") or "(없음)"
        checks.append(
            Check(
                name="recommendation_dispatch_config_info{capacity}",
                expected=str(DIAG_INMEMORY_CAPACITY),
                actual=capacity,
                ok=capacity == str(DIAG_INMEMORY_CAPACITY),
                fatal=before,
                note="C 탐색은 워커만 움직이고 capacity는 10에 고정한다 (#458)",
            )
        )
    return checks


def evaluate_preflight(
    snapshot: Snapshot, round_key: RoundKey, *, phase: str, allow_live: bool
) -> list[Check]:
    """회차를 걸기 전에 틀릴 수 있는 것들을 확인합니다 — 계약 7절의 프리플라이트 표입니다.

    Args:
        snapshot: 이 시점에 받은 두 서버의 지표.
        round_key: 기대값의 출처. arm 표(3절)를 이 키로 찾는다.
        phase: `before`면 전부 치명적이고, `after`면 대기 레지스트리 복귀만 경고로 본다.
        allow_live: 스텁 확인을 경고로 낮춘다. **유료 회차를 일부러 돌릴 때만** 쓴다.

    Returns:
        확인 목록. `fatal`이 하나라도 실패하면 호출자가 부하를 걸지 않고 멈춘다.
    """
    checks: list[Check] = []
    before = phase == "before"

    llm = info_labels(snapshot.ai, "recommendation_llm_config")
    provider = llm.get("provider", "(없음)")
    checks.append(
        Check(
            name="recommendation_llm_config_info{provider}",
            expected="stub",
            actual=provider,
            ok=provider == "stub",
            fatal=before and not allow_live,
            note="스텁인 줄 알고 돌린 실호출 회차가 약 399,000원이다 (ADR-004, #175)",
        )
    )

    embedding = info_labels(snapshot.ai, "recommendation_embedding_config")
    backend = embedding.get("backend", "(없음)")
    checks.append(
        Check(
            name="recommendation_embedding_config_info{backend}",
            expected="stub",
            actual=backend,
            ok=backend == "stub",
            fatal=before and not allow_live,
            note="`local`로 뜨면 재려던 큐가 아니라 임베딩 CPU를 잰 값이 된다 (ADR-013, #177)",
        )
    )

    dispatch = info_labels(snapshot.api, "recommendation_dispatch_config_info")
    impl = dispatch.get("impl", "(없음)")
    checks.append(
        Check(
            name="recommendation_dispatch_config_info{impl}",
            expected=round_key.impl,
            actual=impl,
            ok=impl == round_key.impl,
            fatal=before,
            note="회차 키의 구현체와 다르면 산출물 이름이 거짓말을 한다",
        )
    )

    # BUSINESS: **아래 셋은 compose가 노브를 넘기지 않아 `.env`가 조용히 무시되던 자리다**(#119).
    #           셋 다 네 arm에서 같은 값이라 arm 표를 보지 않는다. 캐시 회차(#145)는 방향이
    #           반대라 이 스크립트가 아니라 `cache_effect.py capture`가 가드한다(계약 12절).
    cache = info_labels(snapshot.api, "recommendation_cache_config_info")
    lookup = cache.get("lookup_enabled", "(없음)")
    checks.append(
        Check(
            name="recommendation_cache_config_info{lookup_enabled}",
            expected="false",
            actual=lookup,
            ok=lookup == "false",
            fatal=before,
            note="켜진 채 돌면 캐시 off로 적힌 회차가 히트 경로를 잰다 (계약 2절, #119)",
        )
    )

    write = info_labels(snapshot.ai, "recommendation_cache_write_config").get("enabled", "(없음)")
    checks.append(
        Check(
            name="recommendation_cache_write_config_info{enabled}",
            expected="false",
            actual=write,
            ok=write == "false",
            fatal=before,
            note="조회를 꺼도 쓰기는 따로 돈다 — upsert가 Chroma 부하에 섞인다 (계약 2절, #119)",
        )
    )

    distance = info_labels(snapshot.ai, "recommendation_retrieval_config").get("max_distance")
    try:
        distance_ok = float(distance) == QUEUE_ROUND_RETRIEVAL_MAX_DISTANCE  # type: ignore[arg-type]
    except (TypeError, ValueError):
        distance_ok = False
    checks.append(
        Check(
            name="recommendation_retrieval_config_info{max_distance}",
            expected=str(QUEUE_ROUND_RETRIEVAL_MAX_DISTANCE),
            actual=distance or "(없음)",
            ok=distance_ok,
            fatal=before,
            note="운영값이면 전 요청이 `NO_EVIDENCE`로 끝나 LLM 스텁을 안 탄다 (계약 3절, #119)",
        )
    )

    arm = arm_spec(round_key)
    tomcat_max = gauge_value(snapshot.api, "tomcat_threads_config_max")
    expected_max = float(arm["tomcat_threads_max"])  # type: ignore[arg-type]
    # BUSINESS: **arm D에서는 이 가드가 방향을 뒤집는다.** A·B·C에서는 "표의 값으로 떴나"를
    #           보지만, arm D에서는 `-1`이어야 통과한다 — `200`으로 떴다면 가상 스레드가 안
    #           켜진 것이고, 그 회차는 arm A를 arm D 이름으로 잰 값이 된다(#316, ADR-031).
    virtual = not arm["thread_pool"]
    checks.append(
        Check(
            name="tomcat.threads.config.max",
            expected=f"{ABSENT}(-1) — 가상 스레드" if virtual else str(int(expected_max)),
            actual="(없음)" if tomcat_max is None else str(int(tomcat_max)),
            ok=tomcat_max == expected_max,
            fatal=before,
            note=(
                "`-1`이 아니면 가상 스레드가 안 켜진 것이다 — arm A를 arm D 이름으로 잰다 (ADR-031)"
                if virtual
                else "arm A와 C가 같은 값으로 돌았다는 증빙이 이 지표다 (계약 3절)"
            ),
        )
    )

    if round_key.diag and round_key.impl != "blocking":
        checks += diag_queue_checks(dispatch, round_key, before=before)

    # BUSINESS: **`blocking` 회차에서 큐 노브 라벨이 채워져 있으면 arm 표가 어긋난 것이다.**
    #           읽는 코드가 없는 값이 라벨에 보이면 리포트가 "용량 N인 큐"로 읽는다(#213).
    # NOTE: Micrometer의 Prometheus 이름 규칙이 태그 키의 `-`를 `_`로 바꿔 내보낸다.
    #       코드의 태그 이름(`dlq-capacity`)으로 찾으면 arm C에서 늘 거짓 경고한다(#331).
    queue_knob_labels = ("parallelism", "capacity", "retry", "dlq_capacity")
    filled = [key for key in queue_knob_labels if dispatch.get(key)]
    if round_key.impl == "kafka":
        # BUSINESS: **Kafka는 `capacity` · `dlq-capacity`에 대응하는 자리가 없다**
        #           (`queue.md` 6절). 로그가 디스크라 bounded queue와 같은 자리에서 백프레셔가
        #           걸리지 않고 DLQ도 별도 토픽이다.
        #           그래서 이 둘이 **비어 있어야 정상**이다 — 위 arm C 분기를 그대로 타면 정상 Kafka
        #           회차마다 "네 노브가 비어 있다"는 거짓 경고가 난다(#286).
        kafka_filled = ("parallelism", "retry")
        kafka_blank = ("capacity", "dlq_capacity")
        wrong = [key for key in kafka_filled if not dispatch.get(key)] + [
            key for key in kafka_blank if dispatch.get(key)
        ]
        checks.append(
            Check(
                name="큐 노브 라벨",
                expected=("parallelism·retry는 채워지고 capacity·dlq_capacity는 비어 있어야 한다"),
                actual="(기대와 같다)" if not wrong else f"어긋난 라벨: {', '.join(wrong)}",
                ok=not wrong,
                fatal=False,
                note=(
                    "Kafka는 capacity · dlq-capacity에 대응하지 않는다 — 채워져 있으면 "
                    "자체 큐 설정이 샌 것이다 (계약 queue.md 6절)"
                ),
            )
        )
    elif arm["queue_knobs"]:
        checks.append(
            Check(
                name="큐 노브 라벨",
                expected="채워져 있어야 한다",
                actual=", ".join(filled) if filled else "(비어 있다)",
                ok=len(filled) == len(queue_knob_labels),
                fatal=False,
                note="arm C는 네 노브를 모두 읽는다 (계약 3절)",
            )
        )
    else:
        checks.append(
            Check(
                name="큐 노브 라벨",
                expected="비어 있어야 한다",
                actual=", ".join(filled) if filled else "(비어 있다)",
                ok=not filled,
                fatal=False,
                note="`blocking`에는 큐가 없어 읽는 코드가 없다 (계약 3절)",
            )
        )

    pending = gauge_value(snapshot.api, "recommendation_pending")
    # BUSINESS: 부하 **전** 0이 아니면 앞 회차의 잔여가 남아 이번 회차의 누수 판정이 성립하지
    #           않는다(계약 7절). 부하 **후** 0이 아닌 것은 누수 자체이므로 멈출 이유가 없다 —
    #           이미 부하가 끝났고, 기록해서 리포트가 해석할 값이다(ADR-011의 남은 위험).
    checks.append(
        Check(
            name="recommendation.pending",
            expected="0",
            actual="(없음)" if pending is None else str(pending),
            ok=pending == 0.0,
            fatal=before,
            note=(
                "앞 회차의 잔여가 남아 있으면 누수 판정이 성립하지 않는다"
                if before
                else "0으로 돌아오지 않았으면 이 회차의 지연 수치에 누수가 섞여 있다"
            ),
        )
    )

    return checks


# ---- 지표 받기 -------------------------------------------------------------------------------


def _http_get(url: str, *, timeout: float = 10.0) -> str:
    """지표 본문 하나를 받습니다 — 실패는 호출자가 회차를 멈출 사유로 봅니다."""
    with urllib.request.urlopen(url, timeout=timeout) as response:  # noqa: S310
        return response.read().decode("utf-8", errors="replace")


def collect_local(api_base: str, ai_base: str) -> Snapshot:
    """로컬 스택에서 두 지표를 직접 받습니다 — 예비 회차(#119)와 단일 호스트 확인의 경로입니다."""
    api_text = _http_get(f"{api_base}/actuator/prometheus")
    ai_text = _http_get(f"{ai_base}/internal/metrics")
    return Snapshot(
        api_text=api_text,
        ai_text=ai_text,
        source=f"local:{api_base},{ai_base}",
        api=parse_metrics(api_text),
        ai=parse_metrics(ai_text),
        api_metrics_url=f"{api_base}/actuator/prometheus",
    )


def _aws(*args: str) -> str:
    """aws-cli를 부르고 표준출력을 돌려줍니다.

    Raises:
        RuntimeError: 종료 코드가 0이 아닐 때. 표준오류를 그대로 실어 원인을 숨기지 않는다.
    """
    completed = subprocess.run(  # noqa: S603
        ["aws", *args], capture_output=True, text=True, encoding="utf-8"
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"aws {' '.join(args)} 실패 (rc={completed.returncode}): {completed.stderr.strip()}"
        )
    return completed.stdout


def _terraform_output(name: str, *, json_output: bool = False) -> str | None:
    """terraform output 하나를 읽습니다 — 없거나 비어 있으면 `None`입니다.

    NOTE: 온디맨드 기동이라 인스턴스가 내려가 있으면 ID 출력이 `null`이다. 그것은 오류가
          아니라 "그 역할은 이 회차에 없었다"이므로 호출자가 원본에 그렇게 적는다.
    """
    args = ["terraform", f"-chdir={TERRAFORM_DIR}", "output"]
    args += ["-json" if json_output else "-raw", name]
    completed = subprocess.run(  # noqa: S603
        args, capture_output=True, text=True, encoding="utf-8"
    )
    if completed.returncode != 0:
        return None
    value = completed.stdout.strip()
    if not value or value == "null":
        return None
    return value


def collect_deploy(round_key: RoundKey, phase: str, *, timeout_seconds: int) -> Snapshot:
    """배포 스택의 지표를 **인스턴스가 S3에 올린 것으로** 받습니다 (ADR-028).

    앱 인스턴스에는 Public IP도 SSH도 SSM도 없고 AI 서버(8000)는 컨테이너 네트워크 안에만
    있어, 밖에서 두 지표에 닿는 경로가 없다. 그래서 요청 마커를 S3에 놓고 인스턴스 측
    에이전트(`round-snapshot-agent.sh`)가 올린 결과를 받아 온다.

    Args:
        round_key: 요청·결과 객체 키에 들어가는 회차 키.
        phase: `before` 또는 `after`.
        timeout_seconds: 결과를 기다리는 상한. 넘으면 회차를 멈출 사유다.

    Raises:
        RuntimeError: 상태 버킷을 못 읽거나, 상한 안에 결과가 오지 않거나, 에이전트가
            실패를 기록했을 때.
    """
    bucket = _terraform_output("state_bucket_name")
    if not bucket:
        raise RuntimeError(
            "상태 버킷 이름을 읽지 못했다. `terraform init`이 된 자리에서 돌린다 (ADR-022)."
        )

    # nonce가 "이 요청의 결과인가"를 판정한다. 인스턴스 역할에 DeleteObject가 없어 요청
    # 파일이 남으므로, 같은 회차키·phase를 다시 뜰 때 앞 결과를 그대로 받는 일을 막는다.
    nonce = str(int(time.time()))
    stem = f"{round_key.raw}-{phase}"
    request = {
        "roundKey": round_key.raw,
        "phase": phase,
        "nonce": nonce,
        "requestedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    scratch = _REPO_ROOT / ".agent"
    scratch.mkdir(exist_ok=True)
    request_file = scratch / f"round-snapshot-request-{stem}.json"
    request_file.write_text(json.dumps(request, ensure_ascii=False), encoding="utf-8")
    request_url = f"s3://{bucket}/{S3_REQUEST_PREFIX}/{stem}.json"
    _aws("s3", "cp", str(request_file), request_url, "--only-show-errors")
    request_file.unlink(missing_ok=True)

    print(f"요청을 올렸다: s3://{bucket}/{S3_REQUEST_PREFIX}/{stem}.json (nonce={nonce})")
    print(f"인스턴스 측 에이전트를 기다린다 (상한 {timeout_seconds}초, 폴링 주기 15초)...")

    result_key = f"s3://{bucket}/{S3_RESULT_PREFIX}/{stem}.json"
    deadline = time.time() + timeout_seconds
    result: dict[str, object] | None = None
    try:
        while time.time() < deadline:
            try:
                body = _aws("s3", "cp", result_key, "-")
            except RuntimeError:
                time.sleep(10)
                continue
            candidate = json.loads(body)
            if str(candidate.get("nonce")) == nonce:
                result = candidate
                break
            time.sleep(10)
    finally:
        # 인스턴스 역할에는 DeleteObject가 없어 에이전트가 요청 마커를 못 지우고, 마커가
        # 쌓이면 매 루프마다 전부 다시 읽느라 응답이 밀린다 — 호출자가 소비된 요청을 치운다.
        try:
            _aws("s3", "rm", request_url, "--only-show-errors")
        except RuntimeError:
            pass

    if result is None:
        raise RuntimeError(
            "상한 안에 결과가 오지 않았다. 앱 인스턴스가 떠 있고 "
            "`round-snapshot-agent.service`가 active인지 부팅 기록(`boot/<id>.json`)의 "
            "`snapshotAgent` 값으로 확인한다."
        )
    if result.get("status") != "ok":
        raise RuntimeError(f"에이전트가 실패를 기록했다: {json.dumps(result, ensure_ascii=False)}")

    api_text = _aws("s3", "cp", f"s3://{bucket}/{S3_RESULT_PREFIX}/{stem}-api.txt", "-")
    ai_text = _aws("s3", "cp", f"s3://{bucket}/{S3_RESULT_PREFIX}/{stem}-ai.txt", "-")
    return Snapshot(
        api_text=api_text,
        ai_text=ai_text,
        source=f"deploy:{result.get('instanceId', '(미상)')}",
        api=parse_metrics(api_text),
        ai=parse_metrics(ai_text),
        api_metrics_url=result.get("apiMetricsUrl", "http://localhost:8080/actuator/prometheus"),
    )


def fetch_deploy_lookup_log(round_key_raw: str, destination: Path) -> bool:
    """부하 후 스냅샷에 붙은 Spring 캐시 조회 로그(gzip)를 받습니다 (#357).

    에이전트는 `-after` 스냅샷에만 이 파일을 올리고, **결과 JSON보다 먼저** 올린다. 그래서
    `collect_deploy(..., "after")`가 돌아온 뒤에 부르면 있거나, 에이전트가 못 올린 것이다.

    Args:
        round_key_raw: 회차 키. 요청 · 결과 객체 이름의 앞부분이다.
        destination: 저장할 로컬 경로(`.log.gz`).

    Returns:
        받았으면 `True`. 없으면 `False` — 이 로그 없이도 회차 합계 집계는 성립하므로 멈추지 않는다.
    """
    bucket = _terraform_output("state_bucket_name")
    if not bucket:
        return False
    uri = f"s3://{bucket}/{S3_RESULT_PREFIX}/{round_key_raw}-after-api-lookup.log.gz"
    try:
        _aws("s3", "cp", uri, str(destination), "--only-show-errors")
    except RuntimeError as error:
        print(f"조회 로그를 받지 못했다: {error}")
        return False
    return True


# ---- CloudWatch ------------------------------------------------------------------------------


def collect_cloudwatch(*, hours_back: int) -> dict[str, object]:
    """인스턴스별로 CPU와 크레딧을 나눠 받습니다 — 계약 7절의 "인스턴스" 묶음입니다.

    Returns:
        `<host>` 토큰별 결과. 값이 없으면 `"absent"`로 남긴다 — **빈칸으로 두면 "0이었다"와
        "재지 않았다"가 구분되지 않는다**(계약 7절).
    """
    region = _terraform_output("region")
    if not region:
        raise RuntimeError("리전을 읽지 못했다. `terraform init`이 된 자리에서 돌린다.")

    end = datetime.now(UTC)
    start = end - timedelta(hours=hours_back)

    targets: dict[str, str] = {}
    for host, output_name in CLOUDWATCH_HOSTS.items():
        instance_id = _terraform_output(output_name)
        if instance_id:
            targets[host] = instance_id

    # 발생기는 Controller·Agent 두 대가 한 역할이라 output이 사전이다. 계약 8절의 `<host>`는
    # `gen` 하나이므로 두 대를 같은 묶음 안에서 나눈다.
    gen_json = _terraform_output("loadgen_instance_ids", json_output=True)
    if gen_json:
        for role, instance_id in json.loads(gen_json).items():
            if instance_id:
                targets[f"gen-{role}"] = instance_id

    collected: dict[str, object] = {}
    for host, instance_id in targets.items():
        per_metric: dict[str, object] = {}
        for metric in CLOUDWATCH_METRICS:
            per_metric[metric] = _metric_datapoints(
                region=region, instance_id=instance_id, metric=metric, start=start, end=end
            )
        collected[host] = {"instanceId": instance_id, "metrics": per_metric}
    return collected


def _metric_datapoints(
    *, region: str, instance_id: str, metric: str, start: datetime, end: datetime
) -> object:
    """지표 하나의 데이터포인트를 시각순으로 돌려줍니다.

    Returns:
        `[{"t": ..., "avg": ..., "max": ...}]`, 또는 데이터포인트가 없으면
        `"absent"` 문자열. 크레딧 지표는 버스터블 계열에서만 나오므로 `"absent"`가
        정상일 수 있다 — 어느 쪽인지는 인스턴스 타입이 답한다.
    """
    raw = _aws(
        "cloudwatch",
        "get-metric-statistics",
        "--region",
        region,
        "--namespace",
        "AWS/EC2",
        "--metric-name",
        metric,
        "--dimensions",
        f"Name=InstanceId,Value={instance_id}",
        "--start-time",
        start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "--end-time",
        end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "--period",
        str(CLOUDWATCH_PERIOD_SECONDS),
        "--statistics",
        "Average",
        "Maximum",
        "--output",
        "json",
    )
    datapoints = json.loads(raw).get("Datapoints", [])
    if not datapoints:
        return "absent"
    return [
        {
            "t": point["Timestamp"],
            "avg": round(point["Average"], 2),
            "max": round(point["Maximum"], 2),
        }
        for point in sorted(datapoints, key=lambda item: item["Timestamp"])
    ]


def peak_cpu(cloudwatch: dict[str, object], host: str) -> float | None:
    """호스트 하나의 최대 CPU를 돌려줍니다. 그 호스트 데이터가 없으면 `None`입니다."""
    entry = cloudwatch.get(host)
    if not isinstance(entry, dict):
        return None
    points = entry.get("metrics", {}).get("CPUUtilization")  # type: ignore[union-attr]
    if not isinstance(points, list) or not points:
        return None
    return max(float(point["max"]) for point in points)


def edge_saturated(cloudwatch: dict[str, object]) -> float | None:
    """앞단의 최대 CPU를 돌려줍니다 — 포화했으면 그 회차는 프록시를 잰 값입니다.

    Returns:
        앞단 CPU의 최대값. 앞단 데이터가 없으면 `None`.
    """
    return peak_cpu(cloudwatch, "edge")


# ---- 발췌와 파일 이름 ------------------------------------------------------------------------


def labelled_samples(
    metrics: dict[str, list[tuple[dict[str, str], float]]], name: str
) -> dict[str, float] | None:
    """라벨이 있는 지표를 `"키=값"` 사전으로 펼칩니다 — 사유별로 나뉘어야 하는 값들입니다."""
    samples = metrics.get(name)
    if not samples:
        return None
    flattened: dict[str, float] = {}
    for labels, value in samples:
        suffix = ",".join(f"{key}={labels[key]}" for key in sorted(labels)) or "(라벨 없음)"
        flattened[suffix] = value
    return flattened


def thread_gauge(metrics: dict, name: str, round_key: RoundKey) -> float | str | None:
    """Tomcat 스레드 지표를 읽되, **의미를 잃은 자리에는 숫자가 아니라 `"absent"`를 적습니다.**

    arm D(가상 스레드)에서는 셀 풀이 없어 Tomcat이 `-1`을 내고(#316), 그 숫자를 그대로 남기면
    리포트의 평균에 음수가 섞인다. `0`으로 바꾸는 것도 안 된다 — "놀고 있었다"와 "잴 것이
    없었다"가 구분되지 않는다(`ARCHITECTURE.md` 8절, ADR-031).

    Args:
        metrics: 파싱된 스크레이프.
        name: 프로메테우스 이름의 접두(단위 접미는 붙이지 않는다).
        round_key: 회차 키. arm 표에서 이 arm에 스레드 풀이 있는지를 본다.

    Returns:
        스레드 풀이 있으면 게이지 값, arm D에서 센티넬(`-1`)이면 `"absent"`, 지표 자체가
        없으면 `None`.
    """
    value = gauge_value(metrics, name)
    if arm_spec(round_key)["thread_pool"]:
        return value
    return ABSENT if value == VIRTUAL_THREAD_SENTINEL else value


def build_config_record(
    snapshot: Snapshot, round_key: RoundKey, *, queries_sha: str | None
) -> dict:
    """회차 원본에 남길 **적용 설정과 지표 발췌**를 만듭니다 — 계약 7절의 필수 항목입니다.

    설정 파일이 아니라 측정 원본에서 확인돼야 하므로, 값의 출처는 전부 이 스냅샷이다(#210).
    """
    api, ai = snapshot.api, snapshot.ai
    return {
        "source": snapshot.source,
        "capturedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "queriesSha256": queries_sha,
        "applied": {
            "dispatch": info_labels(api, "recommendation_dispatch_config_info"),
            "aiCircuit": info_labels(api, "recommendation_ai_circuit_config_info"),
            # 캐시 on/off가 회차를 가르는 축이다(계약 2절). 이 라벨이 없으면 "꺼 놓고 돌린
            # 회차"와 "켜 뒀는데 전부 미스였던 회차"가 원본에서 구분되지 않는다(#321).
            "cache": info_labels(api, "recommendation_cache_config_info"),
            "llm": info_labels(ai, "recommendation_llm_config"),
            "aiFixedDelay": info_labels(ai, "recommendation_ai_fixed_delay_config"),
            "embedding": info_labels(ai, "recommendation_embedding_config"),
            "retrieval": info_labels(ai, "recommendation_retrieval_config"),
            "cacheWrite": info_labels(ai, "recommendation_cache_write_config"),
            "tomcatThreadsConfigMax": thread_gauge(api, "tomcat_threads_config_max", round_key),
            "tomcatConnectionsConfigMax": gauge_value(api, "tomcat_connections_config_max"),
        },
        # `depth` · `wait` · `process`는 `impl` 태그로 나뉜다(`contracts/queue.md` 7절).
        # 값만 꺼내면 1차 큐와 2차 큐의 수치가 같은 칸에 섞이므로 라벨을 살려 둔다.
        "queue": {
            "depth": labelled_samples(api, "recommendation_queue_depth"),
            "waitSeconds": labelled_samples(api, "recommendation_queue_wait_seconds_sum"),
            "waitCount": labelled_samples(api, "recommendation_queue_wait_seconds_count"),
            "processSeconds": labelled_samples(api, "recommendation_queue_process_seconds_sum"),
            "processCount": labelled_samples(api, "recommendation_queue_process_seconds_count"),
            "dispatch": labelled_samples(api, "recommendation_dispatch_total"),
            "retry": labelled_samples(api, "recommendation_retry_total"),
            "dlq": labelled_samples(api, "recommendation_dlq_total"),
            # #458: 워커가 다 찼는지(active)와 응답이 나간 뒤 버린 작업(expired{stage})이다.
            "active": labelled_samples(api, "recommendation_queue_active"),
            "expired": labelled_samples(api, "recommendation_queue_expired_total"),
        },
        # #458: 같은 버전에서 돌았다는 증빙(JVM)과 자원 축의 시작·끝 값이다. 시계열은 Prometheus가
        # 맡는다.
        "runtime": {
            "jvm": info_labels(api, "jvm_info"),
            "managementPort": urlsplit(snapshot.api_metrics_url).port or 80,
            "heapMaxBytes": sum_samples(api, "jvm_memory_max_bytes", area="heap"),
            "heapUsedBytes": sum_samples(api, "jvm_memory_used_bytes", area="heap"),
            "gcPause": {
                "count": sum_samples(api, "jvm_gc_pause_seconds_count"),
                "seconds": sum_samples(api, "jvm_gc_pause_seconds_sum"),
            },
            "apiProcessCpuUsage": gauge_value(api, "process_cpu_usage"),
            "apiSystemCpuCount": gauge_value(api, "system_cpu_count"),
            "aiProcessCpuSeconds": gauge_value(ai, "process_cpu_seconds_total"),
            "aiResidentMemoryBytes": gauge_value(ai, "process_resident_memory_bytes"),
        },
        "waiting": {
            "pending": gauge_value(api, "recommendation_pending"),
            "waitTimeout": labelled_samples(api, "recommendation_wait_timeout_total"),
            "resultOrphaned": labelled_samples(api, "recommendation_result_orphaned_total"),
        },
        # 사유별로 나뉘어 잡히는지가 완료 조건이다. 합쳐 세면 큐 포화 · 대기 초과 · AI 실패가
        # 한 줄로 뭉쳐 장애 격리가 동작한 사실을 리포트에서 나눠 보일 수 없다(ADR-007).
        "degraded": labelled_samples(api, "recommendation_degraded_total"),
        # NOTE: arm D는 스레드 풀이 없어 Tomcat 스레드 지표 셋이 `-1`로 뜬다. 그대로 남기면
        #       리포트 평균에 음수가 섞이고 `0`으로 바꾸면 "놀고 있었다"로 읽히므로
        #       `"absent"`를 적는다(#316, 계약 7절). **커넥션 수는 그대로 둔다** — 가상
        #       스레드와 무관하게 실제 값이 나온다.
        "threads": {
            "tomcatBusy": thread_gauge(api, "tomcat_threads_busy", round_key),
            "tomcatCurrent": thread_gauge(api, "tomcat_threads_current", round_key),
            "tomcatConnections": gauge_value(api, "tomcat_connections_current"),
            "hikariActive": gauge_value(api, "hikaricp_connections_active"),
            "hikariIdle": gauge_value(api, "hikaricp_connections_idle"),
            # NOTE: 추천 경로는 DB를 지나가지 않으므로 부하 중에도 0이어야 정상이다.
            #       0이 아니면 측정 경로에 DB가 끼어든 것이다(`ARCHITECTURE.md` 8절).
            "hikariPending": gauge_value(api, "hikaricp_connections_pending"),
            "hikariMax": gauge_value(api, "hikaricp_connections_max"),
        },
        "aiCircuit": {
            "state": gauge_value(api, "recommendation_ai_circuit_state"),
            "transitions": labelled_samples(api, "recommendation_ai_circuit_transition_total"),
            "calls": labelled_samples(api, "recommendation_ai_call_total"),
        },
        "aiServer": {
            "outcome": labelled_samples(ai, "recommendation_outcome_total"),
            "degraded": labelled_samples(ai, "recommendation_degraded_total"),
            "llmCall": labelled_samples(ai, "recommendation_llm_call_total"),
            "cacheLookup": labelled_samples(ai, "recommendation_cache_lookup_total"),
            "inflight": gauge_value(ai, "recommendation_inflight"),
        },
        "roundKey": {
            "impl": round_key.impl,
            "arm": round_key.arm,
            "vusers": round_key.vusers,
            "parallelism": round_key.parallelism,
            "diag": round_key.diag,
            "threads": ABSENT if round_key.virtual else round_key.threads,
            "obs": round_key.obs,
            "improved": round_key.improved,
            "rep": round_key.rep,
        },
    }


def raw_filename(kind: str, round_key: RoundKey, *, phase: str | None, today: str) -> str:
    """계약 8절의 원본 파일 이름을 만듭니다 — `<YYMMDD>`는 **측정한 날**입니다."""
    stem = f"{today}-{kind}-{round_key.raw}"
    return f"{stem}-{phase}.txt" if phase else f"{stem}.json"


def kafka_filename(round_key: RoundKey, *, phase: str, today: str) -> str:
    """Kafka 상태 원본의 이름입니다 — `<YYMMDD>-kafka-<회차키>-{before,after}.json` (계약 8절)."""
    return f"{today}-kafka-{round_key.raw}-{phase}.json"


def shown(path: Path) -> str:
    """저장 경로를 짧게 보여 줍니다 — `--out-dir`이 저장소 밖일 수도 있습니다."""
    try:
        return str(path.relative_to(_REPO_ROOT))
    except ValueError:
        return str(path)


def queries_sha256(path: Path) -> str | None:
    """질의 세트 파일의 SHA-256을 계산합니다 — 회차 간 입력 동일성의 증빙입니다(계약 10절)."""
    if not path.exists():
        return None
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---- Kafka 회차 확장 (#286) -------------------------------------------------------------------
#
# 흐름: [CLI 출력 수집 — 로컬은 docker exec, 배포는 브로커 에이전트] -> 구간별 텍스트 ->
#       [파싱] -> 토픽 · 그룹 기록 -> [가드 판정] -> `kafka-<회차키>-{before,after}.json`


def kafka_groups(base_group: str) -> dict[str, str]:
    """컨슈머 그룹과 그 그룹이 읽는 토픽을 돌려줍니다 — 요청 그룹과 reply 그룹 둘입니다.

    NOTE: reply 그룹은 요청 그룹 + `-reply`인 파생값이다(`queue.md` 6절). 키를 하나 더 여는 대신
          파생시킨 이유가 같아서, 여기서도 이름을 따로 받지 않는다.
    """
    return {
        base_group: KAFKA_COMMAND_TOPIC,
        f"{base_group}{KAFKA_REPLY_GROUP_SUFFIX}": KAFKA_REPLY_TOPIC,
    }


_ISO_DURATION = re.compile(
    r"^PT(?:(?P<h>\d+(?:\.\d+)?)H)?(?:(?P<m>\d+(?:\.\d+)?)M)?(?:(?P<s>\d+(?:\.\d+)?)S)?$"
)


def parse_iso_duration_ms(text: str | None) -> int | None:
    """`PT4S` · `PT1M30S` · `PT0.5S` 같은 Java `Duration.toString()`을 밀리초로 풉니다.

    Returns:
        밀리초. 형식이 아니면 `None` — 호출자가 계산을 포기하고 "계산하지 못했다"를 적는다.
    """
    match = _ISO_DURATION.match(text or "")
    if not match or not any(match.groupdict().values()):
        return None
    hours, minutes, seconds = (float(match.group(key) or 0) for key in ("h", "m", "s"))
    return round((hours * 3600 + minutes * 60 + seconds) * 1000)


def kafka_consumer_values(dispatch: dict[str, str]) -> dict[str, object]:
    """컨슈머 값 넷을 **앱과 같은 식으로 계산**합니다 — 측정이 아니라 계산값입니다.

    BUSINESS: `max.poll.records`는 상수가 아니라 `max.poll.interval.ms ÷ (ai-request-timeout ×
              (retry+1))`이다(#196). 적용값을 앱에서 직접 읽는 수단이 없어 `DispatchConfig`의
              식을 그대로 옮기고, **회차 사이에 이 값이 다르면 `ai-request-timeout` · `retry`가
              움직인 것**이므로 10절의 오른쪽 열이 흔들렸다는 신호다.

    Args:
        dispatch: `recommendation_dispatch_config_info`의 라벨 전체.

    Returns:
        네 값과 출처. 입력 라벨을 못 읽으면 `maxPollRecords`는 `None`이다.
    """
    timeout_ms = parse_iso_duration_ms(dispatch.get("ai_request_timeout"))
    retry_text = dispatch.get("retry", "")
    max_poll_records: int | None = None
    if timeout_ms is not None and retry_text.isdigit():
        # `DispatchConfig.maxPollRecordsFor`와 같은 식 · 같은 하한이다 — 어긋나면 값이 거짓말이다.
        worst_case = timeout_ms * (int(retry_text) + 1)
        max_poll_records = max(1, KAFKA_MAX_POLL_INTERVAL_MS // max(1, worst_case))
    return {
        "maxPollRecords": max_poll_records,
        "maxPollIntervalMs": KAFKA_MAX_POLL_INTERVAL_MS,
        "sessionTimeoutMs": KAFKA_SESSION_TIMEOUT_MS,
        "heartbeatIntervalMs": KAFKA_HEARTBEAT_INTERVAL_MS,
        "origin": "computed",
        "formula": "max.poll.interval.ms / (ai-request-timeout * (retry + 1)), 정수로 버림, 최소 1",
        "inputs": {
            "aiRequestTimeout": dispatch.get("ai_request_timeout"),
            "retry": dispatch.get("retry"),
        },
    }


# ---- CLI 출력 파싱 ---------------------------------------------------------------------------


def split_sections(text: str) -> dict[str, str]:
    """`===== <라벨> =====` 머리로 나뉜 수집 결과를 라벨별 본문으로 풉니다."""
    sections: dict[str, str] = {}
    label: str | None = None
    buffer: list[str] = []
    for line in text.splitlines():
        match = re.match(r"^===== (.+) =====$", line)
        if match:
            if label is not None:
                sections[label] = "\n".join(buffer).strip("\n")
            label, buffer = match.group(1), []
        elif label is not None:
            buffer.append(line)
    if label is not None:
        sections[label] = "\n".join(buffer).strip("\n")
    return sections


def parse_topic_list(text: str) -> list[str]:
    """`kafka-topics.sh --list` 출력을 토픽 이름 목록으로 풉니다.

    NOTE: CLI 경고(`WARNING:`)나 오류 줄이 섞이므로 토픽 이름 모양(공백 없는 한 토큰)만 받는다.
    """
    return [
        line.strip()
        for line in text.splitlines()
        if line.strip() and re.fullmatch(r"[A-Za-z0-9._-]+", line.strip())
    ]


def _int_list(raw: str) -> list[int]:
    return [int(token) for token in re.findall(r"\d+", raw)]


def parse_topic_describe(text: str) -> dict[str, dict[str, object]]:
    """`--describe` 출력을 토픽별 파티션 수 · 복제 계수 · 파티션별 리더 · ISR로 풉니다.

    출력은 탭으로 나뉜 `키: 값` 쌍이다. 토픽 머리 줄에는 `PartitionCount`, 파티션 줄에는
    `Partition` · `Leader` · `Replicas` · `Isr`이 있다.
    """
    topics: dict[str, dict[str, object]] = {}
    current: str | None = None
    for line in text.splitlines():
        # NOTE: 공백 정규식(`\s*`)은 `Elr: ` 같은 **빈 값** 뒤의 탭까지 삼켜 다음 키가 밀린다(실측).
        pairs = dict(re.findall(r"(\w+): ?([^	]*)", line))
        if "PartitionCount" in pairs:
            current = pairs["Topic"].strip()
            topics[current] = {
                "partitionCount": int(pairs["PartitionCount"]),
                "replicationFactor": int(pairs.get("ReplicationFactor", "0") or 0),
                "partitions": [],
            }
        elif current and "Partition" in pairs and pairs.get("Topic", "").strip() == current:
            leader = pairs.get("Leader", "").strip()
            topics[current]["partitions"].append(  # type: ignore[union-attr]
                {
                    "partition": int(pairs["Partition"]),
                    "leader": int(leader) if leader.lstrip("-").isdigit() else None,
                    "replicas": _int_list(pairs.get("Replicas", "")),
                    "isr": _int_list(pairs.get("Isr", "")),
                }
            )
    return topics


def _table_rows(text: str, first_column: str) -> tuple[list[str], list[list[str]]]:
    """표 출력에서 머리 줄과 그 아래 행을 공백 기준으로 나눕니다. 머리가 없으면 빈 목록입니다."""
    header: list[str] = []
    rows: list[list[str]] = []
    for line in text.splitlines():
        tokens = line.split()
        if not tokens:
            continue
        if not header:
            if tokens[0] == first_column:
                header = tokens
            continue
        rows.append(tokens)
    return header, rows


def parse_group_offsets(text: str) -> list[dict[str, object]]:
    """`--describe --group`의 오프셋 표를 파티션별 `{current · logEnd · lag · ...}`로 풉니다.

    `-`는 "아직 커밋이 없다" 또는 "멤버가 없다"이고, `lag`에는 숫자로 바꾸지 않고 `None`으로
    남긴다 — 0으로 바꾸면 "랙이 0이다"와 "알 수 없다"가 구분되지 않는다.

    BUSINESS: **커밋이 없는 파티션은 CLI가 `LAG`을 `-`로 낸다**(실측, Kafka 4.3). 부하가 한 번도 안
              지나간 파티션이 있으면 그 `-`는 영원히 남아, `after`가 "랙이 0이 될 때까지" 기다려도
              끝나지 않는다. 그래서 `lagEffective`를 따로 둔다 — 커밋이 없고 로그가 비어 있으면
              (`logEnd`가 0) 읽을 것이 없으니 `0`, 커밋이 없는데 로그가 있으면 처음부터 읽을 몫이라
              `logEnd`다(`auto.offset.reset=earliest`, 회차마다 빈 브로커에서 시작하므로 로그
              시작은 0이다).
    """
    header, rows = _table_rows(text, "GROUP")
    if not header:
        return []

    def number(raw: str) -> int | None:
        return int(raw) if raw.lstrip("-").isdigit() and raw != "-" else None

    parsed: list[dict[str, object]] = []
    for tokens in rows:
        record = dict(zip(header, tokens, strict=False))
        if "PARTITION" not in record:
            continue
        consumer = record.get("CONSUMER-ID", "-")
        current = number(record.get("CURRENT-OFFSET", "-"))
        log_end = number(record.get("LOG-END-OFFSET", "-"))
        lag = number(record.get("LAG", "-"))
        if lag is not None:
            effective = lag
        elif current is None and log_end is not None:
            effective = log_end
        else:
            effective = None
        parsed.append(
            {
                "topic": record.get("TOPIC"),
                "partition": number(record["PARTITION"]),
                "current": current,
                "logEnd": log_end,
                "lag": lag,
                "lagEffective": effective,
                "consumerId": None if consumer == "-" else consumer,
            }
        )
    return parsed


def parse_assignment(raw: str) -> dict[str, list[int]]:
    """배정 칸(`토픽:0` · `토픽:0,토픽:1` · `토픽(0,1)`)을 토픽별 파티션 목록으로 풉니다.

    NOTE: Kafka 4.3의 `--members --verbose`는 `토픽:파티션` 꼴이다(실측). 옛 버전의 `토픽(0,1)`도
          받는다 — CLI 형식이 버전마다 달라 한 가지만 가정하면 업그레이드하는 날 가드가 조용히
          빈 배정을 본다.
    """
    assignment: dict[str, set[int]] = {}
    for topic, partitions in re.findall(r"([A-Za-z0-9._-]+)\(([\d,\s]*)\)", raw):
        assignment.setdefault(topic, set()).update(_int_list(partitions))
    current: str | None = None
    for token in raw.split(","):
        token = token.strip()
        match = re.fullmatch(r"([A-Za-z0-9._-]+):(\d+)", token)
        if match:
            current = match.group(1)
            assignment.setdefault(current, set()).add(int(match.group(2)))
        elif token.isdigit() and current is not None:
            assignment[current].add(int(token))
    return {topic: sorted(partitions) for topic, partitions in assignment.items()}


def parse_group_members(text: str) -> list[dict[str, object]]:
    """`--describe --group --members --verbose` 표를 멤버별 `{consumerId · assignment}`로 풉니다.

    배정 칸은 머리 이름으로 찾는다 — 4.x는 `CURRENT-ASSIGNMENT`, 옛 버전은 `ASSIGNMENT`다.
    `TARGET-ASSIGNMENT`는 읽지 않는다. 지금 **실제로 들고 있는** 배정이 가드의 대상이다.
    """
    header, rows = _table_rows(text, "GROUP")
    if not header:
        return []
    column = next((name for name in ("CURRENT-ASSIGNMENT", "ASSIGNMENT") if name in header), None)
    members: list[dict[str, object]] = []
    for tokens in rows:
        record = dict(zip(header, tokens, strict=False))
        if "CONSUMER-ID" not in record:
            continue
        count = record.get("#PARTITIONS", "")
        members.append(
            {
                "consumerId": record["CONSUMER-ID"],
                "host": record.get("HOST"),
                "clientId": record.get("CLIENT-ID"),
                "partitionCount": int(count) if count.isdigit() else None,
                "assignment": parse_assignment(record.get(column, "")) if column else {},
            }
        )
    return members


def parse_group_state(text: str) -> dict[str, object]:
    """`--describe --group --state` 표에서 그룹 상태와 멤버 수를 꺼냅니다.

    Returns:
        `{"state": ..., "members": ...}`. 표가 없으면(그룹이 없다 등) 둘 다 `None`이다.
    """
    header, rows = _table_rows(text, "GROUP")
    if not header or not rows:
        return {"state": None, "members": None}
    tokens = rows[0]
    # 코디네이터 칸(`host:port (id)`)에 공백이 있어 앞에서 세지 않고 **뒤에서** 센다.
    members = int(tokens[-1]) if tokens[-1].isdigit() else None
    return {"state": tokens[-2] if len(tokens) >= 2 else None, "members": members}


def build_kafka_record(
    sections: dict[str, str],
    *,
    groups: dict[str, str],
    dispatch: dict[str, str],
    source: str,
    round_key: RoundKey,
    phase: str,
) -> dict[str, object]:
    """수집한 CLI 출력을 파싱해 `kafka-<회차키>-<phase>.json`의 본문을 만듭니다.

    원본 텍스트도 `raw`에 같이 남긴다. 파서가 놓친 줄이 있어도 사후에 사람이 읽을 수 있어야 하고,
    **회차가 끝나면 브로커 상태는 되짚을 수 없다.**
    """
    listing = parse_topic_list(sections.get("topics-list", ""))
    described = parse_topic_describe(sections.get("topics-describe", ""))
    # 리더 · ISR은 이 회차의 세 토픽만 남긴다. `__consumer_offsets`는 파티션이 50개라 항목이 원본의
    # 대부분을 차지하는데, 가드가 보는 것은 그 토픽이 있다는 사실뿐이다(원본 텍스트는 `raw`에 있다).
    kept = (KAFKA_COMMAND_TOPIC, KAFKA_REPLY_TOPIC, KAFKA_DLQ_TOPIC)
    for topic, info in described.items():
        if topic not in kept:
            info["partitions"] = "omitted"

    group_records: dict[str, object] = {}
    for group, topic in groups.items():
        offsets = [
            row
            for row in parse_group_offsets(sections.get(f"group:{group}:offsets", ""))
            if row["topic"] in (None, topic)
        ]
        members = parse_group_members(sections.get(f"group:{group}:members", ""))
        state = parse_group_state(sections.get(f"group:{group}:state", ""))

        # 멤버 표의 배정과, 오프셋 표에서 소비자 ID가 붙은 파티션의 합집합이다. CLI 표 하나의 형식이
        # 바뀌어도 다른 표가 받쳐 준다 — 한쪽만 읽다가 형식이 바뀌면 가드가 빈 배정을 본다.
        assigned = sorted(
            {
                partition
                for member in members
                for partition in member["assignment"].get(topic, [])  # type: ignore[attr-defined]
            }
            | {
                row["partition"]
                for row in offsets
                if row["consumerId"] is not None and row["partition"] is not None
            }
        )
        partition_count = (described.get(topic) or {}).get("partitionCount")
        lags = [row["lagEffective"] for row in offsets]
        # 알 수 없는 랙(`-`)이 하나라도 있으면 합계를 만들지 않는다 — 합이 0으로 보이면
        # "다 처리했다"로 읽힌다.
        lag_total = sum(lags) if offsets and all(lag is not None for lag in lags) else None  # type: ignore[arg-type]
        group_records[group] = {
            "subscribes": topic,
            "state": state["state"],
            "memberCount": state["members"] if state["members"] is not None else len(members),
            "members": members,
            "assignedPartitions": assigned,
            "unassignedPartitions": (
                sorted(set(range(partition_count)) - set(assigned))
                if isinstance(partition_count, int)
                else None
            ),
            "offsets": offsets,
            "lagTotal": lag_total,
        }

    return {
        "source": source,
        "capturedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "roundKey": round_key.raw,
        "phase": phase,
        "topics": {
            "list": listing,
            "offsetsTopicPresent": KAFKA_OFFSETS_TOPIC in listing,
            "describe": described,
        },
        "groups": group_records,
        "consumer": kafka_consumer_values(dispatch),
        # `capacity` · `dlq-capacity`가 비어 있다는 사실이 이 라벨 사본의 요점이다(`queue.md` 6절).
        "dispatchLabels": dict(dispatch),
        "raw": sections,
    }


# ---- CLI 출력 수집 ---------------------------------------------------------------------------


def _kafka_cli_args(script: str, *args: str) -> list[str]:
    return [f"{KAFKA_CLI_DIR}/{script}", "--bootstrap-server", KAFKA_CLI_BOOTSTRAP, *args]


def _docker_exec_cli(container: str, script: str, *args: str) -> str:
    """브로커 컨테이너 안에서 CLI 하나를 돌려 표준출력과 표준오류를 이어서 돌려줍니다.

    표준오류까지 받는 이유는 "그룹이 없다" · "멤버가 없다" 같은 사유가 표준오류로 나오기 때문이다.
    **힙을 따로 준다** — 상수 `KAFKA_CLI_HEAP`의 주석 참고.
    """
    try:
        completed = subprocess.run(  # noqa: S603
            [
                "docker",
                "exec",
                "-e",
                f"KAFKA_HEAP_OPTS={KAFKA_CLI_HEAP}",
                container,
                *_kafka_cli_args(script, *args),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=KAFKA_CLI_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as error:
        # 리밸런스 중이면 `--describe`가 멈춘다. 빈 출력으로 넘기면 "그룹이 없다"로 오판하므로
        # 멈춘다.
        raise RuntimeError(
            f"{script} {' '.join(args)}가 {KAFKA_CLI_TIMEOUT_SECONDS}초 안에 끝나지 않았다"
        ) from error
    return (completed.stdout + completed.stderr).strip("\n")


def capture_kafka_local(groups: dict[str, str]) -> tuple[str, str]:
    """로컬 compose 스택의 브로커에 `docker exec`로 붙어 CLI 출력을 모읍니다.

    Returns:
        `(구간별 텍스트, 출처)`. 구간 머리 형식은 에이전트(`kafka-snapshot-agent.sh`)와 같다 —
        **두 모드의 결과가 같은 파서로 들어가야** 로컬에서 확인한 것이 배포에서도 같은 뜻이다.

    Raises:
        RuntimeError: 브로커 컨테이너를 못 찾을 때. `kafka` 프로파일 없이 띄웠거나 스택이 꺼져 있다.
    """
    found = subprocess.run(  # noqa: S603
        ["docker", "ps", "--filter", f"label={KAFKA_SERVICE_LABEL}", "--format", "{{.ID}}"],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    container = found.stdout.split()[0] if found.stdout.split() else ""
    if not container:
        raise RuntimeError(
            "Kafka 브로커 컨테이너를 찾지 못했다. 로컬 스택을 `--profile kafka`로 "
            "띄웠는지 확인한다 (infra/compose/README.md)."
        )

    parts = [
        ("topics-list", _docker_exec_cli(container, "kafka-topics.sh", "--list")),
        ("topics-describe", _docker_exec_cli(container, "kafka-topics.sh", "--describe")),
    ]
    for group in groups:
        group_args = ("--describe", "--group", group)
        parts += [
            (
                f"group:{group}:offsets",
                _docker_exec_cli(container, "kafka-consumer-groups.sh", *group_args),
            ),
            (
                f"group:{group}:members",
                _docker_exec_cli(
                    container, "kafka-consumer-groups.sh", *group_args, "--members", "--verbose"
                ),
            ),
            (
                f"group:{group}:state",
                _docker_exec_cli(container, "kafka-consumer-groups.sh", *group_args, "--state"),
            ),
        ]
    text = "".join(f"===== {label} =====\n{body}\n\n" for label, body in parts)
    return text, f"local:docker-exec:{container[:12]}"


def capture_kafka_deploy(
    round_key: RoundKey, phase: str, groups: dict[str, str], *, timeout_seconds: int
) -> tuple[str, str]:
    """배포 스택의 브로커 인스턴스가 S3에 올린 CLI 출력을 받아 옵니다 (ADR-028과 같은 경로).

    브로커 인스턴스에는 SSH도 SSM 셸도 `ssm:SendCommand`도 없다. Kafka CLI는 브로커 컨테이너 안에만
    있어서, 요청 마커를 S3에 놓고 인스턴스 측 에이전트(`kafka-snapshot-agent.sh`)가 올린 결과를
    받아 온다. 앱 에이전트와 접두사를 나눈다(`S3_KAFKA_*`).

    Raises:
        RuntimeError: 상태 버킷을 못 읽거나, 상한 안에 결과가 오지 않거나, 에이전트가 실패했을 때.
    """
    bucket = _terraform_output("state_bucket_name")
    if not bucket:
        raise RuntimeError(
            "상태 버킷 이름을 읽지 못했다. `terraform init`이 된 자리에서 돌린다 (ADR-022)."
        )

    # 같은 stem을 재시도에 다시 쓴다 — 결과가 **이 요청의 것인가**는 nonce가 판정한다.
    # 인스턴스 역할에 DeleteObject가 없어 앞 시도의 결과가 남는다.
    nonce = str(time.time_ns())
    stem = f"{round_key.raw}-{phase}"
    request = {
        "roundKey": round_key.raw,
        "phase": phase,
        "nonce": nonce,
        # 쉼표로 잇지 않는다 — 에이전트의 `json_field`(sed)가 쉼표에서 값을 자른다.
        "groups": " ".join(groups),
        "requestedAt": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    scratch = _REPO_ROOT / ".agent"
    scratch.mkdir(exist_ok=True)
    request_file = scratch / f"kafka-snapshot-request-{stem}.json"
    request_file.write_text(json.dumps(request, ensure_ascii=False), encoding="utf-8")
    request_url = f"s3://{bucket}/{S3_KAFKA_REQUEST_PREFIX}/{stem}.json"
    _aws(
        "s3",
        "cp",
        str(request_file),
        request_url,
        "--only-show-errors",
    )
    request_file.unlink(missing_ok=True)

    result_uri = f"s3://{bucket}/{S3_KAFKA_RESULT_PREFIX}/{stem}.json"
    deadline = time.time() + timeout_seconds
    result: dict[str, object] | None = None
    try:
        while time.time() < deadline:
            try:
                candidate = json.loads(_aws("s3", "cp", result_uri, "-"))
            except (RuntimeError, ValueError):
                time.sleep(5)
                continue
            if str(candidate.get("nonce")) == nonce:
                result = candidate
                break
            time.sleep(5)
    finally:
        try:
            _aws("s3", "rm", request_url, "--only-show-errors")
        except RuntimeError:
            pass

    if result is None:
        raise RuntimeError(
            "상한 안에 브로커의 결과가 오지 않았다. 브로커 인스턴스가 떠 있고 "
            "`kafka-snapshot-agent.service`가 active인지 부팅 기록(`boot/<id>.json`)의 "
            "`kafkaSnapshotAgent` 값으로 확인한다. 브로커는 `start-stack.ps1 -WithBroker`로만 뜬다."
        )
    if result.get("status") == "failed":
        raise RuntimeError(f"에이전트가 실패를 기록했다: {json.dumps(result, ensure_ascii=False)}")

    text = _aws("s3", "cp", f"s3://{bucket}/{S3_KAFKA_RESULT_PREFIX}/{stem}.txt", "-")
    return text, f"deploy:{result.get('instanceId', '(미상)')}"


# ---- 가드 요청 -------------------------------------------------------------------------------


def first_query(path: Path) -> str:
    """질의 세트의 첫 줄을 가드 요청 본문으로 씁니다. 파일이 없으면 고정 문장입니다."""
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("#"):
                return stripped
    except OSError:
        pass
    return GUARD_FALLBACK_QUERY


def send_guard_requests(url: str, query: str, count: int) -> dict[str, object]:
    """유휴 브로커에 요청 몇 건을 넣어 `queue.process`가 찍히게 합니다 — 가드 4번째 줄의 입력입니다.

    BUSINESS: **유휴 브로커에서는 `depth`도 `process`도 0이라 요청 없이는 4번째 가드를
              판정할 수 없다**(`load-test.md` 7절). 이 요청이 만든 카운터는 부하 회차의 값이
              아니므로, 몇 건을 어떻게 넣었는지를 원본에 적어 `before` 스냅샷에 **포함돼
              있다**는 사실이 읽히게 한다.

    Returns:
        `{"url" · "sent" · "outcomes"}`. 응답 본문의 `outcome`별 건수이고, 연결 실패는
        `error:<예외 이름>`으로 센다 — 실패한 요청도 "넣었다"가 아니라 "실패했다"로 남아야 한다.
    """
    outcomes: dict[str, int] = {}
    for _ in range(count):
        request = urllib.request.Request(  # noqa: S310
            url,
            data=json.dumps({"query": query}, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=GUARD_REQUEST_TIMEOUT_SECONDS) as response:  # noqa: S310
                label = str(json.loads(response.read().decode("utf-8")).get("outcome", "(없음)"))
        except (urllib.error.URLError, TimeoutError, ValueError) as error:
            label = f"error:{type(error).__name__}"
        outcomes[label] = outcomes.get(label, 0) + 1
    return {"url": url, "sent": count, "outcomes": outcomes}


def guard_url(args: argparse.Namespace) -> str | None:
    """가드 요청의 대상 주소. 배포에서는 앱이 밖에서 안 보여 앞단(Public IP)을 거친다."""
    if args.guard_url:
        return str(args.guard_url)
    if args.mode == "local":
        return f"{args.api_base}{RECOMMEND_PATH}"
    edge_ip = _terraform_output("edge_public_ip")
    return f"http://{edge_ip}{RECOMMEND_PATH}" if edge_ip else None


# ---- 가드 판정 -------------------------------------------------------------------------------


def expected_parallelism(round_key: RoundKey) -> int:
    """이 점이 기대하는 파티션 수 — 회차 키의 `-p<K>`, 없으면 arm 기준값 (`load-test.md` 6절)."""
    return round_key.parallelism if round_key.parallelism is not None else BASELINE_PARALLELISM


def _topic_partition_count(record: dict, topic: str) -> int | None:
    described = record["topics"]["describe"].get(topic)
    return described["partitionCount"] if described else None


def kafka_topology_problems(record: dict, round_key: RoundKey) -> list[str]:
    """기다려도 **저절로 낫지 않는** 토폴로지 문제를 돌려줍니다 — 안정화 대기를 건너뛸 근거입니다.

    `__consumer_offsets`가 없거나 파티션 수가 어긋난 것은 시간이 지난다고 풀리지 않는다. 그룹이
    아직 안 붙은 것과 달리 이쪽은 기다리는 동안 얻는 게 없다.
    """
    problems: list[str] = []
    if not record["topics"]["offsetsTopicPresent"]:
        problems.append(KAFKA_OFFSETS_TOPIC)
    want = expected_parallelism(round_key)
    for topic in (KAFKA_COMMAND_TOPIC, KAFKA_REPLY_TOPIC, KAFKA_DLQ_TOPIC):
        if _topic_partition_count(record, topic) != want:
            problems.append(topic)
    return problems


def kafka_groups_ready(record: dict) -> bool:
    """두 그룹 모두 멤버가 있고 전 파티션이 배정됐으면 참입니다."""
    for group in record["groups"].values():
        if not group["memberCount"] or group["unassignedPartitions"] != []:
            return False
    return True


def kafka_lag_drained(record: dict) -> bool:
    """두 그룹의 오프셋 랙 합이 모두 `0`이면 참입니다. 알 수 없는 랙은 참으로 치지 않습니다."""
    return all(group["lagTotal"] == 0 for group in record["groups"].values())


def evaluate_kafka_preflight(
    record: dict,
    round_key: RoundKey,
    snapshot: Snapshot,
    *,
    phase: str,
    guard: dict[str, object] | None,
    guard_enabled: bool,
    before_record: dict | None = None,
) -> list[Check]:
    """Kafka 회차 가드를 판정합니다 — `load-test.md` 7절 "Kafka 회차 추가 가드"의 네 줄입니다.

    세 줄(`__consumer_offsets` · 파티션 수 · 그룹 배정)은 서로 **다른 시점의 실패**라 따로 판정한다.
    한 줄로 합치면 "안 됨"만 알고 어느 단계인지 모른다. 네 번째 줄(`process > 0`)은 앞의 셋이 놓친
    것을 마지막으로 잡는다.

    Args:
        record: `build_kafka_record`의 결과.
        round_key: 기대 파티션 수의 출처.
        snapshot: 가드 요청 **뒤에** 뜬 앱 지표. 네 번째 줄이 이걸 읽는다.
        phase: `before`면 전부 치명적이고, `after`면 경고로만 본다 — 이미 부하가 끝났다.
        guard: 가드 요청 결과. 요청을 안 보냈으면 `None`.
        guard_enabled: `--guard-requests`가 0보다 큰가.
        before_record: `after`에서 그룹 멤버 변화를 비교할 부하 전 기록. 없으면 비교하지 않는다.
    """
    checks: list[Check] = []
    before = phase == "before"
    want = expected_parallelism(round_key)

    present = record["topics"]["offsetsTopicPresent"]
    checks.append(
        Check(
            name=f"kafka {KAFKA_OFFSETS_TOPIC} 토픽",
            expected="브로커 토픽 목록에 있다",
            actual="있다" if present else f"없다 (토픽 {len(record['topics']['list'])}개)",
            ok=present,
            fatal=before,
            note=(
                "없으면 어떤 컨슈머 그룹도 조인하지 못한다 — 발행은 정상이고 헬스도 정상이라 "
                "토픽에 레코드만 쌓인다. 원인은 `offsets.topic.replication.factor`"
                "(브로커 1대에 기본값 3)"
            ),
        )
    )

    dispatch_parallelism = record["dispatchLabels"].get("parallelism", "(없음)")
    checks.append(
        Check(
            name="recommendation_dispatch_config_info{parallelism}",
            expected=str(want),
            actual=dispatch_parallelism,
            ok=dispatch_parallelism == str(want),
            fatal=before,
            note="회차 키의 `-p<K>`와 앱이 적용한 값이 다르면 앱 인스턴스가 앞 점의 값으로 떠 있다",
        )
    )

    for topic in (KAFKA_COMMAND_TOPIC, KAFKA_REPLY_TOPIC, KAFKA_DLQ_TOPIC):
        actual = _topic_partition_count(record, topic)
        checks.append(
            Check(
                name=f"kafka 토픽 파티션 수 {topic}",
                expected=str(want),
                actual="(토픽 없음)" if actual is None else str(actual),
                ok=actual == want,
                fatal=before,
                note=(
                    "앞 점의 브로커가 남았거나 한쪽 인스턴스만 새 값으로 뜬 것이다 — 그대로 돌면 "
                    "이름은 `-p6`인데 값은 `p3`인 회차가 된다. 설정 파일이 아니라 실제 토픽에서 "
                    "읽은 값이다"
                ),
            )
        )

    for group, info in record["groups"].items():
        topic = info["subscribes"]
        partition_count = _topic_partition_count(record, topic)
        unassigned = info["unassignedPartitions"]
        members = info["memberCount"] or 0
        ok = members > 0 and unassigned == []
        checks.append(
            Check(
                name=f"kafka 컨슈머 그룹 {group}",
                expected=f"멤버가 붙고 {topic}의 파티션 {partition_count}개가 전부 배정돼 있다",
                actual=(
                    f"상태 {info['state']}, 멤버 {members}, 배정 "
                    f"{len(info['assignedPartitions'])}/{partition_count}"
                ),
                ok=ok,
                fatal=before,
                note=(
                    "위 토픽 가드를 통과했는데 이 줄이 안 맞으면 앱이 그룹에 붙지 못한 것이다 "
                    "(주소 · 그룹 이름 · 동시성 불일치). 리밸런스 중이면 안정화 대기 뒤에도 "
                    "안 맞는 경우다"
                    if before
                    else "부하 후 그룹이 비었거나 배정이 빠졌다 — 회차 중 컨슈머 이탈 가능"
                ),
            )
        )

    if before:
        process = metric_value(
            snapshot.api, "recommendation_queue_process_seconds_count", impl="kafka"
        )
        depth = metric_value(snapshot.api, "recommendation_queue_depth", impl="kafka")
        # BUSINESS: **절대값이 아니라 가드 요청이 만든 증가분으로 판정한다.** `process`는 누적
        #           카운터라 앞 회차 · 앞 시도의 값이 남아 있으면, 컨슈머가 지금 죽어 있어도
        #           `> 0`이 참이 된다. 요청 직전·직후의 차이가 0이면 그 요청은 소비되지 않은 것이다.
        if guard is None:
            judged, delta = False, None
        else:
            gained = (guard.get("processCountAfterGuard") or 0) - (
                guard.get("processCountBeforeGuard") or 0
            )
            judged, delta = gained > 0, int(gained)
        sent = guard["sent"] if guard else 0
        checks.append(
            Check(
                name="recommendation.queue.process{impl=kafka}",
                expected="가드 요청 뒤 증가한다 (depth만 오르고 process가 그대로인 상태가 아니다)",
                actual=(
                    f"가드 요청 {sent}건, process "
                    f"{'(요청을 보내지 않았다)' if delta is None else f'+{delta}'} "
                    f"(현재 {'(없음)' if process is None else int(process)}, "
                    f"depth={'(없음)' if depth is None else depth})"
                ),
                ok=judged,
                # 가드 요청을 끄면 이 줄은 판정할 수 없다 — 멈추지는 않지만 경고로 남긴다.
                fatal=guard_enabled,
                note=(
                    "이 상태가 `__consumer_offsets` 누락 · 배정 실패의 조용한 증상이다. "
                    "앞의 세 줄이 놓친 것을 마지막으로 잡는다"
                    if guard_enabled
                    else "`--guard-requests 0`이라 판정하지 못했다 (유휴 브로커는 둘 다 0)"
                ),
            )
        )
    else:
        lag_totals = {group: info["lagTotal"] for group, info in record["groups"].items()}
        drained = kafka_lag_drained(record)
        checks.append(
            Check(
                name="kafka 컨슈머 랙(부하 후)",
                expected="0 — 처리가 끝난 뒤에 뜬 스냅샷이다",
                actual=", ".join(f"{g}={'?' if v is None else v}" for g, v in lag_totals.items()),
                ok=drained,
                fatal=False,
                note=(
                    "0이 아니면 이 회차는 아직 처리 중이다 — 그 시점의 지연·처리율 수치는 처리가 "
                    "끝나기 전의 값이다. `?`는 커밋 오프셋이 없어 랙을 알 수 없다는 뜻이다"
                ),
            )
        )
        if before_record is not None:
            changed = []
            for group, info in record["groups"].items():
                earlier = before_record.get("groups", {}).get(group, {})
                ids_before = {m["consumerId"] for m in earlier.get("members", [])}
                ids_after = {m["consumerId"] for m in info["members"]}
                if ids_before != ids_after:
                    changed.append(f"{group}: {len(ids_before)}명 -> {len(ids_after)}명")
            checks.append(
                Check(
                    name="kafka 컨슈머 그룹 멤버 변화(부하 전 -> 후)",
                    expected="멤버 ID가 같다",
                    actual="같다" if not changed else "; ".join(changed),
                    ok=not changed,
                    fatal=False,
                    note=(
                        "회차 중에 컨슈머가 이탈해 리밸런스가 일어났다 — 저하 사유 분해"
                        "(WAIT_TIMEOUT)가 그 구간에서 흔들렸을 수 있다 "
                        "(`load-test.md` 6절 회차 중 금지 행위)"
                    ),
                )
            )
    return checks


# ---- 안정화 대기와 수집 오케스트레이션 ---------------------------------------------------------


@dataclass
class KafkaExtension:
    """Kafka 확장이 돌려주는 것 — 가드 요청 뒤에 다시 뜬 스냅샷과 기록, 판정입니다."""

    snapshot: Snapshot
    record: dict
    checks: list[Check]
    guard: dict[str, object] | None


def capture_until_settled(
    capture,
    *,
    build,
    phase: str,
    round_key: RoundKey,
    settle_seconds: int,
    lag_wait_seconds: int,
    poll_interval: float,
    sleep=time.sleep,
    clock=time.monotonic,
) -> tuple[dict, dict[str, object]]:
    """그룹이 안정되거나 랙이 0이 될 때까지 상한 안에서 다시 수집합니다.

    BUSINESS: **그룹 조회는 리밸런스 중이면 비어 보인다.** 가드가 이 상태를 "조인 실패"로 오판하면
              정상 회차를 막는다 — 그래서 `before`는 **그룹이 안정될 때까지** 상한 안에서 다시 뜬다.
              반대로 토폴로지 문제(`__consumer_offsets` 없음 · 파티션 수 불일치)는 기다려도
              안 풀리므로 기다리지 않고 바로 판정한다.

    BUSINESS: **오프셋 랙은 부하 중에 뜨는 것이 의미 있는데 스냅샷은 전·후 두 번이다.**
              `after`가 부하 종료 직후에 뜨면 랙이 0이 아니고, 그건 그 회차가 아직 처리 중이라는
              뜻이다. 그래서 `after`는 **랙이 0이 될 때까지** 상한 안에서 기다리고, 기다린
              결과(`lagDrained`)를 원본에 남긴다. 상한에 닿아도 멈추지 않는다 — 이미 부하가
              끝났고 기록해서 리포트가 해석할 값이다.

    Args:
        capture: 인자 없이 `(구간별 텍스트, 출처)`를 돌려주는 호출 가능 객체.
        build: `(구간 사전, 출처)`를 받아 기록을 만드는 호출 가능 객체.

    Returns:
        `(기록, 안정화 정보)`. 안정화 정보는 `attempts` · `waitedSeconds` · `lagDrained`다.
    """
    started = clock()
    attempts = 0
    while True:
        attempts += 1
        text, source = capture()
        record = build(split_sections(text), source)
        waited = clock() - started

        if phase == "before":
            done = (
                bool(kafka_topology_problems(record, round_key))
                or kafka_groups_ready(record)
                or waited >= settle_seconds
            )
        else:
            done = kafka_lag_drained(record) or waited >= lag_wait_seconds
        if done:
            break
        sleep(poll_interval)

    settle = {
        "attempts": attempts,
        "waitedSeconds": round(clock() - started, 1),
        "lagDrained": kafka_lag_drained(record) if phase == "after" else None,
    }
    return record, settle


def run_kafka_extension(
    args: argparse.Namespace,
    round_key: RoundKey,
    snapshot: Snapshot,
    *,
    recollect,
    before_record: dict | None,
) -> KafkaExtension:
    """`impl=kafka` 회차의 Kafka 수집 · 가드 요청 · 가드 판정을 한 번에 돕니다.

    순서가 곧 설계다. `before`는 **① 브로커 토폴로지 확인 -> ② 통과하면 가드 요청 ->
    ③ 앱 지표를 다시 떠서 `process`를 읽는다.** ①이 걸렸으면 요청을 보내지 않는다 —
    토폴로지가 틀린 브로커에 요청을 넣어도 얻는 게 없고, 그 요청이 브로커 상태만 어지럽힌다.

    Args:
        snapshot: 이미 뜬 앱·AI 지표. 가드 요청 뒤에 `recollect`로 다시 뜬 것이 반환 스냅샷이 된다.
        recollect: 인자 없이 새 `Snapshot`을 돌려주는 호출 가능 객체.
        before_record: `after`에서 멤버 변화를 비교할 부하 전 기록.
    """
    dispatch = info_labels(snapshot.api, "recommendation_dispatch_config_info")
    groups = kafka_groups(args.kafka_group)

    if args.mode == "local":

        def capture() -> tuple[str, str]:
            return capture_kafka_local(groups)

    else:

        def capture() -> tuple[str, str]:
            return capture_kafka_deploy(
                round_key, args.phase, groups, timeout_seconds=args.deploy_timeout
            )

    def build(sections: dict[str, str], source: str) -> dict:
        return build_kafka_record(
            sections,
            groups=groups,
            dispatch=dispatch,
            source=source,
            round_key=round_key,
            phase=args.phase,
        )

    record, settle = capture_until_settled(
        capture,
        build=build,
        phase=args.phase,
        round_key=round_key,
        settle_seconds=args.kafka_settle,
        lag_wait_seconds=args.kafka_lag_wait,
        poll_interval=args.kafka_poll_interval,
    )
    record["settle"] = settle

    guard: dict[str, object] | None = None
    guard_enabled = args.guard_requests > 0
    if args.phase == "before" and guard_enabled:
        if kafka_topology_problems(record, round_key) or not kafka_groups_ready(record):
            print("Kafka 토폴로지 가드가 통과하지 못해 가드 요청은 보내지 않는다.")
        else:
            url = guard_url(args)
            if url is None:
                print(
                    "[경고] 가드 요청 주소를 정하지 못했다(`--guard-url`). "
                    "앞단이 떠 있는지 확인한다."
                )
            else:
                before_process = metric_value(
                    snapshot.api, "recommendation_queue_process_seconds_count", impl="kafka"
                )
                guard = send_guard_requests(url, first_query(args.queries), args.guard_requests)
                snapshot = recollect()
                after_process = metric_value(
                    snapshot.api, "recommendation_queue_process_seconds_count", impl="kafka"
                )
                # 이 값이 "before 스냅샷에 가드 요청분이 들어 있다"의 증빙이다. 부하 전·후 차이로
                # 읽으면 이 몫이 상쇄되지 않고 부하의 값에 섞인다(`load-test.md` 7절).
                guard["processCountBeforeGuard"] = before_process
                guard["processCountAfterGuard"] = after_process
    record["guardRequests"] = guard

    checks = evaluate_kafka_preflight(
        record,
        round_key,
        snapshot,
        phase=args.phase,
        guard=guard,
        guard_enabled=guard_enabled,
        before_record=before_record,
    )
    return KafkaExtension(snapshot=snapshot, record=record, checks=checks, guard=guard)


def saturation_record(cloudwatch: dict[str, object]) -> dict[str, object]:
    """앞단 · 브로커가 포화했는지의 판정을 원본에 남길 모양으로 만듭니다 (`load-test.md` 7절).

    값이 없으면 `"absent"`다 — 빈칸으로 두면 "포화하지 않았다"와 "재지 않았다"가 구분되지 않는다.
    """
    judged: dict[str, object] = {}
    for host, threshold in (
        ("edge", EDGE_SATURATION_PERCENT),
        ("broker", BROKER_SATURATION_PERCENT),
    ):
        peak = peak_cpu(cloudwatch, host)
        judged[host] = (
            ABSENT
            if peak is None
            else {
                "peakCpuPercent": peak,
                "thresholdPercent": threshold,
                "saturated": peak >= threshold,
            }
        )
    return judged


# ---- 실행 -------------------------------------------------------------------------------------


def _merge_phase(path: Path, phase: str, record: dict) -> None:
    """적용 설정 파일에 이 phase의 절을 더합니다.

    계약 8절의 적용 설정 파일 이름에는 `before`/`after` 토큰이 없다. 한 회차의 설정은 하나여야
    하므로 파일도 하나로 두고, 부하 전·후를 그 안에서 나눈다 — 이름을 바꾸면 계약과 어긋난다.
    """
    merged: dict = {}
    if path.exists():
        merged = json.loads(path.read_text(encoding="utf-8"))
    merged[phase] = record
    path.write_text(json.dumps(merged, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="부하 회차 스냅샷 — 부하 전·후 같은 명령으로 뜬다 (#210)",
    )
    parser.add_argument(
        "--round-key",
        required=True,
        help="계약 8절의 회차 키. 예: blocking-a-vu1000 · kafka-c-vu1000-p6",
    )
    parser.add_argument(
        "--phase",
        required=True,
        choices=("before", "after"),
        help="부하 전인지 후인지. before는 프리플라이트 가드가 치명적으로 걸린다",
    )
    parser.add_argument(
        "--mode",
        default="local",
        choices=("local", "deploy"),
        help="local은 두 서버를 직접 받고, deploy는 인스턴스가 S3에 올린 것을 받는다 (ADR-028)",
    )
    parser.add_argument("--api-base", default=LOCAL_API_BASE, help="로컬 모드의 메인 서버 주소")
    parser.add_argument("--ai-base", default=LOCAL_AI_BASE, help="로컬 모드의 AI 서버 주소")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="원본이 떨어질 곳")
    # 회차 스크립트가 시작할 때 고른 값을 넘긴다 — 같은 날 재회차 · 자정 넘김에도
    # 이름이 안 갈린다(#361).
    parser.add_argument(
        "--date",
        default="",
        help="원본 파일 이름의 날짜 접두사 (기본 오늘 YYMMDD)",
    )
    parser.add_argument(
        "--queries",
        type=Path,
        default=DEFAULT_QUERY_FILE,
        help="회차 질의 세트. SHA-256만 계산한다",
    )
    parser.add_argument(
        "--deploy-timeout",
        type=int,
        default=DEFAULT_DEPLOY_TIMEOUT_SECONDS,
        help="배포 모드에서 인스턴스 결과를 기다리는 상한(초)",
    )
    parser.add_argument(
        "--cloudwatch-hours-back",
        type=int,
        default=DEFAULT_CLOUDWATCH_HOURS_BACK,
        help="CloudWatch 조회 구간 길이(시간). 회차 하나를 덮는 값이어야 한다",
    )
    parser.add_argument(
        "--skip-cloudwatch",
        action="store_true",
        help="CloudWatch 수집을 건너뛴다. 자격증명이 없는 자리에서 지표만 뜰 때 쓴다",
    )
    parser.add_argument(
        "--allow-live",
        action="store_true",
        help="스텁 가드를 경고로 낮춘다. **유료 회차를 일부러 돌릴 때만** 쓴다 (ADR-004)",
    )
    # ---- Kafka 확장 (#286). 회차 키의 impl이 kafka가 아니면 아래 인자는 전부 무시된다 ----
    parser.add_argument(
        "--kafka-group",
        default=KAFKA_CONSUMER_GROUP,
        help="요청 컨슈머 그룹 이름. reply 그룹은 이 값 + `-reply`다 (queue.md 6절)",
    )
    parser.add_argument(
        "--kafka-settle",
        type=int,
        default=60,
        help="before: 그룹이 안정돼 전 파티션이 배정될 때까지 다시 뜨는 상한(초)",
    )
    parser.add_argument(
        "--kafka-lag-wait",
        type=int,
        default=120,
        help="after: 컨슈머 랙이 0이 될 때까지 기다리는 상한(초). 닿아도 멈추지 않는다",
    )
    parser.add_argument(
        "--kafka-poll-interval",
        type=float,
        default=5.0,
        help="안정화 대기 중 다시 뜨는 간격(초)",
    )
    parser.add_argument(
        "--guard-requests",
        type=int,
        default=DEFAULT_GUARD_REQUESTS,
        help="before: `queue.process > 0` 가드를 위해 넣는 요청 수. 0이면 그 가드는 경고로 낮춘다",
    )
    parser.add_argument(
        "--guard-url",
        default="",
        help="가드 요청 URL. 기본은 로컬 `--api-base`, 배포는 앞단 Public IP",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    try:
        round_key = parse_round_key(args.round_key)
    except ValueError as error:
        print(f"[거부] {error}")
        return 2

    def collect() -> Snapshot:
        if args.mode == "local":
            return collect_local(args.api_base, args.ai_base)
        return collect_deploy(round_key, args.phase, timeout_seconds=args.deploy_timeout)

    today = args.date or datetime.now().strftime("%y%m%d")
    out_dir: Path = args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    # BUSINESS: **진단 회차는 원본을 덮지 않는다**(#458). 반복 번호(`-r<N>`)와 날짜 접두사가 같은
    #           before가 이미 있으면 앞 실행의 원본이다 — 러너가 접두사를 새로 고르거나 반복 번호를
    #           올린다.
    if round_key.diag and args.phase == "before":
        existing = out_dir / raw_filename("metrics-api", round_key, phase="before", today=today)
        if existing.exists():
            print(f"[거부] 이미 있는 진단 원본을 덮지 않는다: {shown(existing)}")
            return 2

    snapshot = collect()

    # ---- Kafka 확장 (#286) ----
    # **지표 파일을 쓰기 전에 돈다.** 가드 요청 뒤에 앱 지표를 다시 뜨므로, 저장되는 `before` 지표가
    # 가드 요청분을 포함한 쪽이어야 `queue.process > 0` 판정과 같은 원본이 된다.
    kafka: KafkaExtension | None = None
    if round_key.impl == "kafka":
        before_record = None
        if args.phase == "after":
            earlier = out_dir / kafka_filename(round_key, phase="before", today=today)
            if earlier.exists():
                before_record = json.loads(earlier.read_text(encoding="utf-8"))
        kafka = run_kafka_extension(
            args, round_key, snapshot, recollect=collect, before_record=before_record
        )
        snapshot = kafka.snapshot
        kafka_path = out_dir / kafka_filename(round_key, phase=args.phase, today=today)
        kafka_path.write_text(
            json.dumps(kafka.record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"저장: {shown(kafka_path)}")
    else:
        print(f"Kafka 확장: 스킵 (impl={round_key.impl}) — 이 회차에는 브로커가 없다.")

    api_path = out_dir / raw_filename("metrics-api", round_key, phase=args.phase, today=today)
    ai_path = out_dir / raw_filename("metrics-ai", round_key, phase=args.phase, today=today)
    api_path.write_text(snapshot.api_text, encoding="utf-8")
    ai_path.write_text(snapshot.ai_text, encoding="utf-8")
    print(f"저장: {shown(api_path)}")
    print(f"저장: {shown(ai_path)}")

    record = build_config_record(snapshot, round_key, queries_sha=queries_sha256(args.queries))
    # 스킵도 **원본에 적는다** — 빈칸이면 "재지 않았다"와 "해당 없었다"가 구분되지 않는다(계약 7절).
    record["kafka"] = (
        {"status": "skipped", "reason": f"impl={round_key.impl}"}
        if kafka is None
        else {
            "status": "captured",
            "file": kafka_filename(round_key, phase=args.phase, today=today),
            "consumer": kafka.record["consumer"],
            # `before`에는 가드 요청분이 들어 있다. 부하 전·후 차이로 읽으면 상쇄되지 않고
            # 부하의 값에 섞이므로 몇 건을 어떻게 넣었는지를 여기 적는다(계약 7절).
            "guardRequests": kafka.guard,
            "settle": kafka.record["settle"],
        }
    )

    # CloudWatch는 after에서만 뜬다 — 5분 주기라 before 시점에는 회차 구간이 비어 있다.
    cloudwatch: dict[str, object] = {}
    if args.phase == "after" and not args.skip_cloudwatch:
        try:
            cloudwatch = collect_cloudwatch(hours_back=args.cloudwatch_hours_back)
        except RuntimeError as error:
            print(f"[경고] CloudWatch 수집 실패: {error}")
        for host, payload in cloudwatch.items():
            path = out_dir / f"{today}-cloudwatch-{host}-{round_key.raw}.json"
            body = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
            path.write_text(body, encoding="utf-8")
            print(f"저장: {shown(path)}")
        if not cloudwatch:
            print("[경고] CloudWatch에 이 구간의 데이터포인트가 없다. 기본 모니터링은 5분 주기다.")
        else:
            # 앞단 · 브로커가 포화했는지의 판정을 원본에 남긴다(계약 7절). 인스턴스가 없던 호스트는
            # `"absent"`다 — 자체 큐 회차에는 브로커가 없다.
            record["saturation"] = saturation_record(cloudwatch)
        if kafka is not None and "broker" not in cloudwatch and not args.skip_cloudwatch:
            print(
                "[경고] Kafka 회차인데 브로커 인스턴스의 CloudWatch가 없다 — 이 점의 브로커가 "
                "포화했는지 판정할 수 없다. 로컬 스택이면 정상이다."
            )
    elif args.phase == "before":
        print("CloudWatch는 부하 후(--phase after)에 뜬다 — 5분 주기라 지금은 구간이 비어 있다.")

    config_path = out_dir / raw_filename("config", round_key, phase=None, today=today)
    _merge_phase(config_path, args.phase, record)
    print(f"저장: {shown(config_path)}")

    # ---- 프리플라이트 판정 ----
    checks = evaluate_preflight(snapshot, round_key, phase=args.phase, allow_live=args.allow_live)
    if kafka is not None:
        checks += kafka.checks
    print()
    print(f"프리플라이트 ({args.phase} · {round_key.raw} · {snapshot.source})")
    for check in checks:
        mark = "OK  " if check.ok else ("멈춤" if check.fatal else "경고")
        print(f"  [{mark}] {check.name}: 기대 {check.expected} / 실제 {check.actual}")
        if not check.ok and check.note:
            print(f"         {check.note}")

    peak = edge_saturated(cloudwatch)
    if peak is not None and peak >= EDGE_SATURATION_PERCENT:
        print()
        print(
            f"[경고] 앞단 CPU 최대 {peak}% — 포화했으면 이 회차는 큐가 아니라 프록시를 잰 값이다. "
            "그 사실을 원본 옆에 적는다 (ARCHITECTURE.md 1절)."
        )
    broker_peak = peak_cpu(cloudwatch, "broker")
    if broker_peak is not None and broker_peak >= BROKER_SATURATION_PERCENT:
        print()
        print(
            f"[경고] 브로커 CPU 최대 {broker_peak}% — 포화했으면 이 점은 파티션 병렬성이 아니라 "
            "브로커를 잰 값이다. 그 사실을 원본 옆에 적는다 (load-test.md 6절)."
        )

    blocked = [check for check in checks if check.fatal and not check.ok]
    if blocked:
        print()
        print(f"[멈춤] 프리플라이트 {len(blocked)}건이 통과하지 못했다. 부하를 걸지 않는다.")
        return 3

    print()
    print("프리플라이트 통과. 원본은 저장됐다.")
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    try:
        sys.exit(main())
    except (RuntimeError, urllib.error.URLError, OSError) as error:
        print(f"[실패] {error}")
        sys.exit(1)
