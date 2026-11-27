"""
이 스크립트는 측정 계층에서 **장애 주입 시나리오를 돌려 격리 증빙 원본을 만듭니다** (#205).

상위(호출자): 사람이 직접 실행한다. 온라인 경로는 이것을 호출하지 않는다
하위(협력 모듈): docker compose(로컬 스택 재기동) · 메인 서버 `/api/v1/recommendations` ·
                `/actuator/prometheus` · AI 서버 `/internal/metrics`
워크플로우 단계: 시나리오 조건 주입 -> [부하 · 스크레이프 · 로그 대조] -> `_docs/reports/raw/` 원본

BUSINESS: **재는 것이 처리량이 아니라 상태 전이다**(#205 경계). 그래서 부하는 nGrinder가 아니라
          가벼운 동시 요청이고, **이 파일이 만든 수치를 `K-1`~`K-3`에 올리지 않는다** — 로컬
          단일 호스트라 응답시간이 AWS와 다르다. 각 원본 파일 머리에 그 사실을 박아 둔다.

BUSINESS: **주입 스위치가 기동 시점에만 읽힌다**(#204 `FaultInjectionMiddleware`). 회차 도중에
          모드를 바꿀 수 없으므로 시나리오마다 컨테이너를 다시 세운다. 그 대가로 AI 서버 쪽
          지표가 시나리오 경계에서 0부터 다시 시작하고, **그게 오히려 회차 간 누적 오염을 막는다.**

NOTE: **호출 상한이 코드에 박혀 있다**(`MAX_REQUESTS_CEILING`). LLM은 스텁·무프로바이더로
      죽여 두므로 이 회차의 LLM 비용은 0원이지만, 상한 없이 도는 측정 스크립트를 만들지
      않는다는 규칙은 비용과 별개다(`AGENTS.md` 3절).

NOTE: **④는 프로바이더를 "키 없음"으로 죽입니다.** 가짜 키를 주면 벤더 엔드포인트를 실제로
      때리게 되고, 인증 실패 응답이 늦게 오면 Spring 타임아웃(`PT4S`)이 먼저 걸려 **재려던
      것(200 저하)이 아니라 다른 사건(AI_PATH_FAILED 타임아웃)을 재게 된다.** 키가 없으면
      체인이 비고(`app/llm/router.py` `build_router`), 그 상태의 정상 동작이 곧 `S-04`다.

실행 방법 (저장소 루트에서. 로컬 스택이 떠 있어야 한다):

    apps/ai/.venv/Scripts/python.exe scripts/measure/fault_injection_scenarios.py --scenario all

일정한 도착률로 이어지는 지속 부하(서킷 켬/끔 비교, #422)는 `--rate`와 `--duration-seconds`를 준다.
같은 날 버스트 원본을 덮지 않게 `--out-dir`을 따로 준다:

    apps/ai/.venv/Scripts/python.exe scripts/measure/fault_injection_scenarios.py \\
        --scenario 1-delay --rate 2 --duration-seconds 45 --out-dir <폴더>
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter, sleep

import httpx

_REPO_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE_DIR = _REPO_ROOT / "infra" / "compose"
_COMPOSE_ARGS = (
    "--env-file",
    "../../.env",
    "-f",
    "docker-compose.yml",
    "-f",
    "docker-compose.local.yml",
)

API_BASE = "http://localhost:8080"
AI_BASE = "http://localhost:8000"

# BUSINESS: 인자로 넘길 수 없는 하드 상한이다(`AGENTS.md` 3절). 재는 것이 상태 전이라
#           판정에 필요한 표본은 서킷 윈도(10) 몇 배면 충분하고, 로컬 한 호스트에서 이보다
#           크게 걸면 재려던 전이가 아니라 노트북의 CPU 포화를 재게 된다.
MAX_REQUESTS_CEILING = 200
MAX_CONCURRENCY_CEILING = 20

DEFAULT_REQUESTS = 20
DEFAULT_CONCURRENCY = 5

# BUSINESS: 지속 부하(`--rate`)의 하드 상한이다(#422). 총 요청 수(`rate x duration`)도
#           `MAX_REQUESTS_CEILING`을 그대로 넘지 못한다 — 지속 모드라고 호출량 상한이 풀리지 않는다.
MAX_RATE_CEILING = 5.0
MAX_DURATION_CEILING = 60
DEFAULT_DURATION_SECONDS = 45

# 큐 거절의 사유 이름(queue.md 4절). 거절은 큐에 들어가지 못해 서킷·워커와 무관하게 즉시
# 접힌 요청이라, "수락된 요청"의 응답시간 분포에서 뺀다.
_REJECTED_REASON = "QUEUE_SATURATED"

# 요청 1건의 클라이언트 쪽 상한. 서버 대기 예산(`wait-timeout` PT5S)보다 넉넉해야 **서버가
# 저하로 접은 것**과 **클라이언트가 먼저 끊은 것**이 섞이지 않는다.
CLIENT_TIMEOUT_SECONDS = 30.0

# 부하 중 메인 서버 생존을 재는 간격. 스레드 점유는 부하가 끝나면 사라지므로 사후 스냅샷
# 하나로는 "붙지 않았다"를 말할 수 없다.
SAMPLE_INTERVAL_SECONDS = 0.5

# 질의는 돌려 쓴다. 캐시가 요청 경로에 아직 붙어 있지 않아(#141 이전) 같은 질의를 반복해도
# AI 서버까지 가지만, 회차가 한 문장만 반복한 기록으로 남으면 나중에 해석이 좁아진다.
QUERIES = (
    "대전에서 아이와 갈만한 실내 명소 알려줘",
    "비 오는 날 대전에서 볼만한 전시 추천해줘",
    "대전 근처 주말 가족 나들이 코스 알려줘",
    "대전에서 저녁에 가볼만한 축제 있어?",
)

# ⑤ 복구 시나리오의 관측 상한. Spring 오픈 유지 10초 + half-open 프로브라 그 몇 배면 충분하고,
# 이 값을 넘겨도 안 닫히면 "안 닫혔다"가 결과다.
RECOVERY_OBSERVE_SECONDS = 90
RECOVERY_PROBE_INTERVAL_SECONDS = 1.0


@dataclass(frozen=True)
class Scenario:
    """시나리오 하나의 실행 조건과 판정 질문.

    Attributes:
        key: 파일 이름에 쓰이는 식별자. `_docs/reports/raw/<날짜>-fault-injection-<key>.md`가 된다.
        title: 리포트 제목. #205 본문의 시나리오 번호를 그대로 쓴다.
        ai_env: `ai` 컨테이너에 넘길 환경변수. 주입 모드가 여기 있다.
        api_env: `api` 컨테이너에 넘길 환경변수. 대조군의 `enabled=false`가 여기 있다.
        question: **이 회차가 답해야 하는 질문.** 리포트 머리에 그대로 박아 판정 근거를 남긴다.
        open_window_probe: 오픈 확인 후 한 번 더 때려 **AI 서버 수신 0건**을 확인할 것인가(②).
        recovery_probe: 주입을 끄고 닫힐 때까지 관측할 것인가(⑤).
    """

    key: str
    title: str
    ai_env: dict[str, str]
    api_env: dict[str, str] = field(default_factory=dict)
    question: str = ""
    open_window_probe: bool = False
    recovery_probe: bool = False


# 모든 시나리오가 공유하는 arm 고정값. **LLM 실호출을 하지 않는다**(#205 경계)는 조항이
# 집행되는 자리가 여기다 — `stub`이면 라우터 체인이 1개라 유료 폴백으로 샐 경로가 없다.
_STUB_ARM = {"LLM_PROVIDER": "stub", "EMBEDDING_BACKEND": "stub"}

# BUSINESS: **검색이 근거를 돌려줘야 하는 시나리오(③ ④ ⑤)는 임베딩을 `local`로 둔다.**
#           스텁 임베딩은 질의를 가짜 벡터로 바꾸는데, 실제 모델로 적재한 코퍼스와는 거리가
#           `retrieval_max_distance`(0.38, #137)를 못 넘겨 `NO_EVIDENCE`가 된다. 9/13 원본의
#           "근거 5건"은 그 하한이 생기기 전 값이다. LLM은 그대로 스텁이라 유료 호출은 없다 —
#           임베딩은 컨테이너 안의 로컬 모델이다.
_STUB_LLM_LOCAL_EMBED = {"LLM_PROVIDER": "stub", "EMBEDDING_BACKEND": "local"}

# ④ 전용. 두 프로바이더를 **키 없음**으로 죽인다. 빈 문자열이면 `build_router`가 체인에서
# 빼고, 체인이 비면 `AI_PATH_FAILED` 저하를 근거 항목과 함께 `200`으로 내보낸다.
_NO_PROVIDER_ARM = {
    "LLM_PROVIDER": "gemini",
    "GEMINI_API_KEY": "",
    "OPENAI_API_KEY": "",
    "EMBEDDING_BACKEND": "local",
}

SCENARIOS: tuple[Scenario, ...] = (
    Scenario(
        key="1-delay",
        title="① 지연 — AI 서버가 ai-request-timeout(PT4S)을 넘긴다",
        ai_env={
            **_STUB_ARM,
            "FAULT_INJECTION_MODE": "timeout",
            "FAULT_INJECTION_RATE": "1.0",
            "FAULT_INJECTION_TIMEOUT_DELAY_MS": "6000",
        },
        question=(
            "사유가 WAIT_TIMEOUT이 아니라 AI_PATH_FAILED로 접히는가 (근거 항목 유무가 다르다, "
            "queue.md 4절) · 서킷이 여는가"
        ),
    ),
    Scenario(
        key="2-error-all",
        title="② 에러 전량 — 5xx 100%",
        ai_env={
            **_STUB_ARM,
            "FAULT_INJECTION_MODE": "error",
            "FAULT_INJECTION_RATE": "1.0",
        },
        question="임계값에서 OPEN이 되는가 · OPEN 동안 AI 서버가 받은 요청 수가 0인가",
        open_window_probe=True,
    ),
    Scenario(
        key="3-partial",
        title="③ 부분 실패 — 5xx 50%",
        ai_env={
            **_STUB_LLM_LOCAL_EMBED,
            "FAULT_INJECTION_MODE": "error",
            "FAULT_INJECTION_RATE": "0.5",
        },
        question="열리는가 안 열리는가. #203이 넣은 초기 임계값(50% · 최소 5콜)의 검증이다",
    ),
    Scenario(
        key="4-vendor-outage",
        title="④ 벤더 전면 장애 — LLM 두 프로바이더를 모두 죽인다",
        ai_env={**_NO_PROVIDER_ARM, "FAULT_INJECTION_MODE": "none"},
        question=(
            "AI 서버가 200 저하(근거 항목 있음)로 응답하고 Spring 서킷은 닫힌 채로 있는가. "
            "이게 S-04의 핵심이다"
        ),
    ),
    Scenario(
        key="5-recovery",
        title="⑤ 복구 — 주입을 끄면 half-open → CLOSED로 돌아오는가",
        ai_env={
            **_STUB_LLM_LOCAL_EMBED,
            "FAULT_INJECTION_MODE": "error",
            "FAULT_INJECTION_RATE": "1.0",
        },
        question="몇 초 걸리는가. 서킷이 둘이라 어느 쪽이 언제 닫혔는지를 나눠 적는다(#202 11.8)",
        recovery_probe=True,
    ),
    Scenario(
        key="6-control",
        title="⑥ 대조군 — circuit.enabled=false로 ②를 한 번 더",
        ai_env={
            **_STUB_ARM,
            "FAULT_INJECTION_MODE": "error",
            "FAULT_INJECTION_RATE": "1.0",
        },
        api_env={"RECOMMENDATION_AI_CIRCUIT_ENABLED": "false"},
        question=(
            "서킷이 없을 때와의 차이가 이 과제의 주장이다. "
            "없으면 '살아남았다'는 말의 비교 대상이 없다"
        ),
    ),
    # BUSINESS: ⑥은 `error` 주입이라 AI 서버가 즉시 500을 줘서 서킷이 없어도 스레드가 묶이지
    #           않았다(⑥ 판정 "메인 서버가 죽었다는 관측은 없다"). "AI 지연이 메인 서비스로
    #           전파되지 않는다"는 주장의 비교 대상은 **느린 장애를 서킷 없이 받는 쪽**이다.
    Scenario(
        key="7-control-delay",
        title="⑦ 지연 대조군 — circuit.enabled=false로 ①을 한 번 더",
        ai_env={
            **_STUB_ARM,
            "FAULT_INJECTION_MODE": "timeout",
            "FAULT_INJECTION_RATE": "1.0",
            "FAULT_INJECTION_TIMEOUT_DELAY_MS": "6000",
        },
        api_env={"RECOMMENDATION_AI_CIRCUIT_ENABLED": "false"},
        question=(
            "느린 장애를 서킷 없이 받으면 메인 서버가 어떻게 되는가 — "
            "스레드·큐·응답 사유가 ①(서킷 켬)과 어디서 갈리는가"
        ),
    ),
)

# 리포트 표에 델타로 싣는 카운터. **이름을 여기 한 곳에 모은다** — 계약(queue.md 7·11.7절)이
# 고정한 이름이라 스크립트가 새로 정하지 않는다.
_API_COUNTERS = (
    "recommendation_dispatch_total",
    "recommendation_degraded_total",
    "recommendation_wait_timeout_total",
    "recommendation_ai_call_total",
    "recommendation_ai_circuit_transition_total",
    "recommendation_retry_total",
    "recommendation_dlq_total",
    "recommendation_result_orphaned_total",
)
_AI_COUNTERS = (
    "recommendation_outcome_total",
    "recommendation_degraded_total",
    "recommendation_llm_call_total",
    "recommendation_llm_fallback_total",
    "recommendation_llm_circuit_transition_total",
)

# 회차 조건을 라벨로 싣는 지표. **적용된 설정을 같이 남기지 않으면 나중에 수치를 해석할 수
# 없다**(#205 · `SPEC.md` Q-8 항). `env` · `configprops`가 닫혀 있어(#109) 이게 유일한 수단이다.
_API_CONFIG_INFO = ("recommendation_dispatch_config_info", "recommendation_ai_circuit_config_info")
_AI_CONFIG_INFO = (
    "recommendation_fault_injection_config_info",
    "recommendation_llm_config_info",
    "recommendation_embedding_config_info",
)

_CIRCUIT_STATE_NAMES = {0.0: "closed", 1.0: "half_open", 2.0: "open"}


def state_name(value: float | None) -> str:
    """서킷 상태 게이지를 계약(queue.md 11.7)의 이름으로 옮깁니다.

    NOTE: `value or 기본값`으로 쓰면 **닫힘(`0.0`)이 거짓값이라 조용히 미지로 빠진다.**
          회차 대부분이 닫힌 상태로 끝나므로 그 한 줄이 원본 전체를 못 읽게 만든다.
    """
    if value is None:
        return "unknown"
    return _CIRCUIT_STATE_NAMES.get(value, str(value))


# f-string 안에서 줄바꿈을 쓰기 위한 상수. 파이썬 3.12 f-string은 백슬래시를 허용하지만,
# 리포트 조립부가 markdown 펜스를 다루므로 이름으로 두는 편이 읽힌다.
NL = chr(10)


# ---- 프로메테우스 텍스트 파싱 ------------------------------------------------------------


def parse_metrics(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """스크레이프 본문을 `이름 -> [(라벨, 값)]`로 풉니다 — 파이프라인의 대조 단계 입력입니다.

    Args:
        text: `/actuator/prometheus` 또는 `/internal/metrics`의 응답 본문.

    Returns:
        메트릭 이름별 샘플 목록. 주석(`#`)과 빈 줄은 버린다.

    NOTE: 클라이언트 라이브러리를 쓰지 않는 이유는, 재는 대상이 **두 서버의 서로 다른 노출
          형식**(Micrometer · prometheus_client)이고 필요한 것이 카운터 델타뿐이라서다.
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
        if all(sample_labels.get(key) == value_ for key, value_ in labels.items()):
            return value
    return None


def counter_delta(
    before: dict[str, list[tuple[dict[str, str], float]]],
    after: dict[str, list[tuple[dict[str, str], float]]],
    names: tuple[str, ...],
) -> list[tuple[str, float, float]]:
    """회차 전후 카운터 차이를 `(라벨 붙은 이름, 전, 후)`로 모읍니다.

    NOTE: **0인 항목도 남깁니다.** 계약(queue.md 11.7)이 "트래픽이 없어도 이름이 나와야 한다"고
          적어 둔 이유와 같다 — 원본에서 "0이었다"와 "재지 않았다"가 구분돼야 한다.
    """
    rows: list[tuple[str, float, float]] = []
    for name in names:
        samples = after.get(name) or before.get(name) or []
        for sample_labels, after_value in samples:
            if name not in after:
                after_value = 0.0
            before_value = 0.0
            for old_labels, old_value in before.get(name, []):
                if old_labels == sample_labels:
                    before_value = old_value
                    break
            rows.append((_render_name(name, sample_labels), before_value, after_value))
    return rows


def _render_name(name: str, labels: dict[str, str]) -> str:
    if not labels:
        return name
    rendered = ",".join(f'{key}="{value}"' for key, value in sorted(labels.items()))
    return f"{name}{{{rendered}}}"


# ---- 스택 조작 ---------------------------------------------------------------------------


def compose(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    """`infra/compose`에서 docker compose를 실행합니다.

    Args:
        *args: compose 하위 명령과 인자.
        env: 이 호출에만 얹을 환경변수. compose는 `--env-file`보다 **프로세스 환경을 우선**하므로
            시나리오 조건이 저장소 `.env`를 이긴다.

    Returns:
        완료된 프로세스. 실패해도 예외를 던지지 않는다 — 호출자가 로그와 함께 판단한다.
    """
    merged = {**os.environ, **(env or {})}
    return subprocess.run(
        ["docker", "compose", *_COMPOSE_ARGS, *args],
        cwd=_COMPOSE_DIR,
        env=merged,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def recreate(services: tuple[str, ...], env: dict[str, str]) -> None:
    """시나리오 조건으로 컨테이너를 다시 세웁니다 — 회차의 첫 단계입니다.

    `--force-recreate`인 이유는, 환경변수가 앞 회차와 같으면 compose가 컨테이너를 그대로 두고
    **앞 회차의 서킷 상태와 카운터가 이어지기** 때문이다.
    """
    result = compose("up", "-d", "--force-recreate", *services, env=env)
    if result.returncode != 0:
        raise RuntimeError(f"docker compose up 실패: {result.stderr.strip()[:500]}")


def wait_healthy(timeout_seconds: float = 180.0) -> None:
    """두 서버가 응답할 때까지 기다립니다. 못 기다리면 회차를 시작하지 않습니다."""
    deadline = _now() + timeout_seconds
    while _now() < deadline:
        if _probe(f"{AI_BASE}/health") == 200 and _probe(f"{API_BASE}/actuator/health") == 200:
            return
        sleep(2.0)
    raise RuntimeError("스택이 제한 시간 안에 health 200을 내지 못했다")


def ai_request_count() -> int:
    """AI 서버가 받은 `/internal/recommend` 요청 수를 접근 로그에서 셉니다.

    **주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접으므로 AI 서버 지표가 오르지 않는다.**
    그래서 "OPEN 동안 AI 서버가 받은 요청 수가 0인가"(#205 ②)를 지표로는 답할 수 없고,
    uvicorn 접근 로그가 유일한 원본이다.

    Returns:
        컨테이너 로그에 남은 해당 경로의 접근 로그 줄 수.
    """
    result = compose("logs", "--no-log-prefix", "ai")
    if result.returncode != 0:
        return -1
    return sum(1 for line in result.stdout.splitlines() if "POST /internal/recommend" in line)


# ---- 부하와 표본 -------------------------------------------------------------------------


@dataclass
class RequestRecord:
    """요청 1건의 관측값. 리포트의 응답 표본과 분포가 여기서 나온다."""

    seq: int
    started_offset_ms: float
    elapsed_ms: float
    status: int
    outcome: str
    degraded_reason: str
    item_count: int
    body: str


@dataclass
class SurvivalSample:
    """부하 중 메인 서버 생존 표본 — `/actuator/health`와 스레드·레지스트리 점유다."""

    offset_ms: float
    health_status: int
    tomcat_busy: float | None
    pending: float | None
    circuit_state: float | None


async def _one_request(client: httpx.AsyncClient, seq: int, origin: float) -> RequestRecord:
    """추천 1건을 보내고 결과를 기록합니다 — 부하 단계의 최소 단위입니다."""
    payload = {"query": QUERIES[seq % len(QUERIES)]}
    started = _now()
    try:
        response = await client.post("/api/v1/recommendations", json=payload)
        elapsed = (_now() - started) * 1000
        body = response.text
        try:
            parsed = response.json()
        except ValueError:
            parsed = {}
        return RequestRecord(
            seq=seq,
            started_offset_ms=(started - origin) * 1000,
            elapsed_ms=elapsed,
            status=response.status_code,
            outcome=str(parsed.get("outcome") or parsed.get("error", {}).get("code") or ""),
            degraded_reason=str(parsed.get("degradedReason") or ""),
            item_count=len(parsed.get("items") or []),
            body=body,
        )
    except httpx.HTTPError as exc:
        # 클라이언트 쪽 실패도 기록한다. 버리면 "몇 건을 보냈는가"가 리포트에서 맞지 않는다.
        return RequestRecord(
            seq=seq,
            started_offset_ms=(started - origin) * 1000,
            elapsed_ms=(_now() - started) * 1000,
            status=0,
            outcome="CLIENT_ERROR",
            degraded_reason="",
            item_count=0,
            body=repr(exc),
        )


async def _sample_survival(
    client: httpx.AsyncClient, origin: float, stop: asyncio.Event
) -> list[SurvivalSample]:
    """부하가 도는 동안 메인 서버 생존 지표를 주기적으로 뜹니다."""
    samples: list[SurvivalSample] = []
    while not stop.is_set():
        try:
            health = await client.get("/actuator/health")
            scrape = await client.get("/actuator/prometheus")
            metrics = parse_metrics(scrape.text)
            samples.append(
                SurvivalSample(
                    offset_ms=(_now() - origin) * 1000,
                    health_status=health.status_code,
                    tomcat_busy=metric_value(metrics, "tomcat_threads_busy_threads"),
                    pending=metric_value(metrics, "recommendation_pending"),
                    circuit_state=metric_value(metrics, "recommendation_ai_circuit_state"),
                )
            )
        except httpx.HTTPError:
            samples.append(SurvivalSample((_now() - origin) * 1000, 0, None, None, None))
        try:
            await asyncio.wait_for(stop.wait(), timeout=SAMPLE_INTERVAL_SECONDS)
        except TimeoutError:
            continue
    return samples


async def run_load(
    requests: int, concurrency: int, *, sample: bool = True
) -> tuple[list[RequestRecord], list[SurvivalSample]]:
    """동시 요청을 걸고 그동안의 생존 표본을 같이 모읍니다 — 회차의 측정 단계입니다.

    Args:
        requests: 이번 부하의 총 요청 수. 상한은 `MAX_REQUESTS_CEILING`이다.
        concurrency: 동시에 떠 있을 요청 수.
        sample: 생존 표본을 같이 뜰 것인가. 오픈 구간 확인처럼 짧은 부하에서는 끈다.

    Returns:
        요청 기록과 생존 표본.
    """
    origin = _now()
    stop = asyncio.Event()
    limits = httpx.Limits(max_connections=concurrency + 4)
    async with httpx.AsyncClient(
        base_url=API_BASE, timeout=CLIENT_TIMEOUT_SECONDS, limits=limits
    ) as client:
        sampler = asyncio.create_task(_sample_survival(client, origin, stop)) if sample else None
        semaphore = asyncio.Semaphore(concurrency)

        async def guarded(seq: int) -> RequestRecord:
            async with semaphore:
                return await _one_request(client, seq, origin)

        records = await asyncio.gather(*(guarded(seq) for seq in range(requests)))
        stop.set()
        samples = await sampler if sampler else []
    return list(records), samples


async def run_paced_load(
    rate: float, duration_seconds: int
) -> tuple[list[RequestRecord], list[SurvivalSample]]:
    """일정한 도착률로 요청을 보내고 그동안의 생존 표본을 같이 모읍니다 (#422).

    Args:
        rate: 초당 도착 요청 수. 상한은 `MAX_RATE_CEILING`이다.
        duration_seconds: 부하가 이어지는 시간. 상한은 `MAX_DURATION_CEILING`이다.

    Returns:
        요청 기록과 생존 표본.

    BUSINESS: **열린 루프다.** 요청 `i`는 응답을 기다리지 않고 `i / rate`초에 나간다. 동시성을
              고정한 부하(`run_load`)는 응답이 느려지면 도착이 같이 늦어져, 서킷을 끈 쪽(응답
              5초)이 켠 쪽(응답 0.2초)보다 **적게 받는** 비교가 된다. 도착률이 같아야 큐가 차는
              정도의 차이가 서킷의 기여로 읽힌다.
    """
    total = round(rate * duration_seconds)
    origin = _now()
    stop = asyncio.Event()
    # 열린 루프라 느린 응답이 쌓이면 동시 연결이 늘 수 있다. 총 요청 수가 상한이라 그 이상은 없다.
    limits = httpx.Limits(max_connections=total + 4)
    async with httpx.AsyncClient(
        base_url=API_BASE, timeout=CLIENT_TIMEOUT_SECONDS, limits=limits
    ) as client:
        sampler = asyncio.create_task(_sample_survival(client, origin, stop))

        async def scheduled(seq: int) -> RequestRecord:
            delay = seq / rate - (_now() - origin)
            if delay > 0:
                await asyncio.sleep(delay)
            return await _one_request(client, seq, origin)

        records = await asyncio.gather(*(scheduled(seq) for seq in range(total)))
        stop.set()
        samples = await sampler
    return list(records), samples


def summarize_accepted(records: list[RequestRecord]) -> dict[str, object]:
    """수락된 요청(큐 거절이 아닌 것)의 응답시간 분포와 `WAIT_TIMEOUT` 비율을 냅니다 (#422).

    NOTE: 큐 거절은 약 0.2초에 접히는데 그 수가 부하에 따라 크게 달라진다. 섞으면 서킷 켬/끔의
          중앙값 차이가 거절 비율의 차이에 묻힌다 — 그래서 수락된 쪽만 따로 본다.
    """
    accepted = [r for r in records if r.degraded_reason != _REJECTED_REASON]
    latencies = sorted(r.elapsed_ms for r in accepted)
    wait_timeouts = sum(1 for r in accepted if r.degraded_reason == "WAIT_TIMEOUT")
    return {
        "total": len(records),
        "accepted": len(accepted),
        "rejected": len(records) - len(accepted),
        "wait_timeout": wait_timeouts,
        "wait_timeout_ratio": wait_timeouts / len(accepted) if accepted else None,
        "p50_ms": percentile(latencies, 50),
        "p95_ms": percentile(latencies, 95),
        "max_ms": latencies[-1] if latencies else None,
    }


def percentile(ordered: list[float], q: float) -> float | None:
    """오름차순 목록의 최근접 순위 분위수입니다. 표본이 없으면 `None`입니다."""
    if not ordered:
        return None
    rank = max(0, min(len(ordered) - 1, round(q / 100 * len(ordered)) - 1))
    return ordered[rank]


async def observe_recovery(deadline_seconds: int) -> list[dict[str, object]]:
    """주입을 끈 뒤 서킷이 닫힐 때까지 1초 간격으로 프로브합니다 — ⑤의 측정 단계입니다.

    Resilience4j는 **호출이 있어야** OPEN에서 half-open으로 넘어간다(자동 전이를 켜지 않았다).
    그래서 상태만 긁지 않고 실제 요청을 같이 보낸다 — 긁기만 하면 영원히 열려 있는 것처럼 보인다.

    Returns:
        관측 줄의 목록. 각 줄은 경과 초 · 서킷 상태 · 응답 `outcome` · 근거 항목 수다.
    """
    origin = _now()
    trace: list[dict[str, object]] = []
    async with httpx.AsyncClient(base_url=API_BASE, timeout=CLIENT_TIMEOUT_SECONDS) as client:
        while _now() - origin < deadline_seconds:
            record = await _one_request(client, 0, origin)
            scrape = await client.get("/actuator/prometheus")
            state = metric_value(parse_metrics(scrape.text), "recommendation_ai_circuit_state")
            trace.append(
                {
                    "elapsed_s": round(_now() - origin, 2),
                    "circuit_state": state_name(state),
                    "outcome": record.outcome,
                    "degraded_reason": record.degraded_reason,
                    "items": record.item_count,
                    "elapsed_ms": round(record.elapsed_ms, 1),
                }
            )
            if state == 0.0 and record.outcome == "ANSWERED":
                break
            await asyncio.sleep(RECOVERY_PROBE_INTERVAL_SECONDS)
    return trace


# ---- 회차 실행 ---------------------------------------------------------------------------


def _scrape(url: str) -> str:
    with httpx.Client(timeout=10.0) as client:
        return client.get(url).text


def _probe(url: str) -> int:
    try:
        with httpx.Client(timeout=5.0) as client:
            return client.get(url).status_code
    except httpx.HTTPError:
        return 0


def _now() -> float:
    """경과 시간의 기준 시계.

    NOTE: `time.monotonic()`이 아니라 `perf_counter()`다. **윈도우에서 `monotonic()`은
          분해능이 약 15.6 ms라** 짧은 응답이 전부 `0 ms`로 찍히고, 같은 순간에 끝난 요청
          여럿이 완전히 같은 값을 갖는다 — 서킷이 접은 요청의 응답시간이 정확히 그 구간이다.
    """
    return perf_counter()


def run_scenario(
    scenario: Scenario,
    *,
    requests: int,
    concurrency: int,
    out_dir: Path,
    stamp: str,
    sustained: tuple[float, int] | None = None,
) -> Path:
    """시나리오 하나를 끝까지 돌리고 원본 파일을 씁니다 — 파이프라인의 1회차입니다.

    Args:
        scenario: 실행할 시나리오.
        requests: 이번 회차의 요청 수. `sustained`가 있으면 쓰지 않는다.
        concurrency: 동시 요청 수. `sustained`가 있으면 쓰지 않는다.
        out_dir: 스냅샷을 떨어뜨릴 디렉터리.
        stamp: 파일 이름의 `YYMMDD`.
        sustained: `(초당 도착률, 지속 시간 초)`. 주면 버스트 대신 일정한 도착률로 건다(#422).

    Returns:
        쓴 리포트 파일 경로.
    """
    print(f"\n=== {scenario.key} · {scenario.title}")
    recreate(("ai", "api"), {**scenario.ai_env, **scenario.api_env})
    wait_healthy()
    # 기동 직후의 첫 스크레이프는 JVM이 아직 데워지지 않은 상태다. 여기서 재는 것이 지연이
    # 아니므로 문제가 되지 않지만, 부하 전 한 박자 쉬어 health 체크 트래픽과 섞이지 않게 한다.
    sleep(2.0)

    api_before = _scrape(f"{API_BASE}/actuator/prometheus")
    ai_before = _scrape(f"{AI_BASE}/internal/metrics")
    ai_log_before = ai_request_count()

    if sustained:
        records, samples = asyncio.run(run_paced_load(*sustained))
    else:
        records, samples = asyncio.run(run_load(requests, concurrency))

    open_window: dict[str, object] = {}
    if scenario.open_window_probe:
        open_window = _probe_open_window(requests, concurrency)

    recovery: dict[str, object] = {}
    if scenario.recovery_probe:
        recovery = _run_recovery(scenario)

    # 주입이 끝난 뒤 레지스트리가 0으로 돌아오는지를 본다(ADR-011의 남은 위험). 바로 긁으면
    # 마지막 요청이 아직 손에 있어 0이 아닐 수 있다 — 대기 예산(PT5S)만큼 기다린다.
    sleep(6.0)
    api_after = _scrape(f"{API_BASE}/actuator/prometheus")
    ai_after = _scrape(f"{AI_BASE}/internal/metrics")
    ai_log_after = ai_request_count()

    snapshot_dir = out_dir / f"{stamp}-fault-injection"
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    for name, text in (
        (f"{scenario.key}-api-before.prom", api_before),
        (f"{scenario.key}-api-after.prom", api_after),
        (f"{scenario.key}-ai-before.prom", ai_before),
        (f"{scenario.key}-ai-after.prom", ai_after),
    ):
        (snapshot_dir / name).write_text(text, encoding="utf-8")
    _write_requests_csv(snapshot_dir / f"{scenario.key}-requests.csv", records)

    report_path = out_dir / f"{stamp}-fault-injection-{scenario.key}.md"
    report_path.write_text(
        _render_report(
            scenario=scenario,
            stamp=stamp,
            requests=requests,
            concurrency=concurrency,
            sustained=sustained,
            records=records,
            samples=samples,
            api_before=parse_metrics(api_before),
            api_after=parse_metrics(api_after),
            ai_before=parse_metrics(ai_before),
            ai_after=parse_metrics(ai_after),
            ai_log_delta=ai_log_after - ai_log_before,
            open_window=open_window,
            recovery=recovery,
            snapshot_dir=snapshot_dir.name,
        ),
        encoding="utf-8",
    )
    print(f"    -> {report_path.relative_to(_REPO_ROOT)}")
    return report_path


def _probe_open_window(requests: int, concurrency: int) -> dict[str, object]:
    """서킷이 열린 상태에서 한 번 더 때려 **AI 서버 수신 0건**을 확인합니다 (②).

    오픈 유지 시간이 10초(`wait-duration-in-open-state`)라, 확인 부하는 그 안에 끝나야 한다.
    short-circuit 응답은 HTTP를 타지 않아 즉시 끝나므로 실제로는 1초를 넘지 않는다.
    """
    state = metric_value(
        parse_metrics(_scrape(f"{API_BASE}/actuator/prometheus")), "recommendation_ai_circuit_state"
    )
    before = ai_request_count()
    records, _ = asyncio.run(run_load(requests, concurrency, sample=False))
    after = ai_request_count()
    return {
        "state_at_probe": state_name(state),
        "requests": len(records),
        "ai_received": after - before,
        "outcomes": _distribution(records),
        "max_elapsed_ms": round(max((r.elapsed_ms for r in records), default=0.0), 1),
    }


def _run_recovery(scenario: Scenario) -> dict[str, object]:
    """주입을 끄고 서킷이 닫힐 때까지 관측합니다 (⑤).

    **`api`는 건드리지 않는다.** Spring 서킷 상태가 그 컨테이너 안에 있어, 같이 다시 세우면
    재려던 복구가 아니라 재기동을 재게 된다.
    """
    switched_at = _now()
    recreate(("ai",), {**scenario.ai_env, "FAULT_INJECTION_MODE": "none"})
    wait_healthy()
    restart_seconds = _now() - switched_at
    trace = asyncio.run(observe_recovery(RECOVERY_OBSERVE_SECONDS))
    first_half_open = next((row for row in trace if row["circuit_state"] == "half_open"), None)
    first_closed = next((row for row in trace if row["circuit_state"] == "closed"), None)
    return {
        "ai_restart_seconds": round(restart_seconds, 1),
        "first_half_open_s": first_half_open["elapsed_s"] if first_half_open else None,
        "first_closed_s": first_closed["elapsed_s"] if first_closed else None,
        "trace": trace,
    }


def _distribution(records: list[RequestRecord]) -> dict[str, int]:
    """응답을 `상태·outcome·사유·근거항목수`로 묶어 셉니다."""
    counts: dict[str, int] = {}
    for record in records:
        key = (
            f"{record.status} · {record.outcome or '-'} · "
            f"{record.degraded_reason or '-'} · items={record.item_count}"
        )
        counts[key] = counts.get(key, 0) + 1
    return counts


def _write_requests_csv(path: Path, records: list[RequestRecord]) -> None:
    """요청 1건씩의 원본을 남깁니다 — 분포만 남기면 꼬리를 되짚을 수 없습니다."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "seq",
                "started_offset_ms",
                "elapsed_ms",
                "status",
                "outcome",
                "degraded_reason",
                "items",
            ]
        )
        for record in sorted(records, key=lambda item: item.seq):
            writer.writerow(
                [
                    record.seq,
                    round(record.started_offset_ms, 1),
                    round(record.elapsed_ms, 1),
                    record.status,
                    record.outcome,
                    record.degraded_reason,
                    record.item_count,
                ]
            )


# ---- 리포트 렌더링 -----------------------------------------------------------------------

_HEADER_WARNING = """> **로컬 단일 호스트에서 돈 회차다.** 네트워크 지연이 AWS와 달라 상태 전이
> 판정에는 영향이 없지만 **응답시간 수치는 그대로 쓰지 않는다.** 이 파일의 수치를
> `K-1`~`K-3`에 올리지 않는다 (#205 경계 · 예비 회차 #119와 같다).
>
> **보고서 문장은 #37이 쓴다.** 여기는 원본까지다."""


def _render_report(**kwargs: object) -> str:
    """원본 리포트 한 편을 markdown으로 조립합니다 — 파이프라인의 마지막 단계입니다."""
    scenario: Scenario = kwargs["scenario"]  # type: ignore[assignment]
    records: list[RequestRecord] = kwargs["records"]  # type: ignore[assignment]
    samples: list[SurvivalSample] = kwargs["samples"]  # type: ignore[assignment]
    api_before = kwargs["api_before"]
    api_after = kwargs["api_after"]
    ai_before = kwargs["ai_before"]
    ai_after = kwargs["ai_after"]

    lines: list[str] = [
        f"# {kwargs['stamp']} 장애 주입 — {scenario.title}",
        "",
        _HEADER_WARNING,
        "",
        f"- 측정: {datetime.now(UTC).isoformat(timespec='seconds')} (UTC)",
        "- Issue: #205 · 리포트 #37 · spec `S-04` · KPI `K-1`",
        f"- 판정 질문: **{scenario.question}**",
        _render_load_line(kwargs["requests"], kwargs["concurrency"], kwargs["sustained"]),
        f"- 스냅샷 원본: `{kwargs['snapshot_dir']}/`",
        "",
        "## 1. 적용된 설정",
        "",
        "**회차 조건은 설정 파일이 아니라 여기서 읽는다** "
        "(`env` · `configprops`는 닫혀 있다, #109).",
        "",
    ]
    lines += _render_config(api_after, _API_CONFIG_INFO, "메인 서버")
    lines += _render_config(ai_after, _AI_CONFIG_INFO, "AI 서버")

    lines += [
        "",
        "## 2. 응답 분포",
        "",
        "| 상태 · outcome · 사유 · 근거항목 | 건수 |",
        "| --- | --- |",
    ]
    for key, count in sorted(_distribution(records).items()):
        lines.append(f"| `{key}` | {count} |")
    elapsed = sorted(record.elapsed_ms for record in records)
    if elapsed:
        lines += [
            "",
            f"- 응답시간 최소 {elapsed[0]:.0f} ms · 중앙 {elapsed[len(elapsed) // 2]:.0f} ms · "
            f"최대 {elapsed[-1]:.0f} ms **(로컬 수치다. 위 경고 참고)**",
        ]

    if kwargs["sustained"]:
        lines += _render_sustained(records, samples)

    lines += ["", "## 3. 메인 서버 생존", ""]
    lines += _render_survival(samples, api_after)

    lines += [
        "",
        "## 4. 카운터 델타 — 메인 서버",
        "",
        "| 지표 | 전 | 후 | 델타 |",
        "| --- | --- | --- | --- |",
    ]
    lines += _render_delta(api_before, api_after, _API_COUNTERS)

    lines += [
        "",
        "## 5. 카운터 델타 — AI 서버",
        "",
        "| 지표 | 전 | 후 | 델타 |",
        "| --- | --- | --- | --- |",
    ]
    lines += _render_delta(ai_before, ai_after, _AI_COUNTERS)
    lines += [
        "",
        f"- AI 서버 접근 로그의 `POST /internal/recommend` 증가분: **{kwargs['ai_log_delta']}건**",
        "  (주입 모드 `error`는 미들웨어가 엔드포인트 앞에서 접어 AI 서버 **지표**가 오르지 "
        "않는다 — 수신 여부의 원본은 접근 로그다)",
        "  **다만 호출자가 먼저 끊은 요청은 접근 로그에도 남지 않는다** — uvicorn은 응답을 "
        "완료한 뒤에 줄을 쓰는데, 클라이언트가 끊으면 그 태스크가 취소된다. 그래서 `timeout` "
        '모드에서 이 값이 0이어도 "AI 서버가 안 받았다"가 아니다(② 오픈 구간 확인은 `error` '
        "모드라 이 함정에 걸리지 않는다).",
    ]

    if kwargs["open_window"]:
        lines += ["", "## 6. 오픈 구간 재타격 — AI 서버가 받은 요청 수", ""]
        rendered = json.dumps(kwargs["open_window"], ensure_ascii=False, indent=2)
        lines += [f"```json{NL}{rendered}{NL}```"]

    if kwargs["recovery"]:
        recovery = dict(kwargs["recovery"])  # type: ignore[arg-type]
        trace = recovery.pop("trace")
        rendered = json.dumps(recovery, ensure_ascii=False, indent=2)
        lines += [
            "",
            "## 6. 복구 관측",
            "",
            "> **여기서 잰 것은 Spring 쪽 서킷의 복구다.** 주입 스위치가 기동 시점에만 읽혀"
            " AI 서버를 다시 세워야 끌 수 있고(#204), 그 재기동이 AI 서버 안쪽 프로바이더"
            " 서킷(30초, #87)을 같이 초기화한다. **두 시계의 합성은 이 회차가 재지 못한다** —"
            " 계약 11.8이 말하는 '뒤에 닫히는 쪽'을 보려면 재기동 없이 벤더만 되살리는 수단이"
            " 필요하다. `ai_restart_seconds`는 그 재기동에 걸린 시간이고 경과 0초의 기준점이다.",
            "",
            f"```json{NL}{rendered}{NL}```",
            "",
        ]
        lines += [
            "| 경과(초) | 서킷 | outcome | 사유 | 근거항목 | 응답(ms) |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        for row in trace:  # type: ignore[union-attr]
            lines.append(
                f"| {row['elapsed_s']} | `{row['circuit_state']}` | `{row['outcome']}` | "
                f"`{row['degraded_reason'] or '-'}` | {row['items']} | {row['elapsed_ms']} |"
            )

    lines += ["", "## 7. 응답 본문 표본", ""]
    lines += _render_samples(records)
    lines += [
        "",
        "## 8. 판정",
        "",
        "> **판정 문장은 회차를 읽고 사람이 적는다.** 스크립트는 위 수치까지다."
        " 같은 시나리오를 다시 돌리면 이 파일을 덮어쓰므로, 재실행 전에 판정을 옮겨 둔다.",
        "",
    ]
    return "\n".join(lines) + "\n"


def _render_load_line(
    requests: object, concurrency: object, sustained: tuple[float, int] | None
) -> str:
    """리포트 머리의 부하 줄 — 버스트인지 지속 부하인지가 해석의 전제라 여기서 갈립니다."""
    if sustained:
        rate, duration = sustained
        return (
            f"- 부하: **지속** — 초당 {rate:g}건 · {duration}초 = 요청 {round(rate * duration)}건 "
            f"(열린 루프: 응답을 기다리지 않고 일정한 도착률로 보낸다. "
            f"재는 것은 처리량이 아니라 서킷 켬/끔의 차이다)"
        )
    return f"- 부하: 요청 {requests}건 · 동시 {concurrency} (재는 것은 처리량이 아니라 상태 전이다)"


def _render_sustained(records: list[RequestRecord], samples: list[SurvivalSample]) -> list[str]:
    """지속 부하의 비교 지표 — 수락된 요청의 응답시간 · `WAIT_TIMEOUT` · 큐 점유입니다 (#422)."""
    summary = summarize_accepted(records)
    pending = [s.pending for s in samples if s.pending is not None]
    states = [s.circuit_state for s in samples if s.circuit_state is not None]
    ratio = summary["wait_timeout_ratio"]

    def ms(value: object) -> str:
        return "-" if value is None else f"{float(value):,.0f} ms"  # type: ignore[arg-type]

    lines = [
        "",
        "### 2.1 수락된 요청 — 서킷 켬/끔 비교 지표 (#422)",
        "",
        f"- 도착 {summary['total']}건 = 수락 **{summary['accepted']}** + "
        f"큐 거절(`{_REJECTED_REASON}`) {summary['rejected']}",
        f"- 수락된 요청의 응답시간 중앙 **{ms(summary['p50_ms'])}** · "
        f"p95 {ms(summary['p95_ms'])} · 최대 {ms(summary['max_ms'])} "
        "**(로컬 수치다. 위 경고 참고)**",
        f"- 수락된 요청 중 `WAIT_TIMEOUT` **{summary['wait_timeout']}건**"
        + (f" ({ratio:.0%})" if isinstance(ratio, float) else ""),
    ]
    if pending:
        lines.append(
            f"- `recommendation.pending` 평균 **{sum(pending) / len(pending):.1f}** · "
            f"최대 {max(pending):.0f} (표본 {len(pending)}개, 큐 점유의 대용이다)"
        )
    if states:
        counts = {name: states.count(value) for value, name in _CIRCUIT_STATE_NAMES.items()}
        shown = " · ".join(f"{name} {count}" for name, count in counts.items())
        lines.append(f"- 서킷 상태 표본 수: {shown} (표본 {len(states)}개)")
    return lines


def _render_config(
    metrics: dict[str, list[tuple[dict[str, str], float]]],
    names: tuple[str, ...],
    label: str,
) -> list[str]:
    lines = [f"**{label}**", ""]
    for name in names:
        samples = metrics.get(name)
        if not samples:
            lines.append(f"- `{name}` — **없음** (이 회차에서 노출되지 않았다)")
            continue
        for sample_labels, _ in samples:
            rendered = " · ".join(
                f"`{key}={value}`" for key, value in sorted(sample_labels.items())
            )
            lines.append(f"- `{name}` — {rendered}")
    lines.append("")
    return lines


def _render_survival(
    samples: list[SurvivalSample], api_after: dict[str, list[tuple[dict[str, str], float]]]
) -> list[str]:
    """생존 증빙 — health · 스레드 점유 · 대기 레지스트리 회수를 한 절에 모읍니다."""
    max_threads = metric_value(api_after, "tomcat_threads_config_max_threads")
    busy_values = [s.tomcat_busy for s in samples if s.tomcat_busy is not None]
    pending_values = [s.pending for s in samples if s.pending is not None]
    health_codes = sorted({s.health_status for s in samples})
    pending_after = metric_value(api_after, "recommendation_pending")
    circuit_after = metric_value(api_after, "recommendation_ai_circuit_state")
    return [
        f"- `/actuator/health` 응답 코드: {health_codes or '표본 없음'} "
        f"(표본 {len(samples)}개 · {SAMPLE_INTERVAL_SECONDS}초 간격)",
        f"- `tomcat.threads.busy` 최대 **{max(busy_values, default=0):.0f}** / "
        f"`config.max` {max_threads:.0f}"
        if max_threads is not None
        else "- `tomcat.threads.busy` — 표본 없음",
        f"- `recommendation.pending` 부하 중 최대 **{max(pending_values, default=0):.0f}** · "
        f"주입 종료 후 **{pending_after}** (0으로 돌아와야 한다, ADR-011)",
        f"- 회차 종료 시 서킷 상태: **{state_name(circuit_after)}**",
    ]


def _render_delta(
    before: dict[str, list[tuple[dict[str, str], float]]],
    after: dict[str, list[tuple[dict[str, str], float]]],
    names: tuple[str, ...],
) -> list[str]:
    rows = counter_delta(before, after, names)
    if not rows:
        # 이름 자체는 노출돼 있고 샘플이 없는 상태다 — 이 회차에 그 계층을 지난 요청이 없다.
        return ["| (표본 없음 — 이 계층을 지나 완료된 요청이 없다) | | | |"]
    return [
        f"| `{name}` | {before_value:g} | {after_value:g} | **{after_value - before_value:+g}** |"
        for name, before_value, after_value in rows
    ]


def _render_samples(records: list[RequestRecord]) -> list[str]:
    """종류별 첫 응답 본문을 하나씩 싣습니다 — 사유와 근거 항목 유무가 맞는지의 원본입니다."""
    seen: dict[str, RequestRecord] = {}
    for record in sorted(records, key=lambda item: item.seq):
        key = f"{record.status}·{record.outcome}·{record.degraded_reason}"
        seen.setdefault(key, record)
    lines: list[str] = []
    for key, record in seen.items():
        body = record.body
        if len(body) > 1200:
            body = body[:1200] + " …(잘림, 전체는 요청 CSV와 같은 회차의 응답이다)"
        lines += [
            f"**{key}** (seq {record.seq} · {record.elapsed_ms:.0f} ms)",
            "",
            "```json",
            body,
            "```",
            "",
        ]
    return lines


# ---- 진입점 -----------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """명령행 인자를 읽고 **상한을 집행합니다.**

    Raises:
        SystemExit: 상한을 넘긴 요청 수·동시성을 줬을 때 (종료 코드 `2`).
    """
    parser = argparse.ArgumentParser(description="#205 장애 주입 시나리오 실행")
    parser.add_argument(
        "--scenario",
        default="all",
        choices=("all", *(scenario.key for scenario in SCENARIOS)),
        help="돌릴 시나리오. 기본은 전부다",
    )
    parser.add_argument("--requests", type=int, default=DEFAULT_REQUESTS)
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="초당 도착 요청 수. 주면 버스트 대신 **지속 부하**(열린 루프)로 건다 (#422). "
        "`--requests` · `--concurrency`는 무시된다",
    )
    parser.add_argument(
        "--duration-seconds",
        type=int,
        default=DEFAULT_DURATION_SECONDS,
        help="지속 부하가 이어지는 시간(초). `--rate`와 함께만 쓴다",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=_REPO_ROOT / "_docs" / "reports" / "raw",
        help="원본이 떨어질 디렉터리",
    )
    parser.add_argument(
        "--keep-up",
        action="store_true",
        help="회차가 끝나도 스택을 기본 조건으로 되돌리지 않는다 (직접 더 볼 때)",
    )
    args = parser.parse_args(argv)

    if not 1 <= args.requests <= MAX_REQUESTS_CEILING:
        parser.error(f"--requests 는 1..{MAX_REQUESTS_CEILING} 여야 한다 (AGENTS.md 3절)")
    if not 1 <= args.concurrency <= MAX_CONCURRENCY_CEILING:
        parser.error(f"--concurrency 는 1..{MAX_CONCURRENCY_CEILING} 여야 한다")
    if args.rate is not None:
        if not 0 < args.rate <= MAX_RATE_CEILING:
            parser.error(f"--rate 는 0 초과 {MAX_RATE_CEILING:g} 이하여야 한다 (AGENTS.md 3절)")
        if not 1 <= args.duration_seconds <= MAX_DURATION_CEILING:
            parser.error(f"--duration-seconds 는 1..{MAX_DURATION_CEILING} 여야 한다")
        # 지속 모드라고 총 호출량 상한이 풀리지 않는다.
        if round(args.rate * args.duration_seconds) > MAX_REQUESTS_CEILING:
            parser.error(
                f"--rate x --duration-seconds 가 총 요청 상한 {MAX_REQUESTS_CEILING}을 넘는다 "
                "(AGENTS.md 3절)"
            )
        # 오픈 구간 재타격(②)과 복구 관측(⑤)은 버스트 전제의 후속 단계라 지속 부하와 섞지 않는다.
        probing = [s.key for s in SCENARIOS if s.open_window_probe or s.recovery_probe]
        chosen = {s.key for s in SCENARIOS} if args.scenario == "all" else {args.scenario}
        if chosen & set(probing):
            parser.error(
                f"--rate 는 후속 프로브가 있는 시나리오({', '.join(probing)})와 함께 쓸 수 없다. "
                "`--scenario`로 1-delay · 7-control-delay 같은 시나리오를 직접 고른다"
            )
    return args


def main(argv: list[str] | None = None) -> int:
    """시나리오를 순서대로 돌리고 원본 파일 목록을 출력합니다."""
    args = parse_args(argv)
    selected = (
        SCENARIOS
        if args.scenario == "all"
        else tuple(s for s in SCENARIOS if s.key == args.scenario)
    )
    stamp = datetime.now().strftime("%y%m%d")
    # 상대 경로면 끝의 `relative_to(_REPO_ROOT)`가 죽는다(파일은 이미 써진 뒤라 원본은 남는다).
    args.out_dir = args.out_dir.resolve()
    args.out_dir.mkdir(parents=True, exist_ok=True)

    sustained = (args.rate, args.duration_seconds) if args.rate is not None else None
    written: list[Path] = []
    for scenario in selected:
        written.append(
            run_scenario(
                scenario,
                requests=args.requests,
                concurrency=args.concurrency,
                out_dir=args.out_dir,
                stamp=stamp,
                sustained=sustained,
            )
        )

    if not args.keep_up:
        # 주입을 켠 채로 두면 다음에 이 스택을 쓰는 회차가 조용히 오염된다. 기본값으로 되돌린다.
        recreate(("ai", "api"), {"FAULT_INJECTION_MODE": "none", **_STUB_ARM})

    print("\n쓴 원본:")
    for path in written:
        print(f"  {path.relative_to(_REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    # 콘솔 기본 인코딩이 cp949인 Windows에서 `—` 같은 문자로 죽지 않게 한다 (#386).
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
