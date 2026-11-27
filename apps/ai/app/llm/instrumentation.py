"""
이 모듈은 LLM 프로바이더 계층의 계측기(Prometheus 카운터 · 설정 스냅샷)를 만들고 값을 채웁니다.

상위(호출자): app.llm.base(모든 호출이 여기를 지난다) · app.llm.router(폴백 · 서킷 전이) ·
             app.main(기동 시 적용된 arm 설정 1회)
하위(협력 모듈): prometheus_client 기본 레지스트리, app.observability.metrics(이름 상수)
워크플로우 단계: LLM 호출 -> [계측] -> /internal/metrics 노출 -> FinOps 리포트(K-5)

NOTE: 이름은 `app/observability/metrics.py`에서만 가져옵니다. 계층별 Issue가 각자 문자열을
      만들면 ARCHITECTURE.md 8절의 "프로바이더별 호출 수 · 토큰 사용량"이 한 표에
      들어가지 않습니다.

NOTE: **실패한 호출의 토큰은 여기서 세지 못합니다.** 프로바이더가 실패 응답에 usage를 담지
      않기 때문입니다(contracts/recommend-api.md 8절이 짚은 몫). 실패분은 프로바이더
      콘솔의 청구 내역과 대조해야 하고, 이 카운터는 성공한 호출의 토큰만 센다는 전제로
      리포트에 쓴다.
"""

from __future__ import annotations

from prometheus_client import Counter, Info

from app.observability import metrics as metric_names

_CALL_COUNTER = Counter(
    metric_names.LLM_CALL,
    "LLM 프로바이더 호출 수 (프로바이더 · 결과별)",
    [metric_names.LABEL_PROVIDER, metric_names.LABEL_OUTCOME],
)

_TOKEN_COUNTER = Counter(
    metric_names.LLM_TOKENS,
    "LLM 토큰 사용량 (프로바이더 · 입출력별)",
    [metric_names.LABEL_PROVIDER, metric_names.LABEL_KIND],
)

_FALLBACK_COUNTER = Counter(
    metric_names.LLM_FALLBACK,
    "기본 프로바이더가 아닌 쪽이 답변을 만든 횟수 (폴백 발생 수)",
    [metric_names.LABEL_PROVIDER],
)

_CONFIG_INFO = Info(
    metric_names.LLM_CONFIG,
    "이 프로세스가 적용한 LLM arm 설정 (회차 스냅샷의 입력)",
)

_CIRCUIT_TRANSITION_COUNTER = Counter(
    metric_names.LLM_CIRCUIT_TRANSITION,
    "프로바이더 서킷 상태 전이 수 (프로바이더 · 전이한 상태별)",
    [metric_names.LABEL_PROVIDER, metric_names.LABEL_STATE],
)

# contracts/recommend-api.md 8절이 입력·출력 토큰을 나눠 싣는 것과 같은 이유로 라벨을 나눈다 —
# 단가가 다르므로 합쳐 두면 비용 환산이 불가능하다.
KIND_INPUT = "input"
KIND_OUTPUT = "output"


def record_call(provider: str, outcome: str) -> None:
    """호출 1건의 결과를 기록합니다 — 성공·실패 모두 여기를 지납니다."""
    _CALL_COUNTER.labels(
        **{
            metric_names.LABEL_PROVIDER: provider,
            metric_names.LABEL_OUTCOME: outcome,
        }
    ).inc()


def record_tokens(provider: str, *, input_tokens: int | None, output_tokens: int | None) -> None:
    """성공한 호출의 토큰 사용량을 기록합니다.

    Args:
        provider: 프로바이더 이름(`gemini` · `openai` · `stub`).
        input_tokens: 프로바이더가 보고한 입력 토큰. 보고하지 않았으면 `None`.
        output_tokens: 프로바이더가 보고한 출력 토큰. 보고하지 않았으면 `None`.

    NOTE: `None`이면 **0을 더하지 않고 건너뜁니다.** 보고하지 않은 것과 0인 것은 다르고,
          스텁 회차(토큰 없음)를 0으로 적으면 실호출 회차의 평균이 끌려 내려갑니다.
    """
    for kind, value in ((KIND_INPUT, input_tokens), (KIND_OUTPUT, output_tokens)):
        if value is None:
            continue
        _TOKEN_COUNTER.labels(
            **{
                metric_names.LABEL_PROVIDER: provider,
                metric_names.LABEL_KIND: kind,
            }
        ).inc(value)


def record_fallback(provider: str) -> None:
    """폴백 프로바이더가 답변을 만들었음을 기록합니다.

    Args:
        provider: **답변을 만든** 쪽의 이름. 실패한 기본 프로바이더가 아니다 — 실패는
            `record_call`이 이미 outcome 라벨로 세고 있어, 여기서 또 세면 두 번 잡힌다.
    """
    _FALLBACK_COUNTER.labels(**{metric_names.LABEL_PROVIDER: provider}).inc()


def record_provider_config(provider: str, *, stub_latency_ms: int) -> None:
    """기동 시 적용된 arm 설정을 한 번 기록합니다 — 측정 회차 스냅샷의 입력입니다.

    Args:
        provider: 기동에 적용된 기본 프로바이더 이름(`LLM_PROVIDER`).
        stub_latency_ms: 스텁의 고정 지연(`LLM_STUB_LATENCY_MS`). 스텁 회차가 아니어도
            같이 남긴다 — 회차 간 비교는 "그때 이 값이 얼마였나"를 사후에 물어보므로,
            해당 회차에 쓰였는지 여부로 기록을 건너뛰면 그 질문에 답할 수 없다.

    NOTE: 값 자체는 항상 1이고 정보는 라벨에 있다. 그래서 여러 번 불러도 마지막 설정으로
          덮일 뿐 누적되지 않는다.
    """
    _CONFIG_INFO.info(
        {
            metric_names.LABEL_PROVIDER: provider,
            "stub_latency_ms": str(stub_latency_ms),
        }
    )


def record_circuit_transition(provider: str, state: str) -> None:
    """서킷 상태 전이 1회를 기록합니다 — #37이 장애 주입 구간을 이 값으로 찾습니다."""
    _CIRCUIT_TRANSITION_COUNTER.labels(
        **{
            metric_names.LABEL_PROVIDER: provider,
            metric_names.LABEL_STATE: state,
        }
    ).inc()
