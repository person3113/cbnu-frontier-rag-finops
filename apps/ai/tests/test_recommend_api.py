"""
이 모듈은 `POST /internal/recommend`가 contracts/recommend-api.md와 일치하는지 확인합니다.

대상: app.api.recommend(엔드포인트) · app.api.schemas(계약 스키마) · app.api.errors(4xx·5xx)
워크플로우 단계: 체인 검증(test_recommend_chain) -> [HTTP 계약 검증] -> Spring 연동(#27)

NOTE: **계약이 갈리는 방식은 조용합니다.** 필드 이름 하나가 snake_case로 나가도 Python
      테스트는 전부 통과하고, Spring이 붙는 날에 드러납니다. 그래서 응답을 모델이 아니라
      **JSON 키로** 검증합니다.
"""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app.api.recommend import get_chain
from app.llm import LLMProvider, LLMUsage, ProviderRouter
from app.main import app
from app.rag import PROMPT_VERSION, RecommendationChain, RetrievedDocument
from app.rag.fixtures import DEFAULT_FIXTURES, FixtureRetriever

_CORRELATION_ID = "9f3c1a2e-6b40-4f2e-9d55-2c1f0b7a8e31"


class _Answering(LLMProvider):
    def __init__(self) -> None:
        super().__init__(model="mock-answering", timeout_seconds=1.0)
        self.name = "stub"

    async def _invoke(self, prompt: str) -> tuple[str, LLMUsage]:
        return "국립중앙과학관이 무난합니다.", LLMUsage(
            model=self._model, input_tokens=2431, output_tokens=218
        )


def _chain(documents: Sequence[RetrievedDocument] = DEFAULT_FIXTURES) -> RecommendationChain:
    return RecommendationChain(
        FixtureRetriever(documents=documents),
        ProviderRouter([_Answering()], failure_threshold=3, reset_seconds=30.0),
        max_items=5,
    )


@pytest.fixture
def client():
    """체인을 목으로 갈아 끼운 클라이언트. 실호출이 나가지 않는다.

    NOTE: override는 **인자 없는 호출 가능 객체**여야 한다. FastAPI가 override의 시그니처를
          그대로 의존성 그래프에 넣으므로, 남은 인자는 쿼리 파라미터로 해석된다.
    """
    app.dependency_overrides[get_chain] = lambda: _chain()
    yield TestClient(app)
    app.dependency_overrides.clear()


def _payload(**overrides) -> dict:
    body = {
        "correlationId": _CORRELATION_ID,
        "query": "가족이랑 주말에 갈 만한 대전 실내 여행지",
        "expiresAt": (datetime.now(UTC) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
    }
    body.update(overrides)
    return body


# ---- 정상 응답 (계약 5·6·8절) ----


def test_answered_response_matches_the_contract(client) -> None:
    response = client.post("/internal/recommend", json=_payload())

    assert response.status_code == 200
    body = response.json()
    assert body["correlationId"] == _CORRELATION_ID
    assert body["outcome"] == "ANSWERED"
    assert body["answer"]
    assert body["degradedReason"] is None
    assert set(body) == {"correlationId", "outcome", "answer", "items", "degradedReason", "meta"}


def test_item_fields_use_the_contract_names(client) -> None:
    """`Item`은 최소 집합이다. 없는 값도 필드를 빼지 않고 null을 싣는다(계약 5절)."""
    items = client.post("/internal/recommend", json=_payload()).json()["items"]

    assert 1 <= len(items) <= 5
    assert set(items[0]) == {
        "contentId",
        "contentType",
        "title",
        "description",
        "address",
        "eventPeriod",
    }
    event = next(item for item in items if item["contentType"] == "CULTURAL_EVENT")
    assert set(event["eventPeriod"]) == {"startDate", "endDate"}


def test_meta_fields_use_the_contract_names(client) -> None:
    """이름이 갈리면 FinOps 리포트가 회차를 가로질러 집계되지 않는다(계약 8절)."""
    meta = client.post("/internal/recommend", json=_payload()).json()["meta"]

    assert set(meta) == {
        "provider",
        "model",
        "inputTokens",
        "outputTokens",
        "promptVersion",
        "fallbackUsed",
        "retrievedCount",
        "searchLatencyMs",
        "llmLatencyMs",
    }
    # 스텁이었다는 사실이 응답 단위로 남아야 부하 테스트 회차의 산출물을 나중에 설명할 수 있다.
    assert meta["provider"] == "stub"
    # 값 자체는 #199가 `p2`로 올렸다. 여기서 보는 것은 **응답에 실려 나오는가**이고,
    # 현재 값의 고정은 tests/test_prompt_grounding.py가 맡는다.
    assert meta["promptVersion"] == PROMPT_VERSION


def test_no_evidence_returns_200_with_an_empty_item_list(client) -> None:
    """`NO_EVIDENCE`도 200이다. 4xx로 내보내면 K-1 에러율에 섞인다(계약 10절)."""
    app.dependency_overrides[get_chain] = lambda: _chain(())

    response = client.post("/internal/recommend", json=_payload())

    assert response.status_code == 200
    body = response.json()
    assert body["outcome"] == "NO_EVIDENCE"
    assert body["answer"] is None and body["items"] == []
    assert body["degradedReason"] is None


# ---- 만료 (계약 3·10절) ----


def test_expired_request_returns_204(client) -> None:
    """계약 위반이 아니므로 4xx가 아니고, 아무에게도 전달되지 않으므로 저하(200)도 아니다."""
    expired = (datetime.now(UTC) - timedelta(seconds=1)).isoformat().replace("+00:00", "Z")

    response = client.post("/internal/recommend", json=_payload(expiresAt=expired))

    assert response.status_code == 204
    assert response.content == b""


# ---- 계약 위반 (계약 4·10절) ----


def test_query_over_the_limit_is_rejected_as_query_too_long(client) -> None:
    """150자 상한은 Spring 경계와 여기 두 곳에서 같은 값으로 건다."""
    response = client.post("/internal/recommend", json=_payload(query="가" * 151))

    assert response.status_code == 400
    error = response.json()["error"]
    assert error["code"] == "QUERY_TOO_LONG"
    assert error["correlationId"] == _CORRELATION_ID, "실패한 요청만 로그 상관에서 빠지면 안 된다"


def test_query_at_the_limit_is_accepted(client) -> None:
    assert client.post("/internal/recommend", json=_payload(query="가" * 150)).status_code == 200


@pytest.mark.parametrize(
    ("overrides", "label"),
    [
        ({"query": "   "}, "공백뿐인 질문"),
        ({"correlationId": "not-a-uuid"}, "UUID가 아닌 correlationId"),
        ({"expiresAt": "2026-11-01 12:00:03"}, "타임존 없는 만료 시각"),
    ],
)
def test_contract_violations_map_to_400_invalid_request(client, overrides, label) -> None:
    """FastAPI 기본값 422를 400으로 매핑한다 — 두 코드로 나뉘면 "계약 위반 수"가 안 나온다."""
    response = client.post("/internal/recommend", json=_payload(**overrides))

    assert response.status_code == 400, label
    assert response.json()["error"]["code"] == "INVALID_REQUEST"


def test_missing_required_field_is_a_contract_violation(client) -> None:
    body = _payload()
    del body["expiresAt"]

    response = client.post("/internal/recommend", json=body)

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "INVALID_REQUEST"


# ---- 서버 실패 (계약 10절) ----


def test_unexpected_failure_returns_500_with_the_contract_body() -> None:
    """워커는 이 500을 `AI_PATH_FAILED` 저하로 번역한다. **items는 비어 있다.**"""

    class _Exploding(RecommendationChain):
        def __init__(self) -> None:
            super().__init__(
                FixtureRetriever(),
                ProviderRouter([], failure_threshold=1, reset_seconds=1.0),
                max_items=5,
            )

        async def run(self, query, *, expires_at):
            raise RuntimeError("boom")

    app.dependency_overrides[get_chain] = _Exploding
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.post("/internal/recommend", json=_payload())
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 500
    error = response.json()["error"]
    assert error["code"] == "INTERNAL_ERROR"
    assert error["correlationId"] == _CORRELATION_ID
