"""
이 모듈은 RAG 계층에서 프롬프트 템플릿 `p1`과 근거 블록 조립을 담당합니다.

상위(호출자): app.rag.chain(LCEL 체인의 첫 단계) · scripts/measure/token_density.py(토큰 분해)
하위(협력 모듈): langchain_core.prompts(PromptTemplate), app.rag.documents(근거 항목),
                app.rag.tokens(로컬 토큰 추정기)
워크플로우 단계: 검색 -> [프롬프트 조립] -> LLM 호출 -> 응답 조립

BUSINESS: `S-02` — **프롬프트가 검색된 항목만을 근거 범위로 제약한다.** 항목의 상세 설명은
          LLM이 다시 서술하지 않는다. 상세는 응답 `items[].description`으로 원문 그대로
          나가므로, LLM이 다시 쓰면 대조할 원본이 사라져 `S-02` 검증이 성립하지 않는다.

NOTE: 문구는 #199에서 `p2`로 압축했습니다. **줄인 것은 지시문 토큰이고 제약은 넷 그대로**
      입니다 — 지어내기 금지 · 상세 재서술 금지 · 분량 · 추천 불가 문구. 제약을 빼서 줄이면
      토큰은 줄지만 `S-02`가 같이 빠진다. 회귀 판정은 `app.rag.grounding`이 하고,
      회차 결과는 `_docs/reports/raw/260912-prompt-p2-regression.md`에 있다.

NOTE: **`PROMPT_VERSION`을 올리는 규칙은 contracts/recommend-api.md 9절에 있다.**
      이 상수를 고치는 사람이 먼저 읽어야 할 문서라 여기서 가리킨다 — 규칙을 코드 주석에
      복사해 두면 계약과 갈리고, 갈린 순간 캐시 무효화(`S-05`)의 근거가 둘이 된다.

NOTE: LangChain은 **템플릿과 LCEL 조립까지만** 씁니다. 프로바이더 통합
      (`langchain-google-genai` 등)을 쓰지 않는 이유는 호출 상한 · 서킷 · 폴백이 전부
      `app/llm/`에 있고(ADR-004), 통합을 끼우는 순간 그 경계가 무너지기 때문입니다.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from langchain_core.prompts import PromptTemplate

from app.rag.documents import RetrievedDocument
from app.rag.tokens import TokenCounter, count_characters

# contracts/recommend-api.md 9절 · embedding.md 4절의 `semantic_cache` 메타데이터가 같은 값을
# 본다. 두 문서가 같은 키를 가리켜야 프롬프트 변경 시 캐시 무효화가 성립한다(`S-05`).
PROMPT_VERSION = "p2"

# BUSINESS: 근거로 답할 수 없을 때 쓰라고 지시문이 못 박은 **정확한 문장**이다(`S-03`).
#           문구를 고정해 두는 이유는 회귀 판정이 이 문자열로 "거절했는가"를 가르기 때문이다 —
#           매번 다른 말로 거절하면 판정이 LLM 없이는 성립하지 않고, 그러면 판정 자체가
#           호출량을 배로 만든다(#199 예상 비용).
REFUSAL_PHRASE = "추천할 수 있는 항목이 없습니다."

# NOTE: 중괄호는 템플릿 변수로 해석되므로 본문에 쓰지 않는다.
#
# NOTE: 제약 네 줄은 `p1`과 같고 **문장만 짧아졌다**(#199). 항목 이름을 `[근거 항목]`에서
#       `[근거]`로 줄인 것까지 포함해 지시문이 호출 1건마다 그대로 붙는 몫을 깎은 것이고,
#       줄인 뒤 회귀 세트가 전부 통과하는 것을 확인했다.
_TEMPLATE = """대전 여행지·문화행사 추천 도우미다. 아래 [근거]에 있는 것만 쓴다.

- 근거에 없는 장소·행사·정보를 지어내지 않는다.
- 근거 문장을 베끼지 않는다. 이름만 그대로 쓰고 나머지는 전부 다시 쓴다.
- 어느 항목이 질문에 왜 맞는지만 한국어 3~5문장으로 쓴다.
- 근거로 답할 수 없으면 "추천할 수 있는 항목이 없습니다."만 쓴다.

[근거]
{evidence}

[질문]
{query}

[답변]
"""

RECOMMENDATION_PROMPT = PromptTemplate.from_template(_TEMPLATE)


def format_evidence(documents: Sequence[RetrievedDocument]) -> str:
    """검색 항목을 프롬프트의 근거 블록으로 조립합니다 — 생성 직전 단계입니다.

    싣는 텍스트는 응답 `items[].description`과 **같은 값**이다. 여기서 요약하거나 잘라내면
    답변의 근거와 사용자가 받는 근거가 갈리고, 그 순간 `S-02` 검증이 성립하지 않는다
    (contracts/recommend-api.md 6절).

    Args:
        documents: 검색된 근거 항목. 비어 있으면 안 된다 — 근거가 없으면 애초에
            체인을 시작하지 않는다(`S-03`).

    Returns:
        번호가 매겨진 근거 블록 문자열.
    """
    return "\n\n".join(
        f"{index}. {document.title}\n{document.description}"
        for index, document in enumerate(documents, start=1)
    )


# ---- 구성 요소별 토큰 분해 (#198) ----
#
# BUSINESS: contracts/recommend-api.md 4절이 입력 2,500토큰을 `지시문 300 / 근거 2,000 /
#           질문 200`으로 쪼개 놓고 그 나머지에서 질문 상한 150자를 냈다. **셋 다 추정이다.**
#           그 표를 실측으로 대조하려면 조립된 프롬프트를 같은 축으로 다시 쪼갤 수 있어야 한다.


@dataclass(frozen=True)
class PromptComponent:
    """프롬프트 구성 요소 하나의 몫.

    Attributes:
        name: 계약 4절 표의 행 이름과 맞춘다. 이름이 갈리면 측정 회차를 가로질러 집계되지 않는다.
        chars: 문자 수. **질문 상한이 문자로 걸려 있어**(계약 4절) 토큰과 같이 봐야 한다.
        korean_chars: 그중 한글 음절 수. 한국어 밀도의 분모다.
        tokens: 주입된 카운터가 센 토큰 수.
    """

    name: str
    chars: int
    korean_chars: int
    tokens: int


@dataclass(frozen=True)
class PromptBreakdown:
    """프롬프트 1건의 분해 결과.

    NOTE: `component_token_sum`과 `whole_tokens`는 **같지 않다.** 서브워드 토크나이저는
          경계에서 조각을 합치므로, 따로 센 합이 통째로 센 값과 어긋난다. 둘을 같이 싣는
          이유가 그 차이 자체를 오차로 기록하기 위해서다 — 하나만 남기면 나중에 계약 4절
          표와 대조할 때 어느 쪽 기준인지 말할 수 없다.
    """

    instruction: PromptComponent
    evidence_items: tuple[PromptComponent, ...]
    query: PromptComponent
    whole_chars: int
    whole_tokens: int

    @property
    def components(self) -> tuple[PromptComponent, ...]:
        """계약 4절 표 순서대로의 구성 요소 — 지시문 · 근거 항목들 · 질문."""
        return (self.instruction, *self.evidence_items, self.query)

    @property
    def evidence_tokens(self) -> int:
        """근거 블록 전체의 토큰 몫. 계약 4절의 `근거 항목 5건` 행과 맞대는 값이다."""
        return sum(item.tokens for item in self.evidence_items)

    @property
    def component_token_sum(self) -> int:
        """구성 요소를 따로 센 합. `whole_tokens`와의 차이가 분해의 오차다."""
        return sum(component.tokens for component in self.components)


def instruction_text() -> str:
    """근거와 질문을 **뺀** 템플릿 골격을 돌려줍니다 — 계약 4절의 `시스템·지시문` 몫입니다.

    변수를 빈 문자열로 채워 얻는다. 템플릿 문자열을 따로 복사해 두면 `_TEMPLATE`이 바뀔 때
    조용히 갈라져, 측정이 실제로 나가는 프롬프트가 아닌 것을 재게 된다.
    """
    return RECOMMENDATION_PROMPT.format(evidence="", query="")


def decompose_prompt(
    query: str,
    documents: Sequence[RetrievedDocument],
    *,
    counter: TokenCounter,
) -> PromptBreakdown:
    """조립된 프롬프트를 구성 요소별 토큰 몫으로 분해합니다 (#198).

    **카운터를 주입받는 것이 이 함수의 핵심이다.** 로컬 추정기를 넣으면 호출 0건으로 돌고,
    프로바이더 카운터를 넣으면 같은 코드가 실측을 낸다. 호출 여부가 여기 박혀 있으면
    "무호출 모드"라는 것이 이 함수를 우회해야만 성립하고, 그러면 두 모드가 서로 다른 분해를
    재게 된다.

    Args:
        query: 사용자 질문 원문.
        documents: 근거로 실릴 항목. 호출자가 이미 `S-01`의 5건으로 잘라 넘긴다.
        counter: 토큰 카운터. `app.rag.tokens.CharacterClassCounter`가 무호출 기본값이다.

    Returns:
        지시문 · 근거 항목별 · 질문의 몫과, 통째로 센 전체 값.
    """
    evidence = format_evidence(documents)
    whole = RECOMMENDATION_PROMPT.format(evidence=evidence, query=query)
    item_texts = evidence.split("\n\n") if evidence else []

    return PromptBreakdown(
        instruction=_component("instruction", instruction_text(), counter),
        evidence_items=tuple(
            _component(f"evidence[{index}]", text, counter)
            for index, text in enumerate(item_texts, start=1)
        ),
        query=_component("query", query, counter),
        whole_chars=len(whole),
        whole_tokens=counter.count(whole),
    )


def _component(name: str, text: str, counter: TokenCounter) -> PromptComponent:
    korean, _ = count_characters(text)
    return PromptComponent(
        name=name, chars=len(text), korean_chars=korean, tokens=counter.count(text)
    )
