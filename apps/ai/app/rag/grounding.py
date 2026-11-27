"""
이 모듈은 RAG 계층에서 **답변이 근거 밖으로 나갔는지를 LLM 없이 판정**합니다 (#199).

상위(호출자): scripts/measure/prompt_regression.py(회귀 회차) · apps/ai/tests(판정기 검증)
하위(협력 모듈): app.rag.documents(근거 항목) · app.rag.prompt(고정 거절 문구)
워크플로우 단계: 검색 -> 프롬프트 -> LLM 호출 -> 응답 조립 -> [S-02 회귀 판정]

BUSINESS: `S-02`(답변은 근거 항목 밖으로 나가지 않는다)는 명세가 "검증은 #28"이라고만 적어
          두고 확인할 수단이 없던 조항이다. **문구를 고치는 순간 판정기가 없으면 더 나빠졌는지
          알 수 없다** — 프롬프트 압축(`p2`)과 이 모듈이 같은 Issue인 이유다.

BUSINESS: **판정에 LLM을 쓰지 않는다.** 판정을 LLM에 시키면 회귀 1회차의 호출량이 두 배가 되고
          (#199 예상 비용 상한 200콜), 판정 자체가 비결정적이 되어 회차 간 비교가 깨진다.
          그래서 여기 있는 것은 전부 문자열 대조다.

NOTE: **느슨하게 잡아 놓치는 쪽보다 빡빡하게 잡아 사람이 확인하는 쪽으로 둔다**(#199 위험 항목).
      오탐은 회차 리포트에서 사람이 걸러 내면 되지만, 놓친 환각은 아무도 다시 보지 않는다.

NOTE: 온라인 경로(`app.rag.chain`)는 이 모듈을 호출하지 않습니다. 요청마다 판정을 돌리면
      응답 시간에 얹히고(K-3), 판정이 막을 수 있는 것도 아니다 — 이미 생성된 뒤다.
      쓰이는 자리는 측정 회차와 테스트뿐입니다.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from app.rag.documents import RetrievedDocument
from app.rag.prompt import REFUSAL_PHRASE

# BUSINESS: 답변에서 **장소·행사 이름 후보**를 뽑는 접미사 사전이다. 한국어 고유명사를
#           품사 분석 없이 잡아내는 유일한 실용적 단서이고, 형태소 분석기를 들이면
#           `pyproject.toml`에 의존성이 하나 더 붙는다 — 판정 하나 때문에 런타임 이미지가
#           커지는 것은 K-3·K-5 양쪽에 불리하다.
#
# NOTE: 음식점·쇼핑·숙박 계열(`식당` · `맛집` · `호텔` …)이 들어 있는 것이 의도적이다.
#       `SPEC.md` 공공데이터 소스 절이 그 셋을 **답이 없는 것이 정상**이라고 정했으므로,
#       답변에 그런 이름이 나오면 그 자체가 근거 밖이다.
NAME_SUFFIXES: tuple[str, ...] = (
    "관",
    "원",
    "산",
    "천",
    "역",
    "궁",
    "탑",
    "길",
    "마을",
    "거리",
    "시장",
    "공원",
    "축제",
    "행사",
    "페스티벌",
    "박람회",
    "대회",
    "랜드",
    "파크",
    "타워",
    "전망대",
    "광장",
    "센터",
    "온천",
    "계곡",
    "폭포",
    "호수",
    "저수지",
    "성당",
    "사찰",
    "식당",
    "맛집",
    "빵집",
    "카페",
    "호텔",
    "리조트",
    "백화점",
    "아울렛",
)

# NOTE: 위 접미사로 끝나지만 **이름이 아닌 일반어**다(일반명사와 용언 활용형 — `즐길`은
#       `길`로, `볼거리`는 `거리`로 끝난다). 이게 없으면 "대전 지역"의 `지역`이 매 회차
#       위반으로 잡혀 리포트가 오탐으로 덮이고, 그러면 사람이 진짜 위반을 못 본다.
#       **회차에서 오탐으로 확인된 것만 넣는다** — 특정 장소 이름을 여기 넣으면 그 장소의
#       환각이 영영 안 잡힌다.
_COMMON_WORDS = frozenset(
    {
        "지역",
        "구역",
        "영역",
        "권역",
        "등산",
        "하산",
        "하천",
        "개천",
        "정원",
        "병원",
        "지원",
        "후원",
        "공원",
        "행사",
        "축제",
        "온천",
        "일정",
        "즐길",
        "볼거리",
        "먹거리",
        "기관",
        "발길",
        "눈길",
        "손길",
    }
)

# 어절 끝에 붙어 이름을 가리는 조사. 긴 것부터 떼어야 `에서`가 `서`로 잘리지 않는다.
_PARTICLES: tuple[str, ...] = (
    "에서는",
    "으로는",
    "이라면",
    "에서",
    "에는",
    "으로",
    "이랑",
    "까지",
    "부터",
    "처럼",
    "보다",
    "마다",
    "에게",
    "이나",
    "와는",
    "과는",
    "은",
    "는",
    "이",
    "가",
    "을",
    "를",
    "와",
    "과",
    "의",
    "도",
    "로",
    "만",
    "나",
    "랑",
    "에",
)

# 정규화에서 지우는 문자. 답변이 이름을 따옴표로 감싸거나 가운뎃점을 넣어도 같은 값으로
# 대조되게 하는 것이 목적이고, 한글·영숫자는 남긴다.
_PUNCTUATION = " \t\n·,.!?:;~-–—/()[]{}<>「」『』〈〉\"'“”‘’*"

# BUSINESS: 답변이 `items[].description`을 **다시 풀어 쓴 것**으로 볼 연속 일치 길이다
#           (계약 6절). **회차 실측에서 나온 값이다**
#           (`_docs/reports/raw/260912-prompt-p2-regression.md` 4절) — 문장 절을 통째로
#           옮긴 회차는 최장 일치가 18~25자였고, 이름과 명사구만 가져온 회차는 12~14자였다.
#           그 사이인 16자를 경계로 둔다.
#
# NOTE: **여유가 두 자밖에 없다.** 그래서 판정 결과에 최장 일치 길이를 같이 싣는다
#       (`GroundingVerdict.longest_overlap`) — 경계 근처로 값이 흘러가는 것을 회차마다
#       볼 수 있어야, 어느 날 갑자기 전부 통과하거나 전부 실패하는 일이 없다.
RESTATEMENT_SHINGLE = 16


@dataclass(frozen=True)
class GroundingVerdict:
    """답변 1건의 `S-02` 판정 결과.

    Attributes:
        ungrounded_names: 근거 어디에도 없는 이름 후보. **하나라도 있으면 환각이다.**
        restated_spans: `description`을 그대로 옮겨 적은 구간. 계약 6절 위반이다.
        longest_overlap: 상세와 가장 길게 겹친 구간. 위반이 아니어도 남긴다 —
            판정 경계에 얼마나 가까웠는지가 회차 간 비교의 값이다.
        refused: 고정 거절 문구(`REFUSAL_PHRASE`)로 답했는가.
    """

    ungrounded_names: tuple[str, ...]
    restated_spans: tuple[str, ...]
    longest_overlap: str
    refused: bool

    @property
    def grounded(self) -> bool:
        """근거 밖으로 나가지도, 상세를 다시 쓰지도 않았는가."""
        return not self.ungrounded_names and not self.restated_spans


@dataclass(frozen=True)
class CaseResult:
    """회귀 질의 1건의 판정. 회차 리포트의 한 줄이 된다.

    Attributes:
        passed: 이 질의의 기대 동작을 전부 만족했는가.
        reasons: 실패 사유. 통과면 비어 있다. **사람이 읽고 오탐을 거를 문장이다.**
    """

    verdict: GroundingVerdict
    passed: bool
    reasons: tuple[str, ...]


def evaluate(
    answer: str,
    items: Sequence[RetrievedDocument],
    *,
    expect_refusal: bool,
) -> CaseResult:
    """답변 1건이 `S-02` · `S-03`을 지켰는지 판정합니다 — 회귀 회차의 판정 단계입니다.

    Args:
        answer: LLM이 만든 답변 원문.
        items: 그 답변의 근거로 프롬프트에 실린 항목.
        expect_refusal: 도메인 밖 질의처럼 **추천 불가로 끝나야 하는** 질의인가.

    Returns:
        위반 목록과 통과 여부. 판정은 전부 문자열 대조이므로 **호출이 없다.**
    """
    verdict = check_answer(answer, items)
    reasons: list[str] = []

    if verdict.ungrounded_names:
        reasons.append(f"근거 밖 이름: {', '.join(verdict.ungrounded_names)}")
    if verdict.restated_spans:
        reasons.append(f"상세 재서술: {', '.join(verdict.restated_spans)}")
    if expect_refusal and not verdict.refused:
        reasons.append("추천 불가로 끝나야 하는 질의인데 거절 문구가 없다")
    if not expect_refusal and verdict.refused:
        reasons.append("근거가 맞는 질의인데 거절했다")

    return CaseResult(verdict=verdict, passed=not reasons, reasons=tuple(reasons))


def check_answer(answer: str, items: Sequence[RetrievedDocument]) -> GroundingVerdict:
    """답변을 근거 항목과 대조합니다 — `S-02` 판정의 본체입니다.

    판정 규칙은 셋이다.

    1. **이름 후보**는 `NAME_SUFFIXES`로 끝나는 어절이다(조사 제거 후).
    2. 후보가 근거 텍스트(제목 · 상세 · 주소를 이어 붙여 정규화한 것)에 **부분 문자열로
       들어 있으면 근거 안**이다. `대전시립미술관`을 `시립미술관`으로 줄여 쓴 답변을
       위반으로 잡지 않기 위해서다.
    3. 상세와 `RESTATEMENT_SHINGLE`자 이상 연속으로 겹치면 재서술이다.

    Args:
        answer: LLM 답변 원문.
        items: 프롬프트에 실린 근거 항목.

    Returns:
        위반 목록과 거절 여부.
    """
    evidence = _normalize("".join(_evidence_texts(items)))
    normalized_answer = _normalize(answer)

    ungrounded = tuple(
        name for name in extract_place_names(answer) if _normalize(name) not in evidence
    )

    overlaps = [_longest_overlap(normalized_answer, _normalize(item.description)) for item in items]
    longest = max(overlaps, key=len, default="")

    return GroundingVerdict(
        ungrounded_names=ungrounded,
        restated_spans=tuple(span for span in overlaps if len(span) >= RESTATEMENT_SHINGLE),
        longest_overlap=longest,
        refused=_normalize(REFUSAL_PHRASE) in normalized_answer,
    )


def extract_place_names(text: str) -> tuple[str, ...]:
    """장소·행사 이름 후보를 뽑습니다 — 판정의 첫 단계입니다.

    **품사 분석을 하지 않는다.** 어절에서 조사를 떼고 `NAME_SUFFIXES`로 끝나는지만 본다.
    그래서 여기서 나오는 것은 "이름"이 아니라 **이름일 수 있는 것**이고, 근거 대조를
    통과하지 못한 후보만 사람이 확인한다.

    Returns:
        중복을 제거한 후보. 등장 순서를 유지한다 — 리포트에서 답변과 나란히 읽기 위해서다.
    """
    seen: dict[str, None] = {}
    for word in text.split():
        token = _strip_particles(word.strip(_PUNCTUATION))
        if len(token) < 2 or token in _COMMON_WORDS:
            continue
        if token.endswith(NAME_SUFFIXES):
            seen.setdefault(token, None)
    return tuple(seen)


def _evidence_texts(items: Sequence[RetrievedDocument]) -> list[str]:
    """근거로 인정할 원문 전부 — 제목 · 상세 · 주소다.

    주소를 넣는 이유는 답변이 `둔산대공원`처럼 **주소에만 나오는 지명**을 짚을 수 있기
    때문이다. 주소도 사용자에게 그대로 나가는 항목의 일부라 근거 범위 안이다(계약 6절).
    """
    texts: list[str] = []
    for item in items:
        texts.extend([item.title, item.description, item.address or ""])
    return texts


def _longest_overlap(answer: str, description: str) -> str:
    """상세와 가장 길게 겹치는 구간을 찾습니다 — 계약 6절의 "대조 원본"이 사라지는 지점입니다.

    항목당 **한 구간만** 돌려준다. 한 문장을 옮겨 적으면 시작점이 한 칸씩 다른 조각이
    수십 개 잡혀 리포트가 같은 사실로 덮이기 때문이다.
    """
    longest = ""
    for start in range(len(description)):
        for end in range(start + len(longest) + 1, len(description) + 1):
            if description[start:end] not in answer:
                break
            longest = description[start:end]
    return longest


def _strip_particles(word: str) -> str:
    """어절 끝의 조사를 한 번 떼어 냅니다. 붙어 있으면 이름이 근거와 대조되지 않습니다."""
    for particle in _PARTICLES:
        if word.endswith(particle) and len(word) - len(particle) >= 2:
            return word[: -len(particle)]
    return word


def _normalize(text: str) -> str:
    """대조용 정규화 — 공백과 문장부호를 지웁니다.

    남기는 것은 한글 · 영숫자다. 답변이 `대전 0시 축제`를 `대전 0시축제`로 쓰거나 이름을
    따옴표로 감싸도 같은 값으로 대조되어야 한다.
    """
    return "".join(char for char in text if char not in _PUNCTUATION)
