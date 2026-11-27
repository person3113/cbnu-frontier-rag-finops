"""
이 모듈은 RAG 계층에서 **LLM을 호출하지 않고** 토큰 수를 추정하는 로컬 추정기를 담당합니다.

상위(호출자): app.rag.prompt(구성 요소별 분해) · scripts/measure/token_density.py(측정 회차)
하위(협력 모듈): 없음 — 표준 라이브러리만 씁니다
워크플로우 단계: 프롬프트 조립 -> [로컬 토큰 추정] -> (선택) 프로바이더 usage와 오차 비교

BUSINESS: `CONVENTIONS.md` 1절의 "RAG 호출 1건 = 입력 2,500 + 출력 400 토큰"과
          contracts/recommend-api.md 4절의 질문 상한 150자는 **둘 다 이 환산 위에 서 있다.**
          환산이 무너지는지 확인하려면 프로바이더에 물어보지 않고도 토큰을 셀 수 있어야 한다 —
          호출 한 건마다 무료 티어 한도를 갉아먹으면 매번 재 볼 수가 없다(#198).

NOTE: **정확한 값이 아니라 추정이다.** Gemini의 SentencePiece 어휘를 로컬에서 재현할 수 없어
      문자 클래스별 계수로 근사한다. 그래서 이 모듈의 쓰임은 "토큰 수를 확정하는 것"이 아니라
      **"프로바이더가 보고한 usage와의 오차를 남기는 것"**이다(#198 완료 조건).

NOTE: 계수는 `_docs/reports/raw/260912-token-density.md`의 실측에서 나왔습니다. 계수를 고치면
      그 리포트도 같이 고칩니다 — 값의 출처가 문서 한 곳이어야 나중에 근거를 댈 수 있습니다.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

# 한글 음절 영역(가~힣). 자모(ㄱ~ㅣ)와 한자는 여기 들어가지 않는다 — 본문에서 차지하는 몫이
# 무시할 수준이라 별도 계수를 두지 않고 `기타`로 넘긴다.
_HANGUL_SYLLABLE_START = "가"
_HANGUL_SYLLABLE_END = "힣"

# BUSINESS: contracts/recommend-api.md 4절이 질문 상한 150자를 낼 때 쓴 **가정값**이다.
#           "Gemini SentencePiece 기준 보수적 추정"이라고 계약에 그렇게 적혀 있고,
#           #198이 재려는 대상이 바로 이 숫자다. 실측 계수는 아래 `MEASURED_*`에 있다.
ASSUMED_KOREAN_TOKENS_PER_CHAR = 1.5

# BUSINESS: #198 실측값. `gemini-3.5-flash-lite`의 `count_tokens` 실측 169건에 이 계수를
#           맞췄다 — 평균 오차 **+0.5%**이고 부호가 양수인 것이 의도적이다. 이 값은 예산
#           산정과 질문 상한의 입력이라, 틀리는 방향은 **과대추정**이어야 한다.
#           표본·측정일·분포는 `_docs/reports/raw/260912-token-density.md`에 있다.
MEASURED_KOREAN_TOKENS_PER_CHAR = 0.76

# 한글이 아닌 문자(공백 · 숫자 · 영문 · 기호)의 계수. BPE 계열의 통상 근사인 4자 = 1토큰이다.
# 프롬프트에서 이 몫은 지시문 골격과 URL·주소에 몰려 있어 한글 계수만큼 결과를 흔들지 않는다.
MEASURED_OTHER_CHARS_PER_TOKEN = 4.0


class TokenCounter(Protocol):
    """텍스트 하나의 토큰 수를 세는 계약. 로컬 추정기와 프로바이더 실측이 같은 모양이다.

    프로토콜을 두는 이유는 **호출 여부가 호출자에게 보이지 않게** 하기 위해서다. 분해
    로직(`app.rag.prompt.decompose_prompt`)은 무호출 모드든 실호출 모드든 같은 코드로 돌고,
    어느 쪽인지는 주입된 구현이 정한다.
    """

    def count(self, text: str) -> int:
        """텍스트의 토큰 수를 돌려줍니다."""
        ...


@dataclass(frozen=True)
class CharacterClassCounter:
    """문자 클래스별 계수로 토큰을 추정한다 — **네트워크 호출이 없다.**

    Attributes:
        korean_tokens_per_char: 한글 음절 1자당 토큰. 기본값은 #198 실측값이고,
            계약 4절의 가정값으로 재 보려면 `ASSUMED_KOREAN_TOKENS_PER_CHAR`를 넣는다.
        other_chars_per_token: 한글이 아닌 문자 몇 개가 1토큰인가.
    """

    korean_tokens_per_char: float = MEASURED_KOREAN_TOKENS_PER_CHAR
    other_chars_per_token: float = MEASURED_OTHER_CHARS_PER_TOKEN

    name = "heuristic"

    def count(self, text: str) -> int:
        """토큰 수를 추정합니다 — 올림하지 않고 반올림합니다.

        올림하면 구성 요소를 잘게 쪼갤수록 합계가 커져, 분해 결과의 합과 전체 프롬프트
        추정치가 조각 수만큼 벌어진다. 그 차이는 토크나이저 특성이 아니라 반올림 규칙이
        만든 것이라 오차표에 섞이면 안 된다.

        Args:
            text: 셀 텍스트. 빈 문자열이면 0이다.

        Returns:
            추정 토큰 수. 음수가 되지 않는다.
        """
        korean, other = count_characters(text)
        estimate = korean * self.korean_tokens_per_char + other / self.other_chars_per_token
        return max(0, round(estimate))


def count_characters(text: str) -> tuple[int, int]:
    """텍스트를 **한글 음절 수와 나머지 문자 수**로 나눕니다.

    한국어 밀도를 내려면 분모가 "한글 자수"여야 한다. 전체 길이로 나누면 지시문의 대괄호와
    주소의 숫자까지 한국어 밀도에 섞여, 근거 블록이 길어질수록 값이 흘러간다.

    Args:
        text: 분해할 텍스트.

    Returns:
        `(한글 음절 수, 나머지 문자 수)`. 둘의 합은 `len(text)`와 같다.
    """
    korean = sum(1 for char in text if _HANGUL_SYLLABLE_START <= char <= _HANGUL_SYLLABLE_END)
    return korean, len(text) - korean
