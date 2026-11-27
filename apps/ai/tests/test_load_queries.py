"""
이 모듈은 부하 회차의 **고정 질의 세트**가 계약이 정한 모양 그대로인지 테스트로 고정합니다 (#209).

대상: scripts/measure/queries/load-queries.txt (nGrinder 시나리오의 입력)
워크플로우 단계: [질의 세트 고정] -> 스모크 -> 본 측정(#211) -> 판정 리포트(#212)

BUSINESS: **1차(#35)와 2차(#36)의 입력이 같아야 `K-7`이 성립한다**
          (`_docs/updatable/contracts/load-test.md` 5·10절). 파일이 조용히 늘거나 줄거나 줄
          끝이 바뀌면 SHA-256이 달라지고, 두 회차가 같은 입력이었다는 근거가 사라진다.
          여기서 개수·길이·중복·줄 끝을 전부 못 박는다.

BUSINESS: **시나리오 스크립트가 JSON 파서를 쓰지 않는다.** 요청마다 도는 코드라 문자열을 그대로
          이어 붙여 본문을 만들고, 그게 안전한 근거가 "질의에 `"`와 `\\`가 없다"는 이 테스트다.
"""

import hashlib
from pathlib import Path

from app.api.schemas import MAX_QUERY_LENGTH

_REPO_ROOT = Path(__file__).resolve().parents[3]
_QUERY_FILE = _REPO_ROOT / "scripts" / "measure" / "queries" / "load-queries.txt"

# 계약 5절이 정한 값이다. 바꾸려면 계약을 먼저 고친다.
EXPECTED_COUNT = 100


def _raw_bytes() -> bytes:
    return _QUERY_FILE.read_bytes()


def _lines() -> list[str]:
    return _QUERY_FILE.read_text(encoding="utf-8").splitlines()


def test_query_count_is_fixed():
    assert len(_lines()) == EXPECTED_COUNT


def test_no_duplicates():
    lines = _lines()
    assert len(set(lines)) == len(lines)


def test_length_within_api_limit():
    # 상한은 외부 API 계약(`recommend-public-api.md` 4절)의 값이다. 넘으면 그 요청이 `400`이 되고
    # 저하도 아닌 계약 위반이 `K-1` 에러율에 섞인다.
    for line in _lines():
        assert 1 <= len(line) <= MAX_QUERY_LENGTH, line


def test_no_blank_or_comment_lines():
    # 시나리오 스크립트는 빈 줄을 걸러 내지만, 파일에 빈 줄이 생기면 "몇 개짜리 세트인가"가
    # 파일과 스크립트 사이에서 갈린다.
    for line in _lines():
        assert line.strip() == line
        assert line
        assert not line.startswith("#")


def test_no_json_escaping_needed():
    for line in _lines():
        assert '"' not in line
        assert "\\" not in line
        assert all(ch >= " " for ch in line)


def test_line_endings_are_lf_without_bom():
    raw = _raw_bytes()
    assert b"\r" not in raw
    assert not raw.startswith(b"\xef\xbb\xbf")
    assert raw.endswith(b"\n")


def test_sha256_is_recorded_here():
    """회차 원본에 적을 해시를 테스트가 같이 들고 있습니다 (계약 5절 "무결성").

    질의를 고치면 이 테스트가 먼저 깨진다 — 그때 **회차를 다시 돌려야 하는지**를 판단하고
    해시를 같이 갱신하라는 뜻입니다. 조용히 바뀌는 것만 막으면 됩니다.
    """
    expected = "8c3361ae1134a34d0fbb4048a352804878684c2c522c47495f01eb0c3563a6a1"
    assert hashlib.sha256(_raw_bytes()).hexdigest() == expected
