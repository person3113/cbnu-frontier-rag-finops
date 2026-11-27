"""
이 모듈은 상세 수집이 **무엇을 몇 번째로 받을지**를 목록 수집 결과에서 확정합니다.

상위(호출자): batch.collect_tour_detail(상세 수집 루프)
하위(협력 모듈): 없음 — 목록 페이지 파일(#53 산출물)을 읽고 대상 목록 파일을 씁니다
워크플로우 단계: 목록 수집(#53) -> [대상 선정·순서 고정] -> 상세 수집 -> 정제(#55) -> 적재(#26)

BUSINESS: 개발계정 일 1,000콜에서 상세는 1건당 1콜이라 전량 49,772건에 50일이 걸린다.
          운영계정 전환이 보류됐으므로(#51) 남은 수단은 **대상 축소**뿐이고, 그 선정 기준이
          곧 RAG 검색 품질이다(ADR-016). 여기서 하는 일은 둘이다 —
          추천 도메인 밖 관광타입을 빼고, 남은 대상을 **관광타입 라운드로빈으로 섞는다.**

NOTE: 순서를 섞는 것이 이 모듈의 핵심이다. 며칠에 걸쳐 받다가 어느 날 멈춰도 그 시점까지
      받은 부분집합에 5개 관광타입이 고루 들어 있어야 한다. `contentid` 순으로 두면
      중단 지점에 따라 특정 타입만 잔뜩 든 편향된 데이터셋이 남는다.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from batch.state import KST, write_json

# BUSINESS: ADR-005의 타겟("특정 지역에서 무엇을 할지 자연어로 묻는 사용자")에 답이 되는
#           관광타입만 남긴다. 빠진 39 음식점·38 쇼핑·32 숙박 28,669건은 "무엇을 할까"가
#           아니라 "어디서 먹을까/살까/잘까"라 추천 도메인 밖이다. 근거는 ADR-016.
RECOMMEND_CONTENT_TYPE_IDS = (
    "12",  # 관광지
    "14",  # 문화시설
    "15",  # 축제공연행사
    "25",  # 여행코스
    "28",  # 레포츠
)


@dataclass(frozen=True)
class TargetSet:
    """상세 수집의 대상과 순서. `<출력 디렉터리>/<job>/targets.json`에 저장된다.

    Attributes:
        fingerprint: 대상 집합의 지문. 진행 지점의 인덱스가 이 값에 묶여 있다.
        content_type_ids: 남긴 관광타입.
        content_ids: **받을 순서 그대로의** `contentid` 목록.
        source_total: 목록에서 읽은 전체 고유 건수. 얼마를 걸러냈는지 남긴다.
        built_at: 확정 시각(KST ISO-8601).
    """

    fingerprint: str
    content_type_ids: tuple[str, ...]
    content_ids: list[str]
    source_total: int
    built_at: str

    def __len__(self) -> int:
        return len(self.content_ids)


def load_or_build(path: Path, *, list_dir: Path, content_type_ids: tuple[str, ...]) -> TargetSet:
    """대상 목록을 읽고, 없으면 목록 수집 결과에서 만들어 저장합니다.

    한 번 만든 뒤로는 **파일이 원본이다.** 목록 페이지가 나중에 갱신돼도 이미 시작한
    수집의 순서가 흔들리면 안 되기 때문이다 — 인덱스가 다른 대상을 가리키게 된다.

    Args:
        path: `targets.json` 경로.
        list_dir: 목록 수집 산출물 디렉터리 (`page-*.json`이 있는 곳).
        content_type_ids: 남길 관광타입.

    Returns:
        받을 순서가 확정된 대상 집합.

    Raises:
        FileNotFoundError: 목록 수집 결과가 없다. 상세는 목록 없이 시작할 수 없다.
    """
    if path.exists():
        saved = json.loads(path.read_text(encoding="utf-8"))
        return TargetSet(
            fingerprint=saved["fingerprint"],
            content_type_ids=tuple(saved["content_type_ids"]),
            content_ids=saved["content_ids"],
            source_total=saved["source_total"],
            built_at=saved["built_at"],
        )

    by_type, source_total = _group_by_content_type(list_dir, content_type_ids)
    content_ids = _round_robin(by_type, content_type_ids)
    targets = TargetSet(
        fingerprint=_fingerprint(content_type_ids, content_ids),
        content_type_ids=content_type_ids,
        content_ids=content_ids,
        source_total=source_total,
        built_at=datetime.now(KST).isoformat(timespec="seconds"),
    )
    write_json(
        path,
        {
            "fingerprint": targets.fingerprint,
            "content_type_ids": list(targets.content_type_ids),
            "source_total": targets.source_total,
            "target_count": len(targets),
            "built_at": targets.built_at,
            "content_ids": targets.content_ids,
        },
    )
    return targets


def _group_by_content_type(
    list_dir: Path, content_type_ids: tuple[str, ...]
) -> tuple[dict[str, list[str]], int]:
    """목록 페이지 전체를 읽어 관광타입별 `contentid` 목록으로 나눕니다.

    Returns:
        (관광타입별 정렬된 `contentid` 목록, 목록의 전체 고유 건수).

    NOTE: 중복 제거를 여기서 하는 이유는 페이지 경계가 겹칠 수 있어서다(계약 2절).
          같은 `contentid`를 두 번 받으면 그만큼이 통째로 낭비되는 콜이다.
    """
    pages = sorted(list_dir.glob("page-*.json"))
    if not pages:
        raise FileNotFoundError(
            f"목록 수집 결과가 없다 ({list_dir}). "
            "`python -m batch.collect_tour --max-calls 500`을 먼저 돌린다 (#53)."
        )

    seen: dict[str, str] = {}
    for page in pages:
        for item in json.loads(page.read_text(encoding="utf-8"))["items"]:
            content_id = str(item.get("contentid") or "")
            if content_id:
                seen[content_id] = str(item.get("contenttypeid") or "")

    wanted = set(content_type_ids)
    by_type: dict[str, list[str]] = {type_id: [] for type_id in content_type_ids}
    for content_id, type_id in seen.items():
        if type_id in wanted:
            by_type[type_id].append(content_id)
    for ids in by_type.values():
        ids.sort()
    return by_type, len(seen)


def _round_robin(by_type: dict[str, list[str]], order: tuple[str, ...]) -> list[str]:
    """관광타입을 번갈아 하나씩 뽑아 한 줄로 폅니다.

    BUSINESS: 중단 지점이 곧 데이터셋의 경계가 되므로(며칠짜리 수집이다), 어느 지점에서
              멈춰도 5개 타입이 고루 섞여 있어야 한다. 건수가 적은 타입(축제 904건)이
              먼저 소진되면서 커버리지부터 채워지는 것도 검색 다양성에 유리하다.
    """
    flattened: list[str] = []
    cursors = dict.fromkeys(order, 0)
    while True:
        drained = True
        for type_id in order:
            ids = by_type[type_id]
            index = cursors[type_id]
            if index < len(ids):
                flattened.append(ids[index])
                cursors[type_id] = index + 1
                drained = False
        if drained:
            return flattened


def _fingerprint(content_type_ids: tuple[str, ...], content_ids: list[str]) -> str:
    """대상 집합의 지문. 필터 조건과 **순서까지** 포함한다 — 인덱스의 의미가 순서에 묶인다."""
    digest = hashlib.sha1("\n".join(content_ids).encode("utf-8")).hexdigest()[:12]
    return f"detail?contentTypeIds={','.join(content_type_ids)}&targets={digest}"
