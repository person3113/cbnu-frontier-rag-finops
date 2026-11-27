"""
이 모듈은 수집 배치의 **진행 상태를 프로세스 밖(JSON 파일)에 영속화**합니다.

상위(호출자): batch.collect_tour(목록 — 한 페이지마다) · batch.collect_tour_detail(상세 — 한 건마다)
              · batch.collect_tour_course(여행코스 구성 장소 — 한 코스마다)
              · batch.ingest(적재 — 배치 하나마다)
하위(협력 모듈): 없음 — 파일 I/O와 dataclass만 둡니다
워크플로우 단계: 이어받을 지점 로드 -> [수집 1페이지 / 적재 1배치] -> 상태 저장 -> 반복

BUSINESS: 개발계정은 하루 1,000콜이라 K-4(10,000건)를 한 번에 못 긁는다(ADR-005).
          상태가 프로세스 안에만 있으면 **매일 처음부터 다시 시작**하게 되므로,
          이어받을 지점과 오늘 소진한 콜 수를 둘 다 디스크에 남긴다.

NOTE: 파일이 둘인 이유는 수명이 다르기 때문이다. 진행 지점(`Checkpoint`·`DetailCheckpoint`)은
      수집 대상별로 갈리지만, 일일 한도(`DailyQuota`)는 **한 서비스의 인증키에 붙는 값**이라
      그 서비스의 어떤 오퍼레이션을 돌리든 같은 잔량을 본다. 한 파일에 합치면 대상을 둘로
      나눈 날 한도가 두 배가 된다. TourAPI 목록과 상세를 같은 날 돌려도 장부가 하나인 것이
      그래서 정확하다.

      반대로 **서비스가 다르면 장부도 달라야 한다.** 같은 인증키라도 활용신청이 서비스마다
      따로이고 한도도 따로 센다 — TourAPI 일 1,000콜, 문화정보 일 10,000콜(#56).
      그래서 장부 파일은 인증키가 아니라 **수집 출력 디렉터리(= 서비스)마다 하나**다.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

# data.go.kr의 일일 호출량은 한국 시간 자정에 초기화된다. 서버 로캘에 맡기면
# UTC 환경(EC2 기본값)에서 오전 9시에 초기화돼 실제 한도와 9시간 어긋난다.
# NOTE: `ZoneInfo("Asia/Seoul")`가 아니라 고정 오프셋인 이유는 Windows에 tzdata가
#       없어서다. 한국은 서머타임이 없어 UTC+9가 항상 정확하므로 의존성을 늘리지 않는다.
KST = timezone(timedelta(hours=9), "KST")


def today_kst() -> str:
    """일일 한도의 기준 날짜를 `YYYY-MM-DD`로 반환합니다."""
    return datetime.now(KST).strftime("%Y-%m-%d")


def write_json(path: Path, payload: dict) -> None:
    """JSON을 원자적으로 씁니다.

    NOTE: 임시 파일에 쓰고 `os.replace`로 바꾼다. 수집은 몇 시간씩 돌다가 Ctrl+C나 Spot
          회수로 끊기는 것이 정상 경로라(ADR-003), 쓰는 도중 끊기면 상태 파일이 깨져
          **이어받기 자체가 불가능해진다.**
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


# ---- 진행 지점 ----


@dataclass
class Checkpoint:
    """수집 대상 하나의 진행 지점. `<출력 디렉터리>/<job>/checkpoint.json`에 저장된다.

    Attributes:
        job: 수집 대상 식별자. 그대로 하위 디렉터리 이름이 된다.
        fingerprint: 질의 파라미터의 지문. 페이지 번호의 의미가 이 값에 묶여 있다.
        page_size: `numOfRows`. 바꾸면 페이지 번호가 다른 구간을 가리킨다.
        next_page: 다음에 요청할 `pageNo`. **이어받기의 실제 값이다.**
        total_count: 마지막 응답이 알려준 전체 건수. 끝 판정에 쓴다.
        collected: 지금까지 파일로 남긴 항목 수.
        completed: 마지막 페이지까지 받았다.
        updated_at: 마지막 저장 시각(KST ISO-8601).
    """

    job: str
    fingerprint: str
    page_size: int
    next_page: int = 1
    total_count: int | None = None
    collected: int = 0
    completed: bool = False
    updated_at: str = ""

    @classmethod
    def load_or_create(
        cls, path: Path, *, job: str, fingerprint: str, page_size: int
    ) -> Checkpoint:
        """저장된 진행 지점을 읽고, 없으면 1페이지부터 시작하는 새 값을 만듭니다.

        Raises:
            ValueError: 저장된 지문·페이지 크기가 이번 실행과 다르다. 같은 파일로 이어받으면
                페이지 번호가 다른 구간을 가리키므로 **조용히 재개하지 않고 멈춘다.**
        """
        if not path.exists():
            return cls(job=job, fingerprint=fingerprint, page_size=page_size)

        saved = cls(**json.loads(path.read_text(encoding="utf-8")))
        if saved.fingerprint != fingerprint or saved.page_size != page_size:
            raise ValueError(
                f"저장된 수집 조건과 다르다 ({path}): "
                f"fingerprint {saved.fingerprint!r}->{fingerprint!r}, "
                f"page_size {saved.page_size}->{page_size}. "
                "조건을 되돌리거나 --job 이름을 새로 주고 처음부터 받는다."
            )
        return saved

    def save(self, path: Path) -> None:
        """한 페이지를 받아 파일로 남긴 **직후에** 호출합니다."""
        self.updated_at = datetime.now(KST).isoformat(timespec="seconds")
        write_json(path, asdict(self))


@dataclass
class DetailCheckpoint:
    """상세 수집의 진행 지점. `<출력 디렉터리>/<job>/checkpoint.json`에 저장된다.

    목록(`Checkpoint`)이 **페이지 번호**로 이어받는 자리를, 상세는 **대상 목록의 인덱스**로
    이어받는다. 1콜이 1건이라 페이지라는 단위가 없기 때문이다.

    Attributes:
        job: 수집 대상 식별자. 그대로 하위 디렉터리 이름이 된다.
        fingerprint: 대상 집합의 지문. 인덱스의 의미가 이 값에 묶여 있다.
        target_count: 대상 총 건수. 진행률의 분모다.
        next_index: 다음에 조회할 대상의 인덱스. **이어받기의 실제 값이다.**
        collected: 상세를 받아 파일로 남긴 건수.
        with_overview: 그중 `overview`가 비어 있지 않은 건수. **K-4로 세는 값이다.**
        not_found: 목록에 있었으나 상세가 비어 있던 건수. 소스에서 삭제된 콘텐츠다.
        completed: 대상 목록 끝까지 받았다.
        updated_at: 마지막 저장 시각(KST ISO-8601).

    NOTE: `with_overview`를 `collected`와 따로 세는 이유는 **K-4가 세는 대상이 다르기**
          때문이다. `overview`가 없는 항목은 `S-02`가 요구하는 원문이 없어 적재해도
          근거로 쓸 수 없다(ADR-016). 받은 건수로 K-4를 세면 실제보다 부풀려진다.
    """

    job: str
    fingerprint: str
    target_count: int
    next_index: int = 0
    collected: int = 0
    with_overview: int = 0
    not_found: int = 0
    completed: bool = False
    updated_at: str = ""

    @classmethod
    def load_or_create(
        cls, path: Path, *, job: str, fingerprint: str, target_count: int
    ) -> DetailCheckpoint:
        """저장된 진행 지점을 읽고, 없으면 0번째부터 시작하는 새 값을 만듭니다.

        Raises:
            ValueError: 저장된 대상 집합이 이번 실행과 다르다. 같은 파일로 이어받으면
                인덱스가 다른 콘텐츠를 가리키므로 **조용히 재개하지 않고 멈춘다.**
        """
        if not path.exists():
            return cls(job=job, fingerprint=fingerprint, target_count=target_count)

        saved = cls(**json.loads(path.read_text(encoding="utf-8")))
        if saved.fingerprint != fingerprint:
            raise ValueError(
                f"저장된 대상 집합과 다르다 ({path}): "
                f"fingerprint {saved.fingerprint!r}->{fingerprint!r}. "
                "targets.json을 되돌리거나 --job 이름을 새로 주고 처음부터 받는다. "
                "**이미 쓴 콜은 돌아오지 않는다.**"
            )
        return saved

    def save(self, path: Path) -> None:
        """상세 1건을 파일로 남긴 **직후에** 호출합니다."""
        self.updated_at = datetime.now(KST).isoformat(timespec="seconds")
        write_json(path, asdict(self))


@dataclass
class CourseCheckpoint:
    """여행코스 구성 장소 수집(#280)의 진행 지점.

    `<출력 디렉터리>/<job>/checkpoint.json`에 저장된다.

    상세(`DetailCheckpoint`)와 이어받는 방식은 같다 — 대상 목록의 인덱스다. 세는 값만 다르다.
    상세가 `overview` 보유 건수를 세는 자리에서, 코스는 **구성 장소를 받은 코스 수**와
    **장소 행의 총합**을 센다.

    Attributes:
        job: 수집 대상 식별자. 그대로 하위 디렉터리 이름이 된다.
        fingerprint: 대상 집합의 지문. 인덱스의 의미가 이 값에 묶여 있다.
        target_count: 대상 총 건수. 진행률의 분모다.
        next_index: 다음에 조회할 대상의 인덱스. **이어받기의 실제 값이다.**
        collected: 구성 장소를 1건 이상 받아 파일로 남긴 코스 수.
        place_rows: 받은 구성 장소 행의 총합. **코스당 평균 장소 수가 여기서 나온다.**
        empty: 구성 장소를 한 행도 받지 못한 코스 수. **ADR-027의 폴백 판정이 이 값이다** —
            조합할 재료가 없다는 뜻이고, 비율이 높으면 본문 교체 자체가 성립하지 않는다.
        completed: 대상 목록 끝까지 받았다.
        updated_at: 마지막 저장 시각(KST ISO-8601).

    NOTE: 상세(`DetailCheckpoint`)가 `not_found`를 따로 세는 자리가 여기엔 없다.
          `detailInfo2`의 빈 응답은 **"코스가 삭제됐다"와 "구성 장소가 0행이다"를 구별해
          주지 않으므로**, 둘을 나눠 세면 근거 없는 숫자가 계약에 남는다. 코스 본문
          (`detailCommon2`)은 이미 전량 받아 둔 상태라 삭제 쪽 가능성도 낮다.
    """

    job: str
    fingerprint: str
    target_count: int
    next_index: int = 0
    collected: int = 0
    place_rows: int = 0
    empty: int = 0
    completed: bool = False
    updated_at: str = ""

    @classmethod
    def load_or_create(
        cls, path: Path, *, job: str, fingerprint: str, target_count: int
    ) -> CourseCheckpoint:
        """저장된 진행 지점을 읽고, 없으면 0번째부터 시작하는 새 값을 만듭니다.

        Raises:
            ValueError: 저장된 대상 집합이 이번 실행과 다르다. 같은 파일로 이어받으면
                인덱스가 다른 코스를 가리키므로 **조용히 재개하지 않고 멈춘다.**
        """
        if not path.exists():
            return cls(job=job, fingerprint=fingerprint, target_count=target_count)

        saved = cls(**json.loads(path.read_text(encoding="utf-8")))
        if saved.fingerprint != fingerprint:
            raise ValueError(
                f"저장된 대상 집합과 다르다 ({path}): "
                f"fingerprint {saved.fingerprint!r}->{fingerprint!r}. "
                "targets.json을 되돌리거나 --job 이름을 새로 주고 처음부터 받는다. "
                "**이미 쓴 콜은 돌아오지 않는다.**"
            )
        return saved

    def save(self, path: Path) -> None:
        """코스 1건을 파일로 남긴 **직후에** 호출합니다."""
        self.updated_at = datetime.now(KST).isoformat(timespec="seconds")
        write_json(path, asdict(self))


# ---- 일일 호출 한도 ----


@dataclass
class DailyQuota:
    """서비스 하나의 오늘 남은 호출 수. `<출력 디렉터리>/quota.json`에 저장된다.

    Attributes:
        limit: 하루 한도. 개발계정 기준 TourAPI 1,000콜 · 문화정보 10,000콜(ADR-005).
        date: 아래 `used`가 속한 KST 날짜.
        used: 그 날짜에 이미 나간 호출 수.
    """

    limit: int
    date: str = field(default_factory=today_kst)
    used: int = 0

    @classmethod
    def load_or_create(cls, path: Path, *, limit: int) -> DailyQuota:
        """오늘 남은 한도를 읽습니다. 날짜가 바뀌었으면 0부터 다시 셉니다."""
        if not path.exists():
            return cls(limit=limit)

        saved = cls(**json.loads(path.read_text(encoding="utf-8")))
        saved.limit = limit
        if saved.date != today_kst():
            saved.date = today_kst()
            saved.used = 0
        return saved

    @property
    def remaining(self) -> int:
        return max(self.limit - self.used, 0)

    def consume(self, path: Path) -> None:
        """호출 **직전에** 1을 소진하고 즉시 파일에 반영합니다.

        NOTE: 호출 뒤에 기록하면 응답을 못 받고 죽은 호출이 장부에서 빠진다. data.go.kr은
              요청이 도달한 시점에 이미 차감하므로, 장부가 실제보다 적으면 다음 실행이
              한도를 넘겨 호출한다.
        """
        self.used += 1
        write_json(path, asdict(self))

    def mark_exhausted(self, path: Path) -> None:
        """API가 일일 한도 초과를 알려 왔을 때 남은 잔량을 0으로 만듭니다.

        BUSINESS: 우리 장부보다 실제 소진이 앞설 수 있다 — 다른 도구로 같은 키를 썼거나,
                  응답을 못 받은 호출이 있었거나. 이 경우 장부를 API 쪽 사실에 맞춘다.
                  안 맞추면 남은 잔량만큼 실패 호출을 반복한다.
        """
        self.used = self.limit
        write_json(path, asdict(self))


@dataclass
class IngestCheckpoint:
    """적재의 진행 지점. `<상태 디렉터리>/checkpoint.json`에 저장된다.

    목록(`Checkpoint`)이 페이지 번호로, 상세(`DetailCheckpoint`)가 대상 인덱스로 이어받는
    자리를, 적재는 **청크 목록의 인덱스**로 이어받는다. 배치 하나(`EMBEDDING_BATCH_SIZE`개)를
    upsert한 직후에 저장하므로, 되돌아가는 최대 폭이 그 배치 하나다.

    Attributes:
        job: 적재 대상 식별자. 그대로 상태 디렉터리 이름이 된다.
        fingerprint: 입력 청크 집합 + 임베딩 계약의 지문. 인덱스의 의미가 이 값에 묶여 있다.
        total_chunks: 청크 총 건수. 진행률의 분모다.
        next_index: 다음에 임베딩할 청크의 인덱스. **이어받기의 실제 값이다.**
        upserted: 지금까지 컬렉션에 넣은 청크 수. 내용이 같아 건너뛴 청크는 빠진다.
        skipped: 컬렉션에 같은 내용(`chunkHash`)이 있어 임베딩·upsert를 건너뛴 청크 수(#371).
            `next_index`는 이것까지 포함해 민다 — 건너뛴 것도 "처리한" 청크다.
        elapsed_seconds: 지금까지 실제로 돈 시간의 누계. **재개해도 이어서 더한다** —
            ADR-013 산정치와 대조하는 값이 이것이라, 마지막 회차만 재면 중단된 만큼 짧아진다.
        completed: 마지막 청크까지 넣었다.
        updated_at: 마지막 저장 시각(KST ISO-8601).

    NOTE: `fingerprint`에 임베딩 모델·리비전이 들어간다. 모델이 바뀌면 **이미 넣은 벡터가
          다른 공간의 값**이라 이어받으면 한 컬렉션에 두 공간이 섞인다. 증상은 "검색이 잘
          안 맞는다" 하나로만 보이므로(contracts/embedding.md 머리말) 조용히 재개하지 않는다.
    """

    job: str
    fingerprint: str
    total_chunks: int
    next_index: int = 0
    upserted: int = 0
    elapsed_seconds: float = 0.0
    completed: bool = False
    updated_at: str = ""
    # 맨 뒤에 기본값과 함께 둔다 — #371 이전에 저장된 체크포인트에는 이 키가 없다.
    skipped: int = 0

    @classmethod
    def load_or_create(
        cls, path: Path, *, job: str, fingerprint: str, total_chunks: int
    ) -> IngestCheckpoint:
        """저장된 진행 지점을 읽고, 없으면 0번째부터 시작하는 새 값을 만듭니다.

        Raises:
            ValueError: 저장된 입력·임베딩 계약이 이번 실행과 다르다. 같은 파일로 이어받으면
                인덱스가 다른 청크를 가리키거나 다른 공간의 벡터와 섞이므로 **조용히 재개하지
                않고 멈춘다.** 처음부터 다시 넣으려면 `--reset`이다.
        """
        if not path.exists():
            return cls(job=job, fingerprint=fingerprint, total_chunks=total_chunks)

        saved = cls(**json.loads(path.read_text(encoding="utf-8")))
        if saved.fingerprint != fingerprint:
            raise ValueError(
                f"저장된 적재 조건과 다르다 ({path}): "
                f"fingerprint {saved.fingerprint!r}->{fingerprint!r}. "
                "청크가 다시 만들어졌거나 임베딩 모델·리비전이 바뀌었다. "
                "`--reset`으로 처음부터 넣는다 — 같은 ID는 upsert라 중복이 생기지 않는다."
            )
        return saved

    def save(self, path: Path) -> None:
        """배치 하나를 컬렉션에 넣은 **직후에** 호출합니다."""
        self.updated_at = datetime.now(KST).isoformat(timespec="seconds")
        write_json(path, asdict(self))
