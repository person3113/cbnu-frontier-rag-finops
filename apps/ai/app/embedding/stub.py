"""
이 모듈은 모델 없이 도는 결정적 임베딩 백엔드를 제공합니다 — 부하 테스트 arm과 테스트용입니다.

상위(호출자): app.embedding.factory(`EMBEDDING_BACKEND=stub`) · tests
하위(협력 모듈): hashlib — 외부 의존이 없습니다
워크플로우 단계: 질의/문서 -> [해시로 만든 고정 벡터] -> 정규화·차원 검사(base)

NOTE: 이건 편의 기능이 아니라 **측정 도구**입니다. 임베딩 CPU가 병목이면 재려던 대상(큐)이
      아닌 계층을 재게 되므로, 그 계층을 고정한 arm을 따로 돌립니다 (ADR-013 결정 5번).
      LLM 스텁(`app/llm/stub.py`)과 같은 논리이고, **그 arm은 캐시 지연 측정에 쓰지 않습니다.**

NOTE: 같은 문자열이면 항상 같은 벡터가 나옵니다. 회차마다 값이 흔들리면 히트/미스가 회차의
      함수가 돼 K-7 비교의 입력 동일성이 깨집니다.
"""

from __future__ import annotations

import hashlib
from typing import ClassVar

from app.embedding.base import EmbeddingBackend


class StubEmbeddingBackend(EmbeddingBackend):
    """문자열 해시로 고정 벡터를 만듭니다. 의미는 없고 **결정성과 차원만** 보장합니다."""

    name: ClassVar[str] = "stub"

    def __init__(self, *, dimension: int) -> None:
        self._dimension = dimension

    def load(self) -> None:
        """올릴 모델이 없습니다. 생명주기를 로컬 백엔드와 같게 두려고 비워 둡니다."""

    def encode(self, texts: list[str]) -> list[list[float]]:
        return [self._vector(text) for text in texts]

    def _vector(self, text: str) -> list[float]:
        """해시 바이트를 [-1, 1) 구간으로 펴서 차원 수만큼 채웁니다."""
        values: list[float] = []
        counter = 0
        while len(values) < self._dimension:
            digest = hashlib.sha256(f"{counter}:{text}".encode()).digest()
            values.extend((byte - 127.5) / 127.5 for byte in digest)
            counter += 1
        return values[: self._dimension]
