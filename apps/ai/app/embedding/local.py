"""
이 모듈은 로컬 경량 임베딩 모델을 실제로 로드하고 돌리는 유일한 어댑터입니다.

상위(호출자): app.embedding.factory(생성) · app.embedding.base(추론 위임)
하위(협력 모듈): sentence-transformers(모델 로드 · 추론) — 이 SDK를 쓰는 파일은 여기 하나다
워크플로우 단계: 기동 -> [모델 1회 로드] -> 추론(스레드 워커) -> 정규화·차원 검사(base)

NOTE: 외부 임베딩 API 어댑터는 **만들지 않습니다.** 큐 앞은 요청 100%가 지나는 자리라
      여기에 외부 호출을 두면 이 과제가 막으려던 구조(PRD 문제 1번)를 캐시 계층에
      그대로 재현합니다 (ADR-013 결정 1번).

NOTE: 모델 이름과 리비전은 `config.py`에서 받습니다. **리비전을 고정하는 이유는 이름이 같아도
      리비전이 다르면 거리 분포가 달라지기 때문입니다** — 그러면 `semantic_cache`의 버전
      가드(계약 4절)가 같은 값을 들고도 다른 공간을 비교하게 됩니다.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from app.embedding.base import EmbeddingBackend
from app.embedding.errors import EmbeddingConfigurationError

if TYPE_CHECKING:  # pragma: no cover - 타입 검사에서만 필요하다
    from sentence_transformers import SentenceTransformer


class LocalEmbeddingBackend(EmbeddingBackend):
    """Hugging Face 리비전을 고정해 받은 E5 계열 모델을 CPU에서 돌립니다."""

    name: ClassVar[str] = "local"

    def __init__(
        self,
        *,
        model: str,
        revision: str,
        batch_size: int,
        cache_dir: str | None = None,
    ) -> None:
        self._model_name = model
        self._revision = revision
        self._batch_size = batch_size
        self._cache_dir = cache_dir
        self._model: SentenceTransformer | None = None

    def load(self) -> None:
        """모델을 내려받아(캐시에 없으면) 메모리에 올립니다 — 프로세스당 1회입니다.

        Raises:
            EmbeddingConfigurationError: `sentence-transformers`가 설치돼 있지 않다.

        NOTE: import를 함수 안에 둔다. 모듈 상단에 두면 `app.embedding`을 import하는 것만으로
              torch가 딸려 올라와, 임베딩을 쓰지 않는 경로(스텁 arm · 수집 배치 · 테스트)까지
              기동 시간과 메모리를 같이 문다.

        NOTE: 첫 실행은 Hugging Face에서 내려받으므로 **네트워크가 없으면 여기서 기동이
              실패한다.** 캐시 경로(`EMBEDDING_CACHE_DIR`)를 설정으로 노출한 이유이고,
              온디맨드 재기동마다 받지 않도록 이미지에 굽는 건 #34다.
        """
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError as exc:  # pragma: no cover - 의존성이 빠진 환경에서만 탄다
            raise EmbeddingConfigurationError(
                "sentence-transformers is not installed; "
                "install apps/ai dependencies or set EMBEDDING_BACKEND=stub"
            ) from exc

        # device를 명시한다. 기본값은 가용 가속기를 자동으로 고르는데, 이 과제의 인스턴스는
        # 전부 CPU(2 vCPU)라 자동 탐색이 성공하는 환경이 곧 측정 환경과 다른 환경이다.
        self._model = SentenceTransformer(
            self._model_name,
            revision=self._revision,
            cache_folder=self._cache_dir,
            device="cpu",
        )

    def encode(self, texts: list[str]) -> list[list[float]]:
        """프리픽스가 붙은 문자열들을 벡터로 만듭니다. L2 정규화는 `base`가 합니다.

        NOTE: 입력이 `maxSequenceLength`(512)를 넘으면 **조용히 잘립니다.** 계약 1절이
              "초과분은 청킹에서 처리한다"고 정한 이유이고, 자르지 않는 책임은 적재(#26)에
              있습니다.
        """
        if self._model is None:
            raise EmbeddingConfigurationError("model is not loaded; call load() first")

        vectors = self._model.encode(
            texts,
            batch_size=self._batch_size,
            # 정규화는 base가 계약으로 집행한다. 여기서 켜면 집행 지점이 둘이 된다.
            normalize_embeddings=False,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        return [[float(value) for value in vector] for vector in vectors]

    def close(self) -> None:
        """모델 참조를 놓습니다 — 상주 메모리(#70 실측 대상)를 반납하는 지점입니다."""
        self._model = None
