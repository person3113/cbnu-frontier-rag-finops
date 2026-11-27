"""
이 모듈은 Config 레이어에서 AI 서버의 모든 설정을 환경변수 한 곳으로 모읍니다.

상위(호출자): app.main, app.llm.factory, 이후의 api · embedding · store 모듈
하위(협력 모듈): pydantic-settings (환경변수 · .env 바인딩)
워크플로우 단계: 컨테이너 기동 -> [설정 로드] -> 라우터 등록 -> 요청 처리

NOTE: 비밀값에 기본값을 두지 않습니다. 키가 없으면 None이고, 그 상태로 뜨는 게 정상입니다 —
      키 없이도 /health는 응답해야 하고, LLM 어댑터는 생성 시점에 키를 확인합니다
      (`app/llm/factory.py`). 실제 값은 .env에만 있고 커밋되지 않습니다
      (.env.example은 이름만 둡니다).
"""

from functools import lru_cache
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

# 저장소 루트임을 알아보는 표식. 둘 중 하나라도 있으면 거기가 루트다.
# NOTE: `pyproject.toml`은 쓸 수 없다 — `apps/ai/`에도 있어서 거기서 탐색이 멈춘다.
_REPO_ROOT_MARKERS = (".git", "AGENTS.md")


def _find_repo_root(module_file: Path) -> Path:
    """`app/config.py`의 위치에서 위로 올라가며 저장소 루트를 찾습니다.

    Args:
        module_file: 기준이 되는 이 모듈 파일의 절대 경로.

    Returns:
        표식이 있는 최초의 상위 디렉터리. 없으면 `app` 패키지를 담은 디렉터리.

    NOTE: 깊이를 상수로 박으면(`parents[3]`) 실행 위치마다 깊이가 달라 터진다 —
          호스트는 `<repo>/apps/ai/app/config.py`(4단계)지만 컨테이너는
          Dockerfile이 `COPY app ./app` 하므로 `/app/app/config.py`(2단계)라
          상수 인덱스가 `IndexError`를 낸다 (#111). 표식으로 찾고, 못 찾으면
          패키지 부모로 떨어뜨려 **경로 계산만으로는 절대 죽지 않게** 한다.
    """
    for candidate in module_file.parents:
        if any((candidate / marker).exists() for marker in _REPO_ROOT_MARKERS):
            return candidate
    # 컨테이너에는 표식이 없다. 이때는 `app` 패키지의 부모(= WORKDIR `/app`)가 루트 역할을
    # 한다 — `.env`는 어차피 없고(compose가 env를 직접 주입한다), 상대 경로로 준
    # 수집 출력 디렉터리는 마운트 지점 기준으로 풀리는 게 맞다.
    return module_file.parents[1]


# 키는 저장소 루트 `.env` 한 곳에 있다(#83). 로컬에서 `cd apps/ai` 하고 테스트를 돌리면
# 상대경로 `.env`로는 그 파일이 안 잡히므로 파일 위치 기준으로 찾는다.
# 컨테이너에는 이 파일이 없고 env가 직접 주입되므로(compose) pydantic-settings가 건너뛴다.
_REPO_ROOT = _find_repo_root(Path(__file__).resolve())
_REPO_ROOT_ENV = _REPO_ROOT / ".env"


class Settings(BaseSettings):
    """환경변수로 주입되는 AI 서버 설정.

    필드 이름이 곧 환경변수 이름이다(대문자 무관). 접두사를 두지 않는 이유는
    `GEMINI_API_KEY` · `OPENAI_API_KEY`가 저장소 루트 `.env.example`에 이미 그 이름으로
    고정돼 있고(#83), 컨테이너마다 env를 따로 주입하므로 충돌하지 않기 때문이다.
    """

    # 뒤에 오는 파일이 우선한다 — `apps/ai/.env`를 두면 저장소 루트 값을 덮는다.
    model_config = SettingsConfigDict(
        env_file=(_REPO_ROOT_ENV, ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "local"
    log_level: str = "INFO"

    # BUSINESS: ADR-045의 방식 비교 전용. 제품 경로의 기본값은 유지한다.
    ai_fixed_delay_enabled: bool = False
    ai_fixed_delay_ms: int = Field(default=1100, gt=0)

    # BUSINESS: 무료 티어(Gemini)가 기본, OpenAI는 폴백이다 (ADR-004).
    #           둘 다 없이도 서버는 기동한다 — 저하 응답 경로가 그 상태의 정상 동작이다.
    gemini_api_key: SecretStr | None = None
    openai_api_key: SecretStr | None = None

    # 공공데이터포털 인증키. 온라인 경로는 쓰지 않고 수집 배치(batch/)만 쓴다 (#51 · #53).
    # NOTE: 포털은 키를 Encoding/Decoding 두 형태로 준다. httpx가 쿼리를 직접 인코딩하므로
    #       **Decoding 값**을 넣는다. Encoding 값을 넣으면 이중 인코딩돼 인증에 실패한다.
    data_go_kr_service_key: SecretStr | None = None

    # ---- TourAPI 수집 배치 (#53 · ADR-005) ----
    # NOTE: 온라인 경로에는 안 쓰이지만 설정을 여기 모으는 이유는 `config.py` 하나가
    #       환경변수의 단일 진입점이기 때문이다. 배치가 자기 설정을 따로 읽기 시작하면
    #       같은 값이 두 곳에서 갈린다.

    tour_api_base_url: str = "https://apis.data.go.kr/B551011/KorService2"
    tour_api_timeout_seconds: float = 10.0

    # BUSINESS: 개발계정 일 1,000콜이다(ADR-005). 운영계정으로 전환하면 이 값만 올린다 —
    #           수집기는 한도를 계산하지 않고 여기서 받은 값을 장부로 쓴다.
    tour_api_daily_call_limit: int = 1000
    # 목록 조회는 1콜에 여러 건을 받는다. 100건이 TourAPI가 허용하는 실용 상한이고,
    # 이 값을 바꾸면 저장된 페이지 번호가 다른 구간을 가리켜 이어받기가 무효가 된다.
    tour_api_page_size: int = 100
    tour_api_max_retries: int = 3

    # 수집 원본이 쌓이는 곳. 저장소 루트 `data/raw/`는 `.gitignore`에 걸려 있다 —
    # 원본은 커밋하지 않고 S3 스냅샷으로 보존한다 (ADR-014, #76).
    tour_api_output_dir: str = "data/raw/tour"

    # ---- 문화정보 수집 배치 (#56 · ADR-005 보조 소스 · ADR-017) ----
    # NOTE: 인증키는 위 `data_go_kr_service_key` 하나를 그대로 쓴다. 같은 포털 계정이고
    #       서비스마다 활용신청만 따로 돼 있다(#51). **한도는 서비스마다 따로 센다** —
    #       그래서 아래 출력 디렉터리가 TourAPI와 갈려 있고, 일일 장부도 각자 하나다.

    culture_api_base_url: str = "https://apis.data.go.kr/B553457/cultureinfo"
    culture_api_timeout_seconds: float = 15.0

    # BUSINESS: 개발계정 일 10,000콜이다(ADR-005). 1콜에 1,000건이라 전량이 몇 콜이고,
    #           TourAPI와 달리 **한도가 수집 일정을 제약하지 않는다.**
    culture_api_daily_call_limit: int = 10000
    # 1,000건까지 실제로 받아 온다(2026-09-07 실측). TourAPI(100건)보다 크다.
    culture_api_page_size: int = 1000
    culture_api_max_retries: int = 3

    # 수집 원본이 쌓이는 곳. `data/raw/`는 `.gitignore`에 걸려 있다 (ADR-014, #76).
    culture_api_output_dir: str = "data/raw/culture"

    # ---- 정제 배치 (#55 · contracts/refined-corpus.md) ----
    # 정제본이 나오는 곳. **원본과 디렉터리가 갈려 있는 것이 계약이다** — 정제 규칙이 바뀌면
    # 다시 돌리는데, 원본 위에 쓰면 재수집 10일치가 한 번의 실수로 사라진다.
    refined_output_dir: str = "data/refined"

    # ---- 청킹 배치 (#135 · contracts/embedding.md 1.1절) ----
    # 청크 산출물이 나오는 곳. **정제본과 디렉터리가 갈려 있는 것이 계약이다** — 청크 규칙이
    # 바뀌면 다시 도는데, 정제본 위에 쓰면 K-4 증빙의 원본이 한 번의 실수로 사라진다.
    chunk_output_dir: str = "data/chunks"

    # ---- 적재 배치 (#136 · contracts/embedding.md 4.1절) ----
    # 적재의 이어받을 지점과 회차 통계가 나오는 곳. **산출물이 아니라 상태다** — 실제 적재분은
    # Chroma 볼륨에 있고, 여기 있는 건 "어디까지 넣었나"와 그 회차의 증빙뿐이다.
    # NOTE: 청크 디렉터리 안에 두지 않는다. 청킹은 재실행하면 통째로 다시 쓰는데(#135),
    #       그때 적재 체크포인트까지 같이 날아가면 중단 지점이 조용히 사라진다.
    ingest_state_dir: str = "data/ingest"

    # ---- LLM 프로바이더 (#86 · ADR-004) ----
    # NOTE: 모델 이름은 여기 말고 어디에도 두지 않는다. 무료 티어 한도는 수시로 바뀌고
    #       (Groq가 2026-08-26에 그랬다), 표가 바뀔 때 고칠 자리가 한 곳이어야 한다.
    #       현행 한도 표는 CONVENTIONS.md 1절에 있다.

    # BUSINESS: 기본값은 무료 티어다. 유료 프로바이더를 기본값으로 두는 코드는 작성하지 않는다
    #           (SPEC.md "LLM 프로바이더"). 부하 테스트 회차에서는 `stub`으로 바꾼다.
    llm_provider: str = "gemini"

    # 15 RPM · 250K TPM · 500 RPD. 개발·시연 트래픽(하루 100~300콜)을 단독으로 감당한다.
    # 대량 배치는 같은 키로 `gemma-4-31b`(일 약 7,900콜)를 쓴다 — 이 값만 바꾸면 된다.
    llm_gemini_model: str = "gemini-3.5-flash-lite"
    # 폴백·품질 기준선. 저비용 경로는 `gpt-5-nano`다.
    llm_openai_model: str = "gpt-5-mini"

    llm_timeout_seconds: float = 20.0
    # S-01이 답변을 400토큰으로 제한한다. 프로바이더 쪽에서도 같은 값으로 잘라 두면
    # 상한을 넘긴 생성분이 과금만 되고 버려지는 일이 없다.
    # BUSINESS: **실측으로 확인한 값이다**(#200) — 근거 3·5·7건 × 출력 200·400·600 격자
    #           90콜에서 잘린 답변이 0건이었고 최대 출력이 205토큰이었다. 분량을 정하는 건
    #           상한이 아니라 프롬프트의 "3~5문장" 제약이고, 이 값은 **폭주 방지**다 —
    #           정상 분량의 3배 지점이라 그 역할에 맞는다. 200으로 내리면 관측 최대가 잘리고,
    #           출력은 상한이 아니라 생성분으로 과금되므로 내려서 아끼는 것도 없다.
    #           원본: `_docs/reports/raw/260921-context-output-limits.md`
    llm_max_output_tokens: int = 400
    # 스텁의 고정 지연. 부하 테스트 arm 사이에서 이 값이 흔들리면 회차 비교가 성립하지 않는다.
    # BUSINESS: 실측 확정값이다(#207) — Gemini 무료 티어 `gemini-3.5-flash-lite` 117건의
    #           평균 1,092 ms를 반올림했다. **평균을 쓴 이유는 arm A·B·C가 비교하는 것이
    #           큐·스레드의 점유율이고 점유율이 평균 서비스 시간의 함수이기 때문이다.**
    #           p95를 넣으면 "모든 요청이 p95인" 분포가 되어 arm A가 실제보다 일찍 고갈된다.
    #           원본: `_docs/reports/raw/260911-llm-latency-calibration.md`
    llm_stub_latency_ms: int = 1100

    # ---- 프로바이더 서킷 브레이커 (#87 · ADR-004) ----
    # NOTE: 아래 둘은 **초기값이고 실측 조정은 #33 · #37이다.** 설정으로 노출해 둔 이유는,
    #       근거 없는 숫자를 코드에 박으면 #37의 격리 검증이 그 숫자의 함수가 되기 때문이다.

    # BUSINESS: 3연속 실패에서 연다. 1이면 무료 티어의 산발적 429 한 건에 유료 폴백으로
    #           넘어가고, 그건 K-5(30만 원)를 갉아먹는 방향의 오작동이다. 3이면 개발 트래픽
    #           기준 몇 초 안에 판정이 나면서 일시적 실패와 지속적 장애가 갈린다.
    llm_circuit_failure_threshold: int = 3
    # BUSINESS: 30초 뒤 프로브 1회를 허용한다. Gemini의 레이트리밋 창이 60초(15 RPM)라
    #           창을 통째로 기다리면 그 1분의 모든 요청이 유료 경로로 간다. 창의 절반에서
    #           한 번 떠 보고, 아직이면 다시 닫는다 — 헛프로브 비용은 실패 호출 1건이다.
    llm_circuit_reset_seconds: float = 30.0

    # ---- 임베딩 (#134 · ADR-013 · contracts/embedding.md 1절) ----
    # NOTE: 모델 이름과 **리비전**이 계약값이다. 이름이 같아도 리비전이 다르면 거리 분포가
    #       달라지는데, semantic_cache의 버전 가드는 이름만 보고 히트를 내준다. 그래서
    #       리비전을 여기 박고 `local` 백엔드가 그 값으로 고정해서 받는다.

    # BUSINESS: 로컬 경량 모델이다. 외부 임베딩 API는 런타임 경로에 두지 않는다(ADR-013
    #           결정 1번) — 큐 앞은 요청 100%가 지나는 자리라 거기 외부 호출을 두면
    #           이 과제가 막으려던 구조를 캐시 계층에 그대로 재현한다.
    embedding_model: str = "dragonkue/multilingual-e5-small-ko-v2"
    # 2026-09-09 Hugging Face `main`의 커밋 해시. 폴백 후보(`intfloat/multilingual-e5-small`)로
    # 갈아탈 때는 이 값도 같이 바꾼다 — 모델만 바꾸면 존재하지 않는 리비전을 받으러 간다.
    embedding_revision: str = "fcfc26bf355882620c48df58be112275bd756f50"
    embedding_dimension: int = 384

    # `local`이 기본이고 `stub`은 **부하 테스트 arm**이다(ADR-013 결정 5번). 임베딩 CPU가
    # 병목이면 재려던 대상(큐)이 아닌 계층을 재게 되므로 그 계층만 고정한 회차를 따로 돈다.
    embedding_backend: str = "local"

    # Hugging Face 캐시 경로. `None`이면 라이브러리 기본값(`~/.cache/huggingface`)이다.
    # 온디맨드 재기동마다 내려받지 않으려면 EBS 위 경로를 준다 — 굽는 건 #34다.
    embedding_cache_dir: str | None = None

    # NOTE: 아래 셋은 초기값을 실측에 넘겨 정한 값이다. 근거 없는 숫자를 코드에 박으면
    #       #35의 arm 비교가 그 숫자의 함수가 되므로, 설정으로 노출하고 값은 실측이 정한다.
    # 상한을 vCPU 수(2)에 맞춘다. **`m7i-flex.large` 실측으로 확정됐다**(#276) — 4로 올리면
    # 처리량이 47.9에서 46.0 QPS로 오히려 줄고 추론 p50만 2배가 된다. CPU가 이미 91%라
    # 워커를 늘려도 나눠 쓸 코어가 없다. 확정된 것은 숫자가 아니라 "vCPU 수와 같게 둔다"는
    # 규칙이고, 인스턴스 타입이 바뀌면 다시 잰다 (contracts/embedding.md 1.1절).
    embedding_max_concurrency: int = 2
    # 상한이 꽉 차면 무한 대기가 아니라 여기서 끝난다. 큐 앞 lookup은 이 실패를 miss로
    # 흡수한다(#71) — 저하 응답이 아니라 그냥 캐시 미스다. lookup 자체의 더 짧은 데드라인은
    # #31이 따로 건다. 이 값은 그 위의 안전망이다.
    embedding_timeout_seconds: float = 5.0
    # 오프라인 적재의 한 번에 넣는 청크 수. 크게 잡으면 처리량이 오르고 상주 메모리도 오른다.
    embedding_batch_size: int = 32
    # 같은 질의 문자열의 벡터를 다시 쓰는 프로세스 내 LRU(#352). 조회 -> 저장 사이(큐 대기 + LLM)를
    # 덮으면 되므로 TTL은 짧게 둔다. 크기는 "처리량 × 그 간격"을 넉넉히 덮는 값이고, 384차원
    # 리스트 한 개가 약 12 KB라 1024개 ≈ 12 MB다. 둘 중 하나라도 0이면 꺼진다(재측정 대조군).
    embedding_query_memo_size: int = 1024
    embedding_query_memo_ttl_seconds: float = 300.0

    # ---- 벡터 저장소 Chroma (#133 · ADR-012 · contracts/embedding.md 4절) ----
    # NOTE: 접속 정보가 여기 한 곳에 있다. 적재 배치(`python -m batch.*`)와 FastAPI가 서로 다른
    #       프로세스라, 값이 흩어지면 **두 프로세스가 다른 Chroma를 보고도 아무 오류가 안 난다.**

    # 기본값은 호스트 실행 기준이다. 컨테이너 안에서는 compose가 서비스 이름(`chroma`)을 준다.
    chroma_host: str = "localhost"
    # 컨테이너 안의 포트다. 로컬 override는 FastAPI(8000)와 겹치지 않게 호스트 8001로 내보내므로,
    # 호스트에서 붙을 때는 `CHROMA_PORT=8001`을 준다 (CONVENTIONS.md 6절).
    chroma_port: int = 8000

    # BUSINESS: 온디맨드 재기동(ADR-003)에서 인덱스가 살아남을 자리다. 유실되면 1만 건을 다시
    #           적재해야 하고 그 시간이 #70 실측에 묶인다. **보존 자체는 S3 스냅샷(#76, ADR-014)이
    #           맡는다** — 여기서는 경로를 설정으로 노출하는 데까지만 한다.
    # NOTE: 이 값은 Chroma **서버 컨테이너 안**의 경로다. 파이썬 앱은 읽지 않는다 —
    #       compose가 볼륨을 이 경로에 걸고, 스냅샷 스크립트(#76)가 같은 값을 본다.
    chroma_persist_dir: str = "/data"

    # ---- 캐시 Redis (#71 · #141 · ADR-012 · contracts/embedding.md 5·6절) ----
    # NOTE: **조회(`cache/lookup`)는 읽기만 하고, 쓰는 자리는 miss 경로 하나다**(#141).
    #       응답 본문을 꺼내는 주체는 Spring이다(#139). 조회에 쓰기가 섞이면
    #       `cache/lookup`이 "부수효과 없음"이라는 계약을 잃는다.

    # BUSINESS: **캐시 Redis 노드 목록이다 — `이름=호스트:포트`를 쉼표로 잇는다**(#143).
    #           어느 노드로 갈지는 `app.cache.ring`의 일관된 해싱이 정하고, 링 위치는 주소가 아니라
    #           **이름**으로 정한다. Spring `recommendation.cache.redis.nodes`와 **같은 문자열이어야
    #           한다** — compose가 한 값을 두 서버에 준다(contracts/embedding.md 8절).
    # 기본값은 호스트 실행 기준(로컬 override가 첫 노드를 6379로 연다)이다.
    cache_redis_nodes: str = "redis-0=localhost:6379"

    # BUSINESS: 큐 앞 조회의 **내부 데드라인**이다. 호출자(Spring)가 거는 300ms 안에서
    #           끝나야 하고(contracts/cache-lookup.md 5절), 넘기면 예외가 아니라
    #           `miss` + `lookupTimedOut: true`로 접는다 — 판정을 못 낸 것이지 요청이
    #           잘못된 게 아니다. **이 숫자에는 실측 근거가 없다.** Spring 쪽 응답 본문
    #           조회(`spring.data.redis.timeout`)와 같은 값으로 맞춰 둔 잠정치이고,
    #           확정은 #35다. 기본값(Redis SDK 무한 대기)을 그대로 두면 fail-open이
    #           이름만 남는다.
    cache_lookup_timeout_seconds: float = 0.2

    # BUSINESS: miss 경로가 심는 캐시 엔트리의 수명이다 — 응답 본문 · L0 엔트리의 Redis TTL과
    #           `semantic_cache` 엔트리의 `expiresAt`에 **같은 값이** 들어간다
    #           (contracts/embedding.md 5·6절). **Spring `recommendation.cache.ttl`(PT24H)과
    #           같은 값이어야 한다** — 그쪽은 적용값을 측정 원본에 남기는 자리이고
    #           (cache-lookup.md 8절), 실제로 TTL을 거는 자리가 여기다.
    # NOTE: **24시간으로 확정했다**(#144). 캐시를 실제로 비우는 건 매일 00:05의 적재 완료 시
    #       무효화이고, TTL은 **파이프라인이 하루 빠졌을 때의 상한**이다. 그래서 더 길게 잡아도
    #       히트율은 거의 안 오르고(어차피 매일 비워진다), 파이프라인이 멈춘 날의 낡음만 커진다 —
    #       행사 1,031건 중 하루 안에 끝나는 건 3.4%, 7일 안은 21.3%다(2026-09-23 정제본).
    #       근거: contracts/embedding.md 6절 "수명과 설정"
    cache_ttl_seconds: int = 86_400

    # BUSINESS: `semantic_cache` 엔트리 수의 상한이다(#144, ADR-012 "남은 위험"). Chroma에는
    #           TTL이 없어 만료된 벡터도 지우기 전까지 남는다. 넘으면 저장 경로가 **만료된 것 →
    #           오래 전에 심은 것** 순으로 지운다. 값의 근거는 contracts/embedding.md 4절.
    # NOTE: 매일 무효화되므로 이 상한이 걸리는 건 **하루 안에 서로 다른 미스 질의가 이만큼
    #       쌓일 때**뿐이다 — 사실상 부하 시나리오 B에서다. 잠정치이고 #35 회차에서 다시 본다.
    semantic_cache_max_entries: int = 10_000

    # NOTE: 적재 완료 시 무효화의 스위치다(#144). 꺼도 적재는 그대로 되고 캐시만 안 비워진다.
    #       캐시 Redis가 없는 곳에서 적재만 도는 측정(임베딩 인스턴스 벤치)과 `pytest`가 끈다 —
    #       켜 둔 채 `pytest`를 돌리면 개발용 Redis · Chroma의 캐시가 실제로 지워진다.
    cache_invalidation_enabled: bool = True

    # NOTE: miss 경로 저장의 스위치다. 꺼도 응답은 그대로 나가고 캐시만 채워지지 않는다.
    #       테스트는 이 값을 끈다(`tests/conftest.py`) — 켜 둔 채 `pytest`를 돌리면 스텁 LLM의
    #       답이 개발용 Redis · Chroma에 실제로 심겨, 다음 수동 확인에서 히트로 나온다.
    cache_write_enabled: bool = True

    # BUSINESS: **L1 시맨틱 판정의 임계값 `T`다**(#32 · `Q-5` 해소). 히트 조건은
    #           `cosineDistance <= 이 값`이고(contracts/embedding.md 4절), 이 숫자 하나가
    #           K-5(비용)와 서비스 품질에 동시에 걸린다 — 올리면 히트율이 오르는 대신
    #           **남의 질문 답이 반환되고**, 내리면 LLM 호출이 그대로 나간다.
    # NOTE: **실측값이다.** 의도 24개 · 변형 질의 34개를 top-1으로 채점해 격자를 훑었다.
    #       두 arm(캐시가 차 있을 때 · 비어 있을 때) 모두 오히트 0인 가장 느슨한 격자값은
    #       0.20이었지만, **벽의 위치가 캐시 엔트리 수의 함수라** 그 값을 쓰지 않았다 —
    #       엔트리가 2건에서 16건으로 늘 때 "가장 위험한 거리"가 0.3149에서 0.2386으로
    #       내려갔다. 0.15는 "같은 지역의 다른 표기"(<=0.1313)와 "다른 지역"(>=0.2057)
    #       사이의 빈 구간에서 안전한 쪽이다.
    #       근거: `_docs/reports/raw/260922-cache-threshold.md`
    # NOTE: **모델 · 리비전 · `queryNormalizerVersion`이 바뀌면 다시 잰다.** `T`는 그 셋의
    #       함수다(ADR-013). 위 `retrieval_max_distance`와 **다른 값이고 다른 대상이다** —
    #       그쪽은 질문과 문서, 이쪽은 질문과 질문이다.
    semantic_cache_max_distance: float = 0.15

    # ---- 추천 체인 (#88 · S-01) ----
    # BUSINESS: 근거 항목 5건은 `S-01`의 기준값이다. 답변 출력 상한 400토큰은 위
    #           `llm_max_output_tokens`가 같은 조항을 집행한다. 둘 다 K-3(평균 2초)와
    #           K-5(비용)에 동시에 걸리는 값이라 코드에 박지 않고 설정으로 노출한다.
    # BUSINESS: **실측으로 확인한 값이다**(#200). 3·5·7건을 Chroma 실검색으로 돌렸더니
    #           **근거 충분성이 움직이지 않았다** — 거절은 질의 단위로 갈렸고, 병목은 항목
    #           수가 아니라 검색 품질이었다(#272 · #70). 7건은 입력 토큰만 33% 늘고 답변이
    #           달라지지 않으며, 3건은 답변은 같지만 **사용자가 받는 근거 목록이 짧아진다.**
    #           원본: `_docs/reports/raw/260921-context-output-limits.md`
    recommend_max_items: int = 5

    # ---- RAG 검색 (#137 · S-03 · contracts/recommend-api.md 11절) ----
    # NOTE: **시맨틱 캐시 임계값 `T`(#32)와 다른 설정 키다.** 두 값이 재는 대상이 다르다 —
    #       여기는 "질문과 문서가 근거로 쓸 만큼 가까운가"이고, `T`는 "두 질문이 같은
    #       질문인가"다. 한 키로 묶으면 캐시 적중률을 조이는 순간 근거가 같이 사라진다.

    # BUSINESS: Chroma가 돌려주는 값은 유사도가 아니라 **코사인 거리**이고, 히트 조건은
    #           `distance <= 이 값`이다(contracts/embedding.md 4절). 낮추면 무관한 항목이
    #           근거로 들어가 `S-02` 검증이 무너지고, 높이면 `NO_EVIDENCE`가 남발된다 —
    #           둘 다 시연에서 바로 보인다. **보수적(엄격) 초기값이고 실측 확정은 #70이다.**
    # NOTE: 스모크 회차(2026-09-19, 12질의)에서 적재 범위 **안** 질의의 근접 청크가
    #       0.144~0.384, **밖** 질의가 0.450~0.566으로 갈렸다. 그 빈 구간의 **엄격한 쪽**
    #       끝이 이 값이고, 그래도 안쪽 질의 8개 전부가 항목 5건을 채운다.
    #       근거: `_docs/reports/raw/260919-retrieval-threshold.md`
    retrieval_max_distance: float = 0.38
    # 콘텐츠 1건이 최대 5청크다(청킹 실측, contracts/embedding.md 1.1절). 되묶기 전에
    # `limit × 이 값`만큼 받아 와야 최악의 경우에도 콘텐츠 `limit`건이 후보에 들어온다.
    retrieval_candidate_multiplier: int = 5

    # ---- 장애 주입 스위치 (#204 · S-04 · #37 가용성 확보 보고서) ----
    # NOTE: **운영 경로에 일부러 넣은 시험 장치다.** 실제 벤더 장애를 기다릴 수도, rate limit을
    #       때려서 만들 수도 없어서(때리면 K-5가 깨진다) 서킷이 열리는 조건을 여기서 재현한다.
    #       주입 지점이 Spring과 AI 서버의 경계라 Spring 서킷(#203)이 보는 신호와 정확히 같다.
    #       계약 밖의 장치라는 사실은 contracts/recommend-api.md 12절이 명시한다.

    # BUSINESS: 기본은 `none`이고, `none`이면 미들웨어 자체가 앱에 붙지 않는다(app/main.py).
    #           `delay` · `error` · `timeout` 셋만 유효하고, 그 밖의 값은 기동 시 거부한다 —
    #           오타를 `none`으로 흡수하면 켠 줄 알고 돌린 회차가 조용히 무주입이 된다.
    fault_injection_mode: str = "none"
    # BUSINESS: 전량 실패와 부분 실패는 다른 시나리오다. "부분 실패가 임계값을 넘는가"가
    #           #203 서킷 설정값의 검증 항목이라, 비율을 모드와 분리해 둔다.
    #           1.0이면 대상 요청 전부, 0.5면 절반에 주입한다.
    fault_injection_rate: float = 1.0
    # `delay` 모드의 지연. 호출자 타임아웃 아래여야 "느리지만 성공하는" 시나리오가 된다.
    fault_injection_delay_ms: int = 2000
    # `timeout` 모드의 지연. **호출자 타임아웃(`recommendation.dispatch.ai-request-timeout`,
    # 현재 `PT4S`)을 넘겨야** 의미가 있다. 그 값이 #35에서 바뀌면 여기도 같이 올린다 —
    # 하드코딩하지 않고 설정으로 둔 이유가 이것이다.
    fault_injection_timeout_delay_ms: int = 6000

    @property
    def tour_api_output_path(self) -> Path:
        """TourAPI 수집 원본 디렉터리의 절대 경로입니다. 상대 경로는 저장소 루트 기준입니다."""
        return _resolve_from_repo_root(self.tour_api_output_dir)

    @property
    def culture_api_output_path(self) -> Path:
        """문화정보 수집 원본 디렉터리의 절대 경로입니다. 상대 경로는 저장소 루트 기준입니다."""
        return _resolve_from_repo_root(self.culture_api_output_dir)

    @property
    def refined_output_path(self) -> Path:
        """정제본 디렉터리의 절대 경로입니다. 상대 경로는 저장소 루트 기준입니다."""
        return _resolve_from_repo_root(self.refined_output_dir)

    @property
    def chunk_output_path(self) -> Path:
        """청크 산출물 디렉터리의 절대 경로입니다. 상대 경로는 저장소 루트 기준입니다."""
        return _resolve_from_repo_root(self.chunk_output_dir)

    @property
    def ingest_state_path(self) -> Path:
        """적재 상태 디렉터리의 절대 경로입니다. 상대 경로는 저장소 루트 기준입니다."""
        return _resolve_from_repo_root(self.ingest_state_dir)


def _resolve_from_repo_root(configured: str) -> Path:
    """상대 경로를 저장소 루트 기준으로 풉니다.

    NOTE: 배치는 `cd apps/ai`에서도 돌고 컨테이너에서도 도는데, 상대 경로를 그대로 쓰면
          실행 위치마다 다른 디렉터리에 쌓인다. 이어받기와 스냅샷이 조용히 갈리는 자리다.
    """
    path = Path(configured)
    return path if path.is_absolute() else _REPO_ROOT / path


@lru_cache
def get_settings() -> Settings:
    """설정 인스턴스를 반환합니다. 프로세스당 1회만 읽습니다.

    Returns:
        환경변수에서 바인딩된 `Settings`.
    """
    return Settings()
