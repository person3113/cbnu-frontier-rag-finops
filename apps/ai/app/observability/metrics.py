"""
이 모듈은 Observability 레이어에서 AI 서버 메트릭의 **이름**을 한 곳에 고정합니다.

상위(호출자): app.observability.router(노출), 이후의 cache · embedding · llm 계층(계측)
하위(협력 모듈): 없음 — 문자열 상수만 둡니다
워크플로우 단계: 각 계층이 계측할 때 [이름을 여기서 가져온다] -> /internal/metrics로 노출

NOTE: 이름을 여기 미리 박아 두는 이유는, 계층별 Issue(#26 · #31 · #86)가 각자 다른 이름으로
      카운터를 놓으면 ARCHITECTURE.md 8절의 지표가 한 표에 들어가지 않기 때문입니다.
      Spring 쪽도 같은 이유로 contracts/queue.md 7절에 이름을 먼저 고정했습니다.
      **아직 계측기(instrument)는 만들지 않습니다.** 값을 채우는 건 각 계층 Issue입니다.

NOTE: Prometheus 접미사(`_total`)는 클라이언트가 붙이므로 이름에 넣지 않습니다.
      Micrometer 관례를 쓰는 Spring과 달리 점(`.`)은 Prometheus 이름 규칙에 어긋나므로
      밑줄을 씁니다 — 노출 시점의 문자열은 양쪽이 결국 같아집니다.
"""

# ---- 캐시 조회 계층 (#31) ----

# result 라벨로 l0-hit / l1-hit / miss를 나눈다. 합치면 시맨틱 캐시 기여분이 가려진다(ADR-013).
CACHE_LOOKUP = "recommendation_cache_lookup"
CACHE_LOOKUP_DURATION = "recommendation_cache_lookup_duration_seconds"
# 포화하면 fail-open으로 캐시가 조용히 꺼진다. 이 값 없이는 히트율 하락의 원인을 못 나눈다.
CACHE_LOOKUP_TIMEOUT = "recommendation_cache_lookup_timeout"
# 미스여도 남긴다 — 임계값 T(0.15, #32)를 **다시 볼** 근거가 이 분포다(contracts/embedding.md 7절).
CACHE_LOOKUP_DISTANCE = "recommendation_cache_lookup_distance"

# ---- miss 경로 캐시 저장 (#141) ----

# target(redis · semantic) × result(stored · failed · skipped)로 나눈다. 저장이 조용히 실패하면
# 히트율이 낮은 이유를 질의 분포와 등록 실패로 나눌 수 없다.
CACHE_WRITE = "recommendation_cache_write"
# 저장 대상이 아니라서 넣지 않은 응답 수. outcome 라벨(DEGRADED · NO_EVIDENCE)로 나눈다 —
# 실패와 섞으면 "장애 중이라 안 넣었다"가 "Redis가 죽어서 못 넣었다"로 읽힌다.
CACHE_WRITE_SKIPPED = "recommendation_cache_write_skipped"
# 이 프로세스가 쓰기 스위치(`CACHE_WRITE_ENABLED`)를 무엇으로 떴는가(#334). 큐 회차는 `false`다.
# `CACHE_WRITE` 카운터로는 대신할 수 없다 — 부하 전에는 0이라 "꺼져 있다"와 "아직 안 썼다"가
# 같아 보인다. #119 첫 회차가 조회만 끈 채 5,462건을 쓴 것은 부하가 끝난 뒤에야 드러났다.
# NOTE: 노출 시점의 실제 이름은 `recommendation_cache_write_config_info`다.
CACHE_WRITE_CONFIG = "recommendation_cache_write_config"

# ---- 캐시 수명 (#144) ----

# `semantic_cache` 상한을 넘어 지운 엔트리 수. reason(expired · capacity)으로 나눈다 —
# capacity가 늘면 히트율 하락이 질의 분포가 아니라 상한 탓이다. 적재 완료 시 무효화는
# 오프라인 배치라 이 프로세스의 지표가 아니다(contracts/embedding.md 7절).
CACHE_EVICTION = "recommendation_cache_eviction"

# ---- 임베딩 계층 (#26 · #70) ----

EMBEDDING_DURATION = "recommendation_embedding_duration_seconds"

# 이 프로세스가 무슨 임베딩 arm으로 떴는가. LLM_CONFIG와 같은 이유로 라벨이 정보다(#177) —
# `stub`인 줄 알고 돌린 회차가 실제로는 `local`로 뜬 채 CPU 병목을 재고 있었는지, 스크레이프
# 한 번으로 되짚을 수 있다. 노출 시점의 실제 이름은 `recommendation_embedding_config_info`다.
EMBEDDING_CONFIG = "recommendation_embedding_config"

# ---- LLM 프로바이더 계층 (#86) ----

# provider · outcome 라벨로 나눈다. 폴백 발생 수가 outcome으로 드러나야 한다(ADR-004).
LLM_CALL = "recommendation_llm_call"
LLM_TOKENS = "recommendation_llm_tokens"

# ---- 프로바이더 라우터 (#87) ----

# 폴백이 답변을 만든 횟수. `LLM_CALL`의 outcome만으로는 "openai가 성공했다"와 "기본이 죽어서
# 폴백으로 넘어갔다"를 못 나눈다 — 후자가 ADR-004가 말한 "폴백 발생 수"다.
LLM_FALLBACK = "recommendation_llm_fallback"
# 서킷 상태 전이. #37이 장애 주입 구간을 이 값으로 찾는다. 상태를 게이지로 두지 않는 이유는
# 리포트가 보는 게 "지금 열려 있나"가 아니라 **측정 구간에 몇 번 열렸나**이기 때문이다.
LLM_CIRCUIT_TRANSITION = "recommendation_llm_circuit_transition"

# ---- 회차 스냅샷 (#175) ----

# 이 프로세스가 무슨 arm으로 떴는가. 값이 아니라 **라벨이 정보다** — 스크레이프 한 번에
# 프로바이더와 스텁 지연이 같이 남으므로, 회차 원본(`_docs/reports/raw/`)만 보고도
# "그때 무엇으로 쟀나"를 되짚을 수 있다. 메인 서버의 `tomcat.threads.config.max`와 같은 역할이다
# (ARCHITECTURE.md 8절). 호출 카운터(`LLM_CALL`)로는 대신할 수 없다 — 그건 호출이 한 번이라도
# 나간 뒤에야 생기고, 부하 전 스냅샷은 그 전에 뜬다.
# NOTE: prometheus_client의 `Info`는 노출 시점에 `_info`를 붙인다. 실제로 뜨는 이름은
#       `recommendation_llm_config_info`다.
LLM_CONFIG = "recommendation_llm_config"

# ADR-045의 AI 연산 없는 모드를 기존 LLM/임베딩 스텁 회차와 구분한다 (#473).
AI_FIXED_DELAY_CONFIG = "recommendation_ai_fixed_delay_config"

# ---- 추천 체인 · 응답 조립 (#88) ----

# outcome 라벨은 contracts/recommend-api.md 7절의 값(ANSWERED · NO_EVIDENCE · DEGRADED)을
# 그대로 쓴다. 분포를 봐야 "추천 못 한 것"과 "답변 생성이 실패한 것"이 갈린다.
RECOMMENDATION_OUTCOME = "recommendation_outcome"
# K-3(평균 2초)의 AI 서버 몫. 검색·생성 분해는 응답 `meta`가 요청 단위로 싣고,
# 여기서는 회차 전체의 분포를 본다.
RECOMMENDATION_DURATION = "recommendation_duration_seconds"
# 지금 이 프로세스가 처리 중인 추천 요청 수(#415). 메인 서버의 `parallelism`이 AI에 실제로 몇
# 건을 동시에 얹는지는 앱 지표만으로 안 보인다 — 1차 회차 리포트 2절이 못 가린 값이다.
# 시계열은 관측 인스턴스가 5초마다 긁어 만든다(ADR-039). 부하가 끝나면 0으로 돌아와야 한다.
RECOMMENDATION_INFLIGHT = "recommendation_inflight"
# 이 프로세스가 검색 거리 상한(`RETRIEVAL_MAX_DISTANCE`)을 무엇으로 떴는가(#334). 큐 회차는
# `2.0`이다 — 운영값(0.38)이면 스텁 임베딩이 근거를 못 찾아 전 요청이 `NO_EVIDENCE`로 끝나고
# LLM 스텁 지연이 한 번도 안 걸린다(#119, contracts/load-test.md 3절). 응답 한 건을 보내 보는
# 확인은 부하 전 스냅샷에 남지 않아서, 적용값을 지표로 싣는다.
# NOTE: 노출 시점의 실제 이름은 `recommendation_retrieval_config_info`다.
RETRIEVAL_CONFIG = "recommendation_retrieval_config"

# ---- 저하 응답 (ADR-007) ----

# reason 라벨은 contracts/queue.md 4절의 값을 그대로 쓴다.
# K-1 에러율과 섞지 않으려면 별도 카운터여야 한다.
DEGRADED = "recommendation_degraded"

# ---- 장애 주입 (#204) ----

# 이 프로세스가 무슨 주입 설정으로 떴는가. LLM arm(#175) · 임베딩 arm(#177)과 같은 이유다 —
# **주입이 켜진 채 돈 회차를 나중에 구분하지 못하면 그 회차 수치를 통째로 못 쓴다.**
# 호출 카운터로는 대신할 수 없다(ARCHITECTURE.md 8절): 카운터는 주입이 한 번이라도 걸린 뒤에야
# 생기는데, 회차 스냅샷은 부하를 걸기 전에 뜬다. `none`으로 떴다는 사실도 같은 값어치라
# 모드와 무관하게 항상 노출한다.
# NOTE: prometheus_client의 `Info`는 노출 시점에 `_info`를 붙인다. 실제로 뜨는 이름은
#       `recommendation_fault_injection_config_info`다.
FAULT_INJECTION_CONFIG = "recommendation_fault_injection_config"

# ---- 공통 라벨 이름 ----

LABEL_RESULT = "result"
LABEL_PROVIDER = "provider"
LABEL_OUTCOME = "outcome"
LABEL_REASON = "reason"
LABEL_KIND = "kind"
LABEL_STATE = "state"
LABEL_TARGET = "target"
