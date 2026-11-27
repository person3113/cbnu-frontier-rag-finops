# scripts/measure — 측정 회차의 스크립트

측정 결과 원본은 전부 [`_docs/reports/raw/`](../../_docs/reports/raw/)로 간다.
**리포트만 남기고 원본을 버리지 않는다** — 재현하려고 또 돈을 쓰게 된다.

| 스크립트 | 무엇을 재나 | Issue |
| --- | --- | --- |
| `llm_latency_calibration.py` | 부하 회차가 쓸 **LLM 스텁 지연값**(`LLM_STUB_LATENCY_MS`) | #207 |
| `first_round_comparison.py` | **1차 A~D 원본의 로컬 재집계·그래프 3종**. 고정 입력·구간·분모·SHA-256은 산출물 `summary.json`, 실행법과 Matplotlib 선택 의존성은 [중간 분석](../../_docs/reports/261018-load-test-1st-method-comparison.md#7-원본과-재생성)에 기록한다. 외부 호출 없음 | #440 |
| `token_density.py` | **프롬프트 토큰 구성**과 **한국어 토큰 밀도** (계약 4절 환산 검증) | #198 |
| `prompt_regression.py` | 프롬프트가 **`S-02`(근거 밖으로 나가지 않는다)를 지키는지** | #199 |
| `fault_injection_scenarios.py` | **장애 주입 7종에서 격리가 성립하는지** — 서킷 전이 · 저하 사유 · 메인 서버 생존 | #205 · #37 |
| `retrieval_smoke.py` | **Chroma 검색의 거리 분포** — `NO_EVIDENCE` 하한을 정하는 근거 | #137 |
| `embedding_bench.py` | **임베딩 계층 단독**의 지연 p50/p95/p99 · 지속 처리량 · 동시성 교차 표 · RSS. 인스턴스 위에서 도는 판정 회차의 본체 | #276 |
| `embedding-bench-agent.sh` | 위 스크립트의 **인스턴스 측 절반.** 자산을 받아 일회성 컨테이너로 벤치와 1만 건 적재를 돌리고 결과를 S3로 올린다 | #276 |
| `cache_threshold.py` | **시맨틱 캐시 임계값 `T`** — 의도 묶음 질의 세트를 top-1으로 채점해 격자별 히트·오히트를 센다 | #32 |
| `round_snapshot.py` | **회차 스냅샷** — 부하 전·후의 두 서버 지표 · 적용 설정 · 인스턴스별 CloudWatch. 프리플라이트 가드가 여기 있다. `impl=kafka` 회차에는 토픽 · 컨슈머 그룹 · 브로커 CloudWatch가 더해진다 | #210 · #286 |
| `diag_manifest.py` | **진단 회차 manifest · 상한 장부** — 실행 전 입력 고정(`build --image-record`), 회차 상한(`budget`), 실제 digest · JVM · 적재 건수 · AI 패키지 해시 대조(`check`). 계약은 `load-test.md` 13절 | #458 · #472 |
| `preserve_images.py` | `preserve-measurement.yml` 전용 진입점. 예산 확인 후 ECR digest 보존 태그와 AI 실제 `pip freeze --all` 기록 생성. 절차는 `infra/terraform/README.md` ECR 절 | #472 |
| `thread_sweep.py` | **A 스레드 탐색 원본의 로컬 집계·누락 검사·그래프**. `diag-ledger.jsonl`의 #459 회차만 읽고 전수 확인 실패·중단 회차를 자동 후보에서 제외한다. 실행 예: `python scripts/measure/thread_sweep.py --out _docs/reports/raw/261106-thread-sweep-final-summary.json --figures _docs/reports/figures/261106-thread-sweep-final` | #459 |
| `worker_sweep.py` | **C 워커 처리 범위 탐색 및 Kafka 대표 두 점 대조 원본의 로컬 집계·누락 검사·그래프**. `#416` `obs1` `p12` 기준선 재사용을 포함해 `inmemory` `p12~384` 중단 규칙·후보 선정·Kafka 대표 두 점(`p12`·`p*`)·재확인(`-r2`)을 집계하고 SVG·PNG·CSV를 생성한다 | #460 |
| `representatives.py` | **대표 A·C·D 비교 집계** — 다른 manifest(m1·m2·m3)의 A200·B400·D(가상 스레드)·자체 큐 p96·Kafka p96 회차를 같은 열로 모아 표·CSV·그래프(동시성 곡선·시계열)를 만든다. 블로킹 회차는 `thread_sweep.collect_round`(가상 스레드 지원)로 새로 집계하고 큐 회차는 #460 최종 요약을 읽는다. 실행 예: `python scripts/measure/representatives.py --out _docs/reports/raw/261110-representatives-summary.json --figures _docs/reports/figures/261110-representatives` | #406 |
| `round_abort.py` | **진단 회차 자동 중단 판정** — 에러율 1% 초과 · 메모리 90% 이상 60초, OOM · 재시작 · 수집기 실패 즉시. `ngrinder_round.py run`이 `dx-` 회차 폴링마다 부른다. 계약은 `load-test.md` 13절 "회차 중 자동 중단" | #463 |
| `round-snapshot-agent.sh` | 위 스크립트의 **인스턴스 측 절반.** 배포 스택에서 지표를 긁어 S3로 올린다 (직접 실행하지 않는다) | #210 |
| `cache_query_pool.py` | **캐시 효과 회차의 질의 세트 두 벌** — 실제로 L1 히트하는 유사 세트와, 서로 멀게 거른 고유 풀 | #145 |
| `cache_effect.py` | **캐시 효과 회차** — 워밍업 · 부하 전·후 스냅샷(캐시 회차용 가드) · 히트율 3갈래 · 절감 · 오히트 하한 집계 | #145 |
| `cache_timeline.py` | **캐시 회차의 시간대 · 유사 질의별 분해** — 부하 후 스냅샷에 붙은 Spring 조회 로그로 타임아웃 · 격벽 생략이 시작 구간에 몰리는지, `l1` 변형이 왜 처음 미스가 됐는지를 가른다 | #357 |
| `cache_index_probe.py` | **`semantic_cache` HNSW 재현** — 회차 로그로 삽입 순서를 복원해 로컬 Chroma에 한 건씩 넣으며 변형의 top-1이 원문을 놓치는 순간을 찾는다. 빈 컬렉션 · 대량 삭제 뒤 컬렉션 · 재생성한 컬렉션(`recreate`, 지금의 무효화 방식) 비교 | #360 · #363 |
| `cache_index_probe_diag.py` | 위 재현의 **조건 좁히기** — 순서 섞기 · 삭제 규모 · 삭제 후 대기 · 원문 id 미삭제 · 잃은 레코드의 `get` 조회 | #360 |
| `delete_index_probe.py` | 위 유실이 **큰 컬렉션의 두 삭제 경로**에서도 나는지 — 스냅샷 재생으로 하루 `prune_stale` 수, `rag_documents` 하루 주기(재-upsert → 추가 → prune), `semantic_cache` 상한 축출. 살아 있는 레코드를 자기 벡터로 조회해 후보 25개 밖으로 빠진 것을 센다 | #364 |
| `isolated_index_probe.py` | 삭제 없이도 생기는 **도달 불가 외톨이 청크의 원인 분리** — 삽입 단위(1 · 32) · 전량 재-upsert 횟수 · `max_neighbors` · `ef_construction`을 하나씩 바꿔 같은 벡터로 판정, 적재 시간 · 세그먼트 크기. `live`는 적재된 `rag_documents`를 읽기만 해서 판정 | #367 |
| `preliminary_load.py` | **예비 부하 회차** — 로컬 단일 호스트에서 VUser를 계단식으로 올리며 병목의 위치를 찾는다. arm A · C | #119 |
| `ai_capacity_probe.py` | **AI 경로 처리 상한** — 닫힌 루프 동시성 계단으로 AI 직접과 Spring 경유를 같은 N에서 나란히 잰다. 왕복을 핸들러 안/밖 · 검색 · LLM으로 쪼갠다 | #335 |
| `ai-capacity-agent.sh` | 위 스크립트의 **인스턴스 측 절반.** 앱 쪽(`--role app`)은 가드를 통과하면 일회성 컨테이너로 원격 AI · Spring에 프로브를 돌리고, AI 쪽(`--role ai`)은 코퍼스를 채우고 컨테이너 CPU를 뜬다. arm 조건은 SSM으로 받는다 | #335 · #344 |
| `culture_detail_coverage.py` | **문화행사 상세(`detail2`) 필드 보유율** — `contents1` 결측률 · 길이 분포, `placeAddr`가 목록 지역을 보완하는 몫. 응답 캐시로 재집계는 0콜 | #101 |
| `tour_course_distribution.py` | **여행코스 구성 장소의 조인율 · 다시도 코스 비율** — `subcontentid`를 목록 · 상세 · 정제본에 붙여 `sido` 역산 커버리지와 코스가 걸친 시도 수를 센다. 0콜 | #284 |
| [`ngrinder/`](ngrinder/README.md) | **부하 회차의 nGrinder 시나리오와 실행 절차** — VUser 1,000이 추천 엔드포인트를 때린다 | #209 |
| `queries/calibration-queries.txt` | 앞 두 스크립트의 질의 세트 (20개) | #207 · #198 |
| `queries/grounding-queries.json` | `S-02` 회귀 세트 (9개 · 정상 · 근거 부족 · 도메인 밖) | #199 |
| `queries/load-queries.txt` | **부하 회차의 고정 질의 세트 (100개)** — 관광지 50 · 행사 30 · 혼합 20 | #209 |
| `queries/cache-threshold.json` | 캐시 임계값 회차의 **의도 묶음** (의도 24 · 변형 질의 34) | #32 |
| `queries/cache-similar.tsv` | 캐시 회차의 **유사 세트** — 원문(`l0`) 24 · `T`에서 히트하는 변형(`l1`) 15 | #145 |
| `queries/cache-unique-pool.txt` | 캐시 회차의 **고유 풀 11,812개** — 미스 몫. 회차 안에서 한 번씩만 쓴다 | #145 |
| `queries/retrieval-smoke-queries.txt` | 검색 스모크 질의 (12개 · 적재 범위 안 8 · 밖 4) | #137 |

> `load-queries.txt`와 `calibration-queries.txt`는 **다른 파일이다** — 같은 파일을 두 측정이
> 나눠 쓰면 한쪽의 요구로 목록이 바뀔 때 다른 쪽의 회차 간 동일성이 조용히 깨진다
> ([`load-test.md`](../../_docs/updatable/contracts/load-test.md) 5절과 같은 이유).
> 부하 질의 세트는 **회차 사이에 바뀌면 안 되는 입력**이라 개수 · 길이 · 줄 끝 · SHA-256을
> `apps/ai/tests/test_load_queries.py`가 고정한다.

## `thread_sweep.py` — A 스레드 탐색 (#459)

AWS 기동 전에 manifest의 청크·질의·시나리오 해시를 확인한다. 날짜마다 갱신되는
`data/chunks`를 그대로 재사용하면 같은 manifest라도 다른 코퍼스를 적재할 수 있다.
`#459`의 복원 입력과 해시별 S3 보관 경로는
[`261106-thread-sweep-corpus-recovery.json`](../../_docs/reports/raw/261106-thread-sweep-corpus-recovery.json)에 있다.

```powershell
. apps/ai/.venv/Scripts/Activate.ps1
python scripts/measure/thread_sweep.py --check-inputs --chunk-dir data/raw/measurement-459-m1-261106
python scripts/measure/thread_sweep.py --out _docs/reports/raw/261106-thread-sweep-final-summary.json --figures _docs/reports/figures/261106-thread-sweep-final
```

집계는 장부에 있는 회차만 읽는다. 입력 불일치·중단·핵심 시계열 전체 누락은 비교에서 제외하고,
부분 스크레이프 실패는 누락량·최대 공백과 함께 경고로 남긴다. 전수 검증을 못 통과한 발생기 값은
관측 로그의 값으로 표시하며 자동 후보로 고르지 않는다. p95는 히스토그램 칸의 하한과 상한이다.
앱의 Docker 메모리 사용량과 AI 프로세스 RSS도 구분한다.
`observed-timeline.csv`와 답변 시간축 그림은 같은 완료 초 원본을 30초로 묶는다.
관측이 없는 구간의 속도·답변율은 비우며, 답변이 없으면 평균 지연도 비운다.
서킷 상태는 `0=closed`, `1=half-open`, `2=open`인 스크레이프 표본이며 공백을 보간하지 않는다.

## `worker_sweep.py` — C 워커 처리 범위 탐색 및 Kafka 대조 (#460)

AWS 기동 전에 manifest의 청크·질의·시나리오 해시를 확인하고, `#416`의 `obs1` `p12` 기준선(`dx-inmemory-t200-p12-vu1000-obs1-imp0-r1` · `dx-kafka-t200-p12-vu1000-obs1-imp0-r1`)과 `#460` 회차를 한데 묶어 집계한다.

```powershell
. apps/ai/.venv/Scripts/Activate.ps1
python scripts/measure/worker_sweep.py --check-inputs --chunk-dir data/raw/measurement-459-m1-261106
python scripts/measure/worker_sweep.py --summary-out _docs/reports/raw/261107-worker-sweep-final-summary.json --figure-dir _docs/reports/figures/261107-worker-sweep-final
```

- `inmemory` `p12 -> 24 -> 48 -> 96 -> 192 -> 384` 단계에서 답변율·p95 개선 없이 답변 TPS 증가가 두 단계 연속 5% 미만이거나 자동 중단(`abort`)이면 멈춤 지점을 기록한다(`384`까지 계속 오르면 `"범위 내 상한 미확인"`).
- `inmemory`와 `kafka` 각각의 대표 점(`p12` · 후보 `p*`) 및 재확인(`-r2`) 회차를 대조하고, 부하 후 `lag=0`과 별개로 부하 중 `queue.depth` · `queue.active` · `queue.process` 시간축으로 대기열 적체를 분리한다.

## `llm_latency_calibration.py` — LLM 스텁 지연 캘리브레이션

```bash
# 저장소 루트에서. `.env`에 GEMINI_API_KEY 가 있어야 한다
apps/ai/.venv/Scripts/python.exe scripts/measure/llm_latency_calibration.py --max-calls 120
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--max-calls` | `300` | 이번 실행의 호출 수. **코드의 `MAX_CALLS_CEILING`(300)을 넘길 수 없다** |
| `--rpm` | `15` | 분당 호출 상한. 무료 티어 `gemini-3.5-flash-lite`의 한도다 |
| `--warmup` | `2` | 앞쪽 몇 건을 콜드스타트로 볼 것인가. CSV에는 남고 분위수에서만 빠진다 |
| `--queries` | `queries/calibration-queries.txt` | 질의 세트 |
| `--out` | `_docs/reports/raw/<YYMMDD>-llm-latency-calibration.csv` | 원본 CSV |

**지켜야 할 것 세 가지.**

- **호출 상한이 코드에 박혀 있다.** `--max-calls`로 `MAX_CALLS_CEILING`을 올릴 수 없다
  (`AGENTS.md` 3절). 무료 티어 일일 한도가 500콜이라, 한 번의 측정이 하루치를 다 태우면
  같은 날 다른 검증이 전부 막힌다.
- **프로바이더가 `gemini`로 고정돼 있다.** 라우터를 거치지 않으므로 429가 나도 유료 폴백으로
  넘어가지 않는다. 한 CSV 안에 두 프로바이더의 지연이 섞이면 "이 스텁이 무엇을 흉내 낸
  값인가"를 나중에 말할 수 없다.
- **재는 구간은 프로바이더 호출 하나다.** `LLMResult.latency_ms`를 그대로 쓰므로 검색 ·
  프롬프트 조립 · 응답 파싱이 섞이지 않는다. 스텁이 대체하는 범위와 같아야 한다.

**비용.** 무료 티어라 **0원**이다. 300콜을 유료 경로(`gpt-5-mini`)로 돌려도 수백 원이지만,
스크립트가 프로바이더를 고정하므로 그 경로로 새지 않는다.

**한 번에 300콜이 안 돌 수 있다.** 15 RPM이라 300콜이면 20분이고, 도중에 429가 나면 그 호출은
실패로 기록되고 루프는 계속 돈다. 나눠 돌았으면 **표본 수를 리포트에 적는다.**

## `token_density.py` — 프롬프트 토큰 분해 · 한국어 밀도

```bash
# 저장소 루트에서

# 무호출 모드 — 0콜 · 0원. 자격증명도 필요 없다
apps/ai/.venv/Scripts/python.exe scripts/measure/token_density.py --no-llm

# 실호출 모드 — `.env`에 GEMINI_API_KEY 가 있어야 한다
apps/ai/.venv/Scripts/python.exe scripts/measure/token_density.py --max-calls 50

# 근거 몫을 실제 적재 청크로 — 0콜, Chroma가 떠 있어야 한다 (#270)
CHROMA_PORT=8001 apps/ai/.venv/Scripts/python.exe scripts/measure/token_density.py \
    --no-llm --evidence-source chroma
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--max-calls` | **없음** | 실호출 모드의 호출 수. **코드의 `MAX_CALLS_CEILING`(50)을 넘길 수 없다** |
| `--no-llm` | — | LLM을 한 번도 호출하지 않는다. `--max-calls`와 **동시에 줄 수 없다** |
| `--prompt-samples` | `2` | 분해할 대표 프롬프트 수. 프롬프트 1건이 `근거 수 + 3`콜을 먹는다 |
| `--evidence-source` | `overview` | `chroma`면 적재된 `rag_documents` 전량을 근거 항목으로 감싸 **로컬 추정기로** 세고, 근거 5건 조합의 p50·p95·p99·최대와 최악 조합을 `계약 4절 판정: 근거` 줄로 찍는다. 실호출 모드에서도 이 부분은 0콜이다 (#270) |
| `--seed` | `198` | 밀도 표본 추출 시드. 재실행이 같은 표본을 보게 고정한다. 근거 조합 추출에도 쓴다 |
| `--data-dir` | `data/raw/tour/tour-detail` | `overview` 수집본 |
| `--queries` | `queries/calibration-queries.txt` | 질의 세트. #207과 **같은 파일**이다 |
| `--out` | `_docs/reports/raw/<YYMMDD>-token-density.csv` | 원본 CSV |

**지켜야 할 것 네 가지.**

- **둘 중 하나를 반드시 고른다.** 인자 없이 돌리면 종료 코드 `2`로 거부한다. 기본값을 두지 않는
  이유는, 기본값이 있으면 "상한을 의식하지 않고 돌리는 것"이 가능해지기 때문이다
  (`AGENTS.md` 3절). 이 거부는 `apps/ai/tests/test_token_density.py`가 고정한다.
- **무호출 모드가 빈손이 아니다.** 토큰 분해를 로컬 추정기로 내고, #207이 이미 받아 둔
  캘리브레이션 CSV 119행을 같은 프롬프트로 재조립해 **오차표까지** 낸다 — 호출 0건이다.
- **`generate_content`를 부르지 않는다.** 쓰는 API는 `count_tokens`뿐이라 토큰 과금이 없다.
  프롬프트를 실제로 생성시키는 것은 #207의 몫이다.
- **계약 4절 판정을 스크립트가 찍는다.** 상한 길이(150자) 질문의 토큰 몫이 배정 200을 넘는지를
  `계약 4절 판정` 줄로 출력한다. 사람이 눈대중으로 하지 않는다.

**비용.** **0원**이다. 무호출 모드는 네트워크를 쓰지 않고, 실호출 모드도 무료 티어
`count_tokens`만 쓴다.

**결과 리포트**: [`260912-token-density.md`](../../_docs/reports/raw/260912-token-density.md)

## `prompt_regression.py` — `S-02` 환각 회귀

```bash
# 저장소 루트에서. `.env`에 GEMINI_API_KEY 가 있어야 한다
apps/ai/.venv/Scripts/python.exe scripts/measure/prompt_regression.py --max-calls 30 --repeat 3
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--max-calls` | **없음 (필수)** | 이번 회차의 호출 상한. **코드의 `MAX_CALLS_CEILING`(200)을 넘길 수 없다** |
| `--repeat` | `1` | 질의 세트를 몇 회차 돌릴 것인가. LLM이 비결정적이라 1회차로는 판정이 서지 않는다 |
| `--rpm` | `15` | 분당 호출 상한. 무료 티어 `gemini-3.5-flash-lite`의 한도다 |
| `--queries` | `queries/grounding-queries.json` | 고정 질의 세트 |
| `--out` | `_docs/reports/raw/<YYMMDD>-prompt-<버전>-regression.csv` | 원본 CSV |

**지켜야 할 것 네 가지.**

- **상한이 필수 인자다.** 기본값을 두지 않는 이유는 token_density와 같다 — 기본값이 있으면
  상한을 의식하지 않고 돌리는 것이 가능해진다 (`AGENTS.md` 3절). 상한이 회차를 다 돌 수 없으면
  **시작조차 하지 않는다.** 절반만 돈 회차는 앞 회차와 같은 표에 못 놓는다.
- **판정에 LLM을 쓰지 않는다.** `app/rag/grounding.py`의 문자열 대조다. 판정을 LLM에 시키면
  회차 호출량이 두 배가 되고 판정 자체가 비결정적이 된다.
- **프로바이더가 `gemini`로 고정돼 있다.** 라우터를 거치지 않으므로 429가 나도 유료 폴백으로
  넘어가지 않는다.
- **판정 실패가 종료 코드 1이다.** 사람이 출력을 눈으로 훑는 방식으로 두면 회차를 자동화했을 때
  실패가 조용히 지나간다.

**비용.** 무료 티어라 **0원**이다. 질의 9건 중 LLM을 부르는 것은 7건이므로 `--repeat 3`이 21콜이다.

**콘솔 인코딩.** Windows 기본 콘솔(cp949)에서는 출력의 `—`에서 죽는다. `PYTHONIOENCODING=utf-8`을
앞에 붙이거나 UTF-8 터미널에서 돌린다.

**결과 리포트**: [`260912-prompt-p2-regression.md`](../../_docs/reports/raw/260912-prompt-p2-regression.md)

## `fault_injection_scenarios.py` — 장애 주입 7종 · 격리 증빙

```bash
# 저장소 루트에서. 로컬 스택이 떠 있어야 한다 (infra/compose/README.md)
PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe \
  scripts/measure/fault_injection_scenarios.py --scenario all
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--scenario` | `all` | `1-delay` · `2-error-all` · `3-partial` · `4-vendor-outage` · `5-recovery` · `6-control` · `7-control-delay` 중 하나, 또는 전부 |
| `--requests` | `20` | 회차당 요청 수. **코드의 `MAX_REQUESTS_CEILING`(200)을 넘길 수 없다** |
| `--concurrency` | `5` | 동시 요청 수. 상한은 `MAX_CONCURRENCY_CEILING`(20) |
| `--out-dir` | `_docs/reports/raw/` | 원본이 떨어질 곳. 같은 날 같은 시나리오를 다른 부하로 돌릴 때 파일이 덮이지 않게 폴더를 따로 준다 |
| `--rate` | — | 초당 도착 요청 수. 주면 버스트 대신 **지속 부하**(열린 루프)로 건다 — 응답을 기다리지 않고 일정한 도착률로 보내, 응답이 느린 서킷 끔 쪽의 도착이 줄지 않는다. 상한 `MAX_RATE_CEILING`(5). `--requests` · `--concurrency`는 무시된다. 후속 프로브가 있는 ② · ⑤와는 함께 못 쓴다 (#422) |
| `--duration-seconds` | `45` | 지속 부하 시간. 상한 `MAX_DURATION_CEILING`(60). **`rate x duration`도 `MAX_REQUESTS_CEILING`(200)을 못 넘는다** |
| `--keep-up` | — | 회차가 끝나도 스택을 기본 조건(주입 꺼짐)으로 되돌리지 않는다 |

지속 부하 회차는 리포트에 **수락된 요청**(큐 거절 제외)의 응답시간 · `WAIT_TIMEOUT` 비율 · `recommendation.pending` 평균을 따로 싣는다.
버스트 원본과 파일이 겹치니 `--out-dir`을 따로 준다.

**지켜야 할 것 네 가지.**

- **시나리오마다 컨테이너를 다시 세운다.** 주입 스위치가 기동 시점에만 읽히고(#204), 앞 회차의
  서킷 상태·카운터가 이어지면 델타가 그 회차의 것이 아니게 된다. 그래서 한 회차가 약 1분이다.
- **유료 경로로 샐 수 없다.** 모든 시나리오가 `LLM_PROVIDER`를 명시하고, 스텁이 아닌 ④는 두
  프로바이더의 키를 **빈 값으로** 준다 — 가짜 키를 주면 벤더를 실제로 때린다.
  이 조항은 `apps/ai/tests/test_fault_injection_scenarios.py`가 고정한다.
- **적용된 조건을 지표에서 읽어 리포트에 싣는다.** `recommendation_ai_circuit_config_info` ·
  `recommendation_fault_injection_config_info`다. 설정 파일을 믿지 않는 이유는 실제로 어긋난
  적이 있어서다 — ⑥ 대조군의 첫 회차가 `enabled=true`로 돌았고(compose가 그 환경변수를
  넘기지 않았다) 그 사실을 잡아낸 것이 이 라벨이다.
- **`## 8. 판정` 절은 비어서 나온다.** 수치는 스크립트가, 판정은 사람이 적는다.
  **같은 시나리오를 다시 돌리면 파일을 덮어쓰므로** 재실행 전에 판정을 옮겨 둔다.

**비용.** **0원**이다. 로컬 `docker compose`이고, LLM은 스텁·무프로바이더라 실호출이 없다.

**한계.** 로컬 단일 호스트라 **응답시간 수치를 `K-1`~`K-3`에 올리지 않는다**(각 원본 파일 머리에
같은 경고가 박혀 있다). ⑤가 재는 복구 시간은 **Spring 쪽 서킷 하나**다 — 주입을 끄려면 AI
서버를 다시 세워야 하고, 그 재기동이 AI 서버 안쪽 프로바이더 서킷(30초)을 같이 초기화한다.

**결과 리포트**: [`260913-fault-injection-2-error-all.md`](../../_docs/reports/raw/260913-fault-injection-2-error-all.md)
외 5건 (`_docs/reports/raw/260913-fault-injection-*.md`). 스냅샷 원본은
[`260913-fault-injection/`](../../_docs/reports/raw/260913-fault-injection/)이다.

## `retrieval_smoke.py` — 검색 거리 분포 · `NO_EVIDENCE` 하한

```bash
# 저장소 루트에서. 적재가 끝난 Chroma가 떠 있어야 한다 (호스트 포트 8001)
CHROMA_PORT=8001 PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/retrieval_smoke.py
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--queries` | `queries/retrieval-smoke-queries.txt` | 질의 세트. `#` 줄이 그룹 이름이다 |
| `--top-k` | `10` | 질의당 찍을 **청크** 수. 되묶기 전이라 항목 5건보다 넉넉해야 한다 |

**지켜야 할 것 세 가지.**

- **LLM을 호출하지 않는다.** 재는 것이 검색뿐이라 호출할 이유가 없고, 상한 인자가 없는 것도
  그래서다 — 이 스크립트는 돈을 쓸 수 없다.
- **통과/실패가 없다.** 산출물이 사람이 읽는 거리 분포이고, 하한을 정하는 것은 사람이다.
  그래서 `pytest`에 들어 있지 않다. 검색 **로직**은 `apps/ai/tests/test_retrieval.py`가 본다.
- **적재 범위 안팎을 한 회차에 같이 돌린다.** 두 무리의 거리가 갈리는 자리를 보는 것이
  목적이라, 한쪽만 돌리면 "이 값이 엄격한가 느슨한가"를 말할 수 없다.

**비용.** **0원**이다. 로컬 모델과 로컬 컨테이너만 쓴다.

**결과 리포트**: [`260919-retrieval-threshold.md`](../../_docs/reports/raw/260919-retrieval-threshold.md)

## `cache_threshold.py` — 시맨틱 캐시 임계값 `T` (#32)

```bash
# 저장소 루트에서. Chroma도 LLM도 필요 없다. 1분 안에 끝난다
apps/ai/.venv/Scripts/python.exe scripts/measure/cache_threshold.py --confirm 0.15 \
    --output _docs/reports/raw/260922-cache-threshold/default.json
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--queries` | `queries/cache-threshold.json` | **의도 묶음** 질의 세트. 의도 1개 = 캐시 엔트리 1건 + 변형 질의들 |
| `--confirm` | 없음 | 회차가 **확정한** `T`. 축별 표를 이 값에서 뽑는다. 없으면 격자 규칙의 권장값 |
| `--output` | 없음 | 격자 전체와 질의별 행을 담은 JSON |

**설계에서 지켜야 할 것 셋.**

- **쌍이 아니라 top-1으로 잰다.** 실제 캐시는 심겨 있는 질의 **전체** 중 가장 가까운 하나와
  비교한다(#140). 쌍 거리만 재면 *자기 짝보다 남이 더 가까운* 사건이 통째로 빠진다.
- **오히트를 온·냉 두 arm으로 나눈다.** 자기 의도가 캐시에 **있으면** 맞는 엔트리가 top-1
  자리를 방어해 준다. **운영에서 처음 들어오는 질의는 전부 냉이고**, 냉 arm이 먼저 터진다.
- **정규화 `v1`을 통과시킨 뒤 임베딩한다.** L1 조회 경로와 같은 전처리여야 운영과 같은 거리다.

**비용.** **0원**이다. 로컬 모델 58회 추론뿐이고 컨테이너도 띄우지 않는다.

**결과 리포트**: [`260922-cache-threshold.md`](../../_docs/reports/raw/260922-cache-threshold.md)

## `embedding_bench.py` · `embedding-bench-agent.sh` — 임베딩 인스턴스 실측 (#276)

**ADR-013이 처리량·메모리를 전부 산정치로 적었고**, #136의 로컬 실측은 8코어 PC에서 나온
기준선이라 2 vCPU 인스턴스의 판정이 될 수 없다
([`260917-rag-documents-ingest.md`](../../_docs/reports/raw/260917-rag-documents-ingest.md)).
여기서 나오는 **지속 처리량 `C`가 `#35` 부하 회차의 미스 비율 상한**(`h₀ ≥ 1 − C / λ`)이고,
동시성 교차 표가 `EMBEDDING_MAX_CONCURRENCY`의 확정값을 고른다.

```powershell
# 1. 자산을 S3로 올리고, 셸에서 칠 한 줄을 받는다 (인스턴스가 꺼져 있어도 된다)
powershell -ExecutionPolicy Bypass -File scripts\ops
un-embedding-bench.ps1

# 2. 스택을 띄운다
powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1

# 3. 위에서 받은 두 줄을 SSM 셸에서 친다. 띄운 뒤 바로 나와도 된다
# 4. 끝나면 결과를 받는다
powershell -ExecutionPolicy Bypass -File scripts\ops
un-embedding-bench.ps1 -Fetch

# 5. **회차 종료는 stop-stack.ps1 이다.** 빠뜨리면 상시 과금이 된다
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1
```

| 구간 | 무엇을 재나 | 기본값 |
| --- | --- | --- |
| `single` | 단건 질의 임베딩 p50 · **p95 · p99** — lookup 타임아웃 예산의 근거 | 200회 |
| `batch` | 배치 1·8·16·32의 **건당** 지연 — 동적 배칭이 가져갈 이득의 상한 | 크기당 20회 |
| `concurrency` | **제시 동시성 1·2·4·8 × 상한 1·2·4** 교차 표 · queueing delay · 타임아웃 수 | 칸당 45초 |
| `sustained` | **버스트가 아닌 지속** 처리량 — 창마다 처리량·지연·호스트 CPU·RSS | 600초 |

- **`--sustained-seconds`를 줄이지 않는다.** `m7i-flex.large`는 버스터블이 아니지만 기준 40% ·
  버스트 100%가 있어(ADR-023), 짧게 재면 버스트 구간만 보고 "충분하다"로 끝난다.
- **배포된 `ai` 컨테이너 안에서 돌리지 않는다.** 그쪽 `mem_limit`이 1,536 MiB인데 모델만
  1.2 GiB라 두 번째 모델을 올리면 측정 대상인 서버가 같이 죽는다. 에이전트가 **같은 이미지로
  일회성 컨테이너를 따로 띄운다** — 호스트 CPU는 배포 스택과 그대로 나눠 쓰므로 "Kafka·Redis·
  Chroma·Spring이 같이 뜬 상태" 조건은 유지된다.
- **1만 건 적재는 `batch/`와 `data/chunks/`를 S3에서 받아 마운트해서 돈다.** 배포 이미지에
  `batch/`가 없고(`apps/ai/Dockerfile`), 그 결정을 뒤집지 않는다. 배포 이미지도 compose도
  안 바뀐다.
- **`ssm:SendCommand`가 정책에 없어**(`infra/iam/README.md`) 로컬에서 회차를 시작할 수 없다.
  사람이 셸에 들어가 한 번 띄우는 것이 유일한 경로이고, 띄운 뒤에는 붙어 있지 않아도 된다.
- 에이전트는 **30초마다 중간 결과를 S3로 올린다.** Spot 회수가 회차 도중에 나면 마지막으로
  올라간 파일까지가 그 회차의 전부다(회수 관측 경로는 #167이고 아직 없다).

```bash
# 로컬에서 같은 스크립트로 기준선을 다시 뜰 때 (0원)
apps/ai/.venv/Scripts/python.exe scripts/measure/embedding_bench.py     --out bench.json --label local --sustained-seconds 600
```

**비용.** `m7i-flex.large` Spot $0.0316/시. 벤치 30분 + 적재 60~80분이면 **약 100~150원**이다.
1회 가드레일 5,000원 안이고, 원복은 `stop-stack.ps1` 한 번이다.

## `round_snapshot.py` — 회차 스냅샷 · 프리플라이트 가드 (#210)

**부하 전·후 같은 명령으로 뜬다.** 남기는 것은 [`load-test.md`](../../_docs/updatable/contracts/load-test.md)
7절이 정하고, 이름은 같은 문서 8절이 정한다.

```bash
# 로컬 스택 회차 (예비 회차 #119 · 단일 호스트). 스택이 떠 있어야 한다
PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/round_snapshot.py \
    --round-key blocking-a-vu1000 --phase before

#   ... 여기서 nGrinder 회차를 돌린다 (ngrinder/README.md) ...
#   ... 부하가 끝나고 5~10분 기다린다 — CloudWatch 기본 모니터링이 5분 주기다 ...

PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/round_snapshot.py \
    --round-key blocking-a-vu1000 --phase after

# 배포 스택 회차 (본 측정 #35 · #36). 인스턴스가 S3에 올린 것을 받아 온다
... scripts/measure/round_snapshot.py --round-key inmemory-c-vu1000 --phase before --mode deploy
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--round-key` | **없음 (필수)** | 계약 8절의 회차 키. `<impl>-<arm>-vu<N>[-p<K>]` |
| `--phase` | **없음 (필수)** | `before` \| `after`. `before`에서 가드가 **치명적으로** 걸린다 |
| `--mode` | `local` | `local`은 두 서버를 직접 받고, `deploy`는 S3를 거친다 (ADR-028) |
| `--out-dir` | `_docs/reports/raw` | 원본이 떨어질 곳 |
| `--date` | 오늘 `YYMMDD` | 원본 이름의 날짜 접두사. 회차 스크립트가 고른 값(`<YYMMDD>-2` 등)을 넘긴다 (계약 8절, #361) |
| `--queries` | `queries/load-queries.txt` | 질의 세트. **SHA-256만 계산한다** (계약 10절) |
| `--deploy-timeout` | `180` | 배포 모드에서 인스턴스 결과를 기다리는 상한(초) |
| `--cloudwatch-hours-back` | `3` | CloudWatch 조회 구간. 회차 하나를 덮는 길이다 |
| `--skip-cloudwatch` | — | 자격증명이 없는 자리에서 지표만 뜰 때 |
| `--allow-live` | — | 스텁 가드를 경고로 낮춘다. **유료 회차를 일부러 돌릴 때만** |

**지켜야 할 것 다섯 가지.**

- **종료 코드 3이면 부하를 걸지 않는다.** 프리플라이트가 스텁 여부 · `impl` ·
  `tomcat.threads.config.max` · 부하 전 `recommendation.pending`을 **측정 원본에서** 확인한다.
  스텁인 줄 알고 돌린 실호출 회차가 약 399,000원이다(ADR-004, #175 · #177). 경고만 찍고
  통과시키지 않는 이유는, 회차를 자동화했을 때 실패가 조용히 지나가면 안 되기 때문이다.
  이 판정은 `apps/ai/tests/test_round_snapshot.py`가 고정한다.
- **회차 키가 기대값의 인덱스다.** arm 표(계약 3절)를 이름으로 찾아 대조하므로, `-a-`로
  이름 붙인 회차가 `400`으로 떴으면 거기서 멈춘다. 모르는 구현체·arm은 시작조차 하지 않는다.
- **CloudWatch는 `--phase after`에서만 뜬다.** 기본 모니터링이 5분 주기라 부하 전 시점에는
  구간이 비어 있다. **부하 종료 직후가 아니라 5~10분 뒤에 뜬다** — 마지막 구간이 아직 안
  올라와 있다. 상세 모니터링(1분)은 과금 대상이라 켜지 않았다.
- **크레딧 지표가 `"absent"`인 것은 "0이었다"가 아니다.** 버스터블(T) 계열만 내므로
  `m7i-flex`·`c7i-flex`에서는 안 나오는 것이 정상이고, 그 사실이 원본에 그렇게 적힌다(계약 7절).
- **적용 설정 파일에는 phase 토큰이 없다.** 한 회차의 설정은 하나여야 하므로 파일도 하나이고,
  부하 전·후는 그 JSON 안에서 `before` · `after` 절로 나뉜다.

**배포 모드는 인스턴스 안에서 절반이 돈다** (ADR-028). 앱 인스턴스에는 Public IP도 SSH도 SSM도
없고 앞단은 `/actuator`를 404로 끊으며(#187) AI 서버(8000)는 Private 안(#341부터 AI 인스턴스)에만 있어,
**밖에서 두 지표에 닿는 경로가 하나도 없다.** 그래서 `round-snapshot-agent.sh`가 인스턴스에서
긁어 `s3://<상태 버킷>/snapshots/result/`에 올리고, 이 스크립트는 요청 마커를 놓고 결과를
받아 온다. 에이전트가 떠 있는지는 부팅 기록 `boot/<id>.json`의 `snapshotAgent`가 말한다.

**비용.** **0원**이다. 두 서버의 지표 본문과 CloudWatch 기본 지표만 받고, LLM을 호출하지 않는다.

### Kafka 회차 확장 (#286)

**회차 키의 `impl`이 `kafka`일 때만 위 항목에 얹힌다.** `inmemory` · `blocking` 회차에서는 스킵하고
실패하지 않는다 — 같은 스크립트가 1차·2차 회차를 모두 돌아야 두 원본의 형식이 같다(스킵도
`config` 원본에 `kafka: {status: "skipped"}`로 남는다).

```bash
# 로컬 `kafka` 프로파일 스택 (infra/compose/README.md). 컨테이너 안의 Kafka CLI를 docker exec으로 돈다
PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/round_snapshot.py \
    --round-key kafka-c-vu1000 --phase before

# 배포 스택 — 브로커 인스턴스의 에이전트가 CLI를 돌려 S3에 올린 것을 받아 온다 (ADR-038)
... scripts/measure/round_snapshot.py --round-key kafka-c-vu1000-p6 --phase before --mode deploy
```

**무엇이 더 남고 무엇이 더 막나.**

| 가드(`before`에서 치명적, 종료 코드 3) | 이 줄이 막는 것 |
| --- | --- |
| `__consumer_offsets`가 토픽 목록에 있다 | 없으면 어떤 컨슈머 그룹도 조인하지 못한다. 발행도 헬스도 정상이라 부하 8분 뒤에야 안다(#196) |
| 요청 · reply · DLQ **실제** 파티션 수 = 이 점의 `parallelism` (회차 키의 `-p<K>`, 없으면 `3`) | 앞 점의 브로커가 남았거나 한쪽 인스턴스만 새 값으로 뜬 것 — 이름은 `-p6`인데 값은 `p3`인 회차 |
| `recommendation_dispatch_config_info{parallelism}` = 같은 값 | 앱 인스턴스가 앞 점의 값으로 떠 있다 |
| 컨슈머 그룹(`recommendation-api` · `-reply`)에 멤버가 붙고 **전 파티션이 배정**됐다 | 앱이 그룹에 붙지 못했다(주소 · 그룹 이름 · 동시성 불일치) |
| 가드 요청 3건 뒤 `recommendation.queue.process{impl=kafka}`가 **증가**했다 | `depth`만 오르고 소비가 없다 — 앞의 세 줄이 놓친 배정 실패의 조용한 증상 |

| 원본 (`_docs/reports/raw/`) | 무엇 |
| --- | --- |
| `<YYMMDD>-kafka-<회차키>-{before,after}.json` | 토픽별 파티션 수 · 리더 · ISR, 그룹별 상태 · 멤버 · 배정 · 오프셋 랙, 컨슈머 값 넷(`max.poll.records` 등, **계산값**), 가드 요청 결과, 안정화 대기 기록, CLI 원문(`raw`) |
| `<YYMMDD>-cloudwatch-broker-<회차키>.json` | 브로커 인스턴스의 CPU(앞단 · 앱 · 발생기와 **따로**). `--phase after`에서만 뜬다 |
| `<YYMMDD>-config-<회차키>.json`의 `kafka` · `saturation` 절 | Kafka 확장 요약(가드 요청 전·후 `process` 값 포함) · 앞단 · 브로커 포화 판정 |

**지켜야 할 것.**

- **`before`의 앱 지표에는 가드 요청 3건이 들어 있다.** 부하 전·후 차이로 읽으면 이 몫이 상쇄되지 않고
  부하의 값에 섞인다. 몇 건을 넣었는지 · 직전·직후 `process` 값은 `config`의 `before.kafka.guardRequests`에
  있다.
- **`after`는 컨슈머 랙이 0이 될 때까지 기다린 뒤에 뜬다**(`--kafka-lag-wait`, 기본 120초). 상한에 닿아도
  멈추지 않고 `lagDrained: false`로 남긴다 — 그 회차는 아직 처리 중이었다는 뜻이고, 처리가 끝나기 전의
  수치라는 사실이 해석 조건이 된다. **부하 종료 후 5~10분 기다리는 CloudWatch 대기와 별개다.**
- **`before`는 그룹이 안정될 때까지 다시 뜬다**(`--kafka-settle`, 기본 60초). 리밸런스 중이면 그룹
  조회가 비어 보여 정상 회차를 "조인 실패"로 막을 수 있어서다. `__consumer_offsets` 누락 · 파티션 수 불일치는
  기다려도 안 풀리므로 기다리지 않고 바로 멈추고, **그 경우 가드 요청은 보내지 않는다.**
- **`--guard-requests 0`이면 마지막 줄(`process` 증가)만 경고로 낮아진다.** 유휴 브로커는 `depth`도
  `process`도 0이라 요청 없이는 판정할 수 없다. 가드 요청은 배포에서 앞단 Public IP로 간다
  (`--guard-url`로 바꿀 수 있다) — 앱은 밖에서 안 보인다.
- **`max.poll.records`는 측정값이 아니라 계산값이다.** 앱에서 직접 읽는 수단이 없어
  `DispatchConfig`와 같은 식(`300,000 ÷ (ai-request-timeout × (retry+1))` = `37`)을 옮겨 계산하고
  원본에 `origin: "computed"`로 적는다.
- **CLI의 힙을 따로 제한한다**(`-Xms32m -Xmx128m`). 컨테이너 환경의 `KAFKA_HEAP_OPTS`(1 GiB)를 CLI가 물려받으면
  브로커 컨테이너 상한(1.5 GiB)에서 **브로커가 OOM으로 죽는다.**
- **브로커 CloudWatch가 포화했는지는 `config`의 `after.saturation.broker`가 말한다**(최대 CPU 80% 이상이면
  `saturated: true`). 포화했으면 그 점은 파티션 병렬성이 아니라 브로커를 잰 값이다(`load-test.md` 6절).

**배포 모드는 브로커 인스턴스 안에서 절반이 돈다**([ADR-038](../../_docs/decisions/ADR-038-kafka-snapshot-collection-path.md)).
브로커에는 SSH도 SSM 셸도 `ssm:SendCommand`도 없고 Kafka CLI는 브로커 컨테이너 안에만 있다. 그래서
`kafka-snapshot-agent.sh`가 요청 마커(`s3://<상태 버킷>/snapshots/kafka-request/`)를 폴링하다 CLI를 돌려
`snapshots/kafka-result/`에 올리고, 이 스크립트가 결과를 받아 온다. 에이전트가 떠 있는지는 부팅 기록
`boot/<id>.json`의 `kafkaSnapshotAgent`가 말하고 `start-stack.ps1 -WithBroker`가 그 값을 찍는다.

**스모크 출력 예시** — 로컬 `kafka` 프로파일 스택(`parallelism=3`), `--phase before`. 마지막 줄의 `+3`이 가드 요청이
만든 증가분이다.

```text
프리플라이트 (before · kafka-c-vu1000 · local:http://localhost:8080,http://localhost:8000)
  [OK  ] 큐 노브 라벨: 기대 parallelism·retry는 채워지고 capacity·dlq_capacity는 비어 있어야 한다 / 실제 (기대와 같다)
  [OK  ] kafka __consumer_offsets 토픽: 기대 브로커 토픽 목록에 있다 / 실제 있다
  [OK  ] recommendation_dispatch_config_info{parallelism}: 기대 3 / 실제 3
  [OK  ] kafka 토픽 파티션 수 recommendation-command: 기대 3 / 실제 3
  [OK  ] kafka 토픽 파티션 수 recommendation-result: 기대 3 / 실제 3
  [OK  ] kafka 토픽 파티션 수 recommendation-dlq: 기대 3 / 실제 3
  [OK  ] kafka 컨슈머 그룹 recommendation-api: ... / 실제 상태 Stable, 멤버 3, 배정 3/3
  [OK  ] kafka 컨슈머 그룹 recommendation-api-reply: ... / 실제 상태 Stable, 멤버 3, 배정 3/3
  [OK  ] recommendation.queue.process{impl=kafka}: ... / 실제 가드 요청 3건, process +3 (현재 9, depth=0.0)
프리플라이트 통과. 원본은 저장됐다.
```

같은 스택에 일부러 어긋난 키(`kafka-c-vu1000-p6`)를 주면 파티션 수 세 줄과 `parallelism` 한 줄이 `[멈춤]`이 되고
**종료 코드 3**, 가드 요청은 보내지 않는다. 판정은 `apps/ai/tests/test_round_snapshot_kafka.py`가 고정한다 —
**그 안의 CLI 출력은 Kafka 4.3 브로커에서 실제로 받은 것이다**(첫 추정은 세 군데가 틀렸다. ADR-038 "대가").

## `ai_capacity_probe.py` — AI 경로 처리 상한 (#335)

**"같은 동시성에서 AI 직접과 Spring 경유가 왜 갈리나"를 가르는 진단이다.** 예비 회차(#119)와 달리
think time이 없는 **닫힌 루프**다 — 동시성 N이 곧 대상에 걸린 동시 요청 수라, 두 대상을 같은 N에
놓으면 차이가 곧 한 홉의 값이 된다. 스택 조건(스텁 · 캐시 off · `RETRIEVAL_MAX_DISTANCE=2.0`)은
**세우지 않는다** — `preliminary_load.py`와 같은 환경으로 compose를 먼저 올린다.

```bash
# 저장소 루트에서. 단계당 (--seconds)초
PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/ai_capacity_probe.py     --target ai --concurrency 40,80,160,240 --seconds 30 --procs 4 --label w1-current
```

- **발생기를 여러 프로세스로 나눈다(`--procs`).** 단일 프로세스 httpx로는 동시성 160~240에서 발생기
  자신의 대기가 "핸들러 밖" 시간에 섞였다. 요약의 `발생기 코어` 열이 그 확인이다.
- **동시성 상한 400이 코드에 박혀 있다**(`MAX_CONCURRENCY_CEILING`).
- 인스턴스 회차는 `scripts/ops/run-ai-capacity.ps1`이 자산을 올리고 `start-stack.ps1 -MeasureJob ai-capacity`가
  두 인스턴스에서 `ai-capacity-agent.sh`를 띄운다(#339 · #344 — 앱 `--role app`, AI `--role ai`).

**비용.** 로컬 **0원**. 인스턴스 회차는 스택 가동 시간만큼이다(Spot 기준 시간당 약 51원).

## `preliminary_load.py` — 예비 부하 회차 (#119)

**본 측정(#35) 전에 "어디가 먼저 차는가"만 찾는다.** `K-1`~`K-3`은 판정하지 않는다
(`SPEC.md` "측정 회차" 절). 발생기가 nGrinder가 아니라 이 스크립트인 이유는 명령 한 줄로 다시
돌 수 있어야 해서이고, **입력 규칙은 nGrinder 시나리오와 같다** — 같은 질의 세트 · VUser `i`가
`i mod 100`부터 순차 순환 · think time 3초 · 저하를 에러로 세지 않는 분류.

```bash
# 저장소 루트에서. `.env`가 있어야 compose가 뜬다. arm 하나당 (단계 수 × 단계 길이) + 약 1분
PYTHONIOENCODING=utf-8 apps/ai/.venv/Scripts/python.exe scripts/measure/preliminary_load.py     --arm a --steps 5,10,25,50,100,200,400,800 --step-seconds 60
```

| 인자 | 기본값 | 뜻 |
| --- | --- | --- |
| `--arm` | **필수** | `a`(`blocking`) · `c`(`inmemory`). arm B · D는 #35의 몫이다 |
| `--steps` | **필수** | VUser 계단 — 증가 수열. **코드의 `MAX_VUSERS_CEILING`(800)을 넘길 수 없다** |
| `--step-seconds` | `60` | 단계 하나의 길이. 상한 `MAX_STEP_SECONDS`(300) |
| `--settle-seconds` | `15` | 단계 시작 직후 집계에서 뺄 과도 구간. 부하는 멈추지 않는다 |
| `--think-ms` | `3000` | 계약 4절의 3초 |
| `--no-recreate` | — | 스택을 다시 세우지 않는다. 이미 arm 조건으로 떠 있을 때만 |

**지켜야 할 것 셋.**

- **스택을 arm 조건으로 다시 세운다.** `docker compose up --force-recreate api ai`에 계약 3절의 값을
  프로세스 환경으로 준다 — compose는 `--env-file`보다 프로세스 환경을 우선한다.
  **`RETRIEVAL_MAX_DISTANCE=2.0`과 `CACHE_WRITE_ENABLED=false`가 여기 들어 있다.** 없으면 스텁 임베딩 탓에 전 요청이
  `NO_EVIDENCE`(약 70ms)로 끝나 LLM 스텁이 한 번도 안 걸린다(계약 3절).
- **가드가 셋이다. 하나라도 걸리면 종료 코드 3이고 부하를 걸지 않는다.** `round_snapshot.py`
  프리플라이트 · 캐시 조회 꺼짐(`lookup_enabled="false"`) · 부하 전 1건이 `ANSWERED`.
- **발생기와 대상이 한 호스트다.** 요약 머리에 경고가 박히고, 발생기 CPU와 컨테이너별 CPU를 같이
  남긴다 — 발생기가 먼저 포화하면 그 단계는 대상이 아니라 발생기를 잰 값이다.

| 산출물 (`_docs/reports/raw/`) | 무엇 |
| --- | --- |
| `<YYMMDD>-prelim-<회차키>.md` | 단계 표 넷 — 부하 결과 · 사유별 분류 · 측정 지점 최대값 · 컨테이너 CPU. `## 판정`은 비어서 나온다 |
| `<YYMMDD>-prelim-<회차키>-steps.json` | 위 표의 원자료 |
| `<YYMMDD>-prelim-<회차키>-{requests,samples,docker}.csv` | 요청 1건씩 · 1초 지표 표본 · 5초 컨테이너 표본 |
| `<YYMMDD>-{metrics-api,metrics-ai,config}-<회차키>*` | `round_snapshot.py`가 쓰는 부하 전·후 스냅샷 |

**비용.** **0원이다.** 로컬 `docker compose`이고 LLM · 임베딩이 스텁이다(가드가 확인한다).

**결과 리포트**: [`260924-preliminary-load.md`](../../_docs/reports/raw/260924-preliminary-load.md)

## `ngrinder/` — 부하 회차 시나리오 (#209)

스크립트는 nGrinder Controller 콘솔이 실행하므로 **여기서 돌리는 명령이 없다.** 올리는 법 ·
파라미터 · 스모크 · 결과 CSV 추출 절차는 [`ngrinder/README.md`](ngrinder/README.md)에 있다.

- **회차 사이에 스크립트를 고치지 않는다.** 대상 주소 · think time · 회차 키는 콘솔의 `param`
  필드로 받고, VUser · ramp-up · 지속시간은 콘솔 테스트 설정이다. 고쳐서 바꾸면 #36이 "같은
  스크립트를 다시 돌렸다"고 말할 수 없다([`load-test.md`](../../_docs/updatable/contracts/load-test.md) 10절).
- **저하 응답(`200` + `outcome=DEGRADED`)을 에러로 세지 않는다**(ADR-007). 스크립트가 본문의
  `outcome`을 읽어 사유별로 따로 집계한다.
- **비용 0원.** 회차의 LLM·임베딩이 스텁이라 유료 호출이 없다.

## `cache_query_pool.py` · `cache_effect.py` — 캐시 효과 회차 (#145)

회차 조건(질의 세트 · 요청 배정 · 회차 키 · 원본 이름 · 절차)의 정본은
[`contracts/load-test.md`](../../_docs/updatable/contracts/load-test.md) **12절**이다. 여기는 명령만 적는다.

```bash
PY=apps/ai/.venv/Scripts/python.exe

# 질의 세트 다시 만들기 — 입력이 바뀔 때만. 정제 코퍼스(data/refined/)와 로컬 모델이 필요하다. 0원
$PY scripts/measure/cache_query_pool.py

# 회차 하나
$PY scripts/measure/cache_effect.py warmup --target-url http://<앞단>/api/v1/recommendations
$PY scripts/measure/cache_effect.py capture --round-key cache-s50-vu75 --phase before [--mode deploy]
#   nGrinder recommendation-cache.groovy (ngrinder/README.md 8절)
$PY scripts/measure/cache_effect.py capture --round-key cache-s50-vu75 --phase after [--mode deploy]
$PY scripts/measure/cache_effect.py report --round-key cache-s50-vu75 --date <YYMMDD>     --duration-seconds <부하 시간> --outcome-csv <outcome CSV…> --latency-csv <latency CSV…>
```

- **배포 스택에서는 [`../ops/run-cache-round.ps1`](../ops/run-cache-round.ps1)이 위 순서를 회차마다 돈다**(#145) —
  회차 앞 캐시 초기화까지 한다. 여러 회차가 자정을 넘기면 파일 날짜가 갈리므로 `capture --date`로 `report`와
  같은 날짜를 넘긴다(스크립트가 한다).
- `capture`의 가드는 `round_snapshot.py`와 **방향이 반대다.** 임베딩이 `local`(또는 `-embstub` arm이면
  `stub`)이고 캐시가 켜져 있어야 통과한다. LLM 스텁만 같다. 틀리면 종료 코드 3.
- `warmup`은 원문이 전부 `ANSWERED`가 아니면 종료 코드 1이다 — 그 원문은 저장되지 않아 회차 내내 미스다.
- **비용 0원이다.** LLM이 스텁이고(가드가 확인한다) 지표만 받는다.
