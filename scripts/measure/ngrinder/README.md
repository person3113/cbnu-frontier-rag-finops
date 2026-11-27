# nGrinder 시나리오 — 부하 회차 실행 절차 (#209)

부하 회차가 쓰는 **시나리오 스크립트와 실행 절차**다. 회차 조건(VUser · arm · 집계 구간 · 원본
이름)의 정본은 [`_docs/updatable/contracts/load-test.md`](../../../_docs/updatable/contracts/load-test.md)이고,
여기는 **그 값을 어디에 넣어 돌리나**만 적는다.

| 파일 | 무엇 |
| --- | --- |
| `recommendation-load.groovy` | nGrinder 시나리오. 추천 엔드포인트 하나만 때린다 |
| `recommendation-cache.groovy` | **캐시 효과 회차(#145)** 시나리오. 8절 |
| `parse-check.groovy` | 로컬 문법 · 응답 분류 확인. 회차에는 실려 가지 않는다 |
| [`../queries/load-queries.txt`](../queries/load-queries.txt) | 고정 질의 세트 100개. 회차의 입력이다 |

> **이 스크립트는 회차 사이에 고치지 않는다.** 1차(#35)와 2차(#36)가 같은 스크립트를 같은 질의
> 세트로 돌았다는 것이 `K-7`의 성립 조건이다(계약 10절). 바꿔야 할 값이 생기면 **계약을 먼저
> 고치고** 파라미터로 받는다.

---

## 1. 무엇을 올리나

콘솔은 SSM 포트 포워딩으로만 열린다 — `scripts\ops\loadgen-ui.ps1`
([`scripts/ops/README.md`](../../ops/README.md)). 초기 계정은 `admin`/`admin`이다.

> **콘솔을 열지 않고 도는 길이 기본이다**(#211) — [`../ngrinder_round.py`](../ngrinder_round.py)가
> 업로드 · 테스트 생성 · 대기 · 원본 수신을 Controller 웹 API로 하고, arm 하나를 기동부터 부하 후
> 스냅샷까지 도는 것은 [`scripts/ops/run-queue-round.ps1`](../../ops/run-queue-round.ps1)이다.
> 아래 콘솔 절차는 그 스크립트가 대신하는 단계의 설명이다.

1. **Script** 메뉴에서 `recommendation-load.groovy`를 업로드한다.
2. **스크립트 옆 `resources/` 폴더에 `load-queries.txt`를 올린다.** nGrinder는 스크립트와 그 옆의
   `lib/` · `resources/`만 에이전트로 배포한다 — 같은 폴더 루트에 두면 콘솔에는 보여도 에이전트에는
   가지 않아 `@BeforeProcess`에서 멈춘다(#211 스모크 실측). 스크립트는 `./resources/load-queries.txt`를
   찾고, **못 찾으면 시작하지 않는다.** 파일이 없는 채로 도는 회차는 입력이 다른 회차다.
3. 기동 로그의 `RUN_PARAM ... sha256=` 줄을 **회차 원본에 옮겨 적는다**(계약 5절 "무결성").
   저장소의 파일과 해시가 다르면 올린 파일이 다른 것이다.
   **본 회차 로그에서는 이 줄이 대개 잘려 있다** — 워커 로그가 약 900KB에서 돌려 쓰여 마지막 조각만
   온다. 그래서 같은 스크립트 리비전으로 돈 **스모크의 `RUN_PARAM`**과 로컬 해시를 남긴다
   (`ngrinder_round.py fetch`가 `<YYMMDD>-runparam-<회차키>.txt`에 적는다).

### 첫 실행에서 드러난 것 (#211)

| 증상 | 원인 | 조치 |
| --- | --- | --- |
| 요청마다 `Cannot use intdiv() on ... BigDecimal` | Groovy의 `/`는 long끼리도 BigDecimal을 낸다 | `Math.floorDiv`로 바꿨다. 로컬 문법 확인(6절)은 `count()`를 돌리지 않아 못 잡았다 |
| `param`이 버려지고 기본값(127.0.0.1)으로 돈다 | nGrinder는 `param`을 워커 JVM의 시스템 프로퍼티 `param`으로 넘긴다 | `System.getProperty('param')`을 먼저 본다 |
| ramp-up 60초 만에 VUser 1,000 | **스레드 ramp-up 값은 프로세스당이다** | 드라이버가 합계(100)를 프로세스 수(10)로 나눠 넣는다 |
| `OUTCOME_CSV`가 VUser 100명분만 온다 | 에이전트 기본값이 프로세스 0의 로그만 보낸다 | 발생기 compose에 `-Dagent.all_logs=true` |

**스크립트 수정은 1차 본 측정 원본보다 먼저다.** 고친 뒤의 리비전으로 arm A~D가 돌았으므로, #36이
같은 파일로 돌면 계약 10절의 입력 동일성은 그대로 성립한다.

### 응답이 긴 회차에서 분류 원본이 빠진다 (#428)

| 증상 | 원인 | 조치 |
| --- | --- | --- |
| `kafka-c-vu1000`(#288)에서 프로세스 0~3번 로그에 `OUTCOME_CSV` · `LATENCY_CSV`가 없다 (전체의 61%만 왔다) | 지속시간이 끝나면 Controller가 stop을 약 5초 안에 세 번 보내고 워커를 내린다. 응답이 5~6초인 회차는 스레드가 늦게 끝나 **`@AfterProcess`가 로그를 찍기 전에 프로세스가 죽는다.** 1차 arm C는 응답이 약 50ms라 드러나지 않았다 | 데몬 스레드가 **버킷이 닫힐 때마다(30초) 누적 스냅샷**을 `CSV_SNAPSHOT_BEGIN <n>` ~ `CSV_SNAPSHOT_END <n>`으로 감싸 찍는다. `@AfterProcess`도 같은 모양(`final`)으로 찍는다. 받는 쪽은 **프로세스 로그마다 끝 표시까지 찍힌 마지막 스냅샷 하나만** 쓴다(`ngrinder_round.py fetch`) |

- **부하 패턴은 그대로다.** 스냅샷은 VUser 스레드가 아니라 별도 스레드가 찍어 요청 · think time
  수열에 손대지 않는다. 바뀐 것은 로그 출력뿐이고, 그래서 스크립트 해시만 1차와 다르다(계약 10절).
- 프로세스가 죽으면 **마지막 스냅샷 이후 최대 30초(버킷 하나)** 가 빠진다. 지속시간 끝의 버킷이라
  집계 구간 경계에서 버킷 하나만큼 덜 센다 — 사유별 건수의 정본은 여전히 서버 카운터다.
- 워커 로그는 회전돼 마지막 약 180KB만 온다(#288에서 약 1분 45초 분량). 스냅샷 간격(30초)이 그보다
  짧아서 마지막 온전한 스냅샷은 남는다.
- **로컬 재현(2026-10-07):** 로컬 Controller · Agent(3.5.8) · 고정 지연 스텁 대상, VUser 1,000
  (10 × 100) · 150초 · ramp-up 없음.

  | 스크립트 | 스텁 응답 | 분류 원본이 온 프로세스 | 분류 합계 / nGrinder 건수 |
  | --- | --- | --- | --- |
  | 고치기 전 | 5.5초 | 10 / 10 | 16,483 / 15,225 |
  | 고치기 전 | **12초** | **0 / 10** | **0** / 8,240 |
  | 고친 뒤 | **12초** | **10 / 10** (`final` 덤프는 잘리고 주기 스냅샷이 남음) | 8,928 / 8,092 |
  | 고친 뒤 | 5.5초 | 10 / 10 (`final`까지) | 16,419 / 15,057 |

  로컬은 CPU가 넉넉해 5.5초로는 경합이 안 났고, 응답을 종료 유예(약 5초)보다 길게 해서 확정적으로
  만들었다. 분류 합계가 nGrinder 건수보다 약 8% 많은 것은 고치기 전에도 같다 — 종료 직전에 끝난
  요청을 nGrinder 집계가 넣지 않는 것으로 보이고, 확인은 하지 않았다.
- **캐시 시나리오(`recommendation-cache.groovy`)도 같은 방식으로 고쳤다(#431).** 같은 재현 조건
  (스텁 응답 12초, `cache-s50-vu1000-embstub` · `recyclePool=true`, 2026-10-07):

  | 스크립트 | 분류 원본이 온 프로세스 | 분류 합계 / nGrinder 건수 |
  | --- | --- | --- |
  | 고치기 전 | **0 / 10** | **0** / 8,000 |
  | 고친 뒤 | **10 / 10** (`final`까지 온 것 5개) | 9,000 / 8,004 — `l0` 2,800 · `l1` 1,700 · `miss` 4,500 |

  `fetch --scenario cache`로 받은 원본을 `cache_effect.py`의 합산 함수가 그대로 읽었다.
  재현할 때 에이전트도 `-Dagent.all_logs=true`로 띄운다 — 빠뜨리면 프로세스 0의 로그만 온다(5절).

### 고TPS 장시간 회차의 초별 전수 로그 회전 (#466)

`recommendation-load.groovy`의 `EXACT_CSV`는 누적 초별 집계다. 이를 30초마다 모두 출력하면
870초·325 TPS 회차에서 워커 로그가 약 1MB 한도를 넘어 앞부분이 잘렸다. 초별 전수 덤프는
**워커 시작 후 단조 시계로 810초 이후의 주기 덤프와 `@AfterProcess`의 `final`에만** 남긴다.
`OUTCOME_CSV`·`LATENCY_CSV`의 30초 누적 덤프와 수집 형식은 유지한다.

- 짧은 회차도 `final`에는 전수를 남긴다. 810초 전 강제 종료에는 초별 원본이 없으며,
  `final`이 없으면 늦은 주기 덤프가 있어도 `coverage=sample`이다(계약 9절).
- 로컬 `parse-check.groovy`는 870초·325 TPS/10프로세스를 대기 없이 재생해 실제 덤프 함수의
  **워커 1개 로그가 1,000,000바이트 미만인지**, 810초 경계·종료 전수 행 보존을 확인한다.
  응답 분류·지연 분포가 다른 모든 회차의 로그 크기를 보증하는 것은 아니다.
- #459·#460을 마친 뒤 **새 manifest부터 적용한다.** 기존 manifest의 `scriptSha256`이나
  원본을 덮어쓰지 않는다. 다음 실행 전에 스크립트를 다시 업로드하고 새 해시를 기록한다.

## 2. 파라미터 — 콘솔 `param` 필드

회차마다 바뀌는 값은 전부 여기로 들어간다. 형식은 `key=value,key=value`다.

```
targetUrl=http://<edge_public_ip>/api/v1/recommendations,thinkTimeMs=3000,runKey=inmemory-c-vu1000,parallelism=3
```

| 키 | 기본값 | 뜻 |
| --- | --- | --- |
| `targetUrl` | `http://127.0.0.1/api/v1/recommendations` | **앞단(Nginx) 주소.** 온디맨드 기동마다 바뀌므로(`terraform output edge_public_ip`, ADR-021) 스크립트에 박지 않는다 |
| `thinkTimeMs` | `3000` | think time **평균**. 계약 4절의 3초가 요청률 산식(`1000 / (3 + R)`)의 전제다 |
| `thinkJitterMs` | `500` | think time 분산의 반폭 — `[평균−반폭, 평균+반폭]` 균등, **난수가 아니라 결정적 수열**(계약 4절 식). 첫 요청 전 `[0, 평균)` 흩기도 같이 한다(#342) |
| `queryFile` | `load-queries.txt` | 질의 세트 파일 이름 |
| `runKey` | `unset` | 회차 키(`<impl>-<arm>-vu<N>[-p<parallelism>]`, 계약 8절). 결과 파일 이름과 로그에 들어간다 |
| `parallelism` | `unset` | 기록용이다. **앱 쪽 설정이고 스크립트가 바꾸지 않는다** — 원본에 회차 조건을 같이 남기려고 받는다 |
| `bucketSeconds` | `30` | `outcome` 집계 버킷 크기. 집계 구간(8분)을 뒤에서 잘라내는 단위다 |
| `outDir` | `.` | 에이전트에 떨어질 `outcome-*.csv` 위치 |

**VUser 수 · ramp-up · 지속시간은 `param`이 아니라 콘솔의 테스트 설정이다.**

| 콘솔 항목 | 1차 본 측정 값 (계약 4절) |
| --- | --- |
| Vuser | **1,000** |
| Duration | **14분 30초** (ramp-up 4분 30초 + steady 10분) |
| Ramp-Up | **사용**, 합계 초기 `100` · 증가 `100` · Interval `30,000` ms. **콘솔 값은 프로세스당이다** — 10프로세스 × 100스레드면 Initial `10` · Step `10`을 넣는다(#211) |
| Target Host | 앞단 IP (`targetUrl`과 같은 호스트) |

## 3. 스크립트가 세는 것 — 저하는 에러가 아니다

| 응답 | nGrinder 성공/실패 | 스크립트 분류 라벨 |
| --- | --- | --- |
| `200` + `outcome=ANSWERED` | 성공 | `ANSWERED` |
| `200` + `outcome=NO_EVIDENCE` | 성공 | `NO_EVIDENCE` |
| `200` + `outcome=DEGRADED` | **성공** | `DEGRADED:<사유>` — `QUEUE_SATURATED` · `WAIT_TIMEOUT` · `AI_PATH_FAILED` |
| `4xx` · `5xx` | 실패 | `HTTP_<코드>` |
| 연결 실패 · 읽기 타임아웃 | 실패 | `TRANSPORT_ERROR` |
| `200`인데 `outcome`을 못 읽음 | 성공 | `UNPARSED` — **0이 아니면 그 회차는 의심한다** |

저하를 실패로 세면 **장애 격리가 동작한 사실이 `K-1`(에러율 <1%)에서 실패로 뒤집힌다**
(ADR-007, 계약 9절). 그래서 HTTP 코드와 본문 `outcome`을 따로 센다.

## 4. 스모크 — 본 측정 전에 경로가 뚫렸는지만 본다

**이 수치는 증빙이 아니다.** 발생기 → 앞단 → 앱 왕복이 되는지만 확인한다.

1. 앞단·앱 스택을 띄운다 (`scripts\ops\start-stack.ps1`), 발생기를 띄운다 (`scripts\ops\start-loadgen.ps1`).
2. 콘솔에서 **Vuser 10 · Duration 2분 · ramp-up 없음**으로 같은 스크립트를 돌린다.
   `param`의 `runKey`는 `smoke-<날짜>`로 둔다 — 본 회차 파일과 섞이지 않게.
3. 확인할 것:
   - 에러율이 0이고 `ANSWERED` 또는 `NO_EVIDENCE`가 찍히는가 (`UNPARSED`가 0인가)
   - `RUN_PARAM` 줄의 `sha256`이 저장소 파일과 같은가
   - **앞단 CPU.** 앞단이 먼저 포화하면 그 회차는 큐가 아니라 프록시를 잰 값이다
     (`ARCHITECTURE.md` 1절) — `scripts\ops\loadgen-vitals.ps1`과 CloudWatch로 본다
4. 끝나면 발생기를 내린다 (`scripts\ops\stop-loadgen.ps1`). **결과는 내리기 전에 받는다** —
   정지가 terminate라 콘솔 안의 결과가 함께 사라진다.

## 5. 결과 추출 — 원본 이름은 계약 8절이다

**부하 결과 CSV**

1. 테스트 상세 페이지 → **Report** → `Download CSV`
2. 받은 파일을 계약 8절 이름으로 바꿔 `_docs/reports/raw/`에 넣는다

   ```
   _docs/reports/raw/<YYMMDD>-queue-<회차키>.csv
   예) 261101-queue-inmemory-c-vu1000.csv
   ```

3. 같은 페이지의 **목표 TPS · 달성 TPS · 평균 · p50 · p95 · p99 · 에러율**을 회차 기록에
   같이 옮긴다(계약 7절 "부하 결과"). 집계 구간(실행 6분 30초~14분 30초)을 잘라 내는 것은
   판정(#212)의 몫이고, 여기서는 **원본을 통째로** 남긴다.

**`outcome` 분포**

- `ngrinder_round.py fetch`가 프로세스 로그를 받아 `<YYMMDD>-outcome-<회차키>.csv`로 떼어 낸다.
- **로그를 `grep`으로 통째로 걸러 내지 않는다**(#428 이후 리비전). 스냅샷이 누적이라 버킷마다 같은
  요청이 다시 찍혀 있다 — 프로세스 로그마다 `CSV_SNAPSHOT_END`까지 찍힌 **마지막 스냅샷 하나만**
  써야 한다. 손으로 할 때도 `ngrinder_round.py`의 `last_csv_snapshot`을 쓴다.

- 같은 내용이 에이전트의 `outcome-<runKey>-a<agent>-p<process>.csv`로도 떨어지지만,
  **로그가 정본이다** — 발생기 인스턴스는 회차가 끝나면 terminate라 파일이 함께 사라진다.
- 컬럼은 `bucket_epoch_sec,label,count`다. 프로세스마다 파일이 하나씩 나오고 **버킷 키가 절대
  시각**이라 그냥 합산하면 된다.
- 에이전트가 **모든 프로세스의 로그를 보내야 한다**(`-Dagent.all_logs=true`, 발생기 compose). 기본값이면
  프로세스 0의 로그만 와서 VUser 10분의 1만 센다(#211).

**지연 분포 — p50 · p95 · p99 (#211)**

- nGrinder 집계에는 평균 · 표준편차뿐이라 **백분위는 스크립트가 `LATENCY_CSV`로 낸다.** 컬럼은
  `bucket_epoch_sec,label,le_ms,count` — 30초 버킷 × 분류 라벨 × 지연 상한(ms)이다. 집계 구간만
  골라 합산한 뒤 누적 분포에서 백분위를 읽는다(칸 경계 해상도).
- 발생기 쪽 왕복이라 **Tomcat accept 대기까지 들어간다.** 서버 지표(`http.server.requests`)는 그 대기를
  못 본다 — arm A의 지연이 쌓이는 자리가 거기다.
- `ngrinder_round.py fetch`가 `<YYMMDD>-latency-<회차키>.csv`로 떼어 낸다.

## 6. 손대기 전에 — 로컬 확인

nGrinder 런타임 없이 **문법과 응답 분류**만 확인한다. Gradle이 받아 둔 Groovy를 쓴다.

```bash
GJ=$(ls ~/.gradle/wrapper/dists/gradle-*-bin/*/gradle-*/lib/groovy-4*.jar | head -1)
java -cp "$GJ" groovy.ui.GroovyMain scripts/measure/ngrinder/parse-check.groovy \
  scripts/measure/ngrinder/recommendation-load.groovy
```

계약 5절·9절의 응답 모양(정상 · 근거 없음 · 저하 3종 · 오류 본문 · 빈 본문)으로 돌려
`ALL OK`가 나와야 한다. think time 수열이 `preliminary_load.py`와 같은 값을 내는지도 같이 본다(#342). **왕복 동작까지 확인하는 것은 4절의 스모크다.**

## 7. 비용

**0원이다.** 스크립트 작성과 스모크뿐이고, 스모크는 발생기 인스턴스 기동 시간 안에 들어간다
(그 시간은 #208의 예산에 이미 잡혀 있다). 회차의 LLM·임베딩은 **스텁**이라 유료 호출이 없다
(계약 3절, ADR-004 · ADR-013).

### 정확한 평균 수집 (#450, 큐 시나리오)

`fetch`는 `<날짜>-exact-<회차키>.json`을 추가로 보존하고 `summarize`는 `exact` 필드를 출력한다.
완료 epoch 초별 건수·나노초 지연 합을 써서 기존 480초 경계에 맞추며, 정상 응답 0건은
평균 `null`이다. `coverage=census`일 때만 `k3_below_2000ms`로 목표와 비교한다.
프로세스 누락·잘린 final·Controller 건수 차이는 `problems`에 남고 표본으로 표시된다.
Controller와 발생기의 종료 집계 차이도 전수 주장을 막는다. 서버 건수로 메우지 않는다.
로그 회전으로 덤프가 통째로 사라진 경우도 예상 프로세스 대조에서 검출한다.
기존 30초 `outcome`·`latency` 출력과 과거 회차는 그대로 표본 자료다.
자세한 스키마와 수집 버전 경계는 측정 계약 9절을 따른다.

## 8. 캐시 효과 회차 — `recommendation-cache.groovy` (#145)

**큐 회차 스크립트와 다른 파일이다.** 회차 조건의 정본은 계약 12절이고, 여기는 넣는 값만 적는다.

> **배포 스택에서는 콘솔 대신 [`../../ops/run-cache-round.ps1`](../../ops/run-cache-round.ps1)이 아래를
> 전부 돈다**(#145) — `ngrinder_round.py upload|run|fetch --scenario cache`가 두 질의 파일을 `resources/`에
> 올리고, `param`을 채우고(`vusersTotal` = VUser), ramp-up을 끈다.

1. 스크립트와 **`cache-similar.tsv` · `cache-unique-pool.txt`를 같은 폴더에** 올린다. 못 찾으면 시작하지 않는다.
2. 부하 전에 `cache_effect.py warmup` · `capture --phase before`를 먼저 돈다
   ([`../README.md`](../README.md)).
3. `param` 예:

   ```
   targetUrl=http://<edge_public_ip>/api/v1/recommendations,similarPct=50,vusersTotal=75,runKey=cache-s50-vu75
   ```

| 키 | 기본값 | 뜻 |
| --- | --- | --- |
| `similarPct` | **필수** | `0` · `25` · `50` · `75`. 다른 값이면 시작하지 않는다 |
| `vusersTotal` | **필수** | **콘솔의 Vuser와 같은 값.** 고유 풀을 이 간격으로 나눠 쓴다. 작게 주면 시작하지 않는다 |
| `poolOffset` | `0` | 풀의 시작 위치. 회차 사이에 캐시를 못 비웠으면 앞 회차가 쓴 범위를 건너뛴다 |
| `recyclePool` | `false` | 풀이 바닥나면 바퀴 번호를 붙여 다시 쓴다. **`-embstub` 회차 키에서만 허용** |
| `runKey` | `unset` | `cache-s<p>-vu<N>[-embstub]` |
| `thinkTimeMs` · `thinkJitterMs` · `bucketSeconds` · `outDir` · `targetUrl` | 2절과 같다 | think time은 부하 스크립트와 같은 결정적 수열 · 첫 요청 흩기다(#342). **고정 3초였던 동안은 VUser가 같은 박자로 몰려 조회 격벽이 파도 앞에서만 넘쳤다** — 그 회차는 버렸다(#145) |

- **Ramp-up은 쓰지 않는다.** 부하 수준이 곧 축이라 한 회차 안에서 VUser가 움직이면 히트율이 어느
  수준의 값인지 갈리지 않는다. 부하 수준마다 회차를 따로 돈다.
- 회차가 끝나면 `ngrinder_round.py fetch --scenario cache`로 로그에서 두 종류 줄을 떼어 낸다
  (`run-cache-round.ps1`이 부른다).
  **`grep`으로 태그 줄을 전부 떼면 안 된다** — #431부터 이 스크립트도 버킷마다 누적 스냅샷을
  `CSV_SNAPSHOT_BEGIN` ~ `CSV_SNAPSHOT_END`로 찍어, 같은 요청이 스냅샷 수만큼 다시 세진다.
  `fetch`가 프로세스 로그마다 마지막 온전한 스냅샷 하나만 고른다(5절 · 1절 #428).
  프로세스마다 머리글이 한 줄씩 섞여 있어도 `report`가 건너뛴다. 합산은 `report`가 한다.
- `POOL_EXHAUSTED`가 찍혔으면 그 회차 뒷부분은 비율이 설계와 다르다 — 지속시간을 계약 12절의 식으로 줄인다.
