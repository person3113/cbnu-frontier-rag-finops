# Kafka 전환 스모크 — 설정 한 줄로 배포가 Kafka로 뜨는가 (#287)

측정일 2026-10-05 · 근거 완료 조건: #36 1번 · #29 · `queue.md` 9절 · `K-7`의 전제

> **이 수치는 증빙이 아니다.** VUser 10 · 120초 · ramp-up 없음의 경로 확인이다.
> `K-1`~`K-3`에도 `K-7`에도 올리지 않는다. 확인하는 것은 **뜨는가**이지 **얼마나 빠른가**가 아니다.

## 결론

| 질문 | 답 |
| --- | --- |
| 설정 전환만으로 배포가 Kafka로 뜨는가 | **된다.** 바뀐 것은 `app_arm_knobs`의 `RECOMMENDATION_DISPATCH_IMPL=kafka`와 `-WithBroker`(Terraform `broker_instance_enabled`)뿐이다 |
| 애플리케이션 코드 diff | **0** — `git diff main -- apps` 비어 있다. 두 회차 모두 같은 이미지(`latest` = `aa05d70`)다. 이 PR이 바꾼 것은 회차 스크립트(`scripts/ops/run-queue-round.ps1`)뿐이다 |
| 프리플라이트 가드 | **전부 통과**(before · after 각 17 · 19줄, 아래) |
| 발생기 → 앞단 → 앱 → 브로커 → 앱 왕복 | **끝까지 돈다.** 부하 232건 + 가드 3건 = `accepted` 235 = `queue.process` 235 |
| `down` 한 번으로 자체 큐로 복귀 | **된다.** `stop-stack` 뒤 같은 스모크가 `impl=inmemory`로 통과(브로커 없음) |

## 확인 항목 대조

| 완료 조건 | 결과 | 원본 |
| --- | --- | --- |
| 가드 전부 통과 — 스텁 둘 · `tomcat.threads.config.max=200` · `pending=0` · Kafka 네 줄 | 통과. `__consumer_offsets` 있음 · 세 토픽 파티션 3 · 그룹 `recommendation-api` · `-reply` 모두 `Stable`, 멤버 3, 배정 3/3 · 가드 요청 3건으로 `process` +3 | 터미널 출력(아래 절차 4) · `261005-kafka-kafka-c-vu10-before.json` |
| `recommendation.queue.process` ≠ 0 | **235** (평균 1.11초 = 스텁 1,100ms) | `261005-metrics-api-kafka-c-vu10-after.txt` |
| reply 경로 · `correlationId` 짝 | `ANSWERED` 231 + 가드 3 = 234건이 짝이 맞아 돌아왔다. **`result.orphaned`는 1이 올랐다** — 아래 "해석 필요" | 같은 파일 · `261005-outcome-kafka-c-vu10.csv` |
| `config.info`가 `impl=kafka` · `capacity` · `dlq-capacity` 빈 라벨 | `impl="kafka",parallelism="3",retry="1",capacity="",dlq_capacity=""` | 같은 파일 |
| 컨슈머 랙 · 그룹 안정 | 부하 후 랙 `0` · `0`, 멤버 ID 부하 전후 동일(리밸런스 없음) | `261005-kafka-kafka-c-vu10-after.json` |
| 원복 뒤 같은 스모크가 `impl=inmemory`로 통과 | `impl="inmemory",capacity="10",dlq_capacity="100"`, 282건 전부 `ANSWERED`, `orphaned` 0 · `wait_timeout` 0, 브로커 `false` | `261005-*-inmemory-c-vu10-*` |
| 에러율 | 두 회차 모두 nGrinder 에러 0 | `261005-ngrinder-*-c-vu10.json` |

### 해석 필요 — `orphaned` 1건

완료 조건은 "`recommendation.result.orphaned`가 오르지 않는다"인데 **1이 올랐다.** 같은 회차에서
`WAIT_TIMEOUT`도 1건(`wait_timeout_total=1`)이고 `orphaned`는 그와 **1:1**이다.

- 시각: 시나리오 시작 직후 30초 버킷(`1791169950`). ramp-up 없이 10명이 동시에 들어가 3 파티션이 1.1초짜리를
  4라운드로 소화하면 마지막 요청이 대기 예산(5초) 근처에 닿는다.
- 의미: **`correlationId` 짝이 어긋난 것이 아니라**, 대기가 이미 `WAIT_TIMEOUT`으로 끝난 요청의 늦은 reply가
  나중에 도착해 짝을 못 찾은 것이다. 나머지 234건은 모두 짝이 맞았다.
- 판단: **경로는 뚫렸고 가드의 의도(조용한 실패 아님)는 충족**한다. 다만 조건을 글자 그대로 읽으면 미달이므로
  **"증가분 = `WAIT_TIMEOUT` 건수"로 읽는다**고 여기에 남긴다. 본 회차에서 `orphaned`가 `WAIT_TIMEOUT`보다
  크면 그때가 짝 불일치다.
- 자체 큐 스모크는 같은 조건에서 `WAIT_TIMEOUT` 0 · `rejected` 0이었다. 원인은 이 표본으로 알 수 없다.
  표본이 1건이라 **`K-7` 판정에 쓰지 않는다.** 본 회차가 같은 현상을 보일 때 볼 후보로만 남긴다.

## 확인 절차 — 본 측정 당일 그대로 따라 한다

전제: AWS 자격증명 · Session Manager 플러그인 · `apps/ai/.venv`. 모두 저장소 루트의 PowerShell에서.

1. **앞단** — `scripts\ops\start-stack.ps1 -EdgeOnly` (Spot 용량이 없으면 `-OnDemand`. 이번에는
   `ap-northeast-2d`에 `t4g.small` Spot이 없어 온디맨드로 갔다 — **이 회차는 `K-6` 근거가 아니다**)
2. **발생기** — `scripts\ops\start-loadgen.ps1`(앞단이 온디맨드면 `-OnDemand`) →
   `scripts\ops\loadgen-ui.ps1 -LocalPort 18081`(창을 살려 둔다) →
   `apps\ai\.venv\Scripts\python.exe scripts\measure\ngrinder_round.py --base http://localhost:18081 upload`
3. **Kafka 스모크** — 아래 한 줄이 앱 · AI · **브로커**를 `impl=kafka` 노브로 띄우고 코퍼스 적재 → 가드 → 부하 →
   원본 수신 → 7분 대기 → `after`까지 돈다:

   ```powershell
   scripts\ops\run-queue-round.ps1 -Arm c -Impl kafka -Smoke -NgrinderBase http://localhost:18081   # 온디맨드 앞단이면 -OnDemand 추가
   ```

4. **가드 출력을 읽는다** — `[OK]`가 아닌 줄이 있으면 부하 없이 멈춘다. 이번 출력의 Kafka 줄:

   ```
   [OK] kafka __consumer_offsets 토픽: 있다
   [OK] kafka 토픽 파티션 수 recommendation-command / -result / -dlq: 3 / 3 / 3
   [OK] kafka 컨슈머 그룹 recommendation-api: Stable, 멤버 3, 배정 3/3
   [OK] kafka 컨슈머 그룹 recommendation-api-reply: Stable, 멤버 3, 배정 3/3
   [OK] recommendation.queue.process{impl=kafka}: 가드 요청 3건, process +3
   ```

5. **끝난 뒤 `after` 원본에서** `queue_process_seconds_count`(≠0) · `result_orphaned_total`(`wait_timeout_total`과
   비교) · `dispatch_config_info`(`impl="kafka"` · `capacity=""`)를 본다.
6. **원복** — 발생기는 그대로 두고 `scripts\ops\stop-stack.ps1 -KeepEdge`(앞단이 온디맨드면 아래 "발견" 참고) →
   `scripts\ops\run-queue-round.ps1 -Arm c -Smoke -NgrinderBase ...`(`-Impl` 없음 · `-WithBroker` 안 붙음).
   토픽·오프셋은 인스턴스 루트 볼륨 위라 `stop-stack`(terminate)이 곧 `down -v`다 — **다음 회차는 항상 빈 브로커에서
   시작**한다(`queue.md` 10절 "파티션은 줄일 수 없다"가 배포에서 문제 되지 않는 이유).
7. **정리** — `stop-loadgen.ps1` → `stop-stack.ps1`. `aws ec2 describe-instances`로 살아 있는 인스턴스가 없는지 확인한다.

## 이번에 본 것

- **앱 인스턴스가 브로커를 `10.20.10.20:29092`(EXTERNAL)로 붙었다** — 손으로 맞춘 곳이 없다. `kafka:9092` 조용한 실패는
  재현되지 않았다. 가드가 두 실패를 나눠 판정한다: 토픽·배정 줄은 브로커 쪽, `process` 증가분 줄은 앱 → 브로커 경로다.
- **파티션 수 하나가 두 곳으로 갔다** — `dispatch_parallelism` 기본 3이 토픽 파티션 3과 컨슈머 멤버 3(요청·reply 각각)으로 나갔다.
- **브로커 메모리 예산** — 기동 직후 총 3,819 MB 중 여유 3,003 MB · Kafka 294 MB. OOM·브로커 재기동 없음. 부하 중 브로커 CPU
  평균 16~20%(최대 43%, 첫 5분 버킷).
- **앞단 CPU** — 부하 구간 평균 0.9% · 최대 1.6%. 앞단 포화는 없다(`ARCHITECTURE.md` 1절의 단일 장애점 우려는 이 규모에서 해당 없음).
- **앱 CPU** 평균 30~38%(2 vCPU) — Kafka 경로(컨슈머 6개 + 프로듀서)의 오버헤드가 있으나 본 부하의 값이 아니다.
- **기동 소요** — Terraform apply 25초 · 브로커 부팅 기록 87초 · 앱 배포 90초(`healthy 5/5`).

## 발견 (이 이슈 범위 밖 — 분리함)

- `stop-stack.ps1`에 `-OnDemand`가 없어서 `-KeepEdge`로 내리면 온디맨드 앞단이 Spot으로 교체되고 발생기도 정리된다
  (Spot 용량이 없었다면 앞단만 지워진 채 멈췄을 경로). 원본을 먼저 받아 손실은 없었다. → #412

## 비용

- LLM · 임베딩 지출 0원(스텁). 인스턴스: 앞단 온디맨드 약 45분 · 앱 · AI · 브로커 온디맨드 약 1시간 · 발생기 2대 두 번(약 1시간 +
  25분) · 자체 큐 회차 Spot 약 1시간. **합계 약 500~700원 추정**(실측은 월 비용 집계 `collect-aws-cost.ps1`, #152).
  온디맨드 구간은 Spot 단가가 아니라, 이슈의 "1,000원 미만" 가정 안인지는 집계로 확인한다.
