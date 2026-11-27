# 브로커 인스턴스 실기동 확인 (#197)

- 일시: **2026-09-15**
- 대상: `c7i-flex.large` Spot 1대 (Private Subnet · Kafka 단독)
- 기동 수단: `scripts\ops\start-stack.ps1 -WithBroker`
- arm: `RECOMMENDATION_DISPATCH_IMPL=kafka` · `LLM_PROVIDER=stub` · `EMBEDDING_BACKEND=stub`
  (실호출 0콜 · 0원)

이 문서는 측정 회차가 아니라 **배치가 실제로 서는지의 확인**이다. 부하 회차는 #36이다.

---

## 1. 무엇을 확인했나

| 완료 조건 (#197) | 결과 |
| --- | --- |
| Private Subnet · Public IP 없음 | `10.20.10.20` · `associate_public_ip_address = false` |
| Kafka 단독 | 컨테이너 2개(`kafka` · `kafka-init`). 앱 컨테이너는 `!reset`으로 지워진다 |
| 앱의 Spring이 브로커에 도달 | 아래 3절 — 추천 요청 `ANSWERED`, 브로커를 내리면 `QUEUE_SATURATED` |
| heap · `mem_limit`이 7절 표와 같다 | `-Xms1g -Xmx1g` · `mem_limit 1536m` (공통 compose 파일) |
| 메모리 실기동 확인 | 아래 2절 — `MemAvailable` **2,983 MB** (산정 2,048 MB) |
| 인스턴스를 늘리지 않았다 | 브로커 1대 · Spring 1대 그대로 |
| 온디맨드 기동·정지가 기존 경로로 | `start-stack.ps1 -WithBroker` / `stop-stack.ps1` |
| `destroy` 후 잔존 없음 | 아래 4절 |

## 2. 기동과 메모리

부팅 기록(`s3://<상태 버킷>/boot/<인스턴스 ID>.json`)의 값이다. **이 인스턴스에는 SSH도 SSM
세션도 없어 이 기록이 유일한 관측 경로다.**

| 항목 | 값 |
| --- | --- |
| `deployStatus` | `ok` |
| `brokerHealth` | `healthy` |
| `topicStatus` / `partitions` | `ok` / **3** (요청 · reply · DLQ 세 토픽) |
| `advertisedListener` | `10.20.10.20:29092` |
| `deploySeconds` | **81초** (NAT 대기 10초 포함) |
| `memTotalMb` | **3,819 MB** |
| `memAvailableMb` | **2,983 MB** |
| `kafkaMemMb` | **299.4 MB** (컨테이너 상한 1,536 MB의 19%) |

- **실제 메모리는 4 GiB가 아니라 3,819 MB다.** 펌웨어·커널 예약분이 빠진 값이고, 7절 예산 표를
  이 총량 위에서 읽어야 한다.
- **페이지 캐시로 남은 몫이 산정보다 935 MB 크다.** `ARCHITECTURE.md` 7절 브로커 표는 2.0 GiB
  (2,048 MB)를 비워 두라고 잡았고 실측이 2,983 MB다. **ADR-010의 남은 위험("Kafka가 4 GiB에서
  경합") 중 배치로 덜 수 있는 몫은 닫혔다** — 회차 중의 값은 #119·#36이 따로 기록한다.
- **`Cached`가 아니라 `MemAvailable`로 읽는다.** 페이지 캐시는 로그 세그먼트를 실제로 읽고 쓸 때
  채워지므로, 기동 직후에 물어야 할 것은 "지금 얼마나 쓰고 있나"가 아니라 **"쓸 수 있게 얼마가
  남아 있나"**다.
- Kafka 상주 299.4 MB는 로컬 실측(#191, 298 MiB)과 사실상 같다. **heap 1 GiB를 잡아 두고도
  상주가 그 3분의 1인 것은 정상이다** — `-Xms1g`는 커밋이 아니라 예약이고, 실제 터치된
  페이지만 RSS로 잡힌다.

## 3. 도달 확인 — 앱 인스턴스 → 브로커

앞단 Public IP를 지나는 추천 요청 하나를 두 번 보냈다. 요청은 같고 **브로커의 유무만 다르다.**

| 브로커 | 응답 | 소요 |
| --- | --- | --- |
| 떠 있음 | `outcome=ANSWERED` · `degradedReason=null` · items 5건 | 1.53초 |
| 내림 (`broker_instance_enabled=false`) | `outcome=DEGRADED` · `degradedReason=QUEUE_SATURATED` | 0.53초 |

**이 차이가 "Spring이 정말로 인스턴스 경계를 넘어 발행한다"의 증거다.** `impl=kafka`로 뜬 앱이
브로커 없이도 `ANSWERED`를 돌려줬다면 실제로는 1차 큐로 돌고 있었다는 뜻이 된다.

- 저하 사유가 `WAIT_TIMEOUT`이 아니라 `QUEUE_SATURATED`인 것은 **발행이 `max-block` 500 ms를
  넘겨 거부된 것**이다(`contracts/queue.md` 4절 · 6절). 브로커가 없으면 프로듀서가 메타데이터를
  못 받아 그 자리에서 막히고, 대기 예산을 다 쓰기 전에 백프레셔로 접힌다 — #196이 로컬에서
  본 것과 같은 경로다.
- **`advertised.listeners`가 이 확인의 핵심이다.** 브로커의 EXTERNAL 리스너를
  `10.20.10.20:29092`로 광고하지 않으면(기본값 `localhost`) 앱은 자기 자신에게 붙으려 하고,
  **증상은 위의 두 번째 행과 똑같다** — 그래서 "브로커가 떠 있을 때 `ANSWERED`"가 함께
  확인돼야 의미가 있다.

## 4. 내린 뒤 잔존 확인

`scripts\ops\stop-stack.ps1` 한 번으로 세 인스턴스가 모두 사라졌다.

| 확인 | 결과 |
| --- | --- |
| `describe-instances` (pending·running·stopping·stopped) | 없음 |
| `describe-volumes` | **없음** (루트 EBS는 `delete_on_termination`) |
| `describe-network-interfaces` | 없음 |
| `describe-addresses` (EIP) | 없음 |
| 보안그룹 | 프로젝트 것은 `edge` · `app` 둘뿐 — **브로커용 SG를 새로 만들지 않았다** |

- 브로커는 **앱과 같은 SG**를 쓴다. 앱 → 브로커 방향은 `network.tf`의 `app_self` 규칙이 이미
  열어 놨다.
- **남은 것은 무과금 망과 예산·상태 버킷뿐이다.** Kafka 로그 세그먼트 볼륨은 컨테이너 볼륨이라
  인스턴스와 함께 사라진다 — 보존 대상이 아니다(`ARCHITECTURE.md` 9절).

## 5. 비용

| 항목 | 단가 | 이번 확인 |
| --- | --- | --- |
| 브로커 `c7i-flex.large` Spot | $0.0109/시 | 약 40분 → 약 6원 |
| 앱 `m7i-flex.large` Spot | $0.0316/시 | 약 40분 |
| 앞단 `t4g.small` Spot + IPv4 | $0.0058 + $0.005/시 | 약 40분 |
| **합계(추정)** | | **약 45원** |

**브로커는 추가 비용 항목이 아니다.** ADR-003의 11월 구성이 이미 앱 1대 + 브로커 1대이고,
ADR-023이 타입을 바꾸면서 브로커 단가가 $0.0169 → $0.0109/시로 내려갔다. 실제 청구액은 월말에
`scripts\ops\collect-aws-cost.ps1`로 확정한다(`_docs/admin/제출-체크리스트.md`).

## 6. 남은 것

- **Spring의 `recommendation.dispatch.config.info`를 배포에서 읽을 경로가 없다.** 앞단 Nginx가
  `/actuator`를 404로 막으므로(#187, 의도된 구성) "무엇으로 떴는지"를 지표로 확인하는 절차가
  배포에서는 성립하지 않는다. 이번에는 SSM 값과 위 3절의 차이로 대신했다. 회차 스냅샷이 그
  지표를 읽어야 하므로 **#210에서 수단을 정한다.**
- 브로커 회수 시 재기동 절차는 #22의 중단 대응을 쓴다. 이번 확인에서 Spot 회수는 없었다.
