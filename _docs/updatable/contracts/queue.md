# 큐 계약 — `RecommendationDispatcher`

- 근거: [ADR-011](../../decisions/ADR-011-servlet-async-thread-release.md) (#64) ·
  [ADR-010](../../decisions/ADR-010-queue-broker-kafka-revised.md) (#30) ·
  [ADR-007](../../decisions/ADR-007-degraded-response.md) (#14)
- 기준 `spec-version`: `v0.15-edge-entrypoint`
- 구현: #27(자체 큐) · #29(Kafka — 발행은 #192, 소비는 #193) · #35(측정) ·
  #203(서킷 브레이커 — 11절)
- **회차 조건**(시나리오 · arm · 부하 프로파일 · 원본 이름)은 [`load-test.md`](load-test.md)에 있다.
  이 문서는 **키와 이름**을 정하고, 저쪽은 **회차마다 그 키에 넣는 값**을 정한다.

> **이 문서가 #27보다 먼저 있는 이유가 `K-7`이다.** 두 구현이 같은 인터페이스를 구현해야 비교가
> 공정한데, #27이 먼저 나가면 #29가 **첫 번째 구현의 코드에** 맞춰지고 그 시점엔 이미 비교가
> 기울어 있다. 그래서 필드·설정 키·메트릭 이름을 코드가 아니라 **여기서** 정한다.
>
> 구현 중 계약이 부족한 것으로 드러나면 **계약을 먼저 고치고 구현을 맞춘다.** 반대로 하면
> 위 문장이 무의미해진다.

---

## 1. 인터페이스

```java
public interface RecommendationDispatcher {
    CompletableFuture<RecommendationResult> dispatch(RecommendationCommand command);
}
```

- **서블릿 타입을 모른다.** `DeferredResult`로의 변환은 Controller 한 곳에서만 한다
  ([ADR-011](../../decisions/ADR-011-servlet-async-thread-release.md), 8절).
- **`CompletionStage`가 아니라 `CompletableFuture`다.** 결과 수신 지점(자체 큐 워커 · Kafka reply
  컨슈머)이 레지스트리에서 꺼낸 객체를 직접 `complete()`해야 한다.
- **호출 순서는 고정이다** — ① correlation ID 생성 → ② 대기 레지스트리 등록 → ③ `dispatch(...)`.
  발행이 먼저면 아주 빨리 처리된 결과가 도착했을 때 대기 객체가 없어 결과를 잃는다.
  자체 큐는 같은 JVM이라 이 창이 특히 좁다.
- **캐시 히트는 `dispatch(...)`를 호출하지 않는다.** 시맨틱 캐시 조회가 큐 앞이라
  히트한 요청은 큐를 지나가지 않는다([`ARCHITECTURE.md` 5절](../ARCHITECTURE.md), ADR-012).

## 2. `RecommendationCommand`

| 필드 | 타입 | 의미 |
| --- | --- | --- |
| `correlationId` | `String` (UUID v4) | 요청-응답 짝짓기. 대기 레지스트리의 키이고 Kafka reply 헤더에 그대로 실린다 |
| `query` | `String` | 사용자 질문 한 문장(`S-01`). **정규화 이전의 원문**이다 — 정규화는 AI 서버 책임이다([`embedding.md`](embedding.md) 3절) |
| `enqueuedAt` | `Instant` | 발행 시각. 7절 `recommendation.queue.wait`의 기준점 |
| `expiresAt` | `Instant` | **만료 시각.** 컨슈머는 수신 시점에 이미 지났으면 **LLM을 호출하지 않고** 작업을 버린다 |

- **`expiresAt`을 발행자가 실어 보낸다.** 컨슈머가 `enqueuedAt + 제한 시간`을 스스로 계산하게 두면
  설정이 어긋났을 때 두 구현의 만료 판정이 갈린다. 값 하나를 메시지에 담아 두면 그 여지가 없다.
- **이 필드가 `S-04`와 `K-5`가 같은 방향을 가리키는 지점이다.** 대기 시간을 넘긴 요청은 이미 응답이
  나갔으므로, 아무도 받지 않을 응답에 유료 호출을 쓰지 않는다.
- **제한 시간 값은 6절의 `wait-timeout`이다** — `5초` 확정(#212). 필드의 의미만 여기서 고정한다.
- **사용자 식별자 · 대화 이력 · 프로필을 넣지 않는다.** `S-06`이 캐시의 성립 조건이고,
  넣는 순간 캐시 키가 갈라져 `K-5`·`K-7`이 같이 깨진다.
- 질문 길이 상한 같은 방어값은 계약의 이 자리가 아니라 **HTTP 계약**에 있다 —
  [`recommend-api.md`](recommend-api.md) 4절(150자, #85).

## 3. `RecommendationResult`

| 필드 | 타입 | 의미 |
| --- | --- | --- |
| `correlationId` | `String` | Command와 같은 값. 레지스트리 조회 키 |
| `outcome` | `Outcome` | `ANSWERED` · `NO_EVIDENCE` · `DEGRADED` |
| `answer` | `String?` | **`ANSWERED`에서만 non-null.** 400토큰 상한(`S-01`) |
| `items` | `List<Item>` | 근거 항목. 최대 5건(`S-01`). `NO_EVIDENCE`면 빈 목록 |
| `degradedReason` | `DegradedReason?` | **`DEGRADED`에서만 non-null.** 4절 |

- `Item`의 필드 구성은 AI 서버 응답을 그대로 싣는 것이라 **[`recommend-api.md`](recommend-api.md) 6절**
  에 있다(#85). 여기서 정하지 않는다.
- **`answer`와 `items`를 따로 다루지 않는다.** 한 결과 객체가 캐시 저장 단위이자 응답 단위다
  (ADR-006). 둘을 나누면 임계값 근처에서 근거가 어긋난 조합이 나온다.
- **토큰 수·프로바이더 같은 측정값을 결과에 싣지 않는다.** AI 서버 계층의 메트릭으로 낸다
  ([`ARCHITECTURE.md` 8절](../ARCHITECTURE.md)). 결과 객체는 응답을 만드는 데 필요한 것만 갖는다.

## 4. 백프레셔 거부와 저하 사유

### 거부는 예외 완료로 신호한다

```java
CompletableFuture<RecommendationResult> f = dispatcher.dispatch(command);
// 큐 포화 → f 가 QueueSaturatedException 으로 예외 완료된 채 돌아온다
```

- **`dispatch(...)`는 동기적으로 던지지 않는다.** 던지면 호출자가 `try-catch`와 future 콜백 **두
  경로**를 유지해야 하고, `DeferredResult` 변환 지점이 둘로 갈린다. 예외 완료된 future로 돌려주면
  성공·거부·실패가 전부 한 경로다. (`null` 인자 같은 프로그래밍 오류는 예외다)
- **정상 결과값(`outcome = DEGRADED`)으로 돌려주지 않는다.** 큐가 사용자 응답 형태를 만들기
  시작하면 두 구현체가 각자 저하 응답을 조립하게 된다. 저하 표기는 `assembly/`의 책임이고
  ([`ARCHITECTURE.md` 2절](../ARCHITECTURE.md)), 예외 하나면 매핑이 그 한 곳에서 끝난다.
- **거부는 즉시다.** 큐에 자리가 날 때까지 호출자를 붙잡지 않는다. 붙잡으면 백프레셔가 스레드
  점유로 되돌아와 ADR-011이 푼 상한이 다시 걸린다.
- Kafka에서도 같은 예외로 신호한다. 걸리는 자리는 프로듀서 버퍼(`buffer.memory` · `max.block.ms`)다.
  **자체 큐의 bounded queue와 같은 자리가 아니라는 사실은 6절에 적어 둔다.**
- **버퍼 포화만 `QueueSaturatedException`이다**(#192). 그 밖의 발행 실패(브로커 거절 · 배선 오류)를
  같은 예외로 덮으면 계약이 정의하지 않은 실패가 `QUEUE_SATURATED` 저하로 집계되고, 그러면 #37이
  "큐가 막혔다"와 "발행 자체가 깨졌다"를 같은 줄에 세운다. 덮지 않은 실패는 그대로 `500`이다
  ([`recommend-public-api.md`](recommend-public-api.md) 8절).
- **한계 — Kafka 쪽 버퍼 포화를 테스트로 재현하지 못했다**(#192). `buffer.memory`를 실제로 채우려면
  브로커가 레코드를 받지 않는 상태에서 그 크기만큼 발행해야 하고, 그 상태를 안정적으로 만들려면
  브로커를 띄웠다 멈춰야 해서 CI 시간(#181)에 그대로 들어온다. 대신 **같은 노브가 거는 상한**
  (`max.block.ms` 만료)을 붙지 않는 브로커 주소로 재현했다 — 프로듀서가 내는 예외 타입
  (`org.apache.kafka.common.errors.TimeoutException`)과 거부 경로가 같다. **자체 큐 쪽은 실제
  포화를 재현한다**(`capacity 1`), 그래서 두 arm의 거부 경로 검증 강도가 같지 않다. #38이 거부
  수치를 비교할 때의 해석 조건이다.

- **한계 — 브로커가 죽어 있는 구간은 두 사유로 갈린다**(#196 실측). 기본은 `QUEUE_SATURATED`다:
  프로듀서가 `max.block.ms`(500ms) 안에 넘기지 못해 `TimeoutException`이 되고, 대기 예산 5초의
  10분의 1에서 거부로 끝난다(관찰 16회 중 15회, 503~545ms). **나머지 1회는 거부가 나오지 않고**
  레코드가 프로듀서 버퍼에 들어간 채 남아 그 요청이 `WAIT_TIMEOUT`으로 끝났다 — 갈리는 것은
  프로듀서가 "브로커가 사라졌다"를 언제 알아차렸는가이고, 커넥션이 아직 살아 있다고 믿는
  순간의 `send()`는 버퍼에 넣고 즉시 돌아온다. **#37이 저하 사유 표를 만들 때 브로커 정지
  구간의 두 사유를 합쳐서 읽어야 한다.** `metadata.max.age.ms`(기본 5분)가 지나면 캐시가
  만료되므로 장애가 길수록 거부 쪽으로 수렴하고, **짧은 장애의 초입이 가장 흔들린다.**
  원본은 [`260915-kafka-rebalance-broker-failure.md`](../../reports/raw/260915-kafka-rebalance-broker-failure.md) 4절.

### 저하 사유 셋과 `S-03`의 구분

| 값 | 어디서 나오나 | dispatcher가 하는 일 | 근거 항목 |
| --- | --- | --- | --- |
| `QUEUE_SATURATED` | 발행 시점 | future를 `QueueSaturatedException`으로 예외 완료 | **빈다** |
| `WAIT_TIMEOUT` | 대기 중 | **dispatcher 밖.** `DeferredResult` 타임아웃이 발동한다 | **빈다** |
| `AI_PATH_FAILED` | 결과 수신 | `outcome = DEGRADED`로 **정상 완료** | 채워져 있다 |
| (저하가 아님) | 결과 수신 | `outcome = NO_EVIDENCE`로 정상 완료 | **빈다** |

- **마지막 줄이 `S-03`이다.** 검색은 했는데 근거가 없었던 것이라 저하가 아니고 `degradedReason`이
  없다. 앞의 둘과 **똑같이 빈 목록**으로 보이므로, 구분은 `outcome`이 한다. 이 구분이 없으면
  #37(장애 격리 리포트)이 "큐에서 막힌 것"과 "추천할 데이터가 없는 것"을 같은 줄에 세운다.
- **이 enum 이름 셋이 세 곳의 공통 어휘다** — 메트릭 태그(7절),
  HTTP 응답 표기([`recommend-api.md`](recommend-api.md) 7절), 리포트 표(#37).
  셋이 다른 이름을 쓰면 `ARCHITECTURE.md` 8절의 "사유별 저하 응답 수"가 한 표에 안 들어간다.
- **`WAIT_TIMEOUT` 뒤 늦게 도착한 결과는 폐기하고 캐시에 넣지 않는다.** 레지스트리에서 이미
  제거됐으므로 받을 곳이 없다. 완료 · 타임아웃 · 클라이언트 이탈 중 **무엇이 먼저 오든 제거**한다.
- **완료 지점은 `PendingRequestRegistry` 하나다**(#194). Kafka에서도 그렇다 — reply 토픽을 읽는
  컨슈머(`dispatch/kafka/RecommendationReplyConsumer`)가 `correlationId`로 대기 객체를 찾아
  완료시킨다. **spring-kafka의 `ReplyingKafkaTemplate`을 쓰지 않는다**: 템플릿이 correlation
  매칭과 완료를 자기 쪽에도 두어 **완료 지점이 둘**이 되고, 그러면 1절의 순서 규칙이 어느 쪽
  기준인지 흐려지며 누수 지표(`recommendation.pending`)가 보는 맵도 갈린다. 레지스트리는 세
  구현체가 **같은 것**을 쓰므로, 여기서 그 자리를 비켜 두면 `K-7`의 비교축이 "큐"가 아니라
  "완료 경로"가 된다. ADR-010이 템플릿을 **결정한 것이 아니라** 요청-응답이 Kafka에 역행
  패턴임을 설명하며 예로 든 것이라(비교표·위험표), 요구사항인 "reply 토픽과 correlation ID를
  직접 다룬다"는 이 구조가 그대로 지킨다.
- **reply 경로는 앱 인스턴스가 1대라는 전제 위에 있다**(ADR-010의 남은 위험, `ARCHITECTURE.md` 4절).
  대기 레지스트리가 로컬 메모리라 **인스턴스를 늘리면 결과가 엉뚱한 인스턴스로 간다** — 각
  인스턴스가 자기 응답만 받도록 reply 토픽 파티션을 배정해야 하고, 그 설계는 `P2`다. 전제는
  `RecommendationReplyConsumer`의 클래스 주석에 남아 있다. 어겼을 때의 증상은 "일부 요청만
  `WAIT_TIMEOUT`으로 끝난다"다.
- **`AI_PATH_FAILED`의 근거 항목이 비는 경우가 하나 있다** — 서킷이 열려 호출 자체를 걸지 않은
  때다(11절). 사유는 그대로 `AI_PATH_FAILED`이고, 서킷 때문인지는 **메트릭으로 나눈다**(11.4).
- **AI 서버가 느린 장애에서 사유가 `WAIT_TIMEOUT`으로 뒤집히던 문제는 #241이 재시도 판정으로 고쳤다.**
  #205 실측에서 `ai-request-timeout`(`PT4S`)이 `wait-timeout`(`PT5S`)보다 짧아도, 5절의 **재시도
  1회까지 합치면 AI 호출에만 8초**를 써 대기 예산이 먼저 끝났다. 20건 회차에서 절반이
  `WAIT_TIMEOUT`(근거 항목이 빈다), 서킷이 열린 뒤의 나머지가 `AI_PATH_FAILED`였다 —
  원본은 [`260913-fault-injection-1-delay.md`](../../reports/raw/260913-fault-injection-1-delay.md).
  **두 값의 대소만으로는 이 관계가 보장되지 않는다.** #241은 세 값을 그대로 두고 **타임아웃을
  재시도하지 않게** 했다(5절 "재시도는 마감 안에서만"). 첫 시도의 타임아웃(4초)이 대기 예산(5초)보다
  먼저 오므로 그 요청은 `AI_PATH_FAILED`로 끝난다. **단 큐에서 1초 넘게 기다린 작업은 여전히
  `WAIT_TIMEOUT`이다** — 사유는 응답을 확정한 시점에 먼저 마감된 쪽이다. #37은 느린 장애 구간의
  `WAIT_TIMEOUT`을 이 조건으로 읽는다.

## 5. ack / nack · 재시도 · DLQ

| 개념 | 자체 큐 | Kafka | 계약이 요구하는 것 |
| --- | --- | --- | --- |
| **ack** | 결과를 레지스트리로 넘긴 **뒤** 슬롯 반납 | offset commit | **결과 발행 전에 ack하지 않는다** |
| **nack** | 슬롯 반납 + 재시도 또는 DLQ | commit 보류 후 재처리 | 처리 실패를 명시적으로 표시한다 |
| **재시도** | **최대 1회** | **최대 1회** | 같은 `correlationId`로 재시도한다. **타임아웃은 재시도하지 않는다** |
| **DLQ** | 상한 있는 리스트 + 카운터 | 별도 토픽 | 재시도까지 실패했거나 **타임아웃으로 실패한** 작업이 여기로 간다 |

- **ack은 수동이다.** 수신 즉시 커밋하면 워커가 죽었을 때 작업이 조용히 사라지고, Kafka의 offset
  commit 시점과 어긋나 **전달 보장이 달라진다.** 그러면 `K-7`이 큐가 아니라 전달 보장을 비교한다.
- **재시도해도 `correlationId`를 새로 만들지 않는다.** 바꾸면 대기 레지스트리가 결과를 못 찾는다.
- **만료된 작업은 재시도하지 않는다.** ack하고 버린다 — 2절 `expiresAt`과 같은 이유다.
  재시도는 **만료 전에만** 의미가 있다.
- **재시도가 `wait-timeout`을 늘리지 않는다.** `expiresAt`은 발행 시점에 한 번 정해지고 재시도가
  그 값을 건드리지 않는다. 늘리면 이미 `WAIT_TIMEOUT` 응답이 나간 요청에 유료 호출을 한 번 더 쓴다.
- **DLQ 적재는 `K-1` 에러율이 아니다.** 그 요청은 이미 저하 응답으로 끝났다. 별도 카운터로 센다(7절).
- 이 이상 안 간다. ADR-010이 재시도·DLQ를 "단순 형태만"으로 잘라 뒀다.

### "처리 실패"의 경계 (#132)

**재시도 대상은 호출 자체가 성립하지 않은 경우 하나다** — `5xx` · 타임아웃 · 연결 실패 ·
응답 역직렬화 실패. AI 서버가 `200`으로 준 `DEGRADED`는 실패가 아니라 **정상 결과**이므로
재시도하지 않는다. 넓게 잡으면 장애 중에 유료 호출이 두 배가 된다(`K-5`).

| 무엇 | 재시도 | 왜 |
| --- | --- | --- |
| `5xx` · 연결 실패 · 역직렬화 실패 | **한다** | 결과를 만들지 못했다. 두 구현 모두 `AiCallFailedException` |
| 타임아웃 (연결 · 읽기) | **안 한다** — 바로 DLQ · `AI_PATH_FAILED` | 아래 "재시도는 마감 안에서만" (#241) |
| `200` + `outcome = DEGRADED` | 안 한다 | 검색은 됐고 생성만 실패했다. 근거를 실은 정상 결과다 |
| `200` + `outcome = NO_EVIDENCE` | 안 한다 | `S-03`. 정상 결과다 |
| `204`(AI 서버의 만료 폐기) | 안 한다 | 받을 대기 객체가 없다 |
| 그 밖의 예외 | 안 한다 | 코드가 깨진 것이라 다시 걸어도 같은 자리에서 실패한다 |

#### 재시도는 마감 안에서만 (#241)

**`retry: 1`은 반드시 한 번 더 호출하라는 명령이 아니라 상한이다.** 요청의 마감(`expiresAt` =
발행 + `wait-timeout`)이 먼저 정해져 있고, 재시도는 **그 안에서 의미 있는 시도가 남을 때만** 건다.
판정은 두 가지를 같이 본다.

1. **남은 시간** — 마감이 지났으면 재시도하지 않는다(위 "만료된 작업은 재시도하지 않는다").
   재시도로 큐에 다시 선 사이에 마감이 지나면, 꺼낸 워커가 AI를 부르지 않고 버린다. **마감 뒤에
   새 AI 호출을 시작하지 않는다.**
2. **실패 원인** — **타임아웃은 재시도하지 않는다.** 첫 시도가 `ai-request-timeout`(4초)을 다
   썼으므로 대기 예산(5초)에 남은 약 1초 안에 같은 호출이 끝날 수 없다. 걸면 사용자는 근거 항목이
   비는 `WAIT_TIMEOUT`을 받고, 그 호출은 받는 쪽이 없는 유료 호출이 된다(`K-5`). 과부하로 난
   타임아웃이라면 재시도가 장애를 키운다. 빠르게 끝난 실패(`5xx` · 연결 거부)는 예산이 남아 있어
   재시도한다 — #205 ③ 부분 실패 회차에서 재시도가 흡수한 실패가 이쪽이다.

- **사유는 "응답을 확정한 시점에 무엇이 마감됐나"로 정한다.** AI 시도가 실패했고 응답할 시간이
  남아 있으면 `AI_PATH_FAILED`, 전체 대기 예산이 먼저 끝나면 `WAIT_TIMEOUT`이다. 그래서 이 규칙이
  **모든 AI 타임아웃을 `AI_PATH_FAILED`로 만든다고 보장하지 않는다** — 큐에서 1초 넘게 기다린
  작업은 첫 시도의 4초 안에 대기 예산이 끝나 `WAIT_TIMEOUT`이다.
- **원인 판정은 `AiCallFailedException.timedOut()` 한 곳이다.** 두 구현체가 각자 예외 타입을 보면
  판정이 갈린다. 원인 사슬에서 `HttpTimeoutException`(운영 HTTP 클라이언트, 연결 타임아웃 포함) ·
  `SocketTimeoutException` · `TimeoutException`을 찾는다 — RestClient가 한 번 감싸므로 맨 위만 보면 놓친다.
- **세 값(`wait-timeout` 5초 · `ai-request-timeout` 4초 · `retry` 1)은 움직이지 않았다.** #212가
  확정한 값이고 1차 본 측정에는 AI 장애가 없어 재시도가 돌지 않았으므로, 이 규칙은 #36과의 입력
  동일성을 건드리지 않는다.
- **남은 시간이 모자란 호출 — deadline 전파가 아니라 최소 남은 시간 가드다 (#376 · ADR-035).**
  마감이 지나지 않았어도 **남은 대기 예산이 1초 미만이면 AI를 호출하지 않고 만료처럼 버린다** —
  서킷에 세지 않고, 사용자는 마감에 `WAIT_TIMEOUT`을 받는다. 실 AI 경로(검색 + LLM)의 관측 최소가
  1,073 ms라 1초 이하 예산으로 끝난 호출이 90건 중 0건이다
  ([`260926-short-call-budget.md`](../../reports/raw/260926-short-call-budget.md)). 그래서 호출 제한을
  `min(ai-request-timeout, 남은 시간 − 여유)`로 묶는 deadline 전파는 **열어 줄 짧은 재시도가 성공하지
  않고**, 정상 부하에서 마감이 끊은 호출을 서킷 `failure`로 세게 만들어 고르지 않았다.
  **아직 구현되지 않았다** — 켜면 1차 회차와 `K-7` 입력이 달라져 #36 뒤에 넣는다(#378). 그때까지의
  판정은 위 1번(마감이 지났을 때만)이다.

- **호출 실패 신호가 요청 경로 밖으로 새면 안 된다.** 새면 그 요청이 `K-1`(에러율 <1%)에 실패로
  섞여 장애 격리가 동작한 사실이 지표상 실패로 집계된다. 잡아서 `AI_PATH_FAILED` 저하로 접는
  자리는 dispatcher 구현체다 — 자체 큐는 재시도가 끝난 뒤, `blocking`은 그 자리에서.
- **DLQ로 격리한 작업의 요청은 `AI_PATH_FAILED` 저하로 완료시킨다.** 완료시키지 않으면 대기
  객체가 타임아웃까지 남아, AI 실패가 근거 항목이 비는 `WAIT_TIMEOUT`으로 잡힌다 — 4절이 나눠
  둔 두 사유를 #37이 구분하지 못하게 된다.
- **DLQ는 상한이 있고 넘치면 가장 오래된 것부터 버린다.** 인메모리에서 상한 없는 리스트는 OOM의
  다른 이름이고, #27이 재려는 "자체 구현 큐의 한계"가 그런 종류의 실패로 가려지면 안 된다.
  값은 10절, 버린 건수는 로그로 남긴다.
- **재시도는 큐 뒤에 다시 넣는다.** 앞에 꽂으면 실패한 작업이 아직 만료되지 않은 새 작업을 계속
  밀어낸다. 그 사이 큐가 가득 차 있으면 재시도할 자리가 없으므로 바로 격리한다.
- **`blocking` 기준선에는 재시도가 없다.** 재시도는 ack/nack이 있는 큐의 기능이고 그 구현체에는
  큐가 없다. 넣으면 arm A·B와 arm C의 유료 호출 수가 달라져 `K-5`가 큐 구현이 아니라 재시도
  정책을 비교하게 된다.
- **시도 횟수를 큐 메시지에 싣지 않는다.** 2절이 정한 메시지가 `RecommendationCommand` 그 자체라,
  래퍼를 두면 자체 큐만 Kafka에 없는 필드를 나르고 그 차이가 메시지 크기로 `K-7`의 입력에 남는다.
  자체 큐는 `correlationId`별 실패 횟수 맵으로 세고, Kafka는 같은 값을 **레코드 헤더**로 나른다(#29).

**Kafka 쪽이 이 규칙들을 집행하는 자리 (#194).** 동작은 같고 수단이 다르다.

| 규칙 | 자체 큐 | Kafka |
| --- | --- | --- |
| 시도 횟수를 나른다 | `correlationId` → 실패 횟수 맵 | 레코드 헤더 **`retryAttempt`** (10진수 문자열). **헤더가 없으면 0** — 최초 발행은 붙이지 않고 재시도 레코드에만 붙는다 |
| 재시도를 큐 뒤에 넣는다 | `queue.offer(command)` | 요청 토픽에 다시 발행한다. **로그 append라 "뒤"가 자동으로 성립한다** |
| 재시도까지 실패했거나 타임아웃으로 실패한 작업을 격리한다 | 상한 있는 리스트 | DLQ 토픽에 발행한다. 사유는 헤더 **`dlqReason`**(마지막 실패의 메시지) |
| 격리한 작업의 요청을 끝낸다 | `registry.complete(aiPathFailed)` | `AI_PATH_FAILED` 결과를 **reply 토픽으로** 낸다 |

- **헤더 이름 둘(`retryAttempt` · `dlqReason`)이 여기 적힌 값이다.** 상수는
  `dispatch/kafka/RecommendationKafkaConsumer`에 있고, 문서에 없으면 브로커 쪽 도구로 격리된
  레코드를 들여다볼 때 무엇을 봐야 하는지가 코드에만 남는다.
- **재시도 레코드의 파티션 키가 `correlationId` 그대로다**(#194 확인 항목). 원래 레코드와 **같은
  파티션**에 붙고, 키가 UUID라 새 요청과 같은 분포를 가져 재시도가 특정 파티션에 몰리지 않는다.
  다만 "뒤"는 전역 순서가 아니라 **그 파티션의 뒤**다 — 다른 파티션이 비어 있으면 그쪽 작업이 먼저
  처리된다. 파티션이 여럿인 이상 재시도의 성질이 아니라 토픽의 성질이고, `K-7`이 재는 것이 그
  병렬성 자체다.
- **재시도 레코드도 `expiresAt`을 그대로 나른다.** 본문을 다시 직렬화하지만 값은 발행 시점 그대로라
  대기 예산이 늘지 않는다. 재시도 도중 만료되면 **reply를 내지 않고 버린다** — 받을 대기 객체가
  이미 없어서, 내면 reply 토픽을 지나 `result.orphaned`만 올린다.
- **`recordFinalFailure`(서킷의 실패 계수)는 "더 시도하지 않기로 판정한 자리"에서 한 번만 부른다**
  — 만료 폐기와 DLQ 격리 둘뿐이고 재시도로 넘길 때는 부르지 않는다. 시도마다 세면 요청 하나가
  서킷에 둘로 잡혀 실패율이 실제의 두 배가 된다(11.1).

**리밸런스가 일어나면 중복 처리가 생긴다 — 막는 것은 멱등이 아니라 시간 차다 (#196).**

수동 commit이라 커밋 전에 컨슈머가 빠지면 같은 레코드가 다시 읽힌다(at-least-once). **유실은
없고 중복이 있다.** 실측으로 확인한 경계는 아래와 같다.

| 이탈 경로 | 처리 중이던 작업 | 유료 호출 |
| --- | --- | --- |
| **정상 종료**(`stop()`) | **그대로 완료.** 재전달 없음 | 1회 |
| **커밋 전 이탈**(급사) · 재전달이 `expiresAt` **이전** | 재전달돼 다시 처리된다 | **2회** |
| **커밋 전 이탈**(급사) · 재전달이 `expiresAt` **이후** | 재전달되지만 만료 가드가 버린다 | 1회 |

- **정상 종료에서는 재전달이 없다.** spring-kafka가 리스너가 돌아온 뒤에 컨슈머를 닫으므로
  커밋이 언제나 먼저 들어간다 — 종료 유예 5초를 다 쓴 경우에도 그랬다.
- **운영 값에서는 둘째 줄이 일어나지 않는다.** 이탈 판정이 `session.timeout.ms` **45초**이거나
  `max.poll.interval.ms` **300초**인데 대기 예산(`expiresAt`)은 발행 + **5초**다. 재전달은 아무리
  빨라도 40초는 만료된 뒤이므로 만료 가드가 AI 호출을 막는다.
- **그래서 멱등 처리를 넣지 않는다.** 넣으면 자체 큐에 없는 기능이 Kafka에만 생겨 2차가 좋아
  보이는 이유가 파티션이 아니게 된다(ADR-010 ②). 시간 차가 이미 막고 있다.
- **한계 — 이 결론은 두 값의 관계에 걸려 있다.** `session.timeout.ms`를 대기 예산(5초) 아래로
  내리면 만료 전 재전달이 생기고 그 순간 유료 호출이 두 배가 된다(`K-5`). 같은 이유로
  **폴 배치를 다 처리하는 시간이 `max.poll.interval.ms`를 넘어서도 안 된다** — 넘으면 정상
  처리 중에 쫓겨나 그 배치가 통째로 만료 전에 재전달된다. `max.poll.records`를
  `max.poll.interval.ms ÷ (ai-request-timeout × (retry+1))`로 계산해 고정한 이유가 이것이고
  (6절), 그 불변식은 `DispatcherSwitchTest`가 검증 경로에서 지킨다.
- **한계 — 실제 프로세스 급사는 재현하지 못했다.** 단일 JVM 안에서는 리스너가 끝나야 컨슈머가
  닫혀 미커밋 상태를 만들 수 없다. 원시 컨슈머로 "읽혔지만 커밋되지 않은 오프셋"만 만들어
  재전달을 확인했고, **이탈 판정 45초를 실제로 기다린 회차는 없다.**
- **`K-7`의 비대칭이다.** 자체 큐는 단일 JVM이라 리밸런스라는 사건 자체가 없다. Kafka 쪽에만
  "이탈 판정 동안 그 파티션이 멈춘다"는 성질이 있고, 그 시간은 큐 성능이 아니라 전달 보장의 값이다.
  원본은 [`260915-kafka-rebalance-broker-failure.md`](../../reports/raw/260915-kafka-rebalance-broker-failure.md) 2·3절.

### 종료 절차 — 남은 작업을 어떻게 하나 (#131)

**대기 중인 작업은 버리고, 처리 중인 작업은 최대 5초 기다린다.** 온디맨드 재기동(ADR-003)마다
남은 작업의 운명이 달라지지 않도록 이 선택을 코드에 고정한다.

| 상태 | 종료 시 | 왜 |
| --- | --- | --- |
| 큐에서 **대기 중** | **버린다** (개수를 로그로 남긴다) | 이미 대기 예산(`Q-8` 5초)을 넘겼을 가능성이 높다. 처리해 봤자 받을 대기 객체가 없다 |
| 워커가 **처리 중** | 끝나기를 기다린다 (5초 유예) | AI 호출이 이미 나갔다. 끊으면 **비용은 쓰고 결과만 버리게** 된다 |

- 유예를 넘기면 인터럽트한다. 그 경우는 로그로 남긴다 — 조용히 끊으면 회차 간 수치 차이의
  원인이 종료 절차였다는 사실을 나중에 되짚을 수 없다.
- **Kafka도 같은 규칙을 따른다**(#29). 컨슈머를 닫을 때 폴한 레코드를 커밋하지 않고 나가면
  재기동 후 다시 처리되는데, 그 작업은 이미 만료됐으므로 자체 큐가 버리는 것과 결과가 같아야 한다.

**Kafka에서 그 규칙이 어디에 집행되는가 (#193).** 동작은 같고 수단이 다르다.

| 규칙 | 자체 큐 | Kafka |
| --- | --- | --- |
| 대기 중인 작업을 버린다 | `queue.drainTo(...)`로 비운다 | `stopImmediate` — 폴해 두고 처리하지 않은 레코드를 **커밋하지 않고** 나간다. 재기동 후 다시 읽히지만 만료 가드가 버린다 |
| 처리 중인 작업을 5초 기다린다 | `awaitTermination(5s)` | 리스너 컨테이너의 `shutdownTimeout` 5초 |
| 유예 초과를 로그로 남긴다 | 인터럽트 직전에 `warn` | `stop()` 소요가 유예 이상이면 `warn` |

- **컨슈머가 reply 발행 결과를 기다리지 않는다.** 기다리지 않아도 되는 이유는 **재전달이 의미를
  갖는 창이 없기 때문**이다 — reply 발행이 실패해 그 레코드가 재처리되더라도 그때는 `expiresAt`이
  지나 있어 만료 가드가 버린다. 커밋을 미뤄서 얻는 것이 없고, 미루면 그 파티션의 뒤 레코드까지
  같이 막힌다. 8절의 `get()` 금지와 충돌하지 않는 이유이기도 하다.
- **계약이 정한 모양이 아닌 메시지는 커밋하고 넘어간다.** 재처리해도 같은 자리에서 같은 이유로
  실패하고, 커밋하지 않으면 레코드 하나가 파티션을 영영 막는다. 5절 표의 "그 밖의 예외"와 같은
  판단이다.

## 6. 병렬성 노브와 설정 키

```yaml
recommendation:
  dispatch:
    impl: inmemory            # inmemory | kafka | blocking
    parallelism: 3            # 동시 처리 슬롯 수 — K-7의 대응축
    capacity: 10              # 대기 슬롯 수 (자체 큐 전용)
    wait-timeout: PT5S        # 응답 대기 제한 시간 — 확정 (#212)
    ai-request-timeout: PT4S  # 위 예산의 하위 예산 — 확정 (#212, recommend-api.md 11절)
    retry: 1                  # 재시도 횟수 — 같은 correlationId로 1회
    dlq-capacity: 100         # DLQ 상한 (자체 큐 전용) — 넘치면 가장 오래된 것부터 버린다
```

> **값은 #128에서 채웠다. `wait-timeout` · `ai-request-timeout`은 #212가 확정했고 나머지는 잠정치다.**
> 근거는 `application.yml`의 각 값 옆 주석과
> [`260924-load-test-1st-inmemory.md`](../../reports/260924-load-test-1st-inmemory.md) 4 · 7절에 있다. 회차마다 적용된 값을 산출물로 남긴다(9절).
> **회차별로 어느 arm에 무슨 값을 넣는지는 [`load-test.md`](load-test.md) 3절**이다 —
> 여기는 키의 의미와 기본값까지고, 회차 조건은 저쪽이다.

| 키 | 자체 큐 | Kafka |
| --- | --- | --- |
| `parallelism` | prefetch 총합 = 워커 수 | 컨슈머 동시성. **파티션 수와 같은 값으로 맞춘다** |
| `capacity` | bounded queue 용량 | **대응하지 않는다** (아래) |
| `wait-timeout` | `expiresAt` 계산과 `DeferredResult` 타임아웃에 같이 쓴다 | 같다 |
| `ai-request-timeout` | 워커가 AI 서버에 거는 HTTP 타임아웃 | 같다 |
| `retry` | 실패한 작업을 큐 뒤에 다시 넣는 횟수 | 같은 값으로 맞춘다. 어긋나면 `K-1`·`K-5`가 갈린다 |
| `dlq-capacity` | 격리 목록의 상한 | **대응하지 않는다** — DLQ가 별도 토픽이라 상한이 디스크다 |

### 큐 **앞**의 하위 예산 — `recommendation.cache.lookup.*` (#142)

```yaml
recommendation:
  cache:
    lookup:
      enabled: true      # 끄면 캐시 없는 경로. 조회를 건너뛰고 곧바로 큐로 간다
      timeout: 300ms     # 호출자 HTTP 타임아웃 — 잠정치. #35에서 확정
      parallelism: 16    # 동시 조회 슬롯 수. 넘치면 조회를 건너뛰고 큐로 간다
```

**`dispatch` 밑이 아니라 `cache` 밑인 이유**는 서킷 키가 `recommendation.ai.*`인 것과 같다 —
`recommendation.dispatch.config.info`의 라벨이 **위 큐 노브 7개로 고정**돼 있어(11.6), 여기로
넣으면 "이것도 라벨에 들어가나"를 매 회차 다시 논의하게 된다.

- **`timeout`은 `wait-timeout`의 하위 예산이다.** 불변식은
  `lookup 타임아웃 < wait-timeout − ai-request-timeout`이고, **어기면 기동을 막는다**
  (`config/CacheConfig`). 미스 경로에서 이 시간이 큐 발행 앞에 그대로 더해지므로, 넘으면
  `WAIT_TIMEOUT`(근거 항목이 비는 저하)이 `AI_PATH_FAILED`보다 먼저 발동한다 —
  `ai-request-timeout < wait-timeout`을 강제하는 것과 **같은 종류의 역전**이다.
  근거는 [`cache-lookup.md`](cache-lookup.md) 5절이 소유한다.
- **`parallelism`은 큐의 `parallelism`과 다른 값이다.** 저쪽은 동시 처리 슬롯이고 이쪽은
  동시 **조회** 슬롯이다. 같은 키를 읽게 만들면 `K-7`의 대응축을 올릴 때 조회 동시성까지
  같이 움직여, 줄어든 것이 큐 때문인지 조회 때문인지 나눌 수 없다.
- **셋 다 잠정치다.** `enabled=false`가 #35·#37의 대조군이고(캐시 없는 회차), 나머지 둘의
  확정은 #35다. 회차마다 적용값을 산출물로 남긴다(9절).

- **`parallelism`이 `K-7`의 대응축이다.** 3 → 6 → 12로 올리며 두 구현의 TPS 곡선을 겹쳐 그린다.
  **두 구현이 같은 키를 읽어야** 측정 회차 스크립트가 하나로 유지된다. 키가 갈리면 회차마다
  다른 설정을 손으로 맞추게 되고, 그때 입력 동일성이 조용히 깨진다.
- **`capacity`가 대응하지 않는다는 사실을 숨기지 않는다.** Kafka는 로그가 디스크라 자체 큐의
  bounded queue와 같은 자리에서 백프레셔가 걸리지 않는다(4절). **#29는 이 비대칭을 리포트의
  해석 조건으로 적는다** — `ARCHITECTURE.md` 7절의 네트워크 홉 비대칭과 같은 성격의 항목이다.

### Kafka 전용 키 (#192)

자체 큐에 **대응하는 자리가 없는** 값들이다. 공통 노브를 여기로 복사하지 않는다 — 복사하는 순간
두 구현이 다른 키를 읽게 되고 회차 스크립트가 둘로 갈린다.

```yaml
recommendation:
  dispatch:
    kafka:
      bootstrap-servers: kafka:9092         # 컨테이너 밖에서는 localhost:29092 (EXTERNAL 리스너)
      command-topic: recommendation-command # 아래 "Kafka 브로커 값"의 요청 토픽
      reply-topic: recommendation-result    # 같은 표의 reply 토픽 (#193)
      dlq-topic: recommendation-dlq         # 같은 표의 DLQ 토픽 (#194). 상한은 디스크다
      consumer-group: recommendation-api    # 파티션 배분의 단위. 회차 중에 갈리면 안 된다 (#193)
      buffer-memory: 32MB                   # 여기가 백프레셔가 걸리는 자리 — capacity의 대응이 아니다
      max-block: 500ms                      # wait-timeout 보다 짧아야 한다. 아니면 기동을 막는다
```

**설정 키가 아닌 컨슈머 값 넷 (#196).** `application.yml`에 열지 않고 `config/DispatchConfig`가
쥔다 — 키를 열면 `K-7`의 입력이 넷 늘고, 이 값들은 회차마다 움직일 값이 아니다.

| 값 | 적용값 | 왜 |
| --- | --- | --- |
| `session.timeout.ms` | `45000` (클라이언트 기본값) | 대기 예산(`PT5S`)보다 훨씬 길어야 한다. 5절의 "중복 지출을 막는 것은 시간 차다"가 이 관계에 걸려 있다 |
| `heartbeat.interval.ms` | `3000` (클라이언트 기본값) | 위 값의 1/3. 건드릴 이유가 없다 |
| `max.poll.interval.ms` | **`300000` (명시)** | 아래 계산의 분자다. 기본값에 맡기면 클라이언트 버전이 올라가는 날 관계가 조용히 바뀐다 |
| `max.poll.records` | **`max.poll.interval.ms ÷ (ai-request-timeout × (retry+1))`** = `37` | 기본값 `500`이면 폴 배치를 다 처리하는 데 4,000초가 걸려 **정상 처리 중에 그룹에서 쫓겨난다**(5절). 상수로 박지 않은 이유는 `ai-request-timeout`·`retry`가 `Q-8` 확정(#212)에서 움직여서다. **적용값은 회차 스냅샷에 남긴다** — [`load-test.md`](load-test.md) 7절 |

> 이 불변식은 `DispatcherSwitchTest`가 검증 경로에서 지킨다. 기본값이었으면 그 단정은 통과하지 않는다.
> 실측 원본: [`260915-kafka-rebalance-broker-failure.md`](../../reports/raw/260915-kafka-rebalance-broker-failure.md) 6절.

| 키 | 왜 이 값인가 |
| --- | --- |
| `reply-topic` | 컨슈머가 결과를 내는 자리다. 자체 큐는 결과를 프로세스 안의 레지스트리로 넘겨서 대응하는 키가 없다 |
| `dlq-topic` | 재시도까지 실패했거나 타임아웃으로 실패한 작업이 격리되는 자리다(#194). **`dlq-capacity`에 대응하는 상한이 없다** — 별도 토픽이라 상한이 디스크와 보존 기간이다 |
| `consumer-group` | **갈리면 같은 토픽을 두 그룹이 각자 처음부터 읽는다** — 유료 호출이 두 배가 되고(`K-5`) 파티션 배분이 어긋나 `K-7`도 흐려진다. 앱 인스턴스가 1대라는 전제(`ARCHITECTURE.md` 4절)에서 그룹도 하나다. **reply 토픽을 읽는 그룹은 이 값 + `-reply`인 파생값이다**(#194, 아래) |
| `buffer-memory` | 프로듀서 기본값(32MB)을 그대로 적어 뒀다. 기본값에 기대지 않는 이유는 회차 스냅샷에서 "무슨 값으로 돌았나"를 되짚어야 하기 때문이다. **포화를 재현하는 회차에서는 이 값을 극단적으로 낮춘다** — 기본값으로는 로컬 부하로 버퍼가 차지 않는다 |
| `max-block` | `wait-timeout`(5초)에서 `ai-request-timeout`(4초)을 뺀 1초가 큐 대기와 응답 조립의 몫이고, 발행이 그 절반을 넘으면 컨슈머가 받기도 전에 예산이 끝난다. **잠정치이고 확정은 #212다** |

- **컨슈머 동시성 키를 여기 두지 않는다**(#193). 동시성은 위의 공통 `parallelism` 하나이고, 그
  값이 곧 파티션 수다(10절). 여기로 복사하면 "파티션 수와 같은 값으로 맞춘다"가 두 키 사이의
  약속이 되고, 어긋난 회차는 수치에만 나타난다.
- **`fetch.*`와 `max.poll.records`를 키로 두지 않는다.** 측정 회차에서 움직일 값이 아니고,
  노브를 하나 더 열면 `K-7`의 입력이 그만큼 늘어난다. 필요해지면 그때 근거와 함께 연다.
- **reply 컨슈머 그룹을 별도 키로 두지 않는다**(#194). `consumer-group` 값에 `-reply`를 붙인
  파생값이고(`RecommendationReplyConsumer.REPLY_GROUP_SUFFIX`), 키를 하나 더 열면 위와 같은
  이유로 `K-7`의 입력이 늘고 손으로 맞추는 값이 둘이 되어 회차 중에 갈린다. **요청 쪽과 같은
  그룹을 쓰지 않는 이유**는 한 그룹 안에서 리밸런스가 구독 토픽과 무관하게 모든 멤버를 멈추기
  때문이다 — 요청 컨슈머가 뜨고 지는 것이 reply 수신을 멈추면 그 정지 구간이 대기 예산을 먹고
  `WAIT_TIMEOUT`으로 나타난다. **reply 컨슈머의 동시성도 `parallelism`이다** — 한 스레드로
  좁히면 그 병목이 `K-7`의 파티션 곡선에 섞인다.

- **`max-block`이 `wait-timeout`보다 길면 기동을 막는다**(`config/DispatchConfig`, #192). 길면
  발행이 대기 예산을 먹고, 큐 포화가 **근거 항목이 비는** `WAIT_TIMEOUT`으로 잡혀 4절이 나눠 둔
  두 사유가 섞인다. `ai-request-timeout` ↔ `wait-timeout` 관계를 `DispatchProperties`가 막는 것과
  같은 이유이고 같은 방식이다.
- **`impl=kafka`일 때만 바인딩된다.** 다른 arm으로 뜬 회차에는 프로듀서 팩토리도 KafkaTemplate도
  올라오지 않는다 — 남아 있으면 `inmemory`로 돈 회차가 브로커 커넥션을 든 채로 측정된다.
  `DispatcherSwitchTest`가 그 사실을 확인한다(9절).
- **메시지 직렬화는 평범한 JSON이다**(#192). 자체 큐에는 없는 단계라 포맷이 메시지 크기로 `K-7`에
  남으므로, 크기를 키우는 것을 얹지 않는다 — spring-kafka의 `JsonSerializer`는 타입 정보를
  `__TypeId__` 헤더로 같이 싣고, Avro 계열은 스키마 레지스트리 컨테이너를 하나 더 세워야 한다
  (예산과 `K-7` 입력 양쪽 문제). `correlationId`는 본문과 **레코드 헤더**에 같이 싣고, 레코드 키도
  같은 값이다 — reply 경로(#197)가 본문을 열지 않고 짝을 찾을 수 있어야 한다(2절).
- **`ai-request-timeout`은 `wait-timeout`보다 짧아야 한다.** 같거나 길면 AI 호출이 실패해도
  `WAIT_TIMEOUT`(근거 항목이 비는 저하)이 먼저 발동해, 손에 있던 근거를 내보내는
  `AI_PATH_FAILED` 경로가 사실상 죽는다 — `S-04`가 정한 "답변만 포기하고 근거는 내보낸다"가
  설정만으로 사라진다. **관계가 뒤집히면 기동을 막는다**(`DispatchProperties`, #128).
- **`wait-timeout`은 확정, `parallelism` · `capacity`는 잠정치다.** 초기값은 #128에서 넣었고 #212가
  1차 본 측정으로 `wait-timeout`을 확정했다. 나머지 둘은 실측 근거가 생겼지만 `K-7` 1차 기준선의
  조건이라 그대로 두고 튜닝은 #39다 — 어느 쪽이든 회차 스냅샷에 적용값을 같이 남기지 않으면
  나중에 수치를 해석할 수 없다.

## 7. 메트릭 이름

**두 구현이 같은 이름으로 낸다.** 어긋나면 `ARCHITECTURE.md` 8절의 "큐 대기 길이 · 처리 지연"이
한 표에 들어가지 않는다. 공통 태그는 `impl` = `inmemory` | `kafka` | `blocking`이다.

| 이름 | 타입 | 의미 | 자체 큐 | Kafka |
| --- | --- | --- | --- | --- |
| `recommendation.queue.depth` | Gauge | **큐 대기 길이** | 큐 원소 수 | 컨슈머 랙 합 — 리스너 컨테이너가 든 `records-lag` 파티션별 값의 합 |
| `recommendation.queue.wait` | Timer | 발행 → 컨슈머 수신 | `enqueuedAt` 기준 | 같다 |
| `recommendation.queue.process` | Timer | 컨슈머 수신 → 결과 발행 | | 만료 폐기·실패는 넣지 않는다 |
| `recommendation.dispatch` | Counter (`outcome`=`accepted`\|`rejected`) | 발행 시도 | | |
| `recommendation.pending` | Gauge | **대기 레지스트리 크기** | 구현 무관 | |
| `recommendation.wait.timeout` | Counter | 대기 시간 초과 | 구현 무관 | |
| `recommendation.result.orphaned` | Counter | **대기 객체가 없어 폐기한 결과** | 구현 무관 | |
| `recommendation.degraded` | Counter (`reason`=4절의 값) | 저하 응답 | 구현 무관 | |
| `recommendation.retry` · `recommendation.dlq` | Counter | 재시도 · DLQ 적재 | | |
| `recommendation.queue.active` | Gauge | **컨슈머가 꺼내 처리 중인 작업 수**(#458) | ack 전 작업(`inFlight`) | 리스너 안의 레코드 수 |
| `recommendation.queue.expired` | Counter (`stage`=`queue`\|`ai`\|`retry`) | **이미 응답이 나간 작업을 컨슈머가 버린 수**(#458). `queue`=AI 호출 전 만료 · `ai`=AI 서버 204 · `retry`=실패 뒤 재시도 판정 시점 | 같다 | 같다 |
| `recommendation.dispatch.config.info` | Gauge (값 `1`) | **기동에 적용된 6절 설정값을 라벨로 싣는다** | 구현 무관 | |

- **계측 경계 수정 (#449, 코드 커밋 `1637bd2`):** 이 커밋부터 두 큐의 `queue.process`는
  소비 전 만료뿐 아니라 AI `204`의 빈 결과도 제외한다. 정상 결과의 발행을 마친 경우에만
  기록하며, 호출 실패와 그 재시도·DLQ 경로는 제외한다. `200`의 저하 결과나 서킷 오픈이
  돌려준 저하 결과는 기존처럼 포함하므로 이 건수가 사용자 답변 성공 수를 뜻하지는 않는다.
  `ai.call{success}`는 11.1절의 호출 성립 지표이므로 `204`를 계속 포함한다.
  **수정 전 #288·#289는 AI `204`까지 처리 타이머에 들어갔다.** 그 건수·평균을 답변 성공 수나
  정상 처리 지연으로 인용하지 않고, 수정 이후 측정값과 같은 정의의 시계열로 이어 붙이지 않는다.
  원본 대조와 영향 범위는
  [2차 판정 5절](../../reports/261024-load-test-2nd-kafka.md#5-과거-kafka의-180건-차이-검증)에 있다.
  과거 측정 원본과 고정 보고서는 그대로 보존한다.

- **이름을 구현별로 나누지 않는다.** `kafka.consumer.lag` 같은 이름을 그대로 쓰면 비교표가
  안 만들어진다. Kafka가 내는 자체 메트릭을 지우는 게 아니라 **위 이름으로 다시 노출**한다.
  **#195에서 구현했다** — `dispatch/kafka/RecommendationKafkaConsumer`가 `impl=kafka` 태그로
  `queue.depth` · `queue.wait` · `queue.process` · `retry` · `dlq` 다섯을 기동 시점에 등록한다.
  `MetricsExposureTest`가 `impl=inmemory` · `impl=kafka` **두 줄이 한 스크레이프에 나오는지**를
  확인한다.
- **컨슈머 랙을 Admin API로 계산하지 않는다.** 주기 호출이 붙으면 그 호출이 브로커 부하에 섞여
  **측정 대상 위에 관측 비용을 얹게** 된다. 리스너 컨테이너가 이미 들고 있는 Kafka 클라이언트
  메트릭(`records-lag`)을 스크레이프 시점에 읽어 합친다. **파티션별 값은 합으로 줄어들지만**
  편중은 Kafka 자체 메트릭에 그대로 남아 있고, 계약이 요구하는 것은 합이다.
- **`queue.wait`과 `queue.process`를 합치지 않는다.** 합치면 파티션을 늘렸을 때 줄어든 것이
  대기인지 처리인지 나눌 수 없다. `K-7`이 보려는 건 대기 쪽이다.
- **`pending`은 누수 지표다.** 부하가 끝나면 0으로 돌아와야 한다(ADR-011의 남은 위험).
- **`retry` · `dlq`는 트래픽이 없어도 이름이 나와야 한다.** 장애가 나야 값이 붙는 지표라,
  기동 시점에 등록해 두지 않으면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분되지 않는다.
  `MetricsExposureTest`가 `impl=inmemory` 태그로 이름이 있는지 확인한다(#132).
- **`dispatch.config.info`는 9절의 "회차마다 적용된 설정을 산출물로 남긴다"가 집행되는 자리다.**
  라벨은 `impl` · `parallelism` · `capacity` · `wait-timeout` · `ai-request-timeout` · `retry` ·
  `dlq-capacity`이고 **기동 시 1회** 등록한다. Prometheus 라벨 이름에 `-`를 쓸 수 없어 노출
  시점에 `_`로 바뀐다(`dlq-capacity` -> `dlq_capacity`) — 스크레이프를 읽는 쪽은 밑줄 이름으로
  찾아야 한다(#331). AI 서버의 `recommendation_llm_config_info` ·
  `recommendation_embedding_config_info`와 같은 모양이고 같은 이유다 —
  **회차 스냅샷의 입력이라 설정 파일이 아니라 측정 원본에서 확인돼야 한다**
  ([`load-test.md`](load-test.md) 7절, `ARCHITECTURE.md` 8절).
  `blocking`처럼 읽지 않는 키는 **라벨을 비운다.** `0`으로 채우면 "용량 0인 큐"로 읽힌다.
  **#213에서 구현했다** — `recommendation/dispatch/DispatchConfigMetrics`가 기동 시 1회 등록하고,
  어느 키를 어느 구현이 읽는지는 6절의 표를 그대로 따른다. `MetricsExposureTest`가
  `impl=inmemory` · `impl=blocking` 양쪽을 확인한다.
- **`result.orphaned`는 4절의 "폐기한다"가 세어지는 자리다**(#128에서 신설). 늦게 온 결과를
  조용히 버리면 그 양을 아무도 모르고, 그 값이 `Q-8` 초기값이 맞았는지의 근거다.
  `wait.timeout`과 같이 봐야 "타임아웃 뒤에 결과가 오긴 왔는가"를 나눌 수 있다.
- Micrometer 관례(점 구분·단수)를 따른다. Prometheus 접미사는 레지스트리가 붙이므로 이름에 넣지
  않는다. **문자열은 `observability/`의 상수 한 곳에 둔다** — 흩어지면 이름이 갈린다.

## 8. 금지 사항 — #27 · #29의 리뷰 기준

- **반환 타입·파라미터에 서블릿 타입을 넣지 않는다.** `DeferredResult` · `HttpServletRequest` ·
  `ResponseEntity`가 `dispatch/` 패키지에 들어오면 두 구현체가 웹 프레임워크에 묶여 큐만 갈아
  끼우는 비교가 성립하지 않는다. **이 항목만은 리뷰 기준이 아니라 테스트다** — #110의
  `ArchitectureBoundaryTest`가 `./gradlew check`에서 검사하므로, 어기면 빌드가 멈춘다.
- **결과 대기에 `get()` · `join()` · `await()`를 쓰지 않는다.** 하나라도 들어가면 겉모양만
  비동기이고 점유는 그대로다. **`blocking` 기준선 구현만 예외이고, 그 한 곳에만 있다** —
  #35의 arm A·B가 재려는 대상이 그것 자체다.
- **`CompletionStage`로 좁히지 않는다.** 결과 수신 지점이 `complete()`를 호출해야 한다.
- **`inmemory` · `kafka` · `blocking`이 서로를 참조하지 않는다.** 셋은 형제이고, 하나가 다른
  하나를 참조하는 순간 비교가 기울어 있다.
- **dispatcher가 HTTP 상태 코드나 응답 본문을 만들지 않는다.** 4절의 이유와 같다.
- **Command에 사용자 식별자·대화 이력을 넣지 않는다.** 2절, `S-06`.

## 9. 구현 전환 — 설정 한 줄

`recommendation.dispatch.impl` 한 줄로 바꾼다. 셋 중 하나만 빈으로 올라간다
(`@ConditionalOnProperty`). 기본값은 `inmemory`다.

| 값 | 무엇 | 언제 |
| --- | --- | --- |
| `inmemory` | 1차 자체 큐 (#27) | 기본값. `K-7` 1차, #35 arm C |
| `kafka` | 2차 Kafka (#29) | `K-7` 2차 |
| `blocking` | 동기 블로킹 기준선 | #35 arm A · B — "Thread Pool 최적화 전" |

- **`blocking`도 같은 방식으로 켠다.** 계획서 산출물인 "Thread Pool 최적화 전후 비교"의 "전"이
  이것이라, 코드를 갈아엎어야 켜지면 12월에 비교 실험을 반복할 수 없다.
- **`application.yml`의 값은 `inmemory`다**(#131에서 되돌렸다). #130이 잠정으로 `blocking`을
  뒀던 이유(자체 큐 빈이 없어 기동이 막힘)가 사라졌다. `blocking`이 기본값으로 남아 있으면
  평상시 도는 경로가 곧 측정 대상의 "전"이 된다.
- **이 조건은 테스트로 남아 있다** — `DispatcherSwitchTest`가 `impl=inmemory` · `impl=blocking` ·
  `impl=kafka` 각각에서 `RecommendationDispatcher` 빈이 **하나만** 올라오는지 확인한다.
  "전환은 설정 한 줄"이 문장으로만 남으면 그게 깨진 사실은 측정 당일에 드러난다.
  **Kafka arm은 dispatcher 말고 프로듀서까지 같이 빠지는지를 따로 본다**(#192) — 자동 설정을
  쓰지 않고 배선을 `config/DispatchConfig`에 둔 이유가 이것이다.
- **컨테이너에서도 한 줄이어야 한다** — `RECOMMENDATION_DISPATCH_IMPL`이 compose의 `api` 서비스에
  있다(#192). 없으면 값을 주고 돌려도 컨테이너는 코드 기본값(`inmemory`)으로 뜨고, **바꾼 줄 알고
  돌린 회차가 실제로는 안 바뀐 회차다** — `RECOMMENDATION_AI_CIRCUIT_ENABLED`가 2026-09-12에 겪은
  것과 같은 사고다. `impl=kafka`로 띄우려면 compose를 `--profile kafka`로 올려 브로커가 같이 떠
  있어야 한다.
- **측정 회차마다 적용된 설정을 산출물로 남긴다** — `_docs/reports/raw/`. 회차 간 차이를 나중에
  설명하려면 그 회차가 무슨 값으로 돌았는지가 있어야 한다.

## 10. 비워 둔 값

| 항목 | 상태 | 어디서 정하나 |
| --- | --- | --- |
| `wait-timeout` | **`PT5S` 확정** — #212. 정상 경로에서 5초를 넘긴 요청 0건 · 1차 회차가 이 값으로 돌았다 | 해당 없음. 근거는 [`260924-load-test-1st-inmemory.md`](../../reports/260924-load-test-1st-inmemory.md) 4절 |
| `ai-request-timeout` | **`PT4S` 확정** — #212. 부하 중 한 번도 발동하지 않았다(AI 처리 평균 최대 1.34초) | 해당 없음. 재시도 합산이 `wait-timeout`을 넘는 관계는 4절 · #37 |
| `parallelism` · `capacity` | **`3` · `10` 유지(잠정)** — #128. #212 실측: 수락 처리율 = `parallelism / R` · 큐 대기 = `capacity × R / parallelism`이 성립했고, VUser 1,000에서 99.2%가 `QUEUE_SATURATED` | **#39**(튜닝). `K-7` 1차 기준선의 조건이라 #212는 바꾸지 않았다. **회차 적용값은 [`load-test.md`](load-test.md) 3·6절** |
| `dlq-capacity` | **`100` 기입(잠정)** — #132. 실측 근거가 없다 | #119에서 실제 적재량을 보고 조정 |
| Kafka 토픽 이름 · 파티션 수 · heap 상한 | **채웠다** — #191이 실제 기동으로 정했다. 값은 아래 "Kafka 브로커 값" | 파티션 수만 `parallelism`을 따라 움직인다. 나머지 둘은 확정 |
| `impl` 기본값 | **`inmemory` 확정** — #131이 되돌림 | 9절 |
| `recommendation.dispatch.kafka.buffer-memory` · `max-block` | **`32MB` · `500ms` 기입(잠정)** — #192. 근거는 6절 "Kafka 전용 키" | `max-block`은 `wait-timeout`(`PT5S` 확정, #212)보다 짧다는 관계만 확정이고 값 자체는 Kafka 회차(#36)가 처음 잰다. `buffer-memory`는 포화 재현 회차(#119)에서 낮춰 본다 |
| `recommendation.dispatch.kafka.reply-topic` · `consumer-group` | **`recommendation-result` · `recommendation-api` 확정** — #193 | 해당 없음. 토픽 이름은 아래 "Kafka 브로커 값"이 이미 정한 것이고, 그룹은 앱 인스턴스 1대 전제를 따른다 |
| `recommendation.dispatch.kafka.dlq-topic` | **`recommendation-dlq` 확정** — #194 | 해당 없음. 아래 "Kafka 브로커 값"이 정한 이름이고 `kafka-init`이 만드는 셋 중 하나다 |
| `recommendation.dispatch.config.info` | **구현됨** — #213 | 해당 없음. #210(스냅샷 스크립트)이 이 지표를 읽는다 |
| `recommendation.ai.circuit.wait-duration-in-open-state` | **`PT10S` 유지(잠정)** — #203. #205 ⑤가 돌았지만 **10초 자체를 재지는 못했다** | **#37이 잠정 유지로 닫았다**([보고서 3.6절](../../reports/261007-availability-circuit-breaker.md)) — 현재 코드로 다시 돌려도 못 쟀다(재기동 70.7초). 주입을 끄려면 AI 서버를 다시 세워야 하고 그 재기동(약 11초)이 오픈 유지 시간보다 길어 첫 프로브가 이미 half-open이었다 ([원본](../../reports/raw/260913-fault-injection-5-recovery.md)) |
| 나머지 `recommendation.ai.circuit.*` 초기값 | **유지** — #205가 돌려 보고 바꿀 근거를 찾지 못했다. 값은 11.6 | ②는 최소 호출 수(5)에서 열렸고, ③(50% 주입)은 열리지 않았다 — **재시도가 실패를 흡수해 서킷이 본 실패율이 15%였다.** 원본: [②](../../reports/raw/260913-fault-injection-2-error-all.md) · [③](../../reports/raw/260913-fault-injection-3-partial.md) |
| `recommendation.ai.circuit.config.info` | **구현됨** — #203 | 해당 없음. 회차 스냅샷이 이 지표로 서킷 적용값을 읽는다 (11.7) |

> **"#35에서 확정"이라고 적혀 있던 항목들의 실제 자리는 [`load-test.md`](load-test.md)다.**
> #35는 epic이라 확정 주체가 아니다 — 회차 조건은 `load-test.md`, 실측 확정값은 #212다.

### Kafka 브로커 값 (#191)

**실제 기동으로 정했다.** 집행하는 자리는 문서가 아니라
[`infra/compose/docker-compose.yml`](../../../infra/compose/docker-compose.yml)의 `kafka` ·
`kafka-init` 서비스다. **발행 코드는 #192**(요청 토픽), **소비와 reply 발행은 #193**, **reply
수신과 DLQ 발행은 #194**다 — 세 토픽 모두 코드가 쓴다.

| 항목 | 값 | 왜 이 값인가 |
| --- | --- | --- |
| 요청 토픽 | `recommendation-command` | 2절 `RecommendationCommand`가 실리는 토픽 |
| reply 토픽 | `recommendation-result` | 3절 `RecommendationResult`. `correlationId`로 대기 객체를 찾는다 |
| DLQ 토픽 | `recommendation-dlq` | 5절의 "재시도 후에도 실패한 작업". 본문은 **실패한 작업 그 자체**(`RecommendationCommand`)이고 사유는 `dlqReason` 헤더다. `dlq-capacity`가 대응하지 않는 이유는 6절 표 |
| 파티션 수 | **`parallelism`과 같은 값.** 초기값 `3` | 6절 — "컨슈머 동시성. 파티션 수와 같은 값으로 맞춘다". `K-7`의 노브다 |
| heap 상한 | `-Xms1g -Xmx1g` (컨테이너 상한 1.5 GiB) | `ARCHITECTURE.md` 7절 브로커 인스턴스 표(Kafka JVM 1.5 GiB / 페이지 캐시 몫 2.0 GiB) |
| 이미지 | `apache/kafka:4.3.0` | KRaft 단일 브로커. **ZooKeeper 컨테이너가 없다**(ADR-010) |
| `offsets.topic.replication.factor` | **`1`** (#196) | 브로커가 1대라 기본값 `3`으로는 `__consumer_offsets`가 만들어지지 못하고, 그러면 **어떤 컨슈머 그룹도 조인할 수 없다.** 증상이 조용하다 — 발행은 정상이고 브로커 헬스도 정상이라 토픽에 레코드만 쌓인다. **회차 시작 전 가드가 이 토픽의 존재를 확인한다** — [`load-test.md`](load-test.md) 7절 |

- **토픽 이름에 마침표를 쓰지 않는다.** Kafka는 토픽 이름을 JMX 메트릭 이름으로 옮길 때 `.`과
  `_`를 같은 자리로 접어서, 둘을 섞으면 서로 다른 토픽의 지표가 한 이름으로 합쳐진다. 7절의
  Micrometer 이름(점 구분)과 규칙이 다른 이유가 이것이다 — **다른 네임스페이스다.**
- **파티션 수와 컨슈머 동시성이 같은 환경변수 하나를 읽는다** —
  `RECOMMENDATION_DISPATCH_PARALLELISM`. Spring relaxed binding이 그 값을
  `recommendation.dispatch.parallelism`으로 받고, 같은 값이 `kafka-init`의 `--partitions`로 간다.
  이름을 나누면 "파티션 수와 같은 값으로 맞춘다"가 **사람이 손으로 지키는 규칙**이 되고,
  어긋난 회차는 수치에만 나타난다.
- **기동 시점에 실제 파티션 수를 조회해 대조하지는 않는다**(#193). 값을 나르는 환경변수가 하나라
  어긋나는 경로가 "토픽을 이전 회차의 파티션 수로 남겨 둔 채 값만 올린 경우" 하나이고, 그건
  파티션 수를 줄일 수 없어 `down -v`가 필요한 경우와 같다(위 항목). 앱이 브로커에 한 번 더 묻는
  대신 **스윕 절차**와 **회차 가드**로 막는다 — [`load-test.md`](load-test.md) 6절(절차, #285)과
  7절 "Kafka 회차 추가 가드"(회차 시작 전에 브로커의 **실제** 토픽 파티션 수 = `parallelism`을
  확인한다). 앱 기동 시점의 대조가 필요해지면 그때 `AdminClient` 한 줄을 넣는다.
- **파티션 수는 줄일 수 없다.** 3 → 6 → 12로 올리는 스윕은 그냥 되지만, 다음 회차가 더 작은
  값이면 토픽을 다시 만들어야 한다 — `down -v`로 로그 세그먼트 볼륨을 지우고 다시 올린다.
  온디맨드 기동이라 회차가 **빈 브로커에서 시작**하므로(`ARCHITECTURE.md` 9절 "Kafka 토픽 ·
  오프셋 → 폐기") 기동 시점에 만드는 이 방식이 위의 대응 관계와 맞는다.
- **토픽 자동 생성을 껐다.** 켜 두면 이름을 한 글자 틀린 발행이 실패하지 않고 **파티션 1개짜리
  토픽을 새로 만든다.** 그러면 `parallelism`을 6으로 올린 회차가 실제로는 파티션 1로 돌고,
  그 사실이 `K-7` 수치에만 나타난다.
- **배포에서 `bootstrap-servers`는 `kafka:9092`가 아니다**(#197). 브로커가 **다른 인스턴스**에
  있어서 그 이름이 풀리지 않는다. 앱 인스턴스가 쓰는 값은 브로커의 고정 사설 IP + **EXTERNAL
  리스너 포트**인 `10.20.10.20:29092`이고, Terraform이 SSM으로 앱 쪽 `.env`에 넣는다
  (`infra/terraform/ssm.tf` · `broker.tf`). **9092를 쓰면 안 되는 이유**는 그 리스너가 자기
  주소를 `kafka:9092`로 광고해서, 다른 인스턴스가 **풀 수 없는 이름을 되돌려받기** 때문이다 —
  같은 호스트의 `kafka-init`과 헬스체크는 9092 그대로다. 위 표의 값(`kafka:9092`)은 로컬 스택의
  것이고, **컨테이너 네트워크 밖에서는 언제나 EXTERNAL이다.**
- **파티션 수와 컨슈머 동시성을 배포에서 잇는 것도 Terraform이다**(#197). 변수
  `dispatch_parallelism` 하나가 브로커 `.env`의 `RECOMMENDATION_DISPATCH_PARALLELISM`(토픽
  파티션)과 앱 SSM의 같은 이름(컨슈머 동시성)으로 함께 나간다 — 두 인스턴스의 `.env`가 서로
  다른 경로로 만들어지므로(SSM · user-data), 값이 갈리지 않는 자리를 하나로 둬야 한다.
- **로컬에서는 `kafka` 프로파일 뒤에 있다.** 공통 compose 파일은 앱 인스턴스 배치도 겹쳐 쓰므로,
  프로파일이 없으면 브로커가 앱 인스턴스에 같이 떠서 `ARCHITECTURE.md` 7절의 메모리 예산과
  "브로커 인스턴스에는 Kafka만 둔다"가 함께 깨진다. 절차는
  [`infra/compose/README.md`](../../../infra/compose/README.md).

**`parallelism` · `capacity`를 #131이 바꾸지 않은 이유.** 두 값의 근거는 `application.yml`의 각
값 옆 주석에 있고, 자체 큐를 구현하면서 그 근거를 다시 볼 이유가 생기지 않았다 — 실측이 없는
상태에서 코드를 짜 봤다는 이유로 숫자를 움직이면 추정치가 근거 없이 한 번 더 바뀐 것뿐이다.

| 값 | 자체 큐에서의 의미 | 근거 (요약) |
| --- | --- | --- |
| `parallelism: 3` | **워커 스레드 수.** 스레드 이름은 `recommendation-queue-worker-N` | `K-7` 대응축의 첫 점(3 → 6 → 12) |
| `capacity: 10` | `ArrayBlockingQueue` 용량. **여기가 백프레셔가 걸리는 지점** | 처리 1.5초 추정 × 워커 3 → 대기 5초 예산 안에 소화되는 대기가 약 7건. 여유를 얹어 10 |
| `dlq-capacity: 100` | 격리 목록의 상한. 넘치면 가장 오래된 것부터 버린다 | `capacity 10` + 처리 중 3 = 한 라운드가 통째로 실패해도 13건. 연달아 나도 최근 것을 남기려면 그 몇 배가 필요하고, 항목 하나가 질문 150자 상한 + 사유 문자열이라 100건이어도 수백 KB를 넘지 않는다 |

> **회차마다 적용값을 `_docs/reports/raw/`에 남긴다.** 두 값은 측정 전 추정치라, 회차 간 차이를
> 나중에 설명하려면 그 회차가 무슨 값으로 돌았는지가 있어야 한다.

> `Item` 필드 구성과 HTTP 요청·응답 스키마는 **[`recommend-api.md`](recommend-api.md)에서 정해졌다**(#85).

## 11. AI 호출 서킷 브레이커 (#202)

> 구현은 **#203**이다. 이 절은 **키와 이름과 판정 규칙**만 정한다 — 5·6·7절이 큐에 대해 한 것과
> 같은 이유다. 임계값 실측 조정은 #205 · #37이다.

**이 절이 `queue.md`에 있는 이유.** 서킷이 감싸는 대상은 워커의 AI 호출이고, 그 호출의 실패
판정은 이미 5절 "처리 실패의 경계"가 정의한 어휘다. 같은 판정을 두 문서에 나눠 적으면
**재시도 경계와 서킷 경계가 조용히 갈린다** — 실제로는 같은 표여야 한다.

### 11.1 실패 판정 — `200` + `DEGRADED`는 성공이다

**5절 재시도 표와 같은 경계다.** 재시도하는 것만 서킷에 실패로 센다.

| 응답 | 서킷에 | 왜 |
| --- | --- | --- |
| `AiCallFailedException` (`5xx` · 타임아웃 · 연결 실패 · 역직렬화 실패) | **실패** | 결과를 만들지 못했다 (5절) |
| `200` + `outcome = DEGRADED` | **성공** | 아래 |
| `200` + `outcome = NO_EVIDENCE` · `ANSWERED` | 성공 | 정상 결과다 |
| `204` (AI 서버의 만료 폐기) | 성공 | 받을 대기 객체가 없었을 뿐, 호출은 성립했다 |

- **`DEGRADED`를 실패로 세면 `S-04`가 설정만으로 죽는다.** LLM 벤더가 전부 죽은 상황은 AI 서버가
  `200` + 근거 항목으로 내보내는 **정상 경로**다(`ARCHITECTURE.md` 6절 ④, #87). 이걸 실패로 세면
  Spring 서킷이 열리고, 그 뒤로는 **근거 항목이 채워진 저하가 근거가 빈 저하로 바뀐다** —
  `S-04`가 정한 "답변만 포기하고 근거는 내보낸다"가 사라진다.
- **재시도 실패는 서킷에 한 번만 센다.** 5절의 1회 재시도까지 끝난 뒤 한 번이다(타임아웃은
  재시도 없이 격리하는 그 자리에서 한 번이다, #241). 시도마다 세면
  실패율이 실제의 두 배로 잡혀 `failure-rate-threshold`의 의미가 설정값과 달라진다.
- **그래서 실패를 세는 신호를 호출자가 준다**(#203). 서킷은 호출 시점에 실패를 세지 않고,
  호출자가 **더 시도하지 않기로 판정한 자리**에서 `AiRecommendationGateway.recordFinalFailure`를
  한 번 부른다 — 자체 큐는 재시도를 접는 자리(만료 폐기 · DLQ 격리), `blocking`은 예외를 잡는
  자리다. **Kafka 구현체(#29)도 같은 자리에서 불러야 한다.** 빠뜨리면 예외는 나지 않고
  **서킷이 영영 열리지 않는다.** 서킷이 열려 접은 건에는 부르지 않는다 — 호출이 나가지
  않았으므로 실패율의 표본이 아니고, 그 건은 `recommendation.ai.call`의 `short_circuited`가 센다.

### 11.2 접는 위치 — 워커가 호출 앞에서, 재시도 없이

- 오픈이면 **HTTP를 때리지 않고** 그 자리에서 `AI_PATH_FAILED` 저하로 접는다.
  **근거 항목은 빈다** — 벡터 검색이 AI 서버 안쪽이라 호출을 걸지 않으면 손에 항목이 없다.
  4절 표에서 `AI_PATH_FAILED`가 "채워져 있다"로 돼 있는 것과 **여기서만 갈린다.**
- **재시도하지 않는다.** 5절의 1회 재시도는 **서킷이 닫혀 있을 때의 규칙**이다. 열린 서킷에
  재시도를 걸면 그건 서킷이 아니다.
- 접힌 요청은 DLQ로 가지 않는다. 호출 자체가 나가지 않았으므로 격리할 작업이 없다.

### 11.3 서킷 오픈이 발행을 막지 않는다

큐 발행 단계에서 막으면 사유가 `QUEUE_SATURATED`로 바뀌어 **#37이 격리 원인을 잘못 읽는다.**
큐는 계속 받고 **워커가 빠르게 접는다** — 큐가 오히려 비는 것이 격리가 동작하는 모양이다.

### 11.4 새 저하 사유를 만들지 않는다

사용자에게 보이는 값은 `AI_PATH_FAILED` 하나다(4절). 서킷 때문인지 아닌지는 **메트릭으로 나눈다**
(`recommendation.ai.call`의 `outcome = short_circuited`). enum을 늘리면
[`recommend-public-api.md`](recommend-public-api.md)의 **외부 계약이 바뀐다.**

### 11.5 서킷은 AI 클라이언트 계층에 하나다

`inmemory` · `kafka` · `blocking` **세 구현체가 같은 서킷을 지나간다.** 자리는
`recommendation/ai`이고, 그 패키지가 `dispatch`의 하위가 아니라 형제인 이유와 같다
(8절 — 형제는 서로를 참조하지 않는다).

구현체마다 다른 서킷을 두면 `K-7` 비교와 스레드 반납 전/후 비교(#35 arm A·B·C)의 **입력이 갈린다** —
큐 구현이 아니라 서킷 설정을 비교한 값이 된다.

### 11.6 설정 키 — `recommendation.ai.circuit.*`

```yaml
recommendation:
  ai:
    base-url: ...
    circuit:
      enabled: true
      failure-rate-threshold: 50        # %
      minimum-number-of-calls: 5
      sliding-window-size: 10
      wait-duration-in-open-state: PT10S
      permitted-calls-in-half-open: 3
```

**값이 아니라 키 이름과 의미를 고정하는 것이 이 절이다.** 위 초기값은 **#203이 기입한 잠정치**이고,
각 값의 근거는 `application.yml`의 해당 줄 주석에 있다. 실측 조정은 #205 · #37이다.

- **`minimum-number-of-calls`가 처음 예시(10)보다 작다.** `parallelism`이 3이라 장애 중에도 판정에
  10건이 필요하면 서킷이 한참 안 열리고, 그 사이 요청들은 격리 없이 `ai-request-timeout`(4초)을
  전부 쓴다. `sliding-window-size`는 그 2배로 두어, 성공 한 건이 윈도에서 밀려나는 것만으로
  판정이 흔들리지 않게 한다.
- **`wait-duration-in-open-state`는 AI 서버 쪽 30초보다 짧게 잡았다**(11.8). 두 시계 중 하나를
  확실히 짧게 두어 **뒤에 닫히는 쪽을 AI 서버로 고정**해야 #205 시나리오 ⑤에서 움직이는 축이
  하나다. 10초는 `Q-8` 대기 예산(5초) 두 번이다.

| 키 | 의미 |
| --- | --- |
| `enabled` | 끄면 서킷 없이 곧바로 호출한다. **#37의 대조군이 이 한 줄이다** |
| `failure-rate-threshold` | 윈도 안 실패율(%)이 이 값을 넘으면 연다 |
| `minimum-number-of-calls` | 이 횟수를 채우기 전에는 실패율을 판정하지 않는다 |
| `sliding-window-size` | 실패율을 재는 최근 호출 수 |
| `wait-duration-in-open-state` | 오픈 유지 시간. 지나면 half-open으로 간다 |
| `permitted-calls-in-half-open` | half-open에서 허용할 프로브 수 |

- **`recommendation.dispatch.*`가 아니라 `recommendation.ai.*`다.** 서킷이 사는 계층이
  `recommendation/ai`(11.5)이고 메트릭 이름도 `recommendation.ai.circuit.*`(11.7)이라,
  설정만 `dispatch` 밑에 두면 **접두사가 갈린다.** 더 중요한 이유는 7절의
  `recommendation.dispatch.config.info`다 — 그 라벨은 **6절의 큐 노브 7개로 고정**돼 있고
  (`ARCHITECTURE.md` 8절), 서킷 키를 `dispatch` 밑에 넣으면 "이것도 라벨에 들어가나"가 매 회차
  다시 논의된다.
- **따라서 서킷 설정은 `dispatch.config.info` 라벨에 들어가지 않는다.** 회차 스냅샷에서 서킷이
  무슨 값으로 돌았는지는 **#203이 정할 몫**이고, 필요하면 같은 모양의 별도 `info` 지표를 둔다.
- `blocking`도 이 키를 읽는다. 세 구현체가 같은 서킷을 지나가므로(11.5) 구현별로 읽고 안 읽고가
  갈리지 않는다 — 6절 표에서 `capacity` · `retry`가 `blocking`에 대응하지 않는 것과 다르다.

### 11.7 메트릭 이름

| 이름 | 종류 | 태그 | 의미 |
| --- | --- | --- | --- |
| `recommendation.ai.circuit.state` | Gauge | 없음 | **지금 열려 있나.** `0` closed · `1` half-open · `2` open |
| `recommendation.ai.circuit.transition` | Counter | `to` = `open` \| `half_open` \| `closed` | **측정 구간에 몇 번 열렸나** |
| `recommendation.ai.call` | Counter | `outcome` = `success` \| `failure` \| `short_circuited` | 서킷이 본 호출 |
| `recommendation.ai.circuit.config.info` | Gauge (항상 `1`) | 11.6의 키 6개 | **그 회차가 무슨 값으로 돌았나.** `enabled=false`로 돈 대조군도 이 이름을 낸다 |

- **Resilience4j 기본 이름(`resilience4j.circuitbreaker.*`)을 그대로 쓰지 않고 계약 이름으로
  재노출한다.** 7절이 Kafka 자체 메트릭에 대해 한 것과 같은 이유다 — **리포트가 참조할 이름이
  라이브러리 교체에 흔들리면 안 된다.** 라이브러리가 내는 이름을 지우는 게 아니라 위 이름을 더한다.
- **Gauge와 Counter를 둘 다 둔다.** 게이지만 두면 스크레이프 간격 사이에 열렸다 닫힌 구간이
  통째로 사라지고, 카운터만 두면 스냅샷을 뜬 그 순간 열려 있었는지를 모른다. #37은 둘 다 본다.
- **`impl` 태그를 붙이지 않는다.** 7절의 큐 지표와 달리 서킷은 세 구현이 공유하는 한 계층이고
  (11.5), 회차의 `impl`은 `recommendation.dispatch.config.info`가 이미 싣는다.
- **`recommendation.ai.call`은 `recommendation.degraded`를 대신하지 않는다.**
  `short_circuited` 한 건이 `AI_PATH_FAILED` 저하 한 건이지만, 저하 총계는 사유별로 7절의
  `recommendation.degraded`가 센다. 두 이름이 같은 사건을 다른 축으로 자른다.
- **트래픽이 없어도 세 이름이 다 나와야 한다.** 7절의 `retry` · `dlq`와 같은 이유다 — 기동 시점에
  등록해 두지 않으면 회차 스냅샷에서 "0이었다"와 "재지 않았다"가 구분되지 않는다.
  이름 문자열은 `observability/RecommendationMetricNames`에 둔다.
- **`config.info`를 `recommendation.dispatch.config.info`에 얹지 않고 따로 둔다**(11.6이 예고한
  "같은 모양의 별도 `info` 지표"가 이것이다, #203). 그 라벨은 큐 노브로 고정돼 있고, 서킷 값은
  전부 잠정치라 회차 해석의 입력이다 — **`enabled=false`로 돈 대조군 회차를 원본에서 식별할
  수단이 이 라벨뿐이다**(`env` · `configprops`는 닫혀 있다, #109).

### 11.8 서킷이 둘이고 직렬이다

**두 서킷이 한 요청 경로 위에 직렬로 있다.** 이걸 적어 두지 않으면 #37에서
"왜 복구 시간이 지났는데도 저하가 나오나"를 설명할 수 없다.

| | Spring 쪽 (이 절 · #203) | AI 서버 안쪽 (#87) |
| --- | --- | --- |
| 무엇을 감싸나 | 워커 → AI 서버 **HTTP 호출 1개** | **프로바이더마다 하나** (Gemini · OpenAI) |
| 자리 | `apps/api` `recommendation/ai` | `apps/ai` `app/llm/circuit.py` |
| 설정 | `recommendation.ai.circuit.*` (11.6) | `llm_circuit_failure_threshold` (3) · `llm_circuit_reset_seconds` (30초) |
| 메트릭 | `recommendation.ai.circuit.*` (11.7) | `recommendation_llm_circuit_transition` |
| 열리면 | `AI_PATH_FAILED` 저하 — **근거 항목이 빈다** (11.2) | 폴백으로 넘어가고, 전부 열리면 `200` + `DEGRADED` — **근거 항목이 있다** |

- **둘은 서로 다른 사건을 잡는다.** AI 서버 쪽은 "LLM 벤더가 죽었다", Spring 쪽은 "AI 서버가
  죽었거나 느리다"다. 그래서 **AI 서버 서킷이 전부 열려도 Spring 서킷은 열리지 않는다** —
  그 상황의 응답이 `200` + `DEGRADED`이고 11.1이 그걸 성공으로 세기 때문이다.
  이 두 줄이 성립해야 "AI 지연이 메인 서버로 전파되지 않는다"를 수치로 나눠 보일 수 있다.
- **복구 시계가 둘이라 저하가 두 단계로 걷힌다.** AI 서버 쪽 30초가 지나 프로바이더가 살아나도
  Spring 서킷이 아직 오픈이면 저하가 계속 나가고, 그 반대도 마찬가지다. 회복 시간은 둘 중 하나가
  아니라 **뒤에 닫히는 쪽**이다.
- **그래서 `wait-duration-in-open-state`의 초기값을 여기서 정하지 않는다.** AI 서버 쪽 30초와의
  관계가 실측 대상이라(#205 시나리오 ⑤), 지금 숫자를 박으면 #37의 결과가 그 숫자의 함수가 된다.
  10절에 비워 둔 값으로 올려 둔다.
- **이름이 갈린다는 사실을 숨기지 않는다.** Spring은 Micrometer 관례(점 구분), AI 서버는
  Prometheus 관례(밑줄)라 같은 개념인데 문자열이 다르다. 리포트가 두 원본을 한 표에 놓을 때
  이 대응을 위 표에서 읽는다.
