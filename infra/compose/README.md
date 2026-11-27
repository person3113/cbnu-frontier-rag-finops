# infra/compose — 컨테이너 배치

측정 전용 `AI_FIXED_DELAY_ENABLED=true`로 AI 연산 대신 비차단 대기(기본 1,100ms)를 켠다(#473).
`AI_FIXED_DELAY_MS`는 양수만 허용한다. 공통 compose가 두 값을 AI 컨테이너에 전달한다.
기본은 꺼짐이며 방식 비교 회차에서만 사용한다. Spring 서킷은 기존 환경변수
`RECOMMENDATION_AI_CIRCUIT_ENABLED=false`로 별도 비활성화한다.
상세 응답 · 계측 · manifest 계약은 `_docs/updatable/contracts/load-test.md` 3절을 따른다.

**로컬 스택과 배포 스택을 나눈다.** 로컬은 한 호스트에 전부 올리지만 배포는 인스턴스마다
올라가는 컨테이너가 다르고, 그 배치가 `K-7`의 전제다.
근거는 [`_docs/updatable/ARCHITECTURE.md` 1절·2절·7절](../../_docs/updatable/ARCHITECTURE.md).

| 파일 | 대상 | 언제 |
| --- | --- | --- |
| `docker-compose.yml` | 서비스 정의 공통 — `ai`(FastAPI) · `api`(Spring Boot) · `chroma` · `postgres` · `redis-0~2` · **`kafka` · `kafka-init`(프로파일 `kafka`)** | #84 · #103 · #106 · #133 · #139 · #191 |
| `docker-compose.local.yml` | 로컬 override — 포트 노출, 소스 마운트 | #84 |
| `docker-compose.app.yml` | 앱 인스턴스 — `api` · `postgres` · `redis-0~2`. **ECR 이미지 참조 · 8080과 Redis 6379~6381만 호스트 포트** | #186 · #341 |
| `docker-compose.ai.yml` | AI 인스턴스 — `ai` · `chroma`. **8000만 호스트 포트**, Redis는 앱 인스턴스로 붙는다 | #341 |
| `docker-compose.broker.yml` | 브로커 인스턴스 배치 — **Kafka 단독**. 서비스 정의는 공통 파일에 이미 있다 | #197 |
| `docker-compose.edge.yml` | 앞단 인스턴스 — **Nginx 단독**. 앱 Spring(8080)으로 `proxy_pass` | #187 |
| `nginx/nginx.conf.template` | 앞단 설정 — 기동 시 `envsubst`가 앱 주소를 채운다 | #187 |

- **`Dockerfile`은 각 앱 옆에 둔다** (`apps/api/Dockerfile` · `apps/ai/Dockerfile`).
  여기서는 build context로 참조만 한다.
- **`ARCHITECTURE.md` 7절의 메모리 예산을 실제로 집행하는 자리가 여기다.** 컨테이너별 메모리
  상한, Redis `maxmemory`, Kafka heap을 적는다. 문서에만 있는 예산은 지켜지지 않는다.

> 파일은 **해당 Issue에 착수할 때 만든다.** 빈 파일을 미리 두지 않는다.

**앞단 두 줄은 #187에서 채워졌다.** #18의 Nginx는 컨테이너가 아니라 부팅 스크립트가 띄우는 dnf
패키지였고 `location /`이 `503 "app instance not deployed yet"`을 돌려줬다. 9월에는 프록시할 앱이
없었기 때문이다([`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)). #186이 앱을
올리면서 그 한 줄이 `proxy_pass`로 바뀌었고, 같은 PR에서 Nginx가 컨테이너로 옮겨 왔다.

**다만 전달 경로는 앱과 다르다 — 앞단 파일은 S3가 아니라 `user_data`에 실려 간다.** 앞단의
인스턴스 프로파일은 회수 기록 쓰기와 감시 스크립트 한 파일 읽기뿐이라(#167) 배치 파일을 받을
권한이 없고, Public Subnet이라 S3 Gateway
엔드포인트(Private 라우트 테이블 전용)도 못 탄다. 읽기 권한을 더 여는 대신
[`edge.tf`](../terraform/edge.tf)가 `file()`로 읽어 싣는다 — **원본이 저장소 파일 하나인 것은
앱과 같다.** 압축 후 약 8.1 KB로 16 KB 상한의 49%다(#167이 감시 설치 단계를 더한 뒤, 2026-09-26).

## 로컬 스택 띄우기

```bash
docker compose --env-file ../../.env -f docker-compose.yml -f docker-compose.local.yml up -d --build
curl http://localhost:8000/health           # AI 서버
curl http://localhost:8080/actuator/health  # 메인 서버 — DB 마이그레이션까지 끝나야 UP이다
docker compose --env-file ../../.env -f docker-compose.yml -f docker-compose.local.yml down
```

**`--env-file`이 필요하다.** `POSTGRES_PASSWORD`와 `JWT_SECRET`에 기본값을 두지 않아서, 값이
없으면 compose가 기동을 거부한다. compose는 `.env`를 compose 파일 옆에서 찾으므로 저장소 루트의 `.env`를
쓰려면 경로를 직접 준다.

`postgres` 컨테이너의 상한은 **256 MiB**이고 [`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)의
0.25 GiB를 그대로 집행한다 — 실측이 62 MiB라 여유가 4배다. 데이터는 이름 있는 볼륨에 남고,
지우려면 `down -v`다. **S3 스냅샷 대상이 아니다**
([ADR-018](../../_docs/decisions/ADR-018-rdb-for-member-domain.md)).

**Redis는 3노드다(`redis-0` · `redis-1` · `redis-2`, #143).** 노드끼리는 서로를 모르는 독립 Redis이고,
어느 노드에 무엇이 가는지는 `ai`와 `api` 안의 해시 링이 정한다([`contracts/embedding.md`](../../_docs/updatable/contracts/embedding.md) 8절).
**두 서버가 같은 노드 목록을 봐야 한다** — `docker-compose.yml`의 `x-cache-redis-nodes` 앵커 하나가
`CACHE_REDIS_NODES`(ai)와 `RECOMMENDATION_CACHE_REDIS_NODES`(api)에 같은 값을 준다.

- **노드 수 바꾸기:** `.env`에 `CACHE_REDIS_NODES=redis-0=redis-0:6379`처럼 적으면 그 목록으로 뜬다.
  늘리려면 `redis-N` 서비스를 하나 더 두고 목록에 붙인다. 원복은 `down` 한 번이다(볼륨이 없다).
- **로컬 포트:** `redis-0` 6379 · `redis-1` 6380 · `redis-2` 6381. 호스트에서 앱을 돌릴 때는 두 서버에
  `redis-0=localhost:6379,redis-1=localhost:6380,redis-2=localhost:6381`을 같은 값으로 준다.

노드당 컨테이너 상한은 **400 MiB**이고 [`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)의
Redis 3노드 몫 1.2 GiB를 셋이 나눠 집행한다. **`maxmemory`를 300 MB로 컨테이너 상한보다 낮게 명시하고
정책을 `allkeys-lru`로 준다** — 안 걸면 캐시가 이웃 컨테이너를 밀어내고, 정책이 없으면 기본값이
`noeviction`이라 가득 찬 순간 저장이 실패한다.

**Redis 노드에는 볼륨도 영속 설정도 없다(`--save ""`).** 배포가 온디맨드라
([ADR-003](../../_docs/decisions/ADR-003-on-demand-deployment.md)) 재기동마다 캐시가 비는 것이
기본 동작이고, 그건 미스일 뿐 장애가 아니다. **`api`는 Redis 노드를 `depends_on`으로 기다리지 않는다** —
캐시가 없어도 앱은 떠야 한다(fail-open,
[ADR-012](../../_docs/decisions/ADR-012-semantic-cache-similarity-backend.md) 5절).

**`ai` 컨테이너에는 측정 회차의 arm 노브가 통과한다** — `LLM_PROVIDER` · `LLM_STUB_LATENCY_MS`
(#175)와 `EMBEDDING_BACKEND` · `EMBEDDING_MAX_CONCURRENCY`(#177)다. 저장소 루트 `.env`에 적고
`--env-file`로 넘기면 그대로 컨테이너에 들어간다.

```bash
# 부하 회차 — 실호출 없이 고정 지연 스텁으로 돈다
LLM_PROVIDER=stub docker compose --env-file ../../.env -f docker-compose.yml -f docker-compose.local.yml up -d ai
curl -s http://localhost:8000/internal/metrics | grep recommendation_llm_config_info

# 임베딩 계층을 고정한 회차 — 임베딩 CPU가 아니라 큐를 재려는 회차다(ADR-013 결정 5번)
EMBEDDING_BACKEND=stub docker compose --env-file ../../.env -f docker-compose.yml -f docker-compose.local.yml up -d ai
curl -s http://localhost:8000/internal/metrics | grep recommendation_embedding_config_info
```

**무엇으로 떴는지는 설정 파일이 아니라 `/internal/metrics`에서 확인한다.** 위 두 줄이 각각 회차
스냅샷의 입력이고([`ARCHITECTURE.md` 8절](../../_docs/updatable/ARCHITECTURE.md)), 호출 카운터는
첫 호출 뒤에야 생기므로 부하 전 스냅샷에는 없다. 스텁인 줄 알고 돌린 실호출 1회가 약 40만 원이다.

**큐 회차에는 노브가 넷 더 붙는다** (#119, [`contracts/load-test.md`](../../_docs/updatable/contracts/load-test.md) 2·3절).

| 환경변수 | 컨테이너 | 큐 회차 값 | 빠지면 |
| --- | --- | --- | --- |
| `RETRIEVAL_MAX_DISTANCE` | `ai` | `2.0` | 스텁 임베딩이 근거를 못 찾아 전 요청이 `NO_EVIDENCE`(약 70ms)로 끝나고, LLM 스텁 지연이 한 번도 안 걸린다 |
| `CACHE_WRITE_ENABLED` | `ai` | `false` | 조회를 꺼도 AI 서버가 응답마다 `semantic_cache`·Redis에 쓴다. 그 upsert가 Chroma 부하에 섞인다 |
| `RECOMMENDATION_CACHE_LOOKUP_ENABLED` | `api` | `false` | 캐시 off로 적힌 회차가 실제로는 캐시가 켜진 채 돈다. `recommendation_cache_config_info{lookup_enabled}`가 잡는다 |

| `SPRING_THREADS_VIRTUAL_ENABLED` | `api` | arm D만 `true` | arm D 이름으로 arm A가 돈다. `tomcat.threads.config.max`가 `-1`이 아니면 가드가 잡는다 |

넷 다 #119 · #334 전까지 compose가 넘기지 않아 **`.env`에 적어도 조용히 무시됐다.** 기본값은 운영값
(`0.38` · `true` · `true` · `false`) 그대로다. 앞의 셋은 AI `recommendation_retrieval_config_info` ·
`recommendation_cache_write_config_info`와 앱 `recommendation_cache_config_info`로 적용값이 드러나고,
`round_snapshot.py --phase before`가 어긋나면 멈춘다(`contracts/load-test.md` 7절).
배포 스택에서는 같은 이름을 `app_arm_knobs`로 준다(`infra/terraform/ssm.tf`).

`ai` 컨테이너의 메모리 상한은 **1.5 GiB**다 —
[`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)이 FastAPI + `EmbeddingProvider`에
잡아 둔 값 그대로다. 모델이 붙기 전(#26)에도 이 값으로 두는 이유는, 지금 크기에 맞춰 낮게
잡았다가 나중에 올리면 그 값이 **예산이 아니라 사후 조정치**가 되기 때문이다.

## 브로커(Kafka) — 프로파일 뒤에 있다

**2차 큐 구현체(#29)가 붙을 브로커다.** KRaft 모드 단일 브로커이고 **ZooKeeper 컨테이너가 없다**
([ADR-010](../../_docs/decisions/ADR-010-queue-broker-kafka-revised.md)). 값의 정본은
[`contracts/queue.md` 10절 "Kafka 브로커 값"](../../_docs/updatable/contracts/queue.md)이다.
**발행·소비 코드는 아직 없다**(#192 · #197).

```bash
docker compose --env-file ../../.env --profile kafka \
  -f docker-compose.yml -f docker-compose.local.yml up -d kafka kafka-init
docker compose --profile kafka -f docker-compose.yml -f docker-compose.local.yml logs kafka-init
```

`kafka-init`이 요청 · reply · DLQ 토픽을 만들고 종료한다(`Exited (0)`). 만들어진 파티션 수는
그 로그의 `PartitionCount`가 말해 준다 — 설정 파일이 아니라 여기서 확인한다.

**`--profile kafka`가 없으면 뜨지 않는다. 그게 의도다.** 공통 파일은 앱 인스턴스 배치
(`docker-compose.app.yml`)도 겹쳐 쓰므로, 프로파일이 없으면 부팅의 `up -d` 한 번에 브로커가
앱 인스턴스에 같이 뜬다. 그 순간
[`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)의 메모리 예산(8 GiB 중 6.15 GiB
사용)이 1.5 GiB 초과로 깨지고, **"브로커 인스턴스에는 Kafka만 둔다"는 `K-7`의 전제**도 함께 깨진다.

| 항목 | 값 | 집행하는 자리 |
| --- | --- | --- |
| heap | `-Xms1g -Xmx1g` | `KAFKA_HEAP_OPTS` — 7절 브로커 표의 "Kafka JVM heap 1.0 GiB" |
| 컨테이너 상한 | 1.5 GiB | `mem_limit`. 4 GiB 중 남는 2.0 GiB가 **페이지 캐시로 비워 두는 몫**이다 |
| 파티션 수 | `RECOMMENDATION_DISPATCH_PARALLELISM`(기본 3) | `kafka-init`의 `--partitions`와 `api`의 컨슈머 동시성이 **같은 환경변수 하나**를 읽는다 |

**heap을 명시하는 이유는 이웃 컨테이너가 아니라 페이지 캐시다.** Kafka가 로그 세그먼트를 페이지
캐시로 읽는 구조라, 4 GiB에서 heap을 놔두면 캐시 몫이 줄어 디스크를 더 치고 **그 차이가 `K-7`
수치에 섞인다.** 개발기 메모리가 모자라면 **heap을 내리지 말고** 다른 컨테이너를 내린다 —
내리는 순간 그 값은 예산이 아니라 사후 조정치가 된다.

**파티션 수를 바꾸려면 토픽을 다시 만들어야 한다.** 파티션은 줄일 수 없고, 늘리는 것도 기존
토픽에 `--alter`를 거는 대신 빈 브로커에서 다시 만드는 쪽이 회차 간 입력 동일성에 맞는다
([`ARCHITECTURE.md` 9절](../../_docs/updatable/ARCHITECTURE.md) "Kafka 토픽 · 오프셋 → 폐기").

```bash
docker compose --env-file ../../.env --profile kafka \
  -f docker-compose.yml -f docker-compose.local.yml down -v
RECOMMENDATION_DISPATCH_PARALLELISM=6 docker compose --env-file ../../.env --profile kafka \
  -f docker-compose.yml -f docker-compose.local.yml up -d kafka kafka-init
```

**호스트에서 붙는 포트는 9092가 아니라 29092다.** 컨테이너끼리 쓰는 리스너는 자기 주소를
`kafka:9092`로 광고해서, 호스트가 그 이름을 풀지 못한다. 그래서 호스트용 리스너(`EXTERNAL`)를
따로 두고 로컬 override에서 그 포트만 내보낸다. **브로커 인스턴스 배치도 같은 포트를 연다** —
앱 인스턴스의 Spring도 컨테이너 네트워크 밖에서 붙는 클라이언트라 사정이 같다(아래).

**토픽 자동 생성은 꺼져 있다.** 켜 두면 이름을 한 글자 틀린 발행이 실패하지 않고 파티션 1개짜리
토픽을 새로 만들어서, `parallelism`을 올린 회차가 실제로는 파티션 1로 돈다.

## 브로커 인스턴스 스택 — 부팅이 띄운다 (#197)

**사람이 띄우는 절차가 없다.** 앱 인스턴스와 같다 — 이 인스턴스에도 SSH도 SSM 세션도 없으므로
배포가 부팅 경로에 있고([`broker-user-data.sh.tftpl`](../terraform/broker-user-data.sh.tftpl)),
`scripts\ops\start-stack.ps1 -WithBroker`가 인스턴스를 만드는 것이 곧 배포다.

부팅이 실행하는 명령은 이것과 같다 — **파일 두 개와 `--profile kafka`를 항상 함께 준다.**

```bash
docker compose --env-file /opt/broker/.env --project-name compose \
  -f docker-compose.yml -f docker-compose.broker.yml --profile kafka up -d
```

| 단계 | 무엇 | 어디를 지나나 |
| --- | --- | --- |
| ① | NAT 대기 | 앞단 인스턴스가 떠 있어야 한다 |
| ② | Docker 설치 · Compose 플러그인 | `dnf` · GitHub 릴리스 → **앞단 NAT** |
| ③ | compose 파일 내려받기 | `s3://<상태 버킷>/deploy/` → **S3 Gateway** |
| ④ | `/opt/broker/.env` 작성 — 광고 주소 · 파티션 수 | 인스턴스 내부 (**SSM을 읽지 않는다**) |
| ⑤ | `pull` → `up -d` → Kafka가 `healthy`가 될 때까지 대기 | 공개 레지스트리 → 앞단 NAT |
| ⑥ | 토픽 세 개와 파티션 수 확인 · **메모리 실측** | 인스턴스 내부 |

- **다섯 서비스를 `!reset`으로 지운다.** 공통 파일은 앱 인스턴스 배치도 겹쳐 쓰는 정의 모음이라,
  지우지 않으면 `up -d` 한 번에 앱 컨테이너들이 여기 같이 뜬다 — 4 GiB에 8 GiB 배치를 올리는
  것이고 **"브로커 인스턴스에는 Kafka만 둔다"는 `K-7`의 전제**가 그 자리에서 깨진다.
- **광고 주소를 `:?`로 요구한다.** 공통 파일의 기본값(`localhost`)이 그대로 나가면 앱 인스턴스의
  Spring이 자기 자신에게 붙으려 하고, 증상은 "배포에서만 요청이 전부 저하"다.
- **`.env`의 `POSTGRES_PASSWORD` · `JWT_SECRET`은 더미다.** compose는 `up` 대상을 고르기 전에
  파일 전체를 보간하므로, 값이 없으면 `kafka`만 띄우는 명령도 파싱 단계에서 거부된다. 이
  인스턴스에서 그 값을 읽는 경로는 없다 — 해당 서비스가 `!reset`으로 지워져 컨테이너 자체가
  만들어지지 않는다.
- **무엇으로 떴는지는 `boot/<인스턴스 ID>.json`에 남는다** — `brokerHealth` · `topicStatus` ·
  `partitions` · `advertisedListener` · `memAvailableMb` · `kafkaMemMb`. **부팅 중에 볼 수
  있는 경로는 이 기록뿐이다** — 뜬 뒤에 들어가 보는 것은 SSM 셸이다(#165,
  [`scripts/ops/README.md`](../../scripts/ops/README.md)).

**첫 기동 실측(2026-09-15): `deployStatus=ok` · `deploySeconds=81` · `partitions=3` ·
`memAvailableMb=2983` · `kafkaMemMb=299.4`** (NAT 대기 10초 포함). 페이지 캐시 산정
2,048 MB보다 935 MB 더 남았다 —
[`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md) 브로커 표.

## 부하 발생기 스택 — 부팅이 띄운다 (#208)

**사람이 띄우는 절차가 없다.** 앱·브로커와 같다 — 배포가 부팅 경로에 있고
([`loadgen-user-data.sh.tftpl`](../terraform/loadgen-user-data.sh.tftpl)),
`scripts\ops\start-loadgen.ps1`이 인스턴스 2대를 만드는 것이 곧 배포다.

**두 인스턴스가 같은 배치 파일을 받고 `--profile` 하나로 갈린다.**

```bash
# Controller 인스턴스에서
docker compose --env-file /opt/loadgen/.env --project-name loadgen   -f docker-compose.loadgen.yml --profile controller up -d

# Agent 인스턴스에서
docker compose --env-file /opt/loadgen/.env --project-name loadgen   -f docker-compose.loadgen.yml --profile agent up -d
```

| 단계 | 무엇 | 어디를 지나나 |
| --- | --- | --- |
| ① | NAT 대기 | 앞단 인스턴스가 떠 있어야 한다 |
| ② | Docker 설치 · Compose 플러그인 | `dnf` · GitHub 릴리스 → **앞단 NAT** |
| ③ | 배치 파일 내려받기 | `s3://<상태 버킷>/deploy/` → **S3 Gateway** |
| ④ | `/opt/loadgen/.env` 작성 — Controller 주소 | 인스턴스 내부 (**SSM을 읽지 않는다**) |
| ⑤ | `pull` → `up -d` → 컨테이너가 준비될 때까지 대기 | Docker Hub → 앞단 NAT |
| ⑥ | **두 대가 이어졌는지 확인** · 사양·여유 기록 | 인스턴스 내부 |

- **공통 파일(`docker-compose.yml`)을 겹쳐 쓰지 않는다.** 브로커 override와 다른 점이 여기다 —
  발생기는 공통 파일과 공유하는 서비스가 하나도 없어서, 겹쳐 쓰면 다섯 서비스를 `!reset`으로
  지우고 더미 비밀값을 채우는 장치가 전부 "여기엔 아무것도 없다"를 말하기 위한 것이 된다.
- **Controller 인스턴스에도 `NGRINDER_CONTROLLER_HOST`를 쓴다.** 자기 주소라 필요 없어 보이지만,
  compose는 `--profile`로 서비스를 고르기 **전에** 파일 전체를 보간하므로 agent 서비스의 `:?`가
  Controller 쪽에서도 평가된다. 브로커의 더미 비밀값과 같은 사정이다.
- **agent의 기동 인자가 두 벌이다.** 첫 번째(`host:80`)는 이미지의 `run.sh`가 바이너리를 받는
  주소이고, `-ch`/`-cp`는 받은 `run_agent.sh`에 넘기는 접속 대상이다. 뒤쪽을 생략하면 Controller가
  패키지에 심어 준 주소를 쓰는데, 그건 컨테이너의 **도커 브리지 IP(172.x)**라 닿지 않는다.
- **⑥이 브로커와 다르다.** 브로커는 토픽 파티션 수를 되물었고, 여기서는 Controller에게
  "agent가 몇 대 붙었냐"를 nGrinder `/agent/api`로 되묻는다 — **콘솔을 열지 않고 확인하기
  위해서다.** 로그인 쿠키가 필요해 두 번 호출한다.
- **무엇으로 떴는지는 `boot/<인스턴스 ID>.json`에 남는다** — `linkStatus` · `attachedAgents` ·
  `cpuCount` · `memTotalMb` · `memAvailableMb`. `linkStatus`가 `agents-attached`(Controller) ·
  `connected`(Agent)면 정상이다.
- **초기 계정은 admin/admin이다.** 이미지에 박힌 초기값이고 숨겨도 의미가 없다 — 콘솔에 닿는
  경로가 SSM 포트 포워딩뿐이라 인터넷에서 열리지 않는다.
- **이미지 태그를 `3.5.9`로 올리지 않는다.** `3.5.9`는 `ExposedPorts`에 `12000-12009/tcp`를
  범위 한 덩어리 키로 넣어 놔서 **compose가 컨테이너를 만들지 못한다**
  (`invalid port '12000-12009': invalid syntax`). `docker run -p`는 되고 compose는 5.5.1도
  5.3.1도 안 되며, **배치 파일에서 포트를 통째로 지워도 그대로 난다** — 원인이 파일이 아니라
  이미지다. `3.5.8`·`3.5.5`·`3.5.0`은 낱개 키로 정상이다.

**첫 기동 실측(2026-09-15):**

| | Controller | Agent |
| --- | --- | --- |
| `deployStatus` | `ok` | `ok` |
| `linkStatus` | `agents-attached` (`attachedAgents=1`) | `connected` |
| 배포 소요 | 79초 | 84초 |
| 구간 | Docker 38 / pull 8 / up 1 / 헬스 대기 30 | Docker 37 / pull 5 / up 0 / 대기 40 |
| 기동 직후 여유 메모리 | 2,643 MB / 3,819 MB | 3,213 MB / 3,819 MB |

두 대 다 Private Subnet이고 Public IP가 없다(`describe-instances`로 확인).

## 앱 인스턴스 스택 — 부팅이 띄운다

**사람이 띄우는 절차가 없다.** 이 인스턴스에는 SSH도 SSM 세션도 없으므로(#150 · #165) 배포는
부팅 경로에 있고([`app-user-data.sh.tftpl`](../terraform/app-user-data.sh.tftpl)),
`scripts\ops\start-stack.ps1` 한 줄이 인스턴스를 만드는 것이 곧 배포다.

부팅이 실행하는 명령은 이것과 같다 — **파일 두 개를 항상 함께 준다.**

```bash
docker compose --env-file /opt/app/.env --project-name compose \
  -f docker-compose.yml -f docker-compose.app.yml up -d
```

| 단계 | 무엇 | 어디를 지나나 |
| --- | --- | --- |
| ① | NAT 대기 | 앞단 인스턴스가 떠 있어야 한다 |
| ② | Docker 설치 · Compose 플러그인 | `dnf` · GitHub 릴리스 → **앞단 NAT** |
| ③ | compose 파일 내려받기 | `s3://<상태 버킷>/deploy/` → **S3 Gateway** |
| ④ | SSM 조회 → `/opt/app/.env` (`0600`) | SSM → **앞단 NAT** |
| ⑤ | ECR 로그인 · `pull` (수신 987 MiB) | ECR API → NAT, **ECR 레이어 → S3 Gateway**, 공개 레지스트리 이미지 → NAT (#188) |
| ⑥ | ~~벡터 스냅샷 복원~~ — **AI 인스턴스로 옮겼다**(#341, 아래 "AI 인스턴스 스택") | — |
| ⑦ | `up -d` → 헬스체크가 전부 `healthy`가 될 때까지 대기 | 인스턴스 내부 |

- **`build:`를 `!reset`으로 지운다.** 인스턴스에서 빌드하지 않는다(`ecr.tf`) — 2 vCPU · 8 GiB는
  [`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)이 이미 컨테이너별로 배분해 놨다.
- **compose 파일은 S3로 실려 온다.** 저장소가 인스턴스에 없고, `user_data`에 실으면 16 KB
  상한을 넘는다(#230). 객체는 `app.tf`가 저장소 파일에서 그대로 올리므로 두 벌이 되지 않는다.
- **compose 파일을 고치면 인스턴스가 다시 만들어진다.** 파일 해시가 `user_data`에 들어 있어
  `apply`가 `user_data_replace_on_change`를 건드린다. 갱신 방식이 재생성인 것은 이미지 태그도
  같다 — SSM의 `IMAGE_TAG`를 바꾸고 `terraform apply`다.
- **무엇으로 떴는지는 `boot/<인스턴스 ID>.json`에 남는다** — `imageTag` · `composeRevision` ·
  `deployStatus` · `deploySeconds` · `containersHealthy`. **부팅 중에 볼 수
  있는 경로는 이 기록뿐이다** — 뜬 뒤에 들어가 보는 것은 SSM 셸이다(#165,
  [`scripts/ops/README.md`](../../scripts/ops/README.md)).

```bash
aws s3 cp s3://$(terraform output -raw state_bucket_name)/boot/<인스턴스 ID>.json -
```

**첫 기동 실측(2026-09-12): `deployStatus=ok` · `deploySeconds=117` · `containersHealthy=5/5`**
(헬스체크 대기 30초 포함, `imageTag=latest`). 같은 기록의 `natWaitSeconds`는 10초,
원본 복원은 4초였다. 이미지 pull이 어느 경로로 나갔는지는 아직 안 쟀다(#188).
(#341 이전 배치의 값이다 — 그때는 `ai` · `chroma`까지 다섯 컨테이너였다.)

## AI 인스턴스 스택 — 부팅이 띄운다 (#341)

**FastAPI와 Chroma만 올라간다**([ADR-034](../../_docs/decisions/ADR-034-ai-instance-split-for-main-measurement.md)).
2 vCPU 한 대에서 AI 경로의 CPU 천장이 arm A 스레드 천장과 겹쳐서 떼어 냈다. 따로 켜는 스위치는
없다 — 앱을 켜면 같이 뜬다(`infra/terraform/ai.tf`). 부팅은
[`ai-user-data.sh.tftpl`](../terraform/ai-user-data.sh.tftpl)이고 앱 인스턴스 절차에서 원본 복원 ·
회수 감시 · 스냅샷 에이전트를 뺀 모양이다.

```bash
docker compose --env-file /opt/app/.env --project-name compose \
  -f docker-compose.yml -f docker-compose.ai.yml up -d
```

- **`.env`는 앱과 같은 SSM 경로에서 만든다.** arm 노브(`LLM_PROVIDER` · `EMBEDDING_BACKEND` 등)가 AI
  쪽 설정이라 여기서 읽혀야 회차 조건이 성립한다.
- **인스턴스 경계를 넘는 포트는 둘이다** — 앱의 Spring이 AI의 8000으로(`RECOMMENDATION_AI_BASE_URL`),
  AI의 FastAPI가 앱의 Redis 6379 · 6380 · 6381로(`CACHE_REDIS_NODES`). 두 주소 모두 고정 사설 IP
  (`network.tf`의 `app_private_ip` · `ai_private_ip`)라 부팅이 `.env`의 `AI_HOST` · `APP_HOST`로 채운다.
  SG 규칙은 따로 없다 — 두 인스턴스가 같은 앱 SG라 `app_self`가 연다.
- **부팅 기록은 `boot/<인스턴스 ID>.json`에 `role: ai`로 남는다** — `deployStatus` · `vectors` ·
  `memAvailableMb` 등. `start-stack.ps1`이 앱 기록 앞에 같이 보여 준다.

**벡터 복원에는 버전 가드가 걸린다**([ADR-014](../../_docs/decisions/ADR-014-on-demand-state-persistence.md)).
스냅샷 경로의 `<모델>@<리비전>/<chunkerVersion>`을 **방금 받은 `ai` 이미지에게 물어서** 만들고,
없으면 되살리지 않는다. `vectors` 값이 그 판정을 말해 준다 — `restored` ·
`skipped-no-snapshot`(아직 적재 전, #136) · `skipped-version-mismatch`(모델이 바뀌었다) ·
`skipped-unknown-embedding`(이미지에 물어보지 못했다). **재생성 폴백은 여기서 돌지 않는다.**

## 앞단 인스턴스 스택 — 공개 진입점

**앱 인스턴스와 마찬가지로 사람이 띄우는 절차가 없다.** 부팅
스크립트([`edge-user-data.sh.tftpl`](../terraform/edge-user-data.sh.tftpl))가 NAT을 켠 뒤
이 두 파일을 `/opt/edge/`에 쓰고 `up -d`한다.

| 단계 | 무엇 | 왜 이 순서인가 |
| --- | --- | --- |
| ① | NAT(`iptables`) | **여기가 먼저다.** 앱 인스턴스가 NAT을 기다리며 `natWaitSeconds`를 재고 있다 |
| ② | Docker 설치 · Compose 플러그인(`aarch64`) | 앞단은 `t4g.small`(Graviton)이다 |
| ③ | NAT 규칙 재확인 | Docker가 `FORWARD` 체인을 다시 쓰고 정책을 `DROP`으로 바꾼 직후다 |
| ④ | 파일 쓰기 → `up -d` → `/healthz` 200 확인 | 앱이 없어도 여기까지는 성공해야 한다 |

**공개 범위는 설정 파일에 적혀 있다.**

| 경로 | 처리 | 왜 |
| --- | --- | --- |
| `/api/**` 등 나머지 전부 | 앱 Spring(8080)으로 `proxy_pass` | 추천 API와 인증 API가 공개 대상이다 |
| `/healthz` | 앞단이 직접 200. `access_log off` | 앞단이 살아 있는지 밖에서 보는 유일한 경로([`ARCHITECTURE.md` 8절](../../_docs/updatable/ARCHITECTURE.md)) |
| `/actuator` · `/swagger-ui` · `/v3/api-docs` | 404 | Actuator에는 인증이 없다(ADR-008). 막는 수단이 망 구성이고 **그 집행 지점이 여기다** |

- **앱이 아직 없으면 502가 아니라 503 `app instance not deployed yet`이 나간다.** `error_page`로
  받아 #18이 쓰던 문구를 그대로 유지한다 — 진단하는 사람이 "프록시는 붙었는데 뒤가 없다"를
  바로 읽을 수 있어야 한다.
- **프록시 타임아웃은 30초다.** `Q-8`의 응답 대기 예산(5초, #212 확정)보다 길어야 한다. 짧으면 Nginx가
  먼저 끊어 `S-04` 저하 응답 대신 502가 나가고, 그 순간 측정 대상이 큐가 아니라 프록시가 된다.
- **앱 주소는 고정 사설 IP `10.20.10.10`이다**(`network.tf`의 `app_private_ip`). `aws_instance.app`을
  참조하면 edge가 app에 의존해 **apply 순서가 app → edge로 뒤집히고**, 그러면 앱이 부팅하는 동안
  NAT이 없어 `natWaitSeconds`가 길어진다.
- **앱 SG에 규칙을 추가하지 않았다.** 앱 SG의 인바운드는 이미 "앞단 SG에서 오는 것 전부"다
  (`network.tf`의 `app_from_edge`). 연 것은 `docker-compose.app.yml`의 `api` 8080 하나뿐이다.

설정만 고쳤을 때도 **인스턴스가 다시 만들어진다.** 파일 내용이 `user_data`에 들어 있어
`apply`가 `user_data_replace_on_change`를 건드린다 — 앱 인스턴스와 같은 규약이다.

**설정 문법은 앱 없이도 로컬에서 확인된다.**

```bash
cd infra/compose
APP_UPSTREAM=127.0.0.1:8080 docker compose -f docker-compose.edge.yml run --rm nginx nginx -t
```

**NAT이 살아 있는지는 앞단이 아니라 앱의 부팅 기록이 말한다.** 앞단에는 셸도 인스턴스
프로파일도 없어 스스로 남길 곳이 없다 — `boot/<인스턴스 ID>.json`의 `natWaitSeconds`가 짧으면
③이 제대로 돈 것이고, 600(상한)이면 Private에서 나가지 못한 것이다.

## 값이 어디서 오나 — 로컬은 `.env`, 배포는 SSM

**앱 인스턴스에는 저장소 루트의 `.env`가 없고 넣을 경로도 없다.** 그래서 배포 쪽 값은 SSM
Parameter Store의 `/cbnu-frontier/app/` 아래에 두고([`infra/terraform/ssm.tf`](../terraform/ssm.tf), #185),
부팅이 그 경로를 일괄 조회해 인스턴스 위에 `.env`를 만든다(#186).

| | 로컬 | 배포(앱 인스턴스) |
| --- | --- | --- |
| 값의 자리 | 저장소 루트 `.env` (`.env.example`이 목록) | SSM `/cbnu-frontier/app/<변수 이름>` |
| 비밀값을 넣는 사람 | 사람이 `.env`에 직접 | 사람이 `aws ssm put-parameter`로 한 번 |
| 회차 arm 노브 | `LLM_PROVIDER=stub docker compose ...` | `terraform apply -var 'app_arm_knobs={...}'` (또는 `start-stack.ps1 -ArmKnobs`) |
| compose에 들어가는 법 | `--env-file ../../.env` | 부팅이 만든 인스턴스 위 `.env` |

**파라미터 이름의 마지막 마디가 환경변수 이름과 글자까지 같다.** 매핑 표가 없으므로
`.env.example`에 변수를 추가하면 `ssm.tf`에도 같은 이름을 추가한다.

**비밀값의 실제 값은 Terraform이 관리하지 않는다.** `ssm.tf`는 `__UNSET__` placeholder로 선언만
하고 `ignore_changes`로 사람이 넣은 값을 보존한다 — 코드에 적으면 state(S3)에 평문으로 남는다.
값이 아직 안 들어왔으면 **부팅 기록(`boot/<인스턴스 ID>.json`)이 그 사실을 남긴다.** 빈 값으로
조용히 뜨는 것보다 낫다는 점에서 위 `:?` 규약과 같은 논리다.
