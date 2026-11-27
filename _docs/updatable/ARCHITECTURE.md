# 아키텍처

> ⚠️ **현재 상태: 3절(데이터 흐름)과 다이어그램 세 장이 채워졌다** (#78로 #21 종료).
> 5절 캐시 계층의 **상세**만 11월 착수 시 채운다 — 위치와 구성은 이미 고정돼 있다.
> 나머지 절은 채워져 있지만 **실측 전 산정치**가 섞여 있고, 그런 값은 해당 절에 근거와
> 검증 Issue를 같이 적어 뒀다. 개발하면서 초기 기획과 달라지면 그때 해당 절을 고친다.
>
> **3절의 다이어그램 세 장이 이수계획서 산출물 "인프라 아키텍처 다이어그램 설계본"의 실물이다** (#78).
> 결과보고서와 발표 자료가 그 그림을 그대로 재사용한다.
>
> 이수계획서가 약속한 구조는 [`../constant/이수계획서-제출본.md`](../constant/이수계획서-제출본.md)에 있다.
> **그건 약속이지 현행 설계가 아니다.** 여기가 현행이다.

---

## 1. 시스템 구성

> 근거: [ADR-003](../decisions/ADR-003-on-demand-deployment.md)(온디맨드·인스턴스 산정) (#74).
> 리소스 정의는 #18·#22, 구성도는 [3.1](#31-시스템-구성도).

### 컴포넌트와 책임

| 컴포넌트 | 책임 | 형태 | 배치 |
| --- | --- | --- | --- |
| **Nginx** | 유일한 진입점. 리버스 프록시. Private Subnet의 아웃바운드 경유지(수단은 #18) | 컨테이너 | **Public Subnet · 앞단 인스턴스** |
| **Spring Boot** | HTTP, `DeferredResult`, 대기 레지스트리, 큐 발행, Redis 일관된 해싱 라우팅(본문 조회), 응답 조립 | 컨테이너 | Private · 앱 인스턴스 |
| **FastAPI** | `cache/lookup`, 질의 정규화, RAG 검색, LLM 프로바이더 계층, **`EmbeddingProvider` 1회 로드** | 컨테이너 | **Private · AI 인스턴스** (#341) |
| **Chroma** | `rag_documents` · `semantic_cache` 두 컬렉션 | 컨테이너 (**서버 모드**) | **Private · AI 인스턴스** (#341) |
| **Redis** | `semantic-cache:response:*` · `semantic-cache:exact:*` + TTL | 컨테이너 3노드 (#143, 해시 링은 Spring · FastAPI 양쪽) | Private · 앱 인스턴스 |
| **PostgreSQL** | 회원 도메인 영속화(`users`) 하나. **추천 경로는 여기를 지나가지 않는다** | 컨테이너 | Private · 앱 인스턴스 |
| **Kafka** | 2차 브로커 (KRaft 단일 브로커 · 다중 Partition) | 컨테이너 | **Private · 브로커 인스턴스 (11월~)** |
| **적재 배치** | 수집 · 정제 · 청크 · 임베딩 → `rag_documents` | 일회성 잡 | Private · AI 인스턴스 — Chroma 옆 (**온라인 경로와 분리**, #341) |
| **nGrinder** | 부하 발생 (Controller + Agent) | 인스턴스 | **Private · 측정 대상 밖 (11월~)** |

**PostgreSQL은 회원만 담는다.** 추천 응답은 질문만의 함수이고(`SPEC.md` `S-06`) 검색 대상은
Chroma에, 캐시는 Redis에 있다. **DB가 측정 경로 위에 없다는 뜻이고, 그래서 부하 테스트 중
커넥션 풀은 사실상 논다** — #39의 "커넥션 풀 전후 비교"가 잴 대상이 얇다는 사실을
[ADR-018](../decisions/ADR-018-rdb-for-member-domain.md)에 적어 뒀다. **측정할 게 생기라고
추천 경로에 DB를 끼워 넣지 않는다.** 그러면 `S-06`과 5절의 캐시 키 전제가 함께 흔들린다.

**Chroma를 FastAPI에 임베드하지 않고 서버 모드 컨테이너로 둔다.** 같은 컬렉션을 온라인
경로(`cache/lookup`·RAG 검색)와 오프라인 적재 배치가 **동시에** 열기 때문이다. 임베드 모드는
같은 저장소를 두 프로세스가 잡는 구성이라, 1만 건 적재 중에 조회가 들어오면 잠금으로 막히거나
조용히 낡은 인덱스를 읽는다. 프로세스는 나뉘어도 **`EmbeddingProvider`는 여전히 하나다** —
나뉘면 안 되는 건 벡터를 *만드는* 쪽이지 *담는* 쪽이 아니다 (5절, ADR-013).

**FastAPI와 Chroma는 앱 인스턴스가 아니라 AI 인스턴스에 둔다** ([ADR-034](../decisions/ADR-034-ai-instance-split-for-main-measurement.md), #341).
2 vCPU 앱 인스턴스에서 AI 경로의 CPU 천장(약 160~215 TPS)이 arm A 스레드 천장(약 177 TPS)과
같은 자리였다(#335). 같이 두면 #35가 스레드 전략이 아니라 CPU를 잰다. **Redis와 PostgreSQL은
앱에 남는다** — FastAPI가 Redis에 붙으려고 인스턴스 경계를 넘고(앱 NIC의 6379 · 6380 · 6381),
Spring이 FastAPI에 붙으려고 반대로 넘는다(AI NIC의 8000). 두 주소 모두 고정 사설 IP라
(`network.tf`) 두 인스턴스는 서로를 참조하지 않고 어느 순서로든 뜬다. AI 인스턴스에 따로
켜는 스위치는 없다 — 앱과 한 몸이다(`ai.tf`).

### 망 구성 — Public IP는 끝까지 하나다

방식 비교 `#474`의 관측은 요청8080과 분리된 Actuator8081을 사용한다(ADR-048).
사설 앱 NIC의8081은 관측 SG에서만 읽는다. 공개 Nginx 경로와 추천 API는 그대로다.
기본 `app_management_port=8080`은 기존 KPI·일반 배치를 유지하고, 새 진단만8081로 고정한다.

```
Internet
  │
  ├──────────────────────────── IGW
  │                              │
  └─ VPC  10.20.0.0/16           │
       │                         │
       ├─ Public Subnet  10.20.0.0/24  (ap-northeast-2d)
       │    └─ 앞단 인스턴스        ← 이 프로젝트의 유일한 Public IPv4
       │         ├─ Nginx          공개 진입점
       │         └─ NAT 겸용        ↰ Private의 0.0.0.0/0이 이 ENI를 가리킨다
       │
       ├─ Private Subnet 10.20.10.0/24 (ap-northeast-2d)   (Public IP 없음)
       │    ├─ 앱 인스턴스   .10    Spring · Redis 3노드 · PostgreSQL
       │    ├─ AI 인스턴스   .40    FastAPI · Chroma             (#341)
       │    ├─ 브로커 인스턴스       Kafka                      (11월~)
       │    └─ 부하 인스턴스         nGrinder Controller·Agent   (11월~)
       │
       └─ S3 Gateway 엔드포인트  ← S3만 앞단을 거치지 않는다 (무과금)
```

**실제 구성과 확인 결과는 [`260909-vpc-egress-verification.md`](../reports/raw/260909-vpc-egress-verification.md)에 있다** (#18).

- **Public IPv4를 갖는 리소스는 앞단 인스턴스 하나뿐이다.** 이수계획서가 "Nginx에만 단일 Public
  IP를 부여하고 코어 시스템은 Private Subnet에 격리"로 약속한 항목이고, `K-6`의 서술 근거다.
  ADR-003의 월별 IPv4 비용이 **4개월 내내 IP 1개분**인 것도 이 구성을 전제로 계산된 값이다.
- **그래서 Nginx는 앱 인스턴스에 얹지 않고 자기 인스턴스에 둔다.** 같은 인스턴스에 얹으면 그
  인스턴스가 Public Subnet에 있어야 하고, 그 순간 Spring·FastAPI·Redis가 전부 공인망에 함께
  놓여 위 약속이 이름만 남는다. ADR-003이 이미 "**Nginx 인스턴스** NAT 겸용"이라고 쓴 것도
  같은 전제다 — NAT은 자기 자신을 대신할 수 없으므로 별도 인스턴스여야 성립한다.
- **관리형 로드밸런서(ALB/NLB)를 쓰지 않는다.** 시간당 과금이 붙고, 계획서가 명시적으로
  Nginx 직접 구축을 택한 항목이다.
- **아웃바운드 수단은 앞단 인스턴스 NAT 겸용으로 확정됐다** ([ADR-021](../decisions/ADR-021-private-egress-nat-instance.md), #18).
  VPC 엔드포인트는 대체재가 아니었다 — **LLM API·컨테이너 이미지·모델 가중치·TourAPI가 전부
  AWS 밖**이라 엔드포인트로는 나가지 못한다. 다만 **S3 Gateway 엔드포인트는 무과금이라 같이
  붙였고**, 상태 스냅샷 복원(7절)이 앞단 `t4g.small`의 NIC를 지나지 않게 한다.
  **NAT Gateway는 쓰지 않는다** (월 46,000원, 7절).
- **앞단이 꺼져 있으면 Private에 기본 경로가 없다.** 경로를 앞단 인스턴스와 같은 토글에 묶어,
  나갈 곳이 없는데 경로만 남는 블랙홀 상태를 만들지 않는다.
- **AZ는 `ap-northeast-2d` 하나다.** 네 인스턴스 타입 모두 이 AZ가 최저 Spot 단가이고 배치
  점수도 최고 구간이다([spot-probe 원본](../reports/raw/260909-spot-probe-ap-northeast-2.md) 3·4절).
  다중 AZ로 가지 않는 이유는 ① 온디맨드 시연·측정용이지 HA 대상이 아니고(ADR-003),
  ② NAT 겸용 앞단이 한 대뿐이라 다른 AZ는 AZ를 건너 나가며 $0.01/GB가 붙고,
  ③ 관리형 로드밸런서를 쓰지 않아 다중 AZ가 사 주는 것이 없어서다.
- **Elastic IP를 쓰지 않는다.** 유휴 EIP는 붙어 있지 않아도 과금되는데 온디맨드 구성에서는
  꺼져 있는 시간이 대부분이다. 대가로 **기동할 때마다 Public IP가 바뀐다** —
  시연 URL은 `terraform output edge_public_ip`로 그때 확인한다(`SPEC.md` "배포 성격").

### 부하 발생기는 측정 대상 위에 올리지 않는다

**nGrinder는 본 측정 회차(11월~)에만, 별도 인스턴스로 띄운다.** 앱 인스턴스나 브로커 인스턴스에
얹으면 부하 발생기가 측정 대상의 2 vCPU를 나눠 쓰게 되고, 그 순간 `K-1`~`K-3`이 무엇을 잰 값인지
설명할 수 없다. `K-7`의 1차·2차 비교도 발생기 부하가 회차마다 달라지면 성립하지 않는다.

**10월 예비 회차(#119)는 여기에 해당하지 않는다.** 축소 VUser · 단일 호스트로 병목의 위치만
찾는 회차라 전용 발생기 인스턴스를 띄우지 않는다. 대신 그 회차의 수치는 `K-1`~`K-3`의 증빙이
아니다 (`SPEC.md` "측정 회차" 절, [ADR-019](../decisions/ADR-019-measurement-schedule-shift.md)).

- **Private Subnet에 둔다.** 공인 IP를 붙이면 IPv4 과금이 늘고 위의 "IP는 하나" 구성이 깨진다.
  **Controller 웹 UI는 SSM Session Manager 포트 포워딩으로 접근한다** (#208, `scripts/ops/loadgen-ui.ps1`).
  착수 전에는 "앞단 인스턴스 경유"로 적혀 있었는데, 앞단의 80 포트가 `0.0.0.0/0`이라
  (`infra/terraform/network.tf`) 거기 경로를 얹으면 **기본 계정(admin/admin)의 콘솔이 그대로
  인터넷에 열린다.** 포트 포워딩은 앞단 설정을 건드리지 않고 발생기를 내리면 함께 사라진다.
- **부하는 Nginx를 지나간다.** Nginx도 시스템의 일부다. 다만 앞단 인스턴스가 먼저 포화하면
  큐가 아니라 프록시를 측정하게 되므로, **측정 회차마다 앞단 인스턴스의 CPU를 같이 기록한다**
  (8절). 포화하면 사양을 올리거나 그 회차만 Spring 직접 호출로 분리한다.
- **발생기 사양은 VUser 1,000에 여유가 있다.** NHN 운영 기준 **2코어 · 4GB agent 1대가 VUser
  2,000**을 처리하므로 `c7i-flex.large`(2 vCPU · 4GB) 2대면 충분하다. 2026-09-07 자문에서 나온
  "노트북으로 돌리면 과부하를 제대로 못 준다"는 지적에 대한 답이 이 구성이다.
- **arm64는 쓸 수 없다 — 확인 완료(2026-09-15, #208).** `docker manifest inspect`가
  `ngrinder/controller`·`ngrinder/agent` 모두 **단일 매니페스트 `linux/amd64`만** 돌려준다
  (`latest`도 같다). 그래서 발생기는 x86 `c7i-flex.large` 2대다 — 브로커와 같은 타입이라
  단가 근거(ADR-023)를 그대로 쓴다. 시간당 단가 차이는 `K-6`에 영향이 없다.
- **이미지 태그는 `3.5.8`로 고정한다.** 최신인 `3.5.9`는 `ExposedPorts`가 깨져 있어 compose가
  컨테이너를 만들지 못한다 — 근거와 증상은
  [`infra/compose/docker-compose.loadgen.yml`](../../infra/compose/docker-compose.loadgen.yml).
- **구성은 Controller 1대 + Agent 1대다** (#208). agent 1대가 VUser 2,000을 덮으므로 목표
  VUser 1,000에는 이 한 대로 여유가 있고, Controller에 agent를 겸하게 하면 **발생 부하 자체가
  회차마다 달라진다.** 어느 쪽이든 2대를 넘기지 않는다 — 넘기면 비용 재산정이 필요하다.
- **발생기 자신의 CPU를 회차마다 기록한다** (`scripts/ops/loadgen-vitals.ps1`). `c7i-flex`는
  기준 CPU 40%를 넘겨 오래 돌면 스로틀이 걸려 **부하가 조용히 줄어든다** — nGrinder 리포트에는
  TPS가 낮게 나올 뿐 이유가 안 적힌다. 앞단 인스턴스 CPU를 같이 기록하는 것(8절)과 같은 이유다.

### 인증 필터체인의 위치

**인증은 메인 서버 안에만 있고, 추천 경로는 그 밖에 있다.**
가입·로그인·JWT까지만 만들고 추천 API는 `permitAll`이다. 토큰이 있어도 추천 입력으로 쓰지 않는다 —
5절의 캐시 키가 질문 임베딩 하나로 성립하는 전제(`SPEC.md` `S-06`)를 인증이 깨지 않게 하기 위해서다.
부하 테스트도 이 경로를 지나가지 않는다.
근거는 [ADR-008](../decisions/ADR-008-minimal-auth-scope.md), 범위는 `SPEC.md` "회원 인증" 절.

**단, `permitAll`은 "필터를 안 지나간다"는 뜻이 아니다.** Spring Security에서 `permitAll`은
체인을 통과시키는 결정이지 체인을 건너뛰는 설정이 아니라, 그대로 두면 VUser 1,000명의 요청이
전부 인증 필터·세션·CSRF 처리를 밟는다. **측정 대상이 아닌 코드가 측정 경로에 들어가 있는 상태**다.

그래서 **`SecurityFilterChain`을 인증 경로 전용으로 한정하고 추천 경로에는 걸지 않는다.**
`securityMatcher`로 대상을 좁히는 방식이고, 구현은 **#107**(`config/SecurityConfig` — 체인은
`/api/auth/**`에만 걸린다)이다. 이 구성이 지켜지는지는 "인증 성능은 `K-1`~`K-3`·`K-7` 어디에도
넣지 않는다"(`SPEC.md`)의 실제 조건이라, 설정을 읽어서가 아니라 **`config/AuthBoundaryTest`가
`FilterChainProxy`에게 실제 필터 목록을 물어** 확인한다. 계약은
[`contracts/auth-api.md`](contracts/auth-api.md) 4절.

## 2. 디렉터리 구조

> 근거: #75. **판단 기준은 하나다 — 교체 지점이 디렉터리에 드러나는가.**
> 이 과제는 구현을 바꿔 끼우며 비교하는 게 연구 설계라(4절·6절), 큐 구현체와 LLM 프로바이더
> 어댑터가 어디 사는지가 구조에서 보여야 한다.
>
> **여기는 1단계 경계까지다.** 실제 프로젝트 생성(Gradle 설정 · `pyproject.toml` · 의존성)은
> #23 · #25이고, 클래스·함수 수준 설계는 각 구현 Issue다.
> 착수해 보고 경계가 어긋나면 **그때 이 절을 고친다** — 이 문서는 현행 설계지 약속이 아니다.

### 최상위

```
apps/
  api/     # Spring Boot — HTTP · 대기 레지스트리 · 큐 발행 · 응답 조립
  ai/      # FastAPI — 캐시 조회 · RAG · LLM 프로바이더 · 임베딩 + 오프라인 적재 배치
infra/
  terraform/   # AWS 리소스 정의 (예산·VPC·EC2). destroy 한 줄로 원복
  iam/         # Terraform 실행용 최소 권한 정책 — 사람이 콘솔에서 적용
  compose/     # 컨테이너 배치 — 로컬 스택과 인스턴스별 배포 스택
scripts/
  ops/         # 온디맨드 기동·정지, Spot 회수 대응 (AWS CLI)
  verify/      # PR 전 검증
  measure/     # 측정 회차 전후 스냅샷 → _docs/reports/raw/
  admin/       # 교과 제출물 변환 (결과보고서 원고 → 학교 서식 hwpx)
_docs/     # 기획·개발 문서
```

**Terraform은 정의, AWS CLI는 운영 액션**으로 나눈다. 인스턴스 기동·정지는 온디맨드
운영이라 `terraform apply` 대상이 아니다([ADR-003](../decisions/ADR-003-on-demand-deployment.md)).
같은 이유로 **상태 스냅샷·복원도 `ops/`다** — 버킷은 Terraform이 정의하지만 넣고 꺼내는 건
운영 액션이다(7절, [ADR-014](../decisions/ADR-014-on-demand-state-persistence.md)).
자세한 건 [`infra/terraform/README.md`](../../infra/terraform/README.md).

**공공데이터 수집·정제·적재는 `scripts/`가 아니라 `apps/ai/batch/`에 둔다.** 적재가 만드는
벡터와 온라인 경로가 만드는 벡터는 같은 코드에서 나와야 하기 때문이다(아래 `apps/ai`, ADR-013).
**`scripts/`는 애플리케이션 코드를 갖지 않는다** — 인프라 운영과 측정, 교과 제출물 변환만 한다.

[`CONVENTIONS.md` 6절](CONVENTIONS.md)의 `cd apps/api && ./gradlew check build` ·
`cd apps/ai && ruff check . && pytest`가 아래 두 루트를 가리킨다.

### `apps/api` — Spring Boot

기준 패키지는 `kr.ac.cbnu.frontier`다. (#23에서 프로젝트를 실제로 만들 때 확정한다.)

```
apps/api/                                # Gradle 루트 — `cd apps/api`가 여기다
  src/main/java/kr/ac/cbnu/frontier/
    recommendation/                      # 측정 대상 경로
      web/         추천 Controller — DeferredResult 변환은 여기 한 곳뿐
      dispatch/    RecommendationDispatcher(인터페이스) · Command · Result · 대기 레지스트리
        inmemory/    1차 자체 큐 (#27)
        kafka/       2차 Kafka (#29)
        blocking/    동기 블로킹 기준선 — #35 arm A·B
      ai/          AI 서버 호출 클라이언트 — POST /internal/recommend (#129)
      cache/       cache/lookup 클라이언트 · Redis 일관된 해싱 라우팅 (ConsistentHashRing · RedisNodes)
      assembly/    응답 조립 · 저하 사유 표기
    auth/                                # 회원·인증 — 추천 경로 밖 (ADR-008)
                                         #   User · UserRepository (#106) · 가입·로그인·JWT (#107)
    config/                              # SecurityFilterChain(securityMatcher) · 프로퍼티 바인딩
                                         #   PasswordEncoder(BCrypt) (#106) · SecurityConfig (#107)
                                         #   OpenApiConfig — 대외 문서 메타데이터 (#108)
    observability/                       # 메트릭 이름 상수 · Actuator 노출
  src/main/resources/db/migration/       # Flyway — 스키마를 만드는 유일한 자리 (ADR-018)
  src/main/resources/static/index.html   # 시연·체감용 정적 화면 1장 (#262) — 아래
  src/test/java/...                      # 위 구조를 그대로 따른다
    docs/                                # OpenApiSnapshotTest — 대외 명세를 검증하며 저장소에 떨군다
```

- **`DeferredResult`는 `web/` 밖으로 나가지 않는다.** `dispatch/`가 서블릿 타입을 알면 두 구현체가
  웹 프레임워크에 묶여 **큐만 갈아 끼우는 `K-7` 비교가 성립하지 않는다**(4절, ADR-011).
  패키지 경계가 그 리뷰 기준을 눈에 보이게 하는 장치이고, 리뷰에 기대지 않도록 #110의
  `ArchitectureBoundaryTest`가 `./gradlew check`에서 같은 조건을 검사한다.
- **`inmemory` · `kafka` · `blocking`은 형제다.** 셋이 같은 층에서 같은 인터페이스만 구현한다.
  "전환은 설정 한 줄"이라는 말은 구조상 **이 셋 중 어느 것을 빈으로 올리느냐**는 뜻이다.
  하나가 다른 하나를 참조하면 그 순간 비교가 기울어 있다.
- **AI 호출 클라이언트(`ai/`)는 `dispatch/` 하위가 아니라 형제다**(#129). 호출자가 세 구현체
  전부라, 셋 중 하나에 두면 나머지가 그것을 참조하게 되고 그 순간 위 줄("형제는 서로를 참조하지
  않는다")이 깨져 `K-7` 비교가 기운다. 각 구현체가 자기 클라이언트를 갖는 대안은 형제 간 중복이다.
- **대기 레지스트리는 `dispatch/`에 둔다.** 등록이 발행보다 먼저여야 하고(4절), 완료·타임아웃·이탈
  정리 책임이 발행 경로와 같은 자리에 있어야 **누수를 한 곳에서 본다**(8절).
- **스키마는 `db/migration/`에서만 만든다.** `ddl-auto`는 `validate`라 엔티티와 마이그레이션이
  어긋나면 기동이 막힌다. 온디맨드 재기동(ADR-003)마다 같은 스키마가 나오게 하는 조건이고,
  근거는 [ADR-018](../decisions/ADR-018-rdb-for-member-domain.md).
- **대외 API 문서는 코드가 쓴다.** `config/OpenApiConfig`가 최상단 메타데이터를 정하고,
  두 컨트롤러의 애노테이션이 나머지를 채운다. 결과는
  [`generated/openapi.json`](generated/openapi.json)에 스냅샷으로 남는다 — 배포가 온디맨드라
  (ADR-003) 제출·평가 시점에 서버가 없을 수 있기 때문이다. 갱신은 `./gradlew check`가 하고,
  **운영 프로파일에서는 `/swagger-ui`·`/v3/api-docs`를 끈다**(`application-prod.yml`).
- **정적 화면 한 장이 앱 인스턴스에 같이 실린다** (#262). 앞단 Nginx의 `location /`이 이미
  전부 앱으로 넘기므로(1절) 별도 호스팅도 인프라 변경도 없고, `SecurityConfig`가
  `securityMatcher`로 좁혀 둔 덕에 필터체인도 타지 않는다.
  **측정 경로에는 영향이 없다** — 정적 리소스 핸들러는 `@RequestMapping`보다 뒤에 잡히고,
  부하 회차(nGrinder)는 엔드포인트를 직접 호출한다. 그 사실은 `./gradlew check`가 다시 뜨는
  [`generated/openapi.json`](generated/openapi.json)이 **변하지 않는 것**으로 확인한다.
  화면이 표시하는 값은 공개 응답의 네 필드와 브라우저가 잰 시간뿐이고, `meta`를 요구하지
  않는다([`contracts/recommend-public-api.md`](contracts/recommend-public-api.md) 8절).
  **캐시 히트를 배지로 적지 않는 것도 같은 이유다** — 히트와 미스가 같은 본문을 낸다는 것이
  `S-06`이라, 배지를 달려면 계약을 뚫어야 한다. 대신 같은 질문의 재요청 응답시간을 나란히 둔다.
- **`auth/`와 `recommendation/`은 서로를 참조하지 않는다.** 추천 API가 인증 컨텍스트를 읽지
  않는다는 `S-06`·ADR-008의 조건이고, 1절이 요구한 필터체인 분리와 같은 경계다.
  런타임에 실제로 그런지는 #107의 `config/AuthBoundaryTest`가 고정했고, 패키지 참조 자체는
  #110의 `ArchitectureBoundaryTest`가 ArchUnit으로 양방향 모두 막는다.

### `apps/ai` — FastAPI

```
apps/ai/                     # Python 루트 — `cd apps/ai`가 여기다. pyproject.toml은 #25
  app/
    main.py                  # 라우터 등록 · lifespan에서 EmbeddingProvider 1회 로드
    api/                     # recommend · cache/lookup · health — HTTP 경계만, 얇게
    embedding/               # EmbeddingProvider(모델 로드·프리픽스·정규화) + 동시성 제한 워커
                             #  base(계약 집행) · factory(프로세스당 1개) · errors (#134)
                             #  + 백엔드 local(sentence-transformers) · stub(부하 arm)
    cache/                   # L0 정확 일치 · L1 시맨틱 판정 + 키 계산(정규화·해시·버전 가드) + miss 경로 저장
                             #  normalize(규칙 v1) · keys(버전 가드 해시) · redis_store(읽기 전용)
                             #  + lookup(판정·fail-open) · errors · instrumentation (#71)
    rag/                     # documents(검색 포트) · search(Chroma) · fixtures(테스트) · prompt
                             #  + chain(만료 판정 · S-03 분기 · 생성 · 응답 조립, #88)
    llm/                     # base(인터페이스·상한·계측) · errors · budget · factory
                             #  + 어댑터 gemini · openai · stub, 그리고 router(서킷·폴백·저하, #87)
    store/                   # Chroma 클라이언트 — 두 컬렉션 정의(거리 지표 cosine 명시, #133)
                             #  chroma(클라이언트·컬렉션) · errors(fail-open 판단 어휘)
    observability/           # 메트릭
    region.py                # 표준 시도 표 + 질문의 시도 추출 — 정제와 검색 지역 필터가 같이 쓴다 (#272)
    config.py
  batch/                     # 오프라인 적재 — 수집·정제·청크·임베딩 (#17 · #26)
    collect_tour.py          #  목록 수집 진입점 — `python -m batch.collect_tour` (#53)
    collect_tour_detail.py   #  상세 수집 진입점 — overview 확보 = RAG 텍스트 (#54)
    collect_tour_course.py   #  여행코스 구성 장소 수집 — 1,069건 완료, 파이프라인에서 뺐다 (#280 · #284)
    targets.py               #  상세로 받을 대상과 순서 — 추천 도메인 5종 (ADR-016)
    tourapi.py               #  TourAPI 목록·상세 1콜 — 재시도 상한 · 응답 분류
    collect_culture.py       #  문화행사 수집 진입점 — 한 실행 = 스냅샷 하나 (#56)
    cultureapi.py            #  문화정보 목록 1콜 — XML 응답 (JSON을 주지 않는다)
    state.py                 #  진행 지점 · 일일 호출 장부 — 중단·재개의 근거 (ADR-005)
    refine.py                #  정제 진입점 — 중복·결측·통계, K-4 증빙의 원본 (#55)
    normalize.py             #  텍스트 · 시도 정규화 — 응답에 그대로 나갈 문장을 만든다
    chunk.py                 #  청킹 진입점 — 문단>문장>공백으로 자른다 (#135)
    ingest.py                #  적재 진입점 — 바뀐 청크만 임베딩 · upsert(#371) · 소요·RSS 실측 (#136)
  tests/
```

- **모델을 로드하는 코드는 `app/embedding/` 하나뿐이다.** 적재·검색·캐시가 각자 로드하면
  프리픽스·풀링·정규화가 갈리고, 그건 **신호 없이 깨진다**(5절, ADR-013). `batch/`도 벡터는
  이 모듈을 통해서만 만든다. 단일 인스턴스가 구조에서 보인다는 건 이 뜻이다.
- **수집기는 상태를 프로세스 밖에 둔다.** 개발계정 일 1,000콜에서 K-4를 채우려면 며칠이
  걸리므로(ADR-005) **중단·재개가 정상 경로**다. 이어받을 지점과 오늘 소진한 콜 수를
  디스크에 남기고, 한도 소진은 실패가 아니라 정상 종료로 끝낸다.
  산출물 형식은 [`contracts/tour-collection.md`](contracts/tour-collection.md)에 있다.
- **보조 소스(문화행사, #56)는 이어받지 않는다.** 1콜에 1,000건이라 전량이 2콜이고, 상시
  갱신되는 소스라 "어디까지 받았나"보다 **"언제 찍은 사진인가"가 정제의 입력**이다(ADR-017).
  같은 인증키를 쓰지만 **일일 장부는 TourAPI와 갈려 있다** — 한도가 서비스마다 따로 붙는다.
  산출물 형식은 [`contracts/culture-collection.md`](contracts/culture-collection.md)에 있다.
- **정제는 원본을 읽고 다른 디렉터리에 쓴다**(#55). 수집기와 달리 이어받을 지점이 없다 —
  규칙이 바뀌면 통째로 다시 도는 것이 정상 경로이고, 11,516건 전량이 1.7초다. `data/raw/`
  위에 쓰지 않는 것이 계약인 이유는 **재수집이 10일**이기 때문이다(ADR-014).
  산출물 형식은 [`contracts/refined-corpus.md`](contracts/refined-corpus.md)에 있다.
- **TourAPI의 목록과 상세는 진입점이 둘이지만 장부는 하나다.** 일일 한도가 오퍼레이션이 아니라
  인증키에 붙기 때문이다. 상세는 1건이 1콜이라 21,103건에 **21일**이 걸리고(ADR-016),
  그래서 목록에 없는 **진행률 출력**이 붙어 있다 — 며칠짜리 작업은 도는 중에 어디쯤인지
  보이지 않으면 멈춘 것과 구분되지 않는다.
- **`batch/`가 `app/`의 형제인 것이 "온라인 경로와 분리"다.** FastAPI 프로세스를 띄우지 않고
  단독으로 돈다. **다만 배치를 별도 프로세스로 돌릴지, 기동 중인 FastAPI를 경유할지는 아직 안
  정했다** — 별도 프로세스면 모델이 두 벌 상주해 7절의 1.5 GiB 산정을 다시 봐야 한다.
  #26 착수 시 #70 실측과 함께 정한다. **어느 쪽이든 위 경계는 바뀌지 않는다.**
- **LLM 어댑터 추가는 `llm/` 아래 파일 하나로 끝난다.** `llm/` 밖의 어떤 모듈도 프로바이더
  SDK를 직접 참조하지 않는다(ADR-004). 부하 테스트용 `stub`도 같은 인터페이스를 구현한다 —
  스텁이 예외 경로면 8절의 arm 비교가 다른 코드를 재게 된다.
  **이 두 경계는 `tests/test_llm_boundary.py`가 고정한다**(#86) — SDK import가 `llm/` 밖으로
  새는 것과 모델 이름이 `config.py` 밖에 박히는 것은 어댑터를 교체하는 날에야 드러난다.
- **Chroma를 여는 코드는 `app/store/` 하나뿐이다**(#133). 적재·검색·캐시가 각자 컬렉션을
  만들면 `hnsw:space=cosine` 명시가 한쪽에서 빠지고, 그건 **신호 없이 깨진다** — 기본값 L2인
  컬렉션이 하나 더 생길 뿐 오류가 나지 않는다(ADR-012, `contracts/embedding.md` 4절).
  **이 경계는 `tests/test_store_boundary.py`가 고정한다** — 모델 경계(`app/embedding/`)와
  같은 이유이고 같은 방식이다.
- **검색은 `rag/documents.py`의 포트 뒤에 있다.** 체인은 Chroma를 모르고, `rag/search.py`(#137)와
  `rag/fixtures.py`(#88)가 같은 포트를 구현한다. **fixture는 지우지 않는다** — 유사도를 보지
  않는 구현이 하나 있어야 체인 테스트가 검색 품질과 무관하게 `S-03` 분기를 고정한다.
  **LangChain은 프롬프트 템플릿과 체인 조립까지만 쓴다** — 프로바이더 통합·폴백·재시도를
  LangChain에 맡기지 않는 이유는 ADR-015에 있다.
- **표준 시도 표는 `app/region.py` 하나다**(#272). 정제(`batch.normalize`)가 적재할 `sido`를,
  검색(`rag/search.py`)이 질문의 시도를 같은 표로 맞춘다. 표가 `batch`가 아니라 `app`에 있는 이유는
  서버 이미지가 `app`만 복사하기 때문이다. 두 벌이 되면 한쪽만 바뀌어 지역 필터가 조용히 0건이 된다.
- **호출 상한 · 타임아웃 · 계측은 어댑터가 아니라 `base`가 갖는다.** 어댑터는 SDK 호출 하나만
  구현하므로, 어댑터를 추가해도 셋 중 하나가 빠질 수 없다.
- **캐시 키 계산은 `app/cache/`의 한 모듈에 격리한다.** 5절이 요구한 격리가 이것이다.
  키가 여러 곳에서 만들어지면 #61에서 전략을 바꿀 수 없다.
- **`api/`는 얇다.** 판정·검색·생성 로직을 엔드포인트에 두지 않는다. `cache/lookup`이
  "경량 엔드포인트"인 것은 큐 앞에 있어 요청 100%가 지나기 때문이다(5절).

### `infra/compose` — 로컬 스택과 배포 스택을 나눈다

**나눈다.** 로컬은 한 호스트에 전부 올리지만 배포는 **인스턴스마다 올라가는 컨테이너가 다르다**
(1절 · 7절). 파일 하나로는 브로커 인스턴스에 Kafka만 두는 구성을 표현할 수 없고, 그 배치가
`K-7`의 전제다.

```
infra/compose/
  docker-compose.yml           # 서비스 정의 공통 — ai · api · postgres · chroma
  docker-compose.local.yml     # 로컬 override — 포트 노출, 소스 마운트, 전부 한 호스트
  docker-compose.app.yml       # 앱 인스턴스 — Spring · PostgreSQL · Redis 3노드. 8080 · 6379~6381만 NIC에 (#186 · #341)
  docker-compose.ai.yml        # AI 인스턴스 — FastAPI · Chroma. 8000만 NIC에 (#341)
  docker-compose.broker.yml    # 브로커 인스턴스 — Kafka 단독 (#197)
  docker-compose.edge.yml      # 앞단 인스턴스 — Nginx 단독 (#187)
  docker-compose.obs.yml       # 관측 인스턴스 — Prometheus · Grafana. 진단 회차에만 (#414)
  nginx/                       # 앞단 설정 파일 — nginx.conf.template (#187)
  obs/                         # 관측 설정 — prometheus.yml.tftpl · Grafana 프로비저닝 · 대시보드 JSON (#414)
```

- **`Dockerfile`은 각 앱 옆에 둔다** — `apps/api/Dockerfile` · `apps/ai/Dockerfile`.
  compose는 build context로 참조만 한다. 앱과 함께 바뀌는 파일이라 앱 옆이 맞다.
- **7절의 메모리 예산을 실제로 집행하는 자리가 여기다.** 컨테이너별 메모리 상한, Redis
  `maxmemory`, Kafka heap을 compose에 적는다. **문서에만 있는 예산은 지켜지지 않는다.**
- **나머지는 해당 Issue 착수 시 만든다.** 빈 파일을 미리 두지 않는다.
- **배포 스택 파일은 S3를 지나 인스턴스로 간다** — `app.tf`가 저장소 파일을
  `s3://<상태 버킷>/deploy/`에 올리고 부팅 스크립트가 받는다(#186). 저장소가 인스턴스에 없고
  `user_data` 16 KB 상한에 실을 수 없기 때문이다. **객체의 원본은 저장소 파일 하나다.**
  **compose 파일만이 아니라 인스턴스가 받아 도는 스크립트도 전부 이 경로다** — 회차 스냅샷
  에이전트(#210)와 회수 감시 스크립트(#230). 감시 스크립트가 마지막까지 `base64`로 실려
  가다가 상한의 99%를 찍고 나서야 옮겨졌다(`app.tf`의 `WARNING`). **user_data에는 값과
  리비전 해시만 남고**, 리비전이 바뀌면 인스턴스가 다시 만들어진다.
- **앞단만 예외로 `user_data`에 실려 간다**(#187). 앞단의 인스턴스 프로파일은 회수 기록 쓰기와
  감시 스크립트 한 파일 읽기뿐이라(#167) 배치 파일을 받을 권한이 없고, Public Subnet이라 S3 Gateway 엔드포인트(Private 라우트 테이블
  전용)도 못 탄다. 읽기 권한을 더 여는 대신 `edge.tf`가 `file()`로 읽어 싣는다 —
  **원본이 저장소 파일 하나인 것은 같고**, 이 경로 덕분에 "앞단은 상태를 갖지 않는다"(7절)도
  그대로 유지된다.

### `scripts` — 인프라 운영과 측정, 제출물 변환

| 하위 | 역할 | 언제 |
| --- | --- | --- |
| `ops/` | 온디맨드 기동·정지, Spot 회수 재기동, **상태 스냅샷·복원** (7절), **일일 데이터 파이프라인 스케줄 등록·해제**(Windows 작업 스케줄러 — 수집 -> 행사 재수집 -> 정제 -> 청킹 -> 적재. 적재에 필요한 로컬 Docker·컨테이너를 스스로 띄우고 내린다) | #22, #99, #149, #267, #403 |
| `verify/` | PR 전 검증 (`verify-before-pr.sh`) | 스택 확정 후 |
| `measure/` | 측정 회차 전후 스냅샷 — 두 서버 지표 · 적용 arm · `CPUCreditBalance` 등 → `_docs/reports/raw/`. **배포 스택에서는 인스턴스 측 에이전트가 절반을 맡는다**(ADR-028) | #35, #210 |
| `admin/` | 교과 제출물 변환 — 결과보고서 원고(`_docs/admin/결과보고서-원고.md`)를 학교 [서식 5] hwpx로 옮기고 구성도 PNG를 그린다. 결과 파일은 인적사항이 들어가 Git 밖에 둔다 | #503 |

- 기동·정지가 여기 있는 이유는 위 "Terraform은 정의, AWS CLI는 운영 액션"이다.
  **전체 스택이 스크립트 한 줄로 뜨고 내려가는 것이 설계 요구사항이다**(7절 ②).
- **측정 스냅샷을 스크립트로 만드는 이유**는 8절이 "측정 회차마다 기록"을 요구하기 때문이다.
  손으로 하면 빠뜨리고, 빠뜨리면 회차 간 차이를 나중에 설명할 수 없다.

## 3. 데이터 흐름

> 근거: 이 절은 새로운 결정을 하지 않는다. 4~6절과 각 ADR이 이미 정한 단계들을 **어떤 순서로
> 이어 붙이는지**만 고정하고, 그 순서를 그림 세 장으로 남긴다.
> **이 세 장이 이수계획서 산출물 "인프라 아키텍처 다이어그램 설계본"의 실물이다** (#78).
> 결과보고서(#37 · #38 · #40)와 성과발표(#6)가 같은 그림을 다시 쓴다.
>
> **다이어그램을 외부 도구가 아니라 이 문서 안에 mermaid 텍스트로 둔다.** 설계가 바뀌면 그림도
> 바뀌는데, 코드와 같이 갱신되는 위치에 있지 않으면 12월 발표 직전에 낡은 그림을 발견하게 된다.
> 발표 자료용 이미지가 필요하면 그때 내보낸다 — **원본은 저장소의 텍스트다.**

**흐름은 둘이고, 서로 만나지 않는다.**

| | **온라인 추천 경로** | **오프라인 적재 경로** |
| --- | --- | --- |
| 언제 도나 | 사용자 요청마다 | 수집 스케줄 · 수동 실행 (#17) |
| 무엇이 도나 | Nginx → Spring → 큐 → AI 워커 → FastAPI | `apps/ai/batch/` 단독 프로세스 |
| 지연 예산 | **`K-3` 평균 2초** | **없다.** 수십 분 걸려도 된다 |
| Chroma 사용 | `rag_documents` 읽기 · `semantic_cache` 읽기·쓰기 | `rag_documents` **쓰기** |
| 실패하면 | 저하 응답으로 흡수 (`S-04`) | 다음 회차에 재개. 사용자에게 안 보인다 |
| 공유하는 것 | **`EmbeddingProvider` 하나뿐** | 같다 (5절, ADR-013) |

**나누는 이유는 성능이 아니라 정합성이다.** 적재 1만 건이 온라인 경로와 같은 프로세스에서 돌면
요청 100%가 지나는 자리(큐 앞 `cache/lookup`)의 CPU를 배치가 잠식하고, 그 순간 `K-1`~`K-3`이
무엇을 잰 값인지 설명할 수 없다. **그러면서도 벡터를 만드는 코드는 하나여야 한다** — 나뉘면
프리픽스·풀링·정규화가 갈리고 그건 신호 없이 깨진다. **프로세스는 나누고 `EmbeddingProvider`는
나누지 않는다**가 두 요구를 동시에 만족시키는 배치다 (2절 `apps/ai`, ADR-013).

---

### 3.1 시스템 구성도

**컴포넌트가 어느 서브넷의 어느 인스턴스에 사는가.** 책임 표는 1절, 월별 사양은 7절에 있다.

```mermaid
flowchart TB
    U["사용자"]
    EXTLLM["외부 LLM API<br/>Gemini 기본 · OpenAI 폴백"]
    EXTDATA["공공데이터 API<br/>TourAPI · 문화정보"]

    subgraph VPC["VPC"]
        subgraph PUB["Public Subnet — 이 프로젝트의 유일한 Public IPv4"]
            NGX["Nginx · 앞단 인스턴스 t4g.small<br/>리버스 프록시 + Private 아웃바운드 경유지"]
        end

        subgraph PRIV["Private Subnet — Public IP 없음"]
            subgraph APPI["앱 인스턴스 m7i-flex.large · 2 vCPU · 8 GiB"]
                SPRING["Spring Boot<br/>web · dispatch · cache · assembly · auth"]
                REDIS[("Redis 3노드<br/>응답 본문 + L0 해시")]
                PG[("PostgreSQL<br/>회원(users) 전용<br/>추천 경로 밖")]
            end

            subgraph AII["AI 인스턴스 c7i-flex.large · 2 vCPU · 4 GiB (#341)"]
                FASTAPI["FastAPI<br/>api · cache · rag · llm · embedding"]
                CHROMA[("Chroma 서버 모드<br/>rag_documents · semantic_cache")]
                BATCH["적재 배치 apps/ai/batch<br/>온라인 경로와 분리된 단독 프로세스"]
            end

            subgraph BRKI["브로커 인스턴스 c7i-flex.large · 11월~"]
                KAFKA["Kafka · KRaft 단일 브로커 · 다중 Partition"]
            end

            subgraph LOADI["부하 인스턴스 c7i-flex.large x2 · 11월~"]
                NGRINDER["nGrinder Controller · Agent<br/>측정 대상 밖"]
            end
        end
    end

    U -->|HTTPS| NGX
    NGRINDER -->|"부하도 Nginx를 지나간다"| NGX
    NGX --> SPRING
    SPRING -->|"cache/lookup · 큐 앞"| FASTAPI
    SPRING --> REDIS
    SPRING -->|"회원 · 인증 경로에서만"| PG
    SPRING <-->|"2차 · 11월~"| KAFKA
    KAFKA <--> FASTAPI
    FASTAPI -->|"캐시 쓰기 · 앱 NIC 6379~6381"| REDIS
    FASTAPI --> CHROMA
    BATCH --> CHROMA
    FASTAPI -.->|"아웃바운드는 앞단 경유"| NGX
    BATCH -.->|"아웃바운드는 앞단 경유"| NGX
    NGX -.-> EXTLLM
    NGX -.-> EXTDATA
```

- **Public IPv4를 갖는 상자는 앞단 인스턴스 하나다.** 점선은 Private Subnet의 아웃바운드이고,
  **NAT Gateway가 아니라 앞단 인스턴스를 경유한다** — 수단 확정은 #18, 이유는 1절·7절.
- **1차 자체 큐는 이 그림에 상자가 없다.** Spring과 같은 JVM 안에 있기 때문이고, Kafka만
  인스턴스 경계를 넘는 것이 7절이 말한 **네트워크 홉 비대칭**이다. `K-7`은 그 홉을 지불 항목으로
  같이 읽는다 (#38).
- **Spring -> FastAPI도 #341부터 인스턴스 경계를 넘는다.** 이 홉은 모든 arm이 똑같이 지불하므로
  arm 사이의 비교를 기울이지 않는다 — 위 Kafka 홉과 달리 비대칭이 아니다.
- **적재 배치와 온라인 경로가 같은 인스턴스에 있지만 같은 프로세스는 아니다.** 화살표가
  Chroma에서만 만나는 것이 그 뜻이다.
- **PostgreSQL로 가는 화살표는 추천 요청이 아니다.** 가입·로그인만 지나간다(ADR-008 · ADR-018).
  이 그림에서 추천 경로를 따라가면 DB 상자를 한 번도 만나지 않는 것이 그 뜻이다.

---

### 3.2 온라인 추천 경로

**요청 하나가 지나는 길이다.** 캐시(5절) → 큐(4절) → LLM(6절) 순으로 이어진다.

```text
① correlation ID 생성
② 대기 레지스트리에 future 등록      ← 발행보다 먼저. 뒤집으면 빠른 결과를 잃는다
③ DeferredResult 반환               ← Tomcat 요청 스레드 반납 (ADR-011)
④ cache/lookup 비차단 호출
   ├ L0 정확 일치  정규화 질의 + 버전 가드의 해시 → Redis   (임베딩 없음)
   └ L1 시맨틱     질의 임베딩 → Chroma semantic_cache top-1
⑤ 히트 → Redis 응답 본문 → ⑨
   미스 · lookup 실패 · 타임아웃(fail-open) → ⑥
⑥ 큐 발행                            ← 포화면 여기서 QUEUE_SATURATED
⑦ AI 워커 수신 → 만료 확인 → POST /internal/recommend
⑧ rag_documents 벡터 검색 → 근거 없으면 NO_EVIDENCE (LLM 호출 없음)
   근거 있으면 기본 → 폴백 → 저하 순으로 답변 생성
⑨ 응답 조립 → 대기 레지스트리 future 완료 → 서블릿 재디스패치 → 200
```

- **④가 큐 앞인 것이 이 경로의 핵심이다.** 히트가 큐 뒤에 있으면 LLM 비용(`K-5`)만 아끼고
  대기와 지연(`K-3`)은 못 아낀다 (ADR-012).
- **⑧의 `NO_EVIDENCE`는 저하가 아니다.** 검색은 했는데 근거가 없었던 것이다 (`S-03`).
- **L1 히트 판정의 코사인 거리 임계값 `T`는 `0.15`다** (#32). ⑨까지의 대기 제한 시간은
  `Q-8` **5초**다(#128 초기값 → #212 확정).

#### 추천 요청 시퀀스 — 스레드가 어디서 반납되고 어디서 돌아오는가

**이 그림이 보여야 하는 건 순서가 아니라 스레드다.** 큐가 옮기는 건 *작업*이지 *대기*가 아니라서,
반납 지점이 안 보이면 ADR-011의 논지가 그림에서 사라진다.

```mermaid
sequenceDiagram
    autonumber
    actor U as 사용자
    participant NGX as Nginx
    participant TC as Tomcat 요청 스레드
    participant ASY as 비동기 경로 — 요청 스레드 밖
    participant REG as 대기 레지스트리
    participant LK as FastAPI cache/lookup
    participant Q as 큐 dispatcher
    participant W as AI 워커
    participant AI as FastAPI POST /internal/recommend
    participant EXT as LLM 프로바이더

    U->>NGX: 질문 한 문장
    NGX->>TC: 프록시
    activate TC
    TC->>TC: correlationId 생성
    TC->>REG: future 등록 — 발행보다 먼저
    TC->>ASY: 이후 단계를 넘긴다
    TC->>NGX: DeferredResult 반환 — 아직 응답 본문은 없다
    deactivate TC
    Note over TC: 여기서 요청 스레드가 반납된다 · ADR-011<br/>아래 어느 단계도 이 스레드를 잡지 않는다<br/>get · join · await 금지

    ASY->>LK: cache/lookup 비차단 · 짧은 타임아웃
    LK->>LK: L0 정확 일치 — 해시 조회 · 임베딩 없음

    alt L0 히트
        LK-->>REG: responseKey → 응답 본문 → future 완료
    else L0 미스
        LK->>LK: L1 시맨틱 — 질의 임베딩 → Chroma top-1
        alt 코사인 거리가 임계값 T 이하이고 버전 가드 전부 일치
            LK-->>REG: responseKey → 응답 본문 → future 완료
        else 미스 · lookup 실패 · 타임아웃은 전부 miss로 · fail-open
            LK-->>ASY: miss
            ASY->>Q: 큐 발행
            alt 큐 포화 — 백프레셔
                Q-->>REG: QueueSaturatedException<br/>DEGRADED · QUEUE_SATURATED · 근거 항목 없음
            else 발행 성공
                Q->>W: 작업 수신 — prefetch 또는 Partition 만큼 병렬
                W->>W: expiresAt 확인 — 만료면 LLM 호출 없이 ack하고 버린다
                W->>AI: correlationId + query
                AI->>AI: 질의 임베딩 → rag_documents 검색
                alt 검색 결과가 비었거나 전부 하한 미만
                    AI-->>W: NO_EVIDENCE — LLM 호출 없음 · 저하가 아니다 · S-03
                else 근거 확보
                    AI->>EXT: 기본 Gemini → 서킷 오픈 시 폴백 OpenAI
                    alt 생성 성공
                        EXT-->>AI: 답변 — 400토큰 상한
                        AI-->>W: ANSWERED — 답변 + 근거 5건
                    else 기본·폴백 전부 실패
                        AI-->>W: DEGRADED · AI_PATH_FAILED — 근거 5건은 살아 있다
                    end
                end
                W-->>Q: 결과 발행 후 ack — 순서를 뒤집지 않는다
                Q-->>REG: correlationId로 조회
            end
        end
    end

    REG->>TC: future 완료 → 서블릿 재디스패치 · 다른 스레드가 응답을 쓴다
    activate TC
    TC->>NGX: 200 — answer · items · outcome · degradedReason
    deactivate TC
    NGX->>U: 200
    Note over REG: 제한 시간 Q-8 안에 완료되지 않으면 DeferredResult 타임아웃이 먼저 발동한다<br/>DEGRADED · WAIT_TIMEOUT · 근거 항목 없음<br/>완료 · 타임아웃 · 클라이언트 이탈 중 무엇이 먼저 오든 레지스트리에서 제거하고<br/>늦게 도착한 결과는 폐기하며 캐시에 넣지 않는다
```

- **`TC` 생명선이 중간에 끊겨 있는 것이 이 그림의 요점이다.** 동기 블로킹 기준선(#35 arm A·B)은
  이 구간이 끊기지 않고, 그래서 처리량 상한이 `maxThreads / AI 처리 지연`에 고정된다.
  8절의 arm 비교가 재는 것이 정확히 이 차이다.
- **재디스패치하는 스레드는 요청을 받은 스레드가 아니다.** 대기 레지스트리가 로컬 메모리라
  **Spring 인스턴스 1대**가 전제이고, 다중 인스턴스 응답 라우팅은 `P2`다 (4절).
- **`DeferredResult`가 등장하는 생명선은 `TC`뿐이다.** 큐 dispatcher는 서블릿 타입을 모른다 —
  알면 두 구현체가 웹 프레임워크에 묶여 `K-7` 비교가 성립하지 않는다
  ([`contracts/queue.md`](contracts/queue.md) 1절).

#### 저하 응답 세 갈래 — 그리고 `S-03`과의 구분

**세 사유가 같은 "빈 목록"으로 보이면 #37이 격리가 동작한 것과 추천할 데이터가 없는 것을
한 줄에 세운다.** 분기점과 근거 항목의 유무를 그림으로 고정한다.

```mermaid
flowchart TB
    A["cache/lookup miss — 큐로 간다"] --> B{"큐 발행이 받아들여졌나"}
    B -->|"거부 · 백프레셔"| D1["DEGRADED<br/>QUEUE_SATURATED<br/>근거 항목 비어 있음"]
    B -->|"발행됨"| S{"워커: AI 호출 서킷이 닫혀 있나"}
    S -->|"오픈 — HTTP를 걸지 않는다"| DS["DEGRADED<br/>AI_PATH_FAILED<br/>근거 항목 비어 있음"]
    S -->|"닫힘 · half-open"| C{"제한 시간 Q-8 안에 결과가 왔나"}
    C -->|"안 왔다"| D2["DEGRADED<br/>WAIT_TIMEOUT<br/>근거 항목 비어 있음"]
    C -->|"왔다"| E{"벡터 검색이 근거를 찾았나"}
    E -->|"못 찾았다"| N["NO_EVIDENCE — 저하가 아니다<br/>근거 항목 비어 있음<br/>LLM 호출 없음"]
    E -->|"찾았다"| F{"기본 또는 폴백이 답변을 만들었나"}
    F -->|"전부 실패"| D3["DEGRADED<br/>AI_PATH_FAILED<br/>근거 항목은 채워져 있다"]
    F -->|"성공"| OK["ANSWERED<br/>답변 + 근거 1~5건"]

    D1 --> X["캐시에 저장하지 않는다"]
    D2 --> X
    D3 --> X
    DS --> X
    N --> X
    OK --> Y["semantic_cache + Redis에 저장<br/>L0 해시도 같이 심는다"]
```

- **앞의 둘은 벡터 검색이 큐 뒤에 있어서 근거가 빈다.** 큐를 지나가지 못한 요청은 메인 서버
  손에 항목이 없다 (`S-04`).
- **`NO_EVIDENCE`도 근거가 비지만 저하가 아니다.** 구분은 `outcome`이 한다 —
  `degradedReason`이 `null`인 쪽이 그것이다
  ([`contracts/recommend-api.md`](contracts/recommend-api.md) 7절).
- **`AI_PATH_FAILED` 하나가 두 갈래인 것은 서킷 때문이다**(#202). 호출을 걸어 실패한 쪽(`D3`)은
  벡터 검색 결과가 손에 있고, 서킷이 열려 **호출을 걸지 않은 쪽(`DS`)은 없다.** 사용자에게 보이는
  사유를 늘리지 않는 대신(외부 계약이 바뀐다) 둘의 구분은 **메트릭이 한다** —
  `recommendation.ai.call`의 `outcome = short_circuited`
  ([`contracts/queue.md`](contracts/queue.md) 11.4, 6절).
- **저장하는 갈래는 하나뿐이다.** 저하를 저장하면 장애가 지나간 뒤에도 TTL 만료까지 히트로
  계속 나온다 — 일시적 장애가 지속적 품질 저하로 굳는다 (ADR-007).

---

### 3.3 오프라인 적재 경로

**온라인 경로와 프로세스가 다르다.** FastAPI를 띄우지 않고 단독으로 돈다 (2절 `apps/ai`).

```mermaid
flowchart LR
    subgraph SRC["외부 공공데이터"]
        T["TourAPI<br/>일 1,000콜 한도<br/>중단 · 재개가 전제"]
        CI["문화정보 API<br/>공연 · 전시 · 기간이 있다"]
    end

    subgraph BATCHP["apps/ai/batch — 단독 프로세스 · 온라인 경로 밖"]
        COL["수집<br/>진행 상태를 S3에 남긴다"]
        CLN["정제<br/>K-4 증빙 통계 산출"]
        CHK["청크<br/>chunkerVersion 고정"]
        EMB["임베딩<br/>프리픽스 passage:<br/>384차원 · L2 정규화"]
    end

    PROV["app/embedding · EmbeddingProvider<br/>모델 1회 로드 · 리비전 고정"]
    ONLINE["온라인 경로의 질의 임베딩<br/>cache/lookup L1 · rag 검색<br/>프리픽스 query:"]

    STORE[("Chroma rag_documents<br/>cosine")]
    CACHE[("Chroma semantic_cache + Redis")]
    S3[("S3 스냅샷<br/>원본 · 정제본 · 벡터")]

    T --> COL
    CI --> COL
    COL --> CLN --> CHK --> EMB --> STORE
    EMB -.->|"같은 인스턴스"| PROV
    ONLINE -.->|"같은 인스턴스"| PROV
    COL -.->|"원본 · 정제본 보존"| S3
    STORE -.->|"버전 박은 경로에 스냅샷"| S3
    STORE -->|"적재 완료 시 무효화"| CACHE
```

- **점선 둘이 이 그림의 요점이다.** 적재도 검색도 캐시 조회도 **같은 `EmbeddingProvider`
  인스턴스**를 지난다. 여기가 갈리면 같은 공간에서 비교할 수 없고, 그건 신호 없이 깨진다
  (5절, ADR-013).
- **재수집은 복구 수단이 아니다.** 일 1,000콜에서 1만 건 상세 수집은 산술적으로 10일이라
  원본·정제본을 S3에 남긴다. 벡터 스냅샷 경로에는 모델·리비전·`chunkerVersion`을 박고,
  현재 설정과 안 맞으면 **되살리지 않고 원본에서 재생성한다** (7절, ADR-014).
- **적재가 끝나면 캐시가 낡는다.** 근거 항목이 바뀌었기 때문이다. 무효화 상세는 #17·#32.
- **배치를 별도 프로세스로 돌릴지 기동 중인 FastAPI를 경유할지는 아직 안 정했다** —
  별도 프로세스면 모델이 두 벌 상주해 7절의 1.5 GiB 산정을 다시 봐야 한다. #26에서 #70 실측과
  함께 정한다. **어느 쪽이든 위 경계는 바뀌지 않는다.**

---

### 3.4 8절 측정 지점이 흐름 위 어디인가

**8절은 이미 채워져 있다. 여기서 새로 정하지 않고 대응만 확인한다.**
대응되는 지점이 없는 항목이 있으면 그건 흐름의 결함이거나 측정 지점의 결함이다.

| 8절 측정 대상 | 흐름 위 위치 |
| --- | --- |
| TPS · Latency · Error Rate | 3.1의 `nGrinder → Nginx` 간선. **시퀀스 전체 구간**이 1건의 응답시간이다 |
| 큐 대기 길이 · 처리 지연 | 시퀀스의 `큐 발행 → 워커 수신`(`queue.wait`)과 `워커 수신 → 결과 발행`(`queue.process`) |
| 캐시 히트율 L0 / L1 / miss · 오히트 · lookup p50/p95 · **절감된 큐 발행 수** | 시퀀스 `cache/lookup`의 세 갈래. 히트가 큐 발행 화살표를 타지 않는 것이 절감분이다 |
| 질의 임베딩 p50/p95 · 지속 처리량 · 상주 메모리 | 시퀀스의 L1 분기 + 3.3의 `EmbeddingProvider` 상자. **두 경로가 같은 상자를 지난다** |
| lookup 타임아웃 수 · 부하 수준별 히트율 | 시퀀스의 `fail-open` 간선. 이 간선이 굵어지면 캐시가 조용히 꺼진 것이다 |
| `CPUCreditBalance` · CPU 사용률 — **인스턴스별** | 3.1의 세 인스턴스 박스. 앞단이 포화하면 큐가 아니라 프록시를 잰 값이다 |
| LLM 호출 수 · 토큰 사용량 | 시퀀스의 `AI → LLM 프로바이더` 호출 |
| 프로바이더별 호출 수 · 폴백 수 · 서킷 상태 전이 | 같은 호출의 `기본 → 폴백` 분기 |
| **메인 서버 AI 호출 서킷 — 상태 · 전이 · `short_circuited`** | 시퀀스의 `워커 → POST /internal/recommend` 간선 **앞**. 오픈이면 그 간선이 아예 안 그려지고 저하 분기도의 `DS`로 빠진다 |
| 저하 응답 수 — **사유별** | 3.2 저하 분기도의 `D1` · `D2` · `D3` **세 상자가 그대로 세 태그다** |
| `outcome` 분포 · AI 서버 처리 시간 | 저하 분기도의 말단 다섯 상자 + 시퀀스의 `POST /internal/recommend` 구간 |
| Thread Pool · 커넥션 풀 사용률 | 시퀀스의 `Tomcat 요청 스레드` 생명선 |
| Tomcat busy thread · 열린 커넥션 | 같은 생명선의 **반납 지점 전후**. arm A·B는 이 구간이 안 끊긴다 |
| 대기 중 요청 수 · 대기 타임아웃 수 | 시퀀스의 `대기 레지스트리` 생명선. 부하가 끝나면 0으로 돌아와야 한다 |
| AWS 비용 | **흐름 위 지점이 아니다.** 계정 수준 집계(Cost Explorer)이고, 이 표의 유일한 예외다 |

두 가지를 여기 적어 둔다.

- **오프라인 적재 경로에 걸리는 8절 항목은 임베딩 하나뿐이다.** 나머지 지표는 전부 온라인
  경로의 것이다. 적재 자체의 진척은 측정 지점이 아니라 **`K-4` 건수**로 관리하고 증빙 통계는
  #55가 만든다. 이건 결함이 아니라 역할 분담이다.
- **1차 자체 큐와 2차 Kafka는 같은 지점에서 같은 이름으로 측정된다.** 두 구현이 흐름에서
  차지하는 자리가 `큐 dispatcher` 하나로 같기 때문이고, 이름은
  [`contracts/queue.md`](contracts/queue.md) 7절에 고정돼 있다. 여기가 갈리면 `K-7` 비교표가
  한 표로 안 만들어진다.

## 4. 큐 추상화 — 과제의 핵심

이 프로젝트는 **같은 인터페이스 뒤에서 큐 구현을 바꿔 끼우며 성능을 비교**하는 게 연구 설계다.
따라서 큐는 처음부터 **인터페이스로 추상화**해야 한다.

```
1차: 자체 구현 Bounded In-Memory Queue + Backpressure  → 한계 실측
2차: Apache Kafka (Partition 기반 병렬 처리)            → 개선 폭 정량 비교
```

- 두 구현이 **같은 인터페이스**를 구현해야 비교가 공정하다. 처음부터 이렇게 설계한다.
- 전환은 설정 한 줄로 되어야 한다. 코드를 갈아엎어야 하면 비교 실험을 반복할 수 없다.
- **순서를 뒤집지 않는다.** Kafka를 먼저 넣으면 "자체 구현의 한계"를 측정할 대상이 사라진다.

> **상세 인터페이스는 [`contracts/queue.md`](contracts/queue.md)에 계약으로 고정돼 있다 (#77).**
> `Command`·`Result` 필드, 백프레셔 거부 신호, ack/nack, 병렬성 설정 키, 메트릭 이름이 거기 있다.
> **#27과 #29는 그 계약을 구현한다.** 구현 중 부족한 것이 드러나면 계약을 먼저 고치고 구현을 맞춘다.

### 큐는 요청-응답 경로 안에 있다

**이 전제가 아래 두 절을 전부 지배하므로 먼저 적는다.** 추천은 단일 턴 동기 응답이고
(`SPEC.md` `S-01`), 접수·조회를 분리하는 비동기 API는 범위 밖이다. 6절 경로의 "큐 대기 초과"가
저하 응답으로 이어지는 것도 같은 이유다.

따라서 두 구현 모두 **상관 ID로 요청과 응답을 짝지어야 한다.** 발행하고 잊는 구조가 아니다.

**단, HTTP 스레드가 그 결과를 붙잡고 기다리지는 않는다.** 아래 절이 그 수단이다.

### 대기 중 HTTP 스레드는 반납한다 — 서블릿 비동기

> 근거: [ADR-011](../decisions/ADR-011-servlet-async-thread-release.md) (#64). 구현은 #27에서 한다.

**큐를 넣어도 대기 중 스레드 점유는 사라지지 않는다.** 큐가 옮기는 건 *작업*이지 *대기*가 아니다.
동기 블로킹에서 메인 서버의 처리량 상한은 큐 성능이 아니라 `maxThreads / AI 처리 지연`으로 고정된다.
Tomcat 기본값 200에서 지연이 1초만 넘어도 `K-3`(평균 2초)이 산술적으로 불가능해지고,
**`K-7`은 큐가 아니라 스레드 수를 비교하는 실험이 된다.**

그래서 **Spring MVC를 유지한 채 Controller가 `DeferredResult`를 반환한다.** WebFlux로 가지 않는다.

```
[Controller]  ① correlation ID 생성
              ② 대기 레지스트리에 future 등록   ← 발행보다 먼저. 뒤집으면 빠른 결과를 잃는다
              ③ 큐에 작업 발행
              ④ DeferredResult 반환 → Tomcat 요청 스레드 반납
                   ⋮
[결과 수신]   correlation ID로 레지스트리 조회 → future 완료 → 서블릿 재디스패치
```

**큐 인터페이스는 서블릿 타입을 모른다.**

```java
public interface RecommendationDispatcher {
    CompletableFuture<RecommendationResult> dispatch(RecommendationCommand command);
}
```

- 반환 타입이 `DeferredResult`면 두 구현체가 웹 프레임워크에 묶여 **큐만 갈아 끼우는 `K-7` 비교가
  성립하지 않는다.** `CompletionStage`가 아닌 이유는 결과 수신 지점이 `complete()`를 직접 호출해야
  하기 때문이다. `DeferredResult`로의 변환은 Controller 한 곳에서만 한다.
- **결과를 기다리는 코드에 `get()` · `join()` · `await()`를 쓰지 않는다.** 하나라도 들어가면
  겉모양만 비동기이고 점유는 그대로다. #27·#29의 리뷰 기준이다.
- **동기 블로킹 경로를 설정으로 남긴다.** 계획서 산출물인 "Thread Pool 최적화 전후 비교"의
  "전"이 그것이다. 큐 구현체 전환과 같은 방식으로 켠다.
- 정리 규칙: 완료·타임아웃·클라이언트 이탈 중 무엇이 먼저 오든 **레지스트리에서 제거**하고,
  **늦게 도착한 결과는 폐기하며 캐시에 넣지 않는다**(5절과 같은 이유). 큐 메시지에 만료 시각을
  실어 컨슈머가 만료된 작업의 LLM 호출을 생략한다 — `S-04`와 K-5가 여기서 같은 방향이다.
- 타임아웃 값은 **5초**(`Q-8`, #212 확정 — `wait-timeout`). 스레드 반납 전/후 비교는 #35의 측정 arm으로 들어갔고,
  판정은 [`260924-load-test-1st-inmemory.md`](../reports/260924-load-test-1st-inmemory.md)에 있다.

**전제: Spring 인스턴스는 1대다.** 대기 레지스트리가 로컬 메모리라, 인스턴스를 늘리면 결과를
소비한 인스턴스와 요청을 받은 인스턴스가 달라질 수 있다. ADR-010의 reply 토픽 전제와 같은 제약이고,
다중 인스턴스 응답 라우팅은 `P2`다.

### 1차 자체 큐 — RabbitMQ 설계를 차용한다

> 근거: [ADR-010](../decisions/ADR-010-queue-broker-kafka-revised.md) (#30). 구현은 #27에서 한다.

자체 큐에 없는 기능을 Kafka가 가지면 **2차가 좋아 보이는 이유가 파티션이 아닐 수 있다.**
그래서 1차는 "최소한으로 동작하는 큐"가 아니라 **Kafka와 대응되는 공정한 기준선**이어야 한다.
그 설계의 참조 모델로 RabbitMQ의 작업 큐를 쓴다 — 우리 큐가 정확히 그 모양이기 때문이다.

| 개념 | 차용 | 이유 |
| --- | --- | --- |
| Bounded queue + 백프레셔 | **필수** | 큐 대기 초과 → 저하 응답(`SPEC.md` `S-04`) |
| **prefetch (QoS)** | **필수** | **Kafka 파티션 수에 대응하는 병렬성 노브. `K-7`의 대응축** |
| ack / nack | **필수** | Kafka엔 offset commit이 있다. 없으면 전달 보장이 달라진다 |
| Direct Reply-To (correlation ID) | **필수** | 위의 요청-응답 전제. 없으면 동작하지 않는다 |
| 재시도 · DLQ | 단순 형태만 | `K-1` 에러율에 영향 |
| Exchange 라우팅 · 우선순위 큐 · 클러스터링 | **불필요** | 목적지 하나, 우선순위 없음, 단일 JVM |

**경계** — RabbitMQ 브로커를 AWS에 올리지 않는다. 측정 대상이 아니고 `K-7`의 항이 아니다.
**차용하는 건 메커니즘이지 코드가 아니다** — 의존성에 넣지 않는다.

**구현 형태** (#131). 세 메커니즘이 코드에서 각각 어디인지:

| 메커니즘 | 코드 | 비고 |
| --- | --- | --- |
| bounded queue + 백프레셔 | `capacity`인 `ArrayBlockingQueue` · 넘치면 `InMemoryRecommendationDispatcher`가 **즉시** 예외 완료 | 기다리지 않는다. 붙잡으면 백프레셔가 스레드 점유로 되돌아온다(ADR-011) |
| prefetch | `parallelism`개의 워커 스레드 (`recommendation-queue-worker-N`) | 이름을 고정해 회차 스레드 스냅샷에서 Tomcat 스레드와 나눠 읽는다 |
| ack | 워커가 `PendingRequestRegistry`에 결과를 넘긴 **뒤** 슬롯 반납 | 순서를 뒤집으면 Kafka의 offset commit 시점과 어긋나 전달 보장이 달라진다 |

- **큐가 나르는 것은 계약 메시지 그 자체**(`RecommendationCommand`)다. 래퍼를 두면 자체 큐만
  Kafka에 없는 페이로드를 나르게 되고, 그 차이가 `K-7`의 입력에 남는다.
- **만료된 작업은 AI를 호출하지 않고 ack하고 버린다.** `S-04`와 `K-5`가 같은 방향을 가리킨다.
- **종료 절차는 "대기 중은 버리고 처리 중은 5초 기다린다"로 고정**돼 있다
  ([`contracts/queue.md`](contracts/queue.md) 5절).
- **nack · 재시도 1회 · DLQ가 있다**(#132). 재시도는 같은 `correlationId`로 큐 **뒤**에 다시 넣고,
  재시도까지 실패했거나 타임아웃으로 실패한 작업(#241, 타임아웃은 재시도하지 않는다)은 상한 있는 목록으로 격리한 뒤 그 요청을 `AI_PATH_FAILED` 저하로 끝낸다.

> 이 구성의 부수 효과로 `K-7`이 "내가 만든 것 vs 잘 만든 것"이 아니라
> **작업 큐 모델 vs 이벤트 로그 모델**의 비교가 된다.

### 2차 브로커 구성 — Kafka

> 근거: [ADR-010](../decisions/ADR-010-queue-broker-kafka-revised.md) (#30). 구현은 #29에서 한다.

**KRaft 모드 단일 브로커에 다중 Partition.** ZooKeeper를 띄우지 않는다. 자체 큐를 포함한
3자 비교도 하지 않는다 — `K-7`이 재는 건 "자체 구현 한계 → 전환 개선 폭" 하나다.

**요청-응답은 Kafka에 역행 패턴이다.** reply 토픽과 correlation ID를 직접 다뤄야 하고,
**Spring 인스턴스가 1대인 전제에서만 단순하다.** 인스턴스를 늘리면 각 인스턴스가 자기 응답만
받도록 reply 토픽 파티션을 배정해야 한다(`P2`). **이 전제는 #194에서 코드 주석으로 남겼다** —
`dispatch/kafka/RecommendationReplyConsumer`의 클래스 주석이고, 어겼을 때의 증상은 "일부 요청만
`WAIT_TIMEOUT`으로 끝난다"다.

- **`ReplyingKafkaTemplate`을 쓰지 않는다**(#194). ADR-010이 그 클래스를 결정한 것이 아니라
  요청-응답이 Kafka에 역행 패턴임을 설명하며 예로 든 것이고, 템플릿을 쓰면 correlation 매칭과
  완료가 템플릿 쪽에도 생겨 **완료 지점이 둘**이 된다 — 대기 레지스트리(`PendingRequestRegistry`)는
  세 구현체가 같은 것을 쓰므로, 그 자리가 갈리면 `K-7`의 비교축이 "큐"가 아니라 "완료 경로"가
  된다. 판단 근거는 [`contracts/queue.md`](contracts/queue.md) 4절.

- **브로커를 늘리지 않는다.** `K-7`의 비교축은 브로커 대수가 아니라 **Partition 기반 병렬 처리**다.
  단일 브로커의 파티션 수를 바꾸는 것으로 그 축이 성립한다. 복제·리밸런스 실험은 `P2`.
- **배치는 기존 인스턴스 위의 컨테이너다.** 11월 구성(`m7i-flex.large` + `c7i-flex.large`)이 이미
  Kafka를 전제로 산정돼 있어 **추가 비용이 0원**이다. **브로커 인스턴스에 Kafka만 단독으로 올린다(#74).**
  이유와 그 대가로 생기는 네트워크 홉 비대칭은 7절 "왜 브로커 인스턴스에는 Kafka만 두나"에 있다.
  **인스턴스를 늘리는 배치는 선택지가 아니다.**
- **heap 상한을 명시적으로 건다.** 단독 배치라 이웃 컨테이너를 밀어내는 문제가 아니라,
  **Kafka가 로그 세그먼트를 페이지 캐시로 읽는 구조**여서다. 4 GiB에서 heap을 놔두면 캐시
  몫이 줄어 디스크를 더 치고, 그 차이가 `K-7` 수치에 섞인다.
  **값은 #191이 실제 기동으로 정했다** — `-Xms1g -Xmx1g` · 컨테이너 상한 1.5 GiB로 7절의
  브로커 인스턴스 표를 그대로 집행한다. 토픽 이름과 파티션 수까지 포함한 확정값은
  [`contracts/queue.md`](contracts/queue.md) 10절 "Kafka 브로커 값"이다.
- **온디맨드 기동이라 회차마다 토픽·오프셋이 초기 상태에서 시작한다.** `K-7` 비교에는 오히려
  유리하지만, 1차·2차 측정의 시작 조건이 같아야 하므로 초기화 절차를 #35 시나리오에 넣는다.
- 브로커가 정해졌다고 위의 인터페이스 추상화를 걷어내지 않는다. 12월에 두 구현을 번갈아 돌린다.

**구현 형태** (#192 발행 · #193 소비 · #194 reply 수신 · 재시도 · DLQ).
자체 큐의 메커니즘이 Kafka에서 각각 어디인지:

| 메커니즘 | 코드 | 비고 |
| --- | --- | --- |
| 백프레셔 | 프로듀서 버퍼 (`buffer-memory` · `max-block`) | **`capacity`의 대응이 아니다.** Kafka는 로그가 디스크라 같은 자리에서 막히지 않는다 — 이 비대칭은 #38 리포트의 해석 조건이다 |
| prefetch | 컨슈머 동시성 = `parallelism` = 파티션 수. 스레드 이름은 `recommendation-kafka-consumer-N` | 자체 큐와 **같은 설정 키**를 읽는다. 이름을 고정하는 이유도 같다 |
| ack | 결과를 reply 토픽에 낸 **뒤** offset commit (`AckMode.MANUAL`) | 자체 큐의 "레지스트리에 넘긴 뒤 슬롯 반납"과 같은 순서다. 뒤집으면 `K-7`이 전달 보장을 비교한다 |
| Direct Reply-To | reply 토픽을 읽는 별도 컨슈머 → `PendingRequestRegistry`가 `correlationId`로 짝을 찾는다 | **완료 지점은 레지스트리 하나다.** 그룹은 `consumer-group` + `-reply`이고, 스레드 이름은 `recommendation-kafka-reply-N` |
| 재시도 · DLQ | 요청 토픽에 다시 발행(시도 횟수는 `retryAttempt` 헤더) → 재시도까지 실패했거나 타임아웃으로 실패한 작업(#241)은 `recommendation-dlq` 토픽 | 자체 큐가 맵과 목록으로 하는 것을 헤더와 토픽으로 한다. **`dlq-capacity`에 대응하는 상한이 없다** — 상한이 디스크다 |
- 종료 절차가 자체 큐와 **동작은 같고 수단이 다르다.** 대응표는
  [`contracts/queue.md`](contracts/queue.md) 5절.

**메트릭 이름을 두 구현이 공유해야 한다.** Kafka의 Consumer Lag과 자체 큐의 대기 길이가 서로 다른
이름으로 나오면 8절의 "큐 대기 길이 · 처리 지연"이 한 표에 들어가지 않는다.
**이름은 [`contracts/queue.md`](contracts/queue.md) 7절에 고정했다** — 공통 태그 `impl`로 구현을
구분하고 이름 자체는 나누지 않는다. #27이 그대로 구현하고 #29가 맞춘다. 나중에 맞추면 늦는다.

## 5. 캐시 계층

> 상세는 미작성. 11월 착수 시 채운다. 아래 위치·구성만 지금 고정한다.

시맨틱 캐시는 **LLM 호출 앞단**에 둔다. 6절의 호출 경로에서 1단계다.
유사도 임계값은 **코사인 거리 `0.15`**다 (#32가 실측으로 확정했다.
[회차 기록](../reports/raw/260922-cache-threshold.md) · 계약값은
[`contracts/embedding.md`](contracts/embedding.md) 4절).

### 유사도는 Chroma가 판정하고, Redis는 응답을 담는다

> 근거: [ADR-012](../decisions/ADR-012-semantic-cache-similarity-backend.md) (#65). 구현은 #31에서 한다.

**일반 Redis에는 벡터 검색이 없다.** 계획서의 "Redis가 벡터 유사도를 판별한다"는 그대로
구현되지 않으므로, 역할을 아래처럼 나눈다.

| 컴포넌트 | 책임 |
| --- | --- |
| Chroma `semantic_cache` | 과거 질의 벡터의 최근접 이웃 검색. **거리 지표 `cosine`을 컬렉션 생성 시 명시** |
| Redis | `semantic-cache:response:{responseKey}` → 응답 본문 + TTL, **`semantic-cache:exact:{hash}` → `responseKey`**. Spring 쪽 본문 조회는 #139, **L0 조회는 FastAPI(#71)**. **3노드 + 해시 링(#143)** — 노드는 `responseKey`로 고른다 |
| Spring Boot | HTTP, `DeferredResult`, **Redis 일관된 해싱 라우팅**(본문 조회), 큐 발행, 응답 조립 |
| FastAPI `cache/lookup` | 질의 정규화, **L0 해시 계산과 Redis 읽기(#71)**, 질의 임베딩, Chroma top-1, hit/miss 판정 |
| FastAPI miss 경로 저장 | `/internal/recommend` 응답 **뒤에** 본문 · L0 · `semantic_cache`를 같은 `responseKey`로 심는다. `ANSWERED`만 (#141, `app/cache/writer.py`) |
| FastAPI `EmbeddingProvider` | **로컬 경량 모델 1회 로드.** 적재 배치 · RAG 검색 · 캐시 조회가 같은 인스턴스를 쓴다 (ADR-013) |

- **`semantic_cache`와 `rag_documents`는 분리한다.** 수명·메타데이터·무효화 정책이 다르다.
- **Chroma의 기본 거리 지표는 L2다.** 명시하지 않으면 임계값 `T`(`0.15`, #32)의 의미가 달라진다.
  Chroma가 돌려주는 값은 유사도가 아니라 **거리**이므로 히트 조건은 `distance <= T`다.
- **다중 Redis와 일관된 해싱은 응답 저장소에만 적용한다.** `responseKey`가 불투명 키라
  해시 링이 성립한다. 벡터 인덱스를 샤딩하면 단순 해시 링으로 전역 최근접 이웃을 보장할 수 없다.
- **링은 Spring과 FastAPI 양쪽에 같은 알고리즘으로 있다**(#143, [ADR-032](../decisions/ADR-032-cache-hash-ring-in-both-servers.md)).
  FastAPI가 L0를 읽고 본문 · L0를 쓰고, Spring이 본문을 읽기 때문이다. 라우팅 키는 두 키 모두
  `responseKey`라 본문과 L0가 같은 노드에 간다. 알고리즘과 공용 벡터는 `contracts/embedding.md` 8절.

### 조회는 큐 앞에서, 비차단으로, 실패하면 miss로

```
[Controller]  ① correlation ID 생성 → 대기 레지스트리 등록 → DeferredResult 반환 (스레드 반납)
                   ⋮ 이후는 비동기 경로
              ② cache/lookup 비차단 호출 (짧은 타임아웃)
                   ├ L0 정확 일치  정규화 질의 + 버전 가드의 해시 → Redis  (임베딩 없음)
                   └ L1 시맨틱     질의 임베딩 → Chroma semantic_cache top-1
              ③ hit  → Redis에서 responseKey 조회 → future 완료
                 miss → 큐 발행 → 4절 경로
```

- **큐 뒤에 두지 않는 이유** — 히트해도 큐 발행·브로커 저장·컨슈머 폴·워커 슬롯이 그대로
  소모된다. LLM 비용(K-5)만 아끼고 대기와 지연(K-3)은 못 아낀다.
- **Spring은 임베딩 모델도 Chroma 클라이언트도 갖지 않는다.** `semantic_cache`의 쓰기 주체가
  miss 경로의 AI 워커(Python)라, 읽기까지 Java가 하면 같은 컬렉션의 벡터를 두 언어가 만들게 된다.
  어긋나도 증상이 "캐시가 잘 안 맞는다" 하나로만 보인다.
- **`get()` · `join()` · `await()`를 쓰지 않는다.** ADR-011의 리뷰 기준이 여기에도 걸린다.
  캐시를 넣느라 방금 반납한 스레드를 다시 잡으면 아무것도 얻지 못한다.
  **#142에서 리뷰 기준이 아니라 테스트가 됐다** — `ArchitectureBoundaryTest`의
  `cacheLookupDoesNotBlockOnTheResult`가 바이트코드에서 검사한다.
- **lookup 실패·타임아웃은 miss로 간주하고 큐로 보낸다(fail-open).** 캐시는 비용 절감 수단이지
  가용성 경로가 아니다. 타임아웃 값은 `Q-8`의 하위 예산이고
  (`recommendation.cache.lookup.timeout`, 초기값 `300ms` **잠정**), 불변식
  `lookup 타임아웃 < wait-timeout − ai-request-timeout`을 **기동 시 강제한다**(#142).
  실측 확정은 #35다.

**위 흐름의 실물은 `apps/api`의 `recommendation/cache/CacheFirstRecommendationGateway`다**(#142).
Controller가 큐가 아니라 이 타입을 부르고, 조회는 전용 실행기(`cache-lookup-N`)에서 돈다 —
**그 실행기가 포화하면 조회를 건너뛰고 큐로 간다.** 대기시키면 백프레셔가 스레드 점유로
되돌아와 ADR-011이 푼 상한이 다시 걸리기 때문이다. **대기 레지스트리는 건드리지 않는다** —
등록은 여전히 큐 구현체가 발행 직전에 하고, 히트한 요청은 등록할 것이 없다. 그래서
`recommendation.pending`은 조회 중인 요청이 아니라 **큐를 기다리는 요청만** 센다.

### 히트 조건 — 거리 + 버전 가드

```
hit = cosineDistance <= T   AND embeddingModel · embeddingRevision 일치
      AND queryNormalizerVersion 일치   AND promptVersion 일치
      AND cacheSchemaVersion 일치       AND expiresAt > now
```

**개인화 조건(사용자 식별자·지역·연령·프로필)은 넣지 않는다.** `SPEC.md` `S-06`이
"응답은 질문만의 함수"를 캐시의 성립 조건으로 못 박았다. 버전 가드는 개인화가 아니라 정합성
장치다 — 임베딩 모델이 바뀌면 같은 공간에서 비교할 수 없고, 프롬프트가 바뀌면 캐시된 답변이
낡은 규칙의 산물이 된다.

**캐시 키는 질문 임베딩 하나다.** 추천 응답이 질문만의 함수이기 때문이다 — 단일 턴이고
개인화가 없다([ADR-006](../decisions/ADR-006-answer-shape.md)). 대화 이력이나 사용자 식별자를
캐시 키에 넣게 만드는 기능은 이 계층을 무력화하므로 붙이지 않는다.

**단, 키 계산은 한 지점에 격리한다.** 값은 지금 확정된 대로 질문 임베딩 하나지만, 계산이 여러 곳에
흩어지면 나중에 전략을 바꿀 수 없다. 지표 확보 후 개인화를 검토할 때(#61) 이 격리가 전제다 —
유력안이 **캐시 키는 그대로 두고 캐시에서 나온 근거 항목만 재정렬하는** 후처리 방식이라,
이 계층 자체는 손대지 않고 끝난다.

**캐시 값은 응답 전체(답변 + 근거 항목)를 한 단위로 담는다.** 둘을 따로 캐시하면 임계값 근처에서
다른 질문의 답변과 조합돼 **근거가 어긋난 응답**이 나올 수 있다.

**저하 응답(`degraded`)은 저장하지 않는다.** 답변 생성에 실패한 응답이 캐시에 들어가면
장애가 지나간 뒤에도 TTL 만료까지 히트로 계속 나온다 — 일시적 장애가 지속적 품질 저하로 굳는다.
저장 직전에 검사한다 ([ADR-007](../decisions/ADR-007-degraded-response.md), `SPEC.md` `S-04`).

### 수명 — TTL · 적재 완료 시 무효화 · 엔트리 상한 (#144)

> 계약: [`contracts/embedding.md`](contracts/embedding.md) 9절.

| 왜 낡나 | 장치 |
| --- | --- |
| **행사 데이터는 기간이 있다.** 관광지는 안 낡지만 공연·전시는 낡는다 | **TTL 24시간.** 본문 · L0 · `semantic_cache`가 같은 값 하나를 쓴다 |
| **일일 파이프라인이 재적재하면 근거 항목이 낡는다** | **적재 완료 시 무효화.** `batch.ingest`가 prune까지 끝낸 직후 세 저장소를 전부 비운다 — Redis(전 노드) 먼저, `semantic_cache` 나중 |
| **`semantic_cache`가 무한정 자란다** (Chroma에는 TTL이 없다) | **엔트리 상한 10,000(잠정).** 저장 직후 넘었으면 만료 → 오래 전에 심은 순으로 90%까지 지운다 |

- **캐시의 실제 수명은 "다음 적재까지"다.** 파이프라인이 매일 00:05에 돌고, 적재가 무언가를 바꿨으면
  캐시를 비운다. TTL은 파이프라인이 빠진 날의 상한이라 더 길게 잡아도 히트율은 거의 안 오르고 낡음만
  커진다 — 행사의 21.3%가 7일 안에 끝난다(2026-09-23 정제본).
- **무효화는 골라 지우지 않는다.** 캐시는 어느 답변이 어느 청크를 근거로 썼는지 기억하지 않는다.
- **축출은 LRU가 아니다.** 조회가 부수효과 없음(`cache-lookup.md` 2절)이라 "마지막 사용 시각"을 쓸 자리가 없다.
- **부하 측정 회차 도중에는 적재를 돌리지 않는다**(#35) — 무효화가 회차 안에서 히트율을 0으로 떨어뜨린다.

측정 가능해야 할 것: **L0 / L1 / miss로 나눈 히트율**, 각각의 응답시간, 절감된 LLM 호출 수,
**절감된 큐 발행 수**(히트가 큐 앞에서 끊기므로 여기도 준다), 오히트 수, 질의 임베딩 p50/p95

### 임베딩 — 로컬 경량 모델, 그리고 L0 정확 일치 캐시

> 근거: [ADR-013](../decisions/ADR-013-embedding-path-local-model.md) (#68).
> 계약: [`contracts/embedding.md`](contracts/embedding.md). **ADR-012의 선행 조건이 여기서 닫혔다.**

**문서 청크와 질의를 같은 로컬 모델로 임베딩한다.** 외부 임베딩 API는 런타임 경로에 두지 않는다.

| 키 | 값 |
| --- | --- |
| `embeddingModel` | `dragonkue/multilingual-e5-small-ko-v2` (폴백 `intfloat/multilingual-e5-small`) |
| `embeddingRevision` | `fcfc26bf...` — 전체 값은 [`contracts/embedding.md`](contracts/embedding.md) 1절 |
| `embeddingDimension` | 384 · L2 정규화 · `cosine` |
| 프리픽스 | 문서 `passage: ` / 질의·캐시 `query: ` |
| 구현 | `apps/ai/app/embedding/` (#134) — 저장소에서 모델을 로드하는 유일한 모듈 |

- **외부 API를 뺀 이유는 비용이 아니라 배치다.** 큐 앞은 요청 100%가 지나는 자리다. 여기에 외부
  호출을 두면 PRD 문제 1번(외부 지연 전파)을 캐시 계층에서 재현한다. 무료
  `gemini-embedding`(100 RPM · 1K RPD)은 애초에 부하 테스트를 하루 한 번도 못 받친다.
- **`EmbeddingProvider`는 하나다.** 적재 · 검색 · 캐시가 같은 인스턴스를 통과하지 않으면
  정규화·풀링·프리픽스가 어긋나고, 그건 신호 없이 깨진다.
- **이벤트 루프에서 직접 추론하지 않는다.** 동시성을 제한한 워커로 넘기고 짧은 타임아웃을 건다.
  1만 건 적재는 온라인 경로와 분리한 오프라인 배치다.
- **모델은 컨테이너 기동 시 1회 로드하고, 리비전을 고정한다.** 이름이 같아도 리비전이 다르면
  거리 분포가 달라진다.
- **배치는 앱 인스턴스(`m7i-flex.large`)로 확정됐다(#74).** 11~12월의 `c7i-flex.large`는 Kafka 단독이라
  선택지가 아니다. 상주 1.5 GiB로 잡아 8 GiB 안에 2.1 GiB 여유가 남는 산정이고(7절),
  실측이 어긋나면 **ONNX int8 → 컨테이너 분리** 순으로 내려간다. 실측은 #70.

**그리고 모든 요청이 임베딩을 만들면 안 된다.** 2 vCPU(이 프로젝트의 인스턴스는 전부 2 vCPU다)에서
경량 모델의 질의 임베딩 처리량은 **수십 QPS 규모로 추정**되는데 K-1은 125~333 TPS를 요구한다.
**로컬이냐 외부 API냐와 무관한 제약**이라, 경로만 정하고 호출량을 안 정하면 #31에서 다시 막힌다.

그래서 위 흐름도의 **L0 정확 일치 캐시**를 앞에 세운다.

- **판정 의미는 안 바뀐다.** L0은 코사인 거리 0인 경우의 부분집합이고, 버전 가드를 해시 입력에
  넣어 위 무효화 규칙을 그대로 따른다. 저하 응답은 여기도 저장하지 않는다.
- **저장소가 안 는다.** `해시 → responseKey`이고 본문은 기존 응답 저장소 하나를 쓴다.
  키가 불투명해 일관된 해싱도 그대로 성립한다.
- **부하 시나리오 A가 여기서 성립한다.** 고정 질의 목록을 반복하므로 L0 히트가 사실상 100%다.
  A가 재는 건 캐시·큐·웹 계층의 처리량 상한이지 임베딩 CPU 상한이 아니다.
  임베딩 처리량은 마이크로 벤치마크와 시나리오 B에서 따로 잰다.

**단, L0을 넣었다고 처리량 문제가 사라지는 게 아니다.** L0은 정규화 결과가 같은 질의만 막는다.
유입률 `λ`, L0 히트율 `h₀`, 로컬 임베딩 지속 처리량 `C`일 때 성립 조건은 `h₀ ≥ 1 − C / λ`다.

- 시나리오 A는 `h₀ ≈ 100%`가 설계상 보장돼 안 걸린다. **걸리는 건 시나리오 B의 미스 비율이다** —
  `1 − h₀ ≤ C / λ`가 상한이 된다. `C`는 #70에서 실측하고, 상한을 넘는 구간은 **임베딩만 스텁으로
  바꾼 arm**으로 따로 돌린다 (LLM 스텁과 같은 논리).
- **포화하면 lookup 타임아웃 → fail-open → miss다. 서비스는 안 죽지만 캐시가 조용히 꺼진다.**
  `S-04` 저하 응답이 아니라 그냥 미스다(저하는 그다음 단계인 큐 포화·대기 초과에서 발동).
  부작용으로 **히트율이 부하 수준의 함수**가 되므로 8절의 측정을 부하 수준별로 분리한다.

## 6. LLM 프로바이더 계층과 장애 격리

> 근거: [ADR-004](../decisions/ADR-004-llm-provider-routing.md) (#16). 구현은 #25에서 한다.

프로바이더는 **큐와 같은 이유로 인터페이스 뒤에 둔다** — 구현을 바꿔 끼워도 비교가 공정해야 하고,
무료 티어 정책이 과제 도중에 바뀌기 때문이다 (Groq가 2026-08-26에 그랬다).

```
요청 → ① 시맨틱 캐시 조회 — 큐 앞. Chroma 유사도 판정 + Redis 응답 조회 (5절, ADR-012)
        ↓ miss
      ② 기본 프로바이더 — Gemini 3.5 Flash-Lite (무료, 500 RPD)
        ↓ 서킷 오픈 (rate limit · 5xx · 타임아웃)
      ③ 폴백 프로바이더 — OpenAI gpt-5-mini (크레딧)
        ↓ 전부 오픈 · 큐 대기 초과
      ④ 답변 생성 포기 — 검색 결과만 담은 저하 응답. 요청을 실패시키지 않는다
```

- **④가 이 계층의 격리 경계다.** 외부 LLM이 전부 죽어도 벡터 검색 결과는 이미 손에 있으므로
  버리지 않고 내보낸다. 저하 상태임을 응답에 명시하고, **이 부분 응답은 캐시하지 않는다** —
  안 그러면 일시적 장애가 TTL 동안 굳는다. 근거와 대안은 [ADR-007](../decisions/ADR-007-degraded-response.md),
  사용자 동작은 `SPEC.md` `S-04`.
- **어댑터 추가는 클래스 하나로 끝나야 한다.** Groq는 지금 붙이지 않지만 조건이 맞으면 다시 붙인다(ADR-004).
- **쿼리 복잡도 기반 라우팅은 여기 없다.** 위 정적 경로를 기준선으로 측정한 뒤에 붙인다(`P2`).
- **부하 테스트에서 ②③은 스텁으로 대체한다.** 실호출로 돌리면 1회 약 40만 원이라
  K-5가 한 번에 깨진다. 계산 근거는 ADR-004.
  **캐시 히트를 대체 수단으로 쓰지 않는다** — ①이 큐 앞이라 히트가 큐를 우회해버려
  `K-7`이 잴 대상을 잃는다(ADR-012). 실험을 나누는 방법은 8절에 있다.
- **임베딩은 이 계층에 없다.** 로컬 모델이고 프로바이더 인터페이스를 타지 않는다.
  외부 임베딩 API는 런타임 경로에 두지 않는다 — 5절 "임베딩" 항, [ADR-013](../decisions/ADR-013-embedding-path-local-model.md).
- 계약(요청·응답 스키마, 폴백 시 응답 형태, 프로바이더·토큰 측정 필드)은
  [`contracts/recommend-api.md`](contracts/recommend-api.md)에 있다 (#85).

### 격리 경계는 둘이고 직렬이다 (#202)

**위 ①~④는 AI 서버 *안쪽*이다.** 메인 서버에는 그와 별개로 **AI 서버 호출 자체를 감싸는 서킷**이
하나 더 있다. 둘이 한 요청 경로 위에 직렬로 놓인다.

```
[메인 서버 — apps/api]                          [AI 서버 — apps/ai]

Controller
  ↓ DeferredResult 등록 (ADR-011)
dispatcher (inmemory | kafka | blocking)
  ↓ 큐 — 서킷이 열려도 발행을 막지 않는다
워커
  ↓ ⓐ recommendation/ai 서킷 ────── 오픈 ──→ AI_PATH_FAILED 저하 (근거 항목 없음)
  ↓ HTTP POST /internal/recommend
  └──────────────────────────────────────→  벡터 검색
                                              ↓
                                            ② 기본 프로바이더 ─ 서킷(#87) ─→ ③ 폴백
                                              ↓ 전부 오픈
                                            ④ 200 + DEGRADED (근거 항목 있음)
  ↑ ←───────────────────────────────────────┘
  ↓
응답 조립 (assembly/)
```

- **ⓐ가 "AI 지연이 메인 서버로 전파되지 않는다"의 집행 지점이다.** ④는 AI 서버가 답변만 포기하는
  자리이고, ⓐ는 **AI 서버 자체가 죽거나 느릴 때** 메인 서버가 스레드와 예산을 더 쓰지 않고 접는
  자리다. 둘은 다른 사건이다.
- **그래서 ④는 ⓐ를 열지 않는다.** AI 서버가 `200` + `DEGRADED`로 준 응답은 ⓐ 입장에서 **성공**이다
  ([`contracts/queue.md`](contracts/queue.md) 11.1). 실패로 세면 ⓐ가 열리고, 그 뒤로는 근거 항목이
  채워진 저하가 근거가 빈 저하로 바뀌어 `S-04`가 설정만으로 죽는다.
- **ⓐ는 큐 발행이 아니라 워커 앞에 있다.** 발행에서 막으면 저하 사유가 `QUEUE_SATURATED`로 바뀌어
  #37이 격리 원인을 잘못 읽는다. 큐는 계속 받고 워커가 빠르게 접는다.
- **ⓐ는 세 dispatcher 구현체가 공유한다.** `recommendation/ai`가 `dispatch/`의 형제라
  (2절, `contracts/queue.md` 8절) 구현체마다 다른 서킷이 생기지 않는다 — 갈리면 `K-7`과
  #35 arm A·B·C가 큐가 아니라 서킷 설정을 비교하게 된다.
- **복구 시계가 둘이라 저하가 두 단계로 걷힌다.** ②③의 `llm_circuit_reset_seconds`(기본 30초)와
  ⓐ의 `wait-duration-in-open-state`가 서로 다른 시계다. 뒤에 닫히는 쪽이 회복 시간이 된다 —
  #37에서 "왜 복구 시간이 지났는데도 저하가 나오나"의 답이 이것이다.
- **설정 키 · 메트릭 이름 · 실패 판정 표는 [`contracts/queue.md`](contracts/queue.md) 11절**에 있다.
  **구현은 #203에서 끝났고**(`recommendation/ai`의 `CircuitBreakingAiGateway`), 임계값은 잠정치라
  실측 조정이 #205 · #37이다.

## 7. 인프라 / 비용

> 근거: [ADR-003](../decisions/ADR-003-on-demand-deployment.md) (#12·#74). 리소스 정의는 #18·#22.

**① 모든 리소스는 `destroy` 한 번으로 사라져야 한다.**
콘솔에서 손으로 만든 리소스는 이 프로젝트에 존재하지 않는다.

**② 상시 가동하지 않는다.** 개발·시연·측정 시점에만 기동한다.
([ADR-003](../decisions/ADR-003-on-demand-deployment.md))

- 24시간 가동은 K-6(온디맨드 대비 70% 절감)과 구조적으로 충돌한다. 상시 가동 시 절감 수단이
  Spot 할인 하나로 줄어 실측 62.6%, 온디맨드 가동이면 89.0%다.
- **따라서 기동·정지가 설계 요구사항이다.** 전체 스택이 스크립트 한 줄로 뜨고 내려가야 한다.
  이건 #22의 Spot 중단 대응과 같은 작업이다 — 어차피 회수당하면 재기동해야 한다.
- **NAT Gateway는 쓰지 않는다.** 서울 $0.045/시 = 월 46,000원. Private Subnet 아웃바운드는
  **앞단 인스턴스 NAT 겸용**으로 낸다 — 추가 리소스가 없어 아웃바운드 비용이 0원이다
  ([ADR-021](../decisions/ADR-021-private-egress-nat-instance.md), #18). S3만 Gateway
  엔드포인트로 따로 빠지고 그것도 무과금이다.
- **상태는 S3 스냅샷으로 보존한다. 별도 EBS 데이터 볼륨을 만들지 않는다(#76).** 아래
  "상태는 인스턴스 수명 밖에 둔다" 참고.
- **버스터블 인스턴스의 CPU 크레딧 모드를 `unlimited`로 Terraform에 명시한다.** 기본값에
  기대지 않는다. `standard`면 크레딧 소진 후 baseline으로 떨어져 **부하 테스트 1회차와
  3회차 결과가 달라지고 `K-7`의 입력 동일성이 깨진다.**
  **대상은 앞단 `t4g.small` 하나다** — 전 요청이 지나는 프록시라 여기가 baseline(20%)으로
  떨어지면 큐가 아니라 프록시를 잰 값이 된다. `unlimited`의 초과분은 10분 부하 1회 기준
  약 0.23 vCPU-시간이라 금액이 무시할 만하다.
  근거는 [ADR-013](../decisions/ADR-013-embedding-path-local-model.md) 결정 4번.
  **나머지 인스턴스는 flex 계열이라 크레딧 개념이 없다** — 대신 기준 CPU 40% 특성이
  들어오고, 그 확인은 아래 "월별 인스턴스 구성"에 적었다
  ([ADR-023](../decisions/ADR-023-free-tier-eligible-instance-types.md)).

### 월별 인스턴스 구성

**인스턴스는 필요한 달에 늘어나고, 늘어난 뒤에도 용도가 겹치지 않는다.**
가동시간·EBS·비용은 ADR-003의 산정을 그대로 따른다.

> **타입이 ADR-003과 다르다.** 이 계정은 무료 플랜이라 **Free Tier 적격 타입만 기동된다** —
> `t3.large`·`t3.medium`·`c7g.large`는 `RunInstances`가 `InvalidParameterCombination`으로
> 거부한다. 메모리가 같은 flex 계열로 갈아탔고 근거는
> [ADR-023](../decisions/ADR-023-free-tier-eligible-instance-types.md)이다.
> **메모리 예산은 한 칸도 안 줄었고 단가는 오히려 내려갔다.**

| 월 | 앞단 (Public) | 앱 (Private) | AI (Private) | 브로커 (Private) | 부하 (Private) | 가동 |
| --- | --- | --- | --- | --- | --- | --- |
| 9월 | `t4g.small` | `m7i-flex.large` | `c7i-flex.large` (9/24~) | `c7i-flex.large` (9/15~) | `c7i-flex.large` ×2 (9/24~) | 60시간 (실측 앞단 12h · 앱 10h · `c7i` 합 22h, 09-26 잠정) |
| 10월 | `t4g.small` | `m7i-flex.large` | `c7i-flex.large` | — | — | 120시간 |
| 11월 | `t4g.small` | `m7i-flex.large` | `c7i-flex.large` | `c7i-flex.large` | — | 120시간 |
| 12월 | `t4g.small` | `m7i-flex.large` | `c7i-flex.large` | `c7i-flex.large` | `c7i-flex.large` ×2 | 200 / 60시간 |

- **9월 행은 계획이 아니라 실제 기동이다.** 측정 일정이 앞당겨져(#197 브로커 · #341 AI 분리 ·
  캐시 효과 회차의 부하 발생기) 네 역할이 모두 9월에 떴다. `K-6` 기준선은 **그 달에 뜬 역할 전부를
  730시간 × 대수로 센다** — 12월 발생기를 60시간만 쓰면서도 730시간으로 세는 것과 같은 규칙이다
  ([ADR-037](../decisions/ADR-037-on-demand-rate-constant-from-public-price-list.md)).
  이 표를 고치면 `scripts/ops/collect-aws-cost.ps1`의 `$Lineup` 사본도 같은 PR에서 고친다.
- **전부 Spot이 기본이다.** 온디맨드 대비 절감의 한 축이고, 다른 축이 위의 가동시간이다 (`K-6`).
  Spot 용량이 없으면 `-OnDemand`로 띄우고, 그 시간은 청구서에 `BoxUsage`로 따로 잡힌다 —
  9월은 시간 기준 36~43%가 이쪽이었다.
- **AI 인스턴스는 ADR-003에 없던 칸이다**([ADR-034](../decisions/ADR-034-ai-instance-split-for-main-measurement.md), #341).
  앱과 한 몸이라 앱이 떠 있는 시간만큼 뜬다. Spot $0.0111~0.0266/시(2026-09-24 조회) +
  루트 EBS 16 GB라, 10~12월 가동 440시간이면 **약 7,000~16,000원**이 늘어난다(환율 1,400원 가정).
  월별 상한 안이다([`CONVENTIONS.md` 1절](CONVENTIONS.md)).
- **9월 사양 판정은 닫혔다.** "9월엔 올릴 애플리케이션이 없어 과하다"는 지적은 맞지만
  낮추지 않는다 — `t3.small`로 내려도 9월 한 달에 약 2,300원이 줄 뿐이고, 10월에 타입을
  되돌리면 **측정 회차 간 호스트 동일성(`K-7`의 입력 동일성)이 깨진다.** 9월 인스턴스는
  노는 서버가 아니라 재기동·복원 경로의 검증 대상이라, 본 구성과 같은 사양이어야 검증이
  된다. 근거는 [ADR-023](../decisions/ADR-023-free-tier-eligible-instance-types.md) 2절.
- **버스터블은 이제 앞단 `t4g.small` 하나뿐이다.** 거기만 크레딧 모드를 `unlimited`로
  명시한다 — 위 ② 항 마지막 불릿. **flex 계열(`m7i-flex`·`c7i-flex`)은 버스터블이 아니라
  CPU 크레딧 개념이 없고, `credit_specification`을 쓰면 `apply`가 거부된다.**
  대신 flex는 기준 CPU 40%로 설계돼 있어 지속 100%를 보장하지 않는다. 10분 부하 회차에
  실질 영향이 없을 것으로 보지만 **확인 전까지 확인했다고 적지 않는다** — #70·#119에서
  회차 중 CPU가 기준선에 눌리는 구간을 같이 기록한다 (ADR-023 3절).
- EBS 총량(10~12월 50 / 80 / 100 GB)은 **전부 인스턴스 루트 볼륨이다**(앞단 인스턴스 8 GB 포함).
  9월은 실제 구성의 루트 합 **82 GB**다(앞단 8 + 앱 22 + AI 16 + 브로커 12 + 발생기 12×2).
  **별도 데이터 볼륨은 만들지 않는다** — 상태 보존은 아래 S3 스냅샷이 맡는다(#76).
  따라서 이 표의 EBS 산정은 그대로다.

> **ADR-003 비용표와의 차이** — 그 표는 앞단 인스턴스를 컴퓨트 항목으로 세지 않았다.
> `t4g.small` Spot $0.0058/시로 4개월 합계 **$2.90(약 4,000원)** 이 늘어 전망이
> 70,800원 → **74,800원**이 된다. `K-5` 상한 300,000원의 25% 수준이고 월별 상한도
> 넘지 않는다. IPv4와 EBS는 애초에 이 구성을 전제로 잡힌 값이라 바뀌지 않는다.
> **ADR-003은 고치지 않는다** — 결정 문서는 그 시점의 기록이고, 갱신되는 값은 여기와
> [`CONVENTIONS.md` 1절](CONVENTIONS.md)에 둔다.

### 상태는 인스턴스 수명 밖에 둔다 — S3 스냅샷

> 근거: [ADR-014](../decisions/ADR-014-on-demand-state-persistence.md) (#76).
> 버킷 정의(`infra/terraform/s3-state.tf`)와 스냅샷·복원 스크립트(`scripts/ops/`)는 #149,
> 수집 진행 상태는 #17, 적재는 #26.

**인스턴스는 전부 Spot이고, Spot 회수는 종료(terminate)라 루트 볼륨이 함께 사라진다.**
"껐다 켠다"가 아니라 "없어졌다 다시 생긴다"가 기본 시나리오다. 그래서 상태를 루트 볼륨에
두면 안 되고, **재수집은 복구 수단이 될 수 없다** — TourAPI 개발계정 일 1,000콜에서
10,000건 상세 수집은 산술적으로 10일이다(ADR-005).

| 상태 | 보존 | 근거 |
| --- | --- | --- |
| TourAPI 수집 원본 · 정제본 | **필수** | 재수집 10일. `K-4` 증빙의 원천 |
| 문화정보 수집 원본 | **보존** | 재수집은 하루면 되지만(일 10,000콜) 행사 1,044건이 `K-4`에 얹혀 있고([ADR-017](../decisions/ADR-017-culture-event-join-key.md)) 533 KB라 보존 비용이 0이다. ADR-014 표에는 이 소스가 없었다 — #56이 나중에 들어왔다 |
| Chroma `rag_documents` | **보존** | 재생성 가능하지만 수십 분이고 그 시간이 #70 실측에 묶인다. 크기가 작아 보존 비용이 사실상 0이다 |
| Chroma `semantic_cache` · Redis 응답 | **폐기** | 캐시다. 비어도 miss로 동작한다(fail-open, 5절) |
| Kafka 토픽 · 오프셋 | **폐기** | 회차마다 초기 상태에서 시작하는 편이 `K-7` 입력 동일성에 유리하다(4절) |
| 컨테이너 이미지 · 모델 가중치 | 폐기 | 상태가 아니다. 모델 캐시 약 1 GB는 **기동 시간** 항목이라 #22에서 본다 |
| **PostgreSQL 회원 데이터** | **폐기** | 재생성이 가입 요청 한 번이다. 10일치 수집을 지키려고 만든 장치에 30초면 다시 만드는 것을 얹지 않는다 ([ADR-018](../decisions/ADR-018-rdb-for-member-domain.md)) |

```
s3://<state-bucket>/
  source/tourapi/          # TourAPI 수집 원본 · 정제본 — 버전 무관
  source/culture/          # 문화정보 수집 원본 — 같은 이유로 함께 보존한다 (ADR-017)
  rag/<embeddingModel>@<embeddingRevision>/<chunkerVersion>/chroma.tar.gz
  deploy/docker-compose*.yml        # 배치 파일 — 상태가 아니라 배포 경로다 (#186)
  deploy/*.sh                       # 인스턴스가 받아 도는 스크립트 — 회수 감시(#230) · 회차 스냅샷(#210)
  boot/<인스턴스 ID>.json           # 부팅·복원·배포 결과 + 기동 방식 (#150 · #186 · #307)
  interruptions/<인스턴스 ID>-<시각>.json  # 회수 통지와 그때의 스냅샷 결과 (#151) · 앞단은 기록만, `tier`로 구분 (#167)
```

- **벡터 스냅샷 경로에 버전을 박는다.** 현재 설정과 안 맞으면 **스냅샷을 무시하고 원본에서
  재생성한다.** 5절 히트 조건의 버전 가드와 같은 논리다 — 모델이 바뀌면 같은 공간에서
  비교할 수 없으므로, 낡은 벡터를 조용히 되살리는 쪽이 더 위험하다.
- **전체 약 200~250 MB(상한 1 GB)라 비용이 월 50원 이하다.** S3 Gateway VPC 엔드포인트는
  시간당 요금이 없어 **#18의 아웃바운드 수단이 어느 쪽으로 정해지든 복원 경로는 독립적으로
  성립한다.** 별도 EBS 데이터 볼륨은 8 GB만 잡아도 월 약 1,020원이고 **AZ에 고정돼**
  Spot 재기동이 다른 AZ에 뜨면 붙지 않는다.
- **재기동은 실측 35초이고 임베딩 재생성이 정상 경로에 없다.** 그래서 **#70 실측은 이 구성의
  선행이 아니다.** 재생성은 폴백(버전 불일치·스냅샷 손상)에서만 돌고 17~67분이 걸린다.
  35초는 **앞단이 살아 있는 상태에서 앱 인스턴스만 회수된 경우**의 값이고
  (`terraform apply` 28초 + `running` 3초 + 복원 4초), **컨테이너 기동이 빠진 값이다.**
  ADR-014의 산정 2~3분에는 그 몫이 들어 있으므로 **산정을 뒤집은 것이 아니라 범위를 나눠
  적은 것이다** — [ADR-014 3절 실측](../decisions/ADR-014-on-demand-state-persistence.md).
- **컨테이너 배포는 부팅 경로에 들어왔다(#186).** 앱 인스턴스는 부팅만으로 다섯 컨테이너를
  띄운다 — Docker 설치 → SSM으로 `.env` 생성 → ECR pull → 벡터 복원 → `up -d` → 헬스체크 대기.
  AI 이미지는 `apps/ai/requirements.lock`의 전체 버전으로 빌드한다(#472). 측정 전 별도
  `preserve-measurement.yml`이 기존 CI 역할로 이미지 digest를 `measure-` 태그로 보호하고
  실제 AI 패키지 목록을 읽는다. manifest v2가 이 목록과 SHA-256을 고정하며, 회차 호스트의
  실제 컨테이너 목록과 대조한다(`contracts/load-test.md` 13절). ECR의 일반 최근 3세대 정리는
  측정 태그에 적용되지 않는다.
  **사람이 부르는 구조로 둘 수 없어서** 여기 있다(SSH가 없고, 셸은 부팅이 끝난 뒤에야
  열린다 — #150 · #165). 각 단계의 상태와 소요는 `boot/<인스턴스 ID>.json`의 `deployStatus` ·
  `deploySeconds` · `imageTag` · `composeRevision` · `containersHealthy`에 남는다 — **부팅
  중에 볼 수 있는 경로는 이 기록뿐이다.** 뜬 뒤에 들여다보는 것은 SSM 셸이다(#165).
  **같은 기록의 `lifecycle`이 이 회차가 Spot이었는지 온디맨드였는지를 말한다**(#307). 값은
  인스턴스가 IMDS에서 읽은 실제 기동 방식이라 "무엇을 요청했나"가 아니라 "무엇으로 떴나"이고,
  `K-6` 절감률 표에 이 회차를 놓아도 되는지의 판단 근거다(`CONVENTIONS.md` 1절).
  절차는 [`infra/compose/README.md`](../../infra/compose/README.md).
- **인스턴스 위의 측정 회차도 부팅 경로의 마지막 단계다(#339).** `app_measure_job`이 비어 있지
  않으면 배포가 `ok`일 때 `measure/<job>/assets/<job>-agent.sh`를 `systemd-run`으로 root 실행하고,
  부팅 기록의 `measureJob` · `measureStatus`에 남긴다. `ssm:SendCommand`를 여는 대신 택한
  길이다 — [ADR-033](../decisions/ADR-033-measurement-job-as-boot-input.md).
- **아무것도 안 떠 있는 상태에서 `healthy 5/5`까지가 실측 약 3분 10초다** (#188,
  2026-09-12 · `imageTag=latest` · `containersHealthy=5/5`). 원본은
  [`260912-deploy-verification.md`](../reports/raw/260912-deploy-verification.md) 3절이고,
  **구간은 이렇게 갈린다** — `terraform apply` 42초 · 앞단 `/healthz` 61초 ·
  앱 `running` 2초 · 부팅 기록까지 82초. 그 82초 안쪽이 다시
  **복원 4초 · Docker 설치 39초 · 이미지 pull 27초 · `up -d` 12초 · 헬스체크 대기 40초**다.
  위 35초는 복원까지의 값이므로 이 값이 그것을 대체하는 게 아니라 **바깥 구간까지 포함한
  전체이고, ADR-014 산정 2~3분 안에 들어온다.**
  **지배 항목은 이미지 pull이 아니라 Docker 설치와 헬스체크 대기다**(합 79초 = 42%).
  줄이려면 AMI를 굽는 쪽인데, 3분이 ADR-014 산정 안이라 지금 할 일이 아니다.
- **ECR 레이어는 S3 Gateway로 나간다 — 앞단 NIC를 지나지 않는다**(#188에서 확인).
  Private 라우팅 테이블에 S3 관리형 prefix list → Gateway 엔드포인트 경로가 있고, ECR이
  레이어를 실제로 내려주는 호스트(`prod-<리전>-starport-layer-bucket.s3...`)가 그 대역 안이라
  **`0.0.0.0/0`(앞단 ENI)보다 항상 먼저 잡힌다.** 그래서 **앱 이미지가 커져도 그 증가분이
  앞단 `t4g.small` 사양에 묶이지 않는다.**
  **다만 pull 전체가 그런 것은 아니다.** 다섯 컨테이너 중 ECR에서 오는 것은 `api` · `ai`
  둘뿐이고, `chroma` · `postgres` · `redis`는 공개 레지스트리에서 **앞단 NAT을 타고** 온다.
  실측 수신량 987 MiB 중 약 358 MiB가 그쪽이다 — 지금은 흡수되지만, 여기에 무거운 이미지를
  더 얹으면 앞단이 병목이 되고 그때의 수단은 그 이미지들도 ECR로 미러링하는 것이다.
  (**"약 2.8 GB"는 디스크에 풀린 크기이고 회선으로 오는 양이 아니다.**)
- **회원은 재기동에서 살아남지 않는다. 이건 감수한 대가지 빠뜨린 항목이 아니다.**
  컨테이너 재기동과 `docker compose down`은 이름 있는 볼륨이 받아내지만, **Spot 회수와
  `terraform destroy`에서는 가입한 회원이 사라진다.** 그래서 **시연(#41)·측정 회차 직전에
  계정을 만드는 절차를 #41 준비에 넣는다.** 판단이 바뀌면 `pg_dump` 한 줄을 `scripts/ops/snapshot-state.ps1`에
  추가하고, 그때 ADR-018을 대체하는 결정을 쓴다.
- **회수 통지는 인스턴스 안에서 받는다** — `scripts/ops/spot-interruption-watch.sh`가
  IMDS `spot/instance-action`을 폴링하다가 통지가 오면 **스냅샷 → 기록 → 정상 종료** 순으로
  움직인다(#151). EventBridge·Lambda를 쓰지 않는 이유는 리소스가 늘고, 통지 후 2분 안에 할
  일이 "내 디스크를 올리고 죽기"라 밖에서 도는 것보다 경로가 짧아서다.
  **부팅마다 통지를 흉내 낸 드릴이 한 번 돌아 그 경로가 실제로 도는지를 확인한다** —
  안 도는 복구 경로는 필요할 때도 안 돈다.
- **버킷은 Terraform에 선언하되 `prevent_destroy`를 건다.** 실수로 `destroy`가 돌면
  거부되고 멈춘다. 원복은 그 한 줄을 내리고 `destroy`하는 두 단계다 —
  절차는 [`infra/terraform/README.md`](../../infra/terraform/README.md).

### 인스턴스별 컨테이너 배치와 메모리 예산

**아래는 실측이 아니라 산정이다.** 임베딩 상주 메모리의 실측은 #70이고, 어긋나면 5절이 적어 둔
대로 ONNX int8 → 컨테이너 분리 순으로 내려간다.

**앱 인스턴스 `m7i-flex.large` (8 GiB · 2 vCPU)** — #341부터 FastAPI · Chroma가 빠졌다

| 컨테이너 | 예산 | 산정 근거 |
| --- | --- | --- |
| Spring Boot | 2.0 GiB | heap 1.5 GiB + 메타스페이스·스레드 스택·네이티브 |
| Redis | 1.2 GiB (3노드) | 노드당 컨테이너 400 MiB · `maxmemory` 300 MB를 **명시**한다. 안 걸면 캐시가 이웃을 밀어낸다. 3노드를 #143에서 10월로 앞당겼다 |
| PostgreSQL | 0.25 GiB | **실측이다.** 기동 직후 36.6 MiB, Spring이 커넥션 풀을 붙인 상태에서 62.2 MiB. 기본 `shared_buffers` 128 MB를 그대로 두고 상한 256 MiB에 여유 4배 |
| OS + Docker | 0.7 GiB | |
| **합계** | **4.15 GiB** | 여유 **3.85 GiB** |

**AI 인스턴스 `c7i-flex.large` (4 GiB · 2 vCPU) — #341부터**
([ADR-034](../decisions/ADR-034-ai-instance-split-for-main-measurement.md))

| 컨테이너 | 예산 | 산정 근거 |
| --- | --- | --- |
| FastAPI + `EmbeddingProvider` | 1.5 GiB | e5-small 118M 파라미터 fp32 약 0.5 GiB + 런타임·토크나이저·활성화 |
| Chroma | 0.5 GiB | 청크 2만 개 × 384차원 fp32 ≈ 30 MB + HNSW 그래프 + 원문 |
| OS + Docker | 0.5 GiB | 브로커 인스턴스와 같은 산정 |
| **합계** | **2.5 GiB** | 실제 총량은 약 3,819 MB(브로커 실측)라 여유 약 1.3 GiB. 부팅 기록의 `memAvailableMb`로 확인한다 |

- **왜 떼었나** — 메모리가 아니라 **CPU**다. 요청당 CPU가 ai 3.3 + chroma 3.5 + api 2.5ms라 2 vCPU
  한 대의 천장(약 160~215 TPS)이 arm A 스레드 천장(약 177 TPS)과 겹쳤다(#335). 떼면 AI 쪽 이론
  천장은 약 290 TPS, 앱의 Spring 몫은 약 800 TPS라 **스레드 천장이 먼저 온다.**
- **분리 후 실측은 아직 없다.** 위 천장은 #335 값에서 나눈 추정이다.

**브로커 인스턴스 `c7i-flex.large` (4 GiB · 2 vCPU) — 11월부터**

| 항목 | 예산 | 실측 (#197, 2026-09-15) |
| --- | --- | --- |
| Kafka JVM (heap 1.0 GiB + 오버헤드) | 1.5 GiB | **299 MB** (상한 1,536 MB의 19%) |
| OS + Docker | 0.5 GiB | — (아래 총량에서 역산) |
| **페이지 캐시로 비워 두는 몫** | **2.0 GiB** | **`MemAvailable` 2,983 MB** |

- **실측은 이 표를 뒤집지 않는다.** 실제 인스턴스 메모리는 4 GiB가 아니라 **3,819 MB**다
  (펌웨어·커널 예약분). 그 위에서 Kafka 299 MB가 떠 있고 남은 2,983 MB가 페이지 캐시로 쓸 수
  있는 몫이라, 산정 2.0 GiB(2,048 MB)보다 **935 MB 더 남았다.**
- **`MemAvailable`로 읽는 이유**는 기동 직후의 `Cached`가 작기 때문이다 — 페이지 캐시는 로그
  세그먼트를 실제로 읽고 쓸 때 채워지므로, 기동 시점에 물어야 할 것은 "지금 얼마나 쓰고
  있나"가 아니라 **"쓸 수 있게 얼마가 남아 있나"**다.
- **이것으로 ADR-010의 남은 위험("Kafka가 4 GiB에서 경합") 중 배치로 덜 수 있는 몫이 닫혔다.**
  부하 회차 중의 값은 아직 아니다 — 회차 중 CPU·메모리는 #119·#36이 같이 기록한다.
- 값의 출처는 부팅 기록(`boot/<인스턴스 ID>.json`)의 `memTotalMb` · `memAvailableMb` ·
  `kafkaMemMb`다. **부팅 중에는 이 기록이 유일한 관측 경로다**(뜬 뒤에는 SSM 셸, #165). 원본은
  [`260915-broker-instance-deployment.md`](../reports/raw/260915-broker-instance-deployment.md) 2절.

- **앱 인스턴스 여유는 #341로 1.85 GiB에서 3.85 GiB로 늘었다.** 그 전에는 PostgreSQL이 들어오며
  2.1 GiB에서 1.85 GiB로 내려왔었다([ADR-018](../decisions/ADR-018-rdb-for-member-domain.md)).
- **다중 Redis 노드는 앱 인스턴스에 둔다.** AI 인스턴스의 FastAPI는 앱 NIC의 6379 · 6380 · 6381로
  붙는다(#341) — 노드 ID가 같으면 해시 링은 주소와 무관하게 같은 키를 같은 노드로 보낸다. 계획서가 요구한 건 *장비를 늘리는* 분산이 아니라
  **애플리케이션 안의 클라이언트 단 일관된 해싱**이다("별도의 장비를 쓰지 않고"). 노드를 브로커
  인스턴스로 흩으면 얻는 것 없이 `K-7` 측정 중인 호스트에 캐시 I/O를 얹게 된다.

**관측 인스턴스 `t4g.small` (2 GiB · 2 vCPU) — 진단 회차에만** (#414,
[ADR-039](../decisions/ADR-039-timeseries-observability-outside-in-diagnostic-rounds.md))

| 컨테이너 | 예산 | 산정 근거 |
| --- | --- | --- |
| Prometheus | 0.64 GiB | 컨테이너 `mem_limit` 640 MiB. 시리즈가 앱 · AI 둘뿐이고 보존 2일 · 용량 1 GB 상한 |
| Grafana | 0.38 GiB | 컨테이너 `mem_limit` 384 MiB. 대시보드는 파일에서 읽는다(콘솔에서 만들지 않는다) |
| OS + Docker | 0.5 GiB | 브로커 인스턴스와 같은 산정 |
| **합계** | **1.52 GiB** | 실제 총량은 2 GiB에서 펌웨어 · 커널 예약분을 뺀 값이라 여유가 크지 않다. **상한은 산정이고 실측이 아니다** — 부팅 기록의 `memAvailableMb`가 첫 값이다 |

- **App · AI 인스턴스와 같은 SG가 아니다.** 별도 `obs` SG가 앱 SG의 8080(Spring `/actuator/prometheus`) ·
  8000(FastAPI `/internal/metrics`)만 읽는다. 앱 SG에 넣으면 `app_self`가 전 포트를 열어 준다. 인바운드가 없어
  Grafana도 SSM 포트 포워딩으로만 열린다.
- **이미지 pull은 앞단 NAT을 타므로 회차 시작 전에 끝난다.** 부팅 스크립트가 pull · `up` · 준비 확인까지 마친 뒤에야
  부팅 기록을 올리고, `start-obs.ps1`이 그 기록의 `deployStatus=ok`를 기다린다. 앞단이 이미 공개 레지스트리 pull로
  약 358 MiB를 쓰는 인스턴스라, 회차 중에 pull이 겹치면 측정 경로가 흔들린다.
- **월별 구성 표에 칸을 만들지 않았다.** 어느 달에 진단 회차를 도는지 정해지지 않았다. 정해지면 위 표와
  `scripts/ops/collect-aws-cost.ps1`의 `$Lineup` 사본을 같은 PR에서 고치고, `K-6` 기준선에 넣을지도 그때 정한다
  (그전에는 이 인스턴스의 실제 청구는 잡히는데 기준선에는 없어 절감률이 보수적으로 나온다 — 과대 계상은 아니다).
- 월 비용은 약 430~860원이다(60~120시간, 2026-10-05 조회 Spot $0.0041/시 + EBS 8 GB). ADR-039의 추정
  570~1,150원은 단가를 조회하기 전 값이다.

### 왜 Redis는 3노드인가 — #143

**노드 수를 늘려도 논지 증명 외의 실익이 없다.** 캐시 엔트리가 많아야 수천 건(수 MB)이라 노드 하나로도
메모리 · 처리량이 남는다. 그래서 기준은 "얼마나 버티나"가 아니라 **"일관된 해싱을 증명하는 데 몇 개면
충분한가"**다.

- **2노드는 부족하다.** 하나를 빼면 링이 노드 하나가 되어 "사라진 노드의 몫만 옮겨진다"와 "전부 한
  곳으로 간다"가 구별되지 않는다. 노드 장애도 "절반이 miss"로만 보인다.
- **3노드면 세 가지가 모두 관측된다** — 분포가 고른가(노드별 30~36%), 하나를 빼도 나머지 둘 사이의
  배치가 그대로인가, 하나를 더해도 새 노드로만 옮겨지는가(3 → 4에서 24%, `hash % N`은 75%).
- **4개 이상은 근거가 생겼을 때만.** 노드가 늘어도 메모리 합계는 같게 나눌 수 있지만, 컨테이너 ·
  헬스체크 · 연결 풀이 노드 수만큼 늘고 측정할 것은 늘지 않는다.
- 비용은 0원이다. 같은 앱 인스턴스 안의 컨테이너이고, 메모리 1.2 GiB는 위 표 안이다.

### 왜 브로커 인스턴스에는 Kafka만 두나

**`K-7`이 재는 대상이 그 인스턴스 위에 혼자 있어야 한다.** 브로커와 무언가를 함께 두면
2차 측정의 CPU·I/O가 무엇의 몫인지 나눌 수 없고, 그러면 "전환 개선 폭"이 파티션의 효과인지
동거인의 소음인지 설명할 수 없다.

**heap 상한을 명시하는 이유도 여기서 바뀐다.** 혼자 있으니 이웃을 밀어내는 문제가 아니라,
**Kafka가 로그 세그먼트를 페이지 캐시로 읽는 구조**라서다. heap을 놔두면 4 GiB에서 캐시로
남는 몫이 줄어 디스크를 더 자주 치고, 그 차이가 그대로 `K-7` 수치에 섞인다.

**값은 #191이 실제 기동으로 정했고, 위 표를 그대로 집행한다** —
[`infra/compose/docker-compose.yml`](../../infra/compose/docker-compose.yml)의 `kafka` 서비스가
`KAFKA_HEAP_OPTS: -Xms1g -Xmx1g`와 `mem_limit: 1536m`을 같이 건다. **둘을 같이 거는 이유**는
heap만 잡으면 JVM 오버헤드가 위 1.5 GiB 밖으로 나가도 아무도 막지 않고, 그러면 페이지 캐시
몫 2.0 GiB가 문서에만 남기 때문이다. 로컬 실측은 기동 직후 298 MiB(상한의 19%)였다.
토픽 이름과 파티션 수까지 포함한 확정값은
[`contracts/queue.md`](contracts/queue.md) 10절 "Kafka 브로커 값"이다.

**배포는 #197이 집행했다.** 브로커 인스턴스는 부팅만으로 Kafka 한 컨테이너를 띄운다 —
Docker 설치 -> S3에서 배치 파일 받기 -> `--profile kafka`로 `up -d` -> 헬스체크 -> 토픽 확인 ->
메모리 실측. **앱 인스턴스와 다른 점은 SSM도 ECR도 회수 감시도 없다는 것이다**(비밀값이 없고,
이미지가 공개이고, 보존할 상태가 없다). 실측 **배포 81초**(NAT 대기 10초 포함, 2026-09-15).

**앱이 브로커를 찾는 주소는 `10.20.10.20:29092`다** — 사설 IP를 상수로 고정하고(`network.tf`)
Terraform이 그 값을 SSM으로 앱 쪽 `.env`에 넣는다(`ssm.tf`). **포트가 9092가 아닌 이유**는
컨테이너 네트워크 밖의 클라이언트가 붙기 때문이다: 9092(PLAINTEXT)는 자기 주소를 `kafka:9092`로
광고해서 다른 인스턴스가 풀 수 없는 이름을 되돌려받는다. 그래서 인스턴스 경계를 넘는 쪽만
EXTERNAL 리스너(29092)를 쓰고, 같은 호스트의 `kafka-init`과 헬스체크는 9092 그대로다.
**이 자리가 Kafka 구성에서 가장 자주 틀리는 곳이고, 틀리면 로컬에서는 되고 배포에서만 안 된다.**

**도달을 실제로 확인했다**(2026-09-15, `impl=kafka` · LLM·임베딩 스텁). 앞단을 지나는 추천 요청
하나가 `ANSWERED`로 돌아왔고(1.5초), **브로커만 내린 뒤 같은 요청은 `QUEUE_SATURATED`로
저하됐다** — 발행이 `max-block` 500 ms를 넘긴 것이고(contracts/queue.md 4절 · #196), 두 결과의
차이가 "Spring이 정말로 인스턴스 경계를 넘어 발행한다"의 증거다. 원본은
[`260915-broker-instance-deployment.md`](../reports/raw/260915-broker-instance-deployment.md) 3절.

**다만 배포에서는 `recommendation.dispatch.config.info`를 읽을 경로가 없다.** 앞단이 `/actuator`를
404로 막으므로(#187) "무엇으로 떴는지를 지표로 확인한다"는 8절의 규약이 배포에서는 성립하지
않는다. 이번에는 SSM 값과 위 차이로 대신했고, **회차 스냅샷이 그 지표를 읽어야 하므로 수단은
#210에서 정한다.**

**대신 비대칭 하나가 생기고, 이건 없앨 수 없다.** 1차 자체 큐는 Spring과 같은 JVM 안에 있어
네트워크 홉이 0이고, 2차 Kafka는 인스턴스 경계를 넘는다. 브로커를 앱 인스턴스에 얹으면 홉은
사라지지만 위의 CPU 분리가 깨진다. **홉을 남기고 CPU를 분리하는 쪽을 택했다** —
`K-7`은 "브로커를 도입하면 무엇이 나아지고 무엇을 지불하는가"의 비교이고, 그 홉은 지불 항목의
일부다. **#38 리포트에 이 비대칭을 해석 조건으로 적는다.**

### 앞단 인스턴스가 단일 장애점이다

Spot으로 회수되면 **진입점과 Private Subnet의 아웃바운드가 같이 끊긴다.** 측정 회차 중에
발생하면 그 회차는 무효다. **#22의 중단 대응에서 이 인스턴스의 우선순위를 가장 높게 둔다.**

온디맨드로 올리는 선택지도 있다 — `t4g.small` 온디맨드 $0.0208/시로 12월 200시간 기준
월 약 4,200원 증가라 가드레일 안이다. **다만 상시로 올리지 않는다.** 회수 빈도가
`<5%`로 최저 구간이라([spot-probe 원본](../reports/raw/260909-spot-probe-ap-northeast-2.md) 4절)
Spot을 포기하면 `K-6`의 근거 하나를 스스로 깎는다. **시연·측정처럼 중단되면 안 되는
시점에만 그 시간대를 온디맨드로 올린다.**

**판정(#151): 앞단을 Spot으로 유지한다. 다만 이건 관측에 근거한 판정이 아니다.**

이 절은 "실제 빈도를 관측한 뒤 정한다"로 남겨 뒀는데, **관측할 표본이 없다.** 9월 누적
가동시간이 수 시간 규모이고 그동안 회수는 한 번도 없었다. 빈도가 낮다는 유일한 근거는 여전히
AWS 공개 데이터(`<5%`)뿐이다. **없는 관측을 있는 것처럼 쓰지 않고, 대신 판정을 뒤집을 조건과
시점을 못 박는다.**

- **지금 Spot을 유지하는 이유**는 빈도가 낮아서가 아니라 **회수 비용이 낮아서다.** 앞단은
  상태를 갖지 않아(Nginx 설정은 user-data에 있다) 회수당해도 잃는 것이 없고, 재기동이
  `start-stack.ps1` 한 줄이다. 앱 인스턴스 단독 회수의 복구는 **실측 35초**였다(#151). **잃을 것이 없는 자리에 월 4,200원을 미리 쓰는 것이
  `K-6`에서 설명하기 더 어렵다.**
- **재판정 시점은 둘이다.** ① 앞단 회수가 **상태 버킷에 한 건이라도 기록되면** 즉시
  (`interruptions/`에서 `"tier": "edge"`이고 `"kind": "notice"`인 것 — 아래 관측 경로),
  ② 그 전에 겪지 않았더라도 **12월 측정 회차 준비 시점(#119)에 한 번 더.**
  회차 당일은 위 원칙대로 그 시간대만 온디맨드로 올린다 — 이건 판정 변경이 아니라 예정된 운용이다.
- **관측 경로 — 앞단도 회수 기록을 스스로 남긴다(#167).** #151 시점에는 앞단에 인스턴스
  프로파일이 없어 ①이 "사람이 알아채는" 경로였다. 이제 앞단도 앱과 **같은 감시 스크립트**를
  `--record-only`로 돌려, 통지가 오면 `interruptions/`에 `"tier": "edge"` 기록 한 줄을 남긴다.
  스냅샷은 없고(올릴 상태가 없다) **스스로 전원을 내리지도 않는다** — 남은 2분을 앞당기면
  진입점과 Private 아웃바운드가 그만큼 먼저 끊길 뿐이다.
  - **역할을 하나 더 만든 이유.** 사후 조회(`describe-spot-instance-requests`)는 리소스가 안 늘지만
    **요청이 닫히고 4시간 뒤 AWS가 기록을 지운다.** 사람이 그 안에 조회하지 않으면 회수가 있었다는
    사실이 사라지므로, "관측이 있다"가 사람의 반응 속도에 묶인다.
  - **권한은 앱 역할과 따로다.** 앞단은 Public IPv4를 가진 유일한 인스턴스라, 역할 `edge_instance`는
    `interruptions/*` 쓰기와 감시 스크립트 **한 파일** 읽기만 갖는다(`infra/terraform/iam.tf`).
    목록도 다른 키 읽기도 없다.
  - **부팅마다 드릴 기록(`"kind": "drill"`)이 하나 생긴다.** 앞단에는 `boot/` 기록이 없어서,
    이 드릴 기록이 **감시 경로가 도는지 볼 유일한 증거다.** 회수를 셀 때는 `drill`을 뺀다.

근거와 월별 상한은 [`CONVENTIONS.md` 1절](CONVENTIONS.md).

## 8. 측정 지점

방식 비교 모드(#473, ADR-045)는 `app/api/fixed_delay.py`가 정상 추천 체인을 대신한다.
`app.main`은 `AI_FIXED_DELAY_ENABLED=true`에서 모델을 로드하지 않고, API 계층은 캐시 읽기/쓰기도
생략한다. 기동 설정 지표 `recommendation_ai_fixed_delay_config_info`와 추천 처리 시간 · 결과 ·
inflight는 남긴다. 설정 · 응답 · manifest 구분 계약은 [`contracts/load-test.md`](contracts/load-test.md)
3절 「AI 연산 없는 방식 비교 모드」를 따른다.

성능·비용 리포트를 쓰려면 **측정 지점이 코드에 미리 박혀 있어야 한다.**
12월에 리포트를 쓰려고 보니 데이터가 없는 상황을 피하기 위한 절이다.

| 측정 대상 | 어디서 | 리포트 |
| --- | --- | --- |
| TPS · Latency · Error Rate | nGrinder | 부하 테스트 리포트, 큐 비교 리포트 |
| 큐 대기 길이 · 처리 지연 | 애플리케이션 메트릭 | 큐 비교 리포트 |
| **큐 워커 점유 · 컨슈머 만료 폐기 · 호스트 전체 CPU/메모리** | 앱 `recommendation.queue.active` · `recommendation.queue.expired{stage}`(#458), 측정 에이전트 `<label>-host.csv`(`/proc/stat` · `MemAvailable` · `MemTotal`, 3초). #481 발생기 systemd 수집기도 같은 5열 CSV를 S3에 30초마다 전송 | 진단 리포트와 자동 중단기. 호스트 가용 메모리·발생기 CPU·표본 누락 기준은 [`contracts/load-test.md`](contracts/load-test.md) 13절 |
| **캐시 히트율(L0 / L1 / miss 분리) · 오히트 수 · lookup p50/p95 · 절감된 큐 발행 수 · 히트/미스별 응답시간** | 캐시 조회 계층(FastAPI `cache/lookup` + Spring) — 메인 서버 `/actuator/prometheus`의 `recommendation.cache.lookup` (`result`=`l0-hit`\|`l1-hit`\|`miss`) · `recommendation.cache.queue.skipped` · `recommendation.cache.path` (`result`=`hit`\|`miss`) (#142), **AI 서버 `/internal/metrics`의 `recommendation_cache_lookup_total` · `recommendation_cache_lookup_duration_seconds` (같은 `result` 라벨) (#71) · `recommendation_cache_lookup_distance` — L1 top-1 거리, **미스 포함**, `result` 라벨 (#140)** | FinOps 리포트 — **히트는 큐 앞에서 끊기므로 LLM 호출뿐 아니라 큐 발행도 준다**(ADR-012). **L0과 L1을 합치면 시맨틱 캐시의 기여분이 가려진다**(ADR-013). `cache.path`는 `cache.lookup`과 **다른 것을 잰다** — 저쪽은 조회 호출 하나, 이쪽은 본문 조회나 큐 왕복까지 포함한 요청 전체다(`K-3`). **오히트 수는 런타임이 세지 못한다** — 무엇이 정답 의도인지 서버가 모른다. 라벨된 질의로 재는 회차(#32의 `scripts/measure/cache_threshold.py` · #35)가 그 수를 세고, 런타임에서 남기는 것은 그 판정을 다시 볼 **거리 분포**다(#140) |
| **질의 임베딩 p50/p95 · 지속 처리량 · 모델 상주 메모리** | FastAPI `EmbeddingProvider` | 성능 튜닝 리포트, FinOps 리포트 — 로컬 임베딩의 CPU·메모리 트레이드오프가 "추가 비용 0원"의 실제 대가다 (ADR-013) |
| **적재 소요 시간 · 청크 처리량 · 배치 프로세스 최대 RSS · 적재 건수** | 적재 배치 `batch/ingest.py` — `data/ingest/rag_documents/stats.json`(완주한 회차만) | FinOps 리포트, 성능 튜닝 리포트 — **ADR-013이 산정만 해 둔 "1만 건 30분~1.5시간 · 0.9~1.4 GiB"를 대조하는 원본이다.** 산정치를 크게 벗어나면 결정 4번의 완화책(ONNX int8 → 컨테이너 분리 → 인스턴스 배치)이 발동하고, 판정은 #70이다. **`K-4` 증빙도 여기서 나온다** — 청크 수가 아니라 고유 `contentId` 수다. 비용은 `apiCostKrw`(로컬 모델이라 0)와 `computeSeconds`를 **나눠** 남긴다. "임베딩 0원"만 적으면 인스턴스 시간이라는 실제 대가가 리포트에서 사라진다 |
| **캐시 저장 실패 수 · 저장 제외 수** | AI 서버 `/internal/metrics`의 `recommendation_cache_write_total` (`target`=`redis`\|`semantic`, `result`=`stored`\|`failed`\|`skipped`) · `recommendation_cache_write_skipped_total` (`outcome`=`DEGRADED`\|`NO_EVIDENCE`) (#141) | FinOps 리포트 — **저장이 조용히 실패하면 히트율이 낮은 이유를 질의 분포와 구분할 수 없다.** 제외(정책)와 실패(장애)를 다른 이름으로 둔다 |
| **캐시 축출 수 · 무효화 시각** | 축출: AI 서버 `recommendation_cache_eviction_total` (`reason`=`expired`\|`capacity`) · 무효화: 적재 `stats.json`의 `cacheInvalidation` · 일일 파이프라인 로그 `[캐시 무효화]` 줄 (#144) | FinOps 리포트 · #35 — **히트율이 갑자기 떨어졌을 때 무효화 · 상한 탓인지 구분한다.** 무효화는 오프라인 배치라 Prometheus 지표가 아니고 시각으로 맞춰 본다 |
| **lookup 타임아웃 수 · 부하 수준별 히트율** | 캐시 조회 계층 — 메인 서버 `recommendation.cache.fallback` (`reason`=`timeout`\|`contract`\|`server-error`\|`transport`\|`rejected`\|`body-missing`) (#142), **AI 서버 `recommendation_cache_lookup_timeout_total` — 내부 데드라인이 끊긴 수 (#71)** | FinOps 리포트 — 포화하면 fail-open으로 캐시가 꺼진다. **낮은 부하의 히트율을 K-1 구간에 환산하면 절감액이 과대 계상된다**(ADR-013). **`K-1` 에러율이 아니다** — fail-open이 정상 동작한 것이다. `contract`(`400`)는 **Spring 경계와 AI 서버의 길이 상한이 갈렸다는 신고**라 따로 세고(`contracts/cache-lookup.md` 3·5절), `body-missing`은 TTL 경계에서 히트를 미스로 재분류한 수다 |
| **요청 단위 캐시 판정의 시각 · 질의별 궤적** | 메인 서버 로그 — `CacheLookupClient`의 `캐시 조회 완료` 줄(`cacheResult` · `lookupLatencyMs` · `cosineDistance` · `lookupTimedOut`)과 격벽 생략 줄, 둘 다 `queryDigest`(질의 원문 SHA-256 앞 12자) (#357). 배포 스택에서는 앱 인스턴스의 `round-snapshot-agent.sh`가 부하 후 스냅샷에 붙여 올린다 | 캐시 회차 기록 — **지표는 회차 합계라 타임아웃이 시작 구간에 몰렸는지, 유사 질의가 몇 번째 요청에서 왜 처음 미스가 됐는지를 못 낸다.** `scripts/measure/cache_timeline.py`가 이 줄로 가른다. 원문을 싣지 않는 이유는 로그에 사용자 문장이 쌓이지 않게 하려는 것이다 |
| **`CPUCreditBalance` · `CPUSurplusCreditBalance` · CPU 사용률** — **인스턴스별로 나눈다(앞단 · 앱 · 브로커)** | CloudWatch (측정 회차마다) | 부하 테스트 리포트, FinOps 리포트 — 안 남기면 "왜 2회차가 느렸나"를 나중에 설명할 수 없다. **앞단이 포화하면 큐가 아니라 프록시를 잰 값이다**(1절) |
| LLM 호출 수 · 토큰 사용량 | AI 서버 | FinOps 리포트 |
| **프로바이더별 호출 수 · 폴백 발생 수 · 서킷 상태 전이** | AI 서버 프로바이더 계층 | FinOps 리포트, 장애 격리 리포트 |
| **메인 서버 AI 호출 서킷 — 상태 · 전이 수 · `short_circuited` 호출 수** | 메인 서버 `/actuator/prometheus` — `recommendation.ai.circuit.state` · `recommendation.ai.circuit.transition` · `recommendation.ai.call` (`outcome`=`success`\|`failure`\|`short_circuited`) | 장애 격리 리포트 — **위 줄(AI 서버 안쪽 서킷)과 다른 사건이다.** 위는 "LLM 벤더가 죽었다"(근거 항목이 있는 저하), 이건 "AI 서버가 죽었거나 느리다"(근거 항목이 없는 저하)다. 합쳐 세면 **"AI 지연이 메인 서버로 전파되지 않는다"를 수치로 나눠 보일 수 없다.** 두 서킷이 직렬이고 복구 시계가 달라, 저하가 걷히는 시점을 설명하려면 두 원본이 같이 있어야 한다(6절, `contracts/queue.md` 11절, #202·#203) |
| **적용된 LLM arm 설정(프로바이더 · 스텁 지연)** | AI 서버 `/internal/metrics` — `recommendation_llm_config_info` (기동 시 1회) | 부하 테스트 리포트, FinOps 리포트 — **회차 스냅샷의 입력이다.** 위 호출 카운터로는 대신할 수 없다. 그건 호출이 한 번이라도 나간 뒤에야 생기는데 **부하 전 스냅샷은 그보다 먼저 뜬다.** 스텁인 줄 알고 돌린 실호출 1회가 약 40만 원이다(ADR-004) |
| **적용된 임베딩 arm 설정(백엔드 · 동시성 상한)** | AI 서버 `/internal/metrics` — `recommendation_embedding_config_info` (기동 시 1회) | 부하 테스트 리포트, FinOps 리포트 — LLM arm과 같은 이유로 회차 스냅샷의 입력이다(#177). `stub`인 줄 알고 돌린 회차가 compose가 값을 안 넘겨 실제로는 `local`로 뜨면, 재려던 대상(큐)이 아니라 임베딩 CPU를 잰 값이 된다(ADR-013 결정 5번) |
| **적용된 검색 거리 상한 · 캐시 쓰기 스위치** | AI 서버 `/internal/metrics` — `recommendation_retrieval_config_info{max_distance}` · `recommendation_cache_write_config_info{enabled}` (기동 시 1회) | 부하 테스트 리포트 — 큐 회차는 `2.0` · `false`다(`contracts/load-test.md` 2·3절). 둘 다 #119에서 compose가 값을 안 넘겨 `.env`가 조용히 무시됐고, 그전까지는 응답 한 건 · 부하 **후** 쓰기 카운터로만 확인했다(#334). 쓰기 카운터로 대신할 수 없는 이유는 LLM arm과 같다 — 부하 전에는 0이라 "꺼져 있다"와 "아직 안 썼다"가 구분되지 않는다 |
| **적용된 큐 arm 설정(`impl` · `parallelism` · `capacity` · `wait-timeout` · `ai-request-timeout` · `retry` · `dlq-capacity`)** | 메인 서버 `/actuator/prometheus` — `recommendation.dispatch.config.info` (기동 시 1회) | 부하 테스트 리포트, 큐 비교 리포트 — LLM·임베딩 arm과 같은 이유로 **회차 스냅샷의 입력이다.** `env`·`configprops`를 닫아 뒀으므로(아래) 적용값을 측정 원본에서 확인할 수단이 이것뿐이고, 없으면 `K-7`이 비교하는 두 회차가 같은 노브로 돌았다는 근거가 남지 않는다(`contracts/queue.md` 7절, #206). **읽지 않는 키는 라벨을 비운다** — `blocking`에는 큐가 없어 `parallelism` · `capacity` · `retry` · `dlq-capacity`를 읽는 코드가 없고, `0`으로 채우면 리포트에서 "용량 0인 큐"로 읽힌다(#213) |
| **적용된 캐시 설정(`lookup-enabled` · `lookup-timeout` · `lookup-parallelism` · `ttl`)** | 메인 서버 `/actuator/prometheus` — `recommendation.cache.config.info` (기동 시 1회) | 부하 테스트 리포트, FinOps 리포트 — **캐시 on/off가 회차를 가르는 축이라** 위 큐 노브와 같은 이유로 회차 스냅샷의 입력이다. `K-5`(LLM 호출 절감)와 `K-3`(지연)이 "캐시 없는 회차"와 "있는 회차"의 대조이므로, 어느 쪽이었는지가 원본에 없으면 비교가 성립하지 않는다(`contracts/cache-lookup.md` 8절, #321). **`lookup-enabled=false`로 돌아도 이름이 나온다** — 대조군 회차가 산출물에서 식별되지 않으면 `recommendation.cache.path`의 미스 카운트로 되짚게 되고, 그 정황은 miss 경로 쓰기(#141)가 없는 동안만 참이다 |
| **저하 응답(`degraded`) 발생 수 — 사유별로 나눈다** | 응답 조립 지점 | 장애 격리 리포트 — **K-1 에러율과 섞지 않는다** (ADR-007). 사유는 큐 포화 · 대기 타임아웃 · AI 실패 |
| **추천 `outcome` 분포(`ANSWERED` / `NO_EVIDENCE` / `DEGRADED`) · AI 서버 처리 시간** | 응답 조립 지점 (FastAPI `rag/chain`) | 장애 격리 리포트, FinOps 리포트 — **`NO_EVIDENCE`는 저하가 아니다.** 합쳐 세면 "추천할 데이터가 없었다"와 "답변 생성이 실패했다"가 한 줄에 뭉친다(`S-03` 대 `S-04`) |
| **AI 서버 동시 처리 수(in-flight)** | AI 서버 `/internal/metrics` — `recommendation_inflight` (Gauge, `/internal/recommend`의 체인 실행 구간) (#415) | 성능 튜닝 리포트 · 진단 회차(#406) — **메인 서버 `parallelism`이 AI에 실제로 몇 건을 동시에 얹는지**를 낸다. 앱 쪽 `queue.depth` · `pending`은 AI 앞에서 기다리는 양이고 이건 AI 안에 들어간 양이라, 둘을 나란히 봐야 적체가 큐 앞인지 AI 안인지 갈린다. 회차 전·후 스냅샷으로는 순간값이라 의미가 없고 **관측 인스턴스의 5초 시계열로 본다**(ADR-039). 부하 뒤 0이 아니면 누수다. 범위는 `contracts/recommend-api.md` 8절 |
| Thread Pool · 커넥션 풀 사용률 | Spring Actuator — `hikaricp.connections.active` · `.idle` · `.pending` · `.max` | 성능 튜닝 리포트 — **`pending`은 부하 중에도 0이어야 정상이다.** 추천 경로가 DB를 지나가지 않기 때문이고(1절), 0이 아니면 측정 경로에 DB가 끼어든 것이다 |
| **Tomcat busy thread 수 · 열린 커넥션 수** | Spring Actuator — `tomcat.threads.busy` · `tomcat.threads.current` · `tomcat.threads.config.max` · `tomcat.connections.current` · `tomcat.connections.config.max` | 성능 튜닝 리포트 — **스레드 반납 전/후 비교의 핵심 지표**(ADR-011). `threads.config.max`가 **arm A와 C가 같은 값으로 돌았다**는 증빙이다. **arm D(가상 스레드)에서는 `tomcat.threads.*` 셋이 `-1`로 뜬다** — 지표가 사라지는 게 아니라, 요청 실행기가 `ThreadPoolExecutor`에서 `VirtualThreadExecutor`로 바뀌어 Tomcat이 "셀 풀이 없다"는 뜻의 센티넬을 넣는다(#316 실측, `VirtualThreadArmTest`). **원본에는 `-1`도 `0`도 아닌 `"absent"`를 적는다**(ADR-031) — 음수를 그대로 남기면 리포트 평균에 섞이고, `0`으로 바꾸면 "놀고 있었다"로 읽힌다. 치환은 회차 스크립트(`thread_gauge`)가 하고, **`tomcat.connections.current`는 그대로 숫자다**(커넥션은 스레드 모델과 무관하게 세어진다). `CONVENTIONS.md`가 T계열 CPU 크레딧 지표에 이미 쓰는 규칙과 같다 |
| **대기 중 요청 수 · 대기 타임아웃 수** | 대기 레지스트리 | 성능 튜닝 리포트 — 적체와 **레지스트리 누수**를 본다. 부하 종료 후 0으로 돌아와야 한다 |
| **Spot 회수 발생 수 · 회수 시 스냅샷 소요 · 재기동 소요** | 상태 버킷 `interruptions/`(인스턴스가 스스로 남긴다) · `boot/`, `scripts/ops/restart-stack.ps1` | FinOps 리포트 — **`K-6`이 "온디맨드 대비 절감"을 말하려면 Spot의 대가도 같이 세야 한다.** 회수 한 번의 비용은 재기동 시간이고, 그 값은 회수가 지나간 뒤엔 못 되짚는다 |
| AWS 비용 | Cost Explorer | FinOps 리포트 |

> 각 계층을 구현할 때 **해당 측정 지점을 같이 넣는다.** 나중에 붙이지 않는다.

### 메인 서버의 노출 범위와 수집 절차 (#109)

이름 문자열의 정본은 `apps/api` `observability/PoolMetricNames`다. 런타임이 이미 쓰는 이름을 굳이
상수로 옮겨 적은 이유는 `contracts/queue.md` 7절이 큐 이름을 미리 고정한 것과 같다 — **리포트가
참조할 이름이 흩어지면 위 표가 한 장으로 안 나온다.**

**여는 것은 셋뿐이다.**

| 경로 | 여는 이유 |
| --- | --- |
| `/actuator/health` | compose·배포의 헬스체크가 쓴다 |
| `/actuator/metrics` | 스냅샷을 뜨기 전에 이름별로 값을 확인한다 |
| `/actuator/prometheus` | **회차 스냅샷의 입력.** AI 서버 `/internal/metrics`(#88)와 같은 형식이라 두 서버의 원본을 같은 방식으로 읽는다 |

`env` · `configprops` · `beans` · `heapdump`는 닫는다. 설정값과 비밀을 그대로 뱉는 쪽이다.
**Swagger와 달리 `prod` 프로파일에서도 켜 둔다** — 이건 측정 회차의 입력이라, 배포에서 끄면
정작 11월 본 측정 때 값을 못 뜬다.

**Actuator에 인증을 걸지 않는다.** SecurityFilterChain은 `/api/auth/**` 하나에만 걸려 있고
(ADR-008), 여기에 체인을 붙이면 측정 대상이 아닌 코드가 하나 더 생긴다. 막는 수단은 인증이 아니라
망 구성이다 — **앱 인스턴스는 Public IP가 없고**(1절), **Nginx가 `/actuator/**`를 프록시하지 않는다.**

**뒤쪽은 #187에서 약속이 아니라 코드가 됐다.** 앞단 설정(`infra/compose/nginx/nginx.conf.template`)이
`/actuator` · `/swagger-ui` · `/v3/api-docs`를 프록시 앞에서 404로 끊는다. 밖에서 뜨게 열면 회차
설정값과 풀 지표가 그대로 공개된다. **그래서 회차 스냅샷도 앞단을 경유하지 않는다** — 수집은
인스턴스 안에서 돌고 결과만 S3로 나온다(아래 수집 절차, ADR-028).

**`maxThreads`는 설정 한 곳에서만 움직인다.** `server.tomcat.threads.max`(기본 200, 환경변수
`SERVER_TOMCAT_THREADS_MAX`)가 arm A·B·C의 유일한 스레드 노브다. **arm D의 노브는 이것이 아니라
`spring.threads.virtual.enabled`(환경변수 `SPRING_THREADS_VIRTUAL_ENABLED`, 기본 `false`)이고,
켜지면 `maxThreads`는 읽히지 않는다.** **arm A와 C는 이 값을 건드리지
않고, arm B만 올린다.** 실제로 무엇으로 떴는지는 스냅샷의 `tomcat.threads.config.max`가 말한다 —
설정 파일이 아니라 측정 원본에서 확인해야, 나중에 "그때 무엇으로 쟀나"를 되짚을 수 있다.

**수집 절차 — 회차마다 부하 전·후 두 번 뜬다.** 스크립트는 `scripts/measure/round_snapshot.py`다(#210).

```bash
# 로컬 스택 — 두 서버를 직접 받는다
... scripts/measure/round_snapshot.py --round-key blocking-a-vu1000 --phase before

# 배포 스택 — 인스턴스가 S3에 올린 것을 받아 온다
... scripts/measure/round_snapshot.py --round-key inmemory-c-vu1000 --phase before --mode deploy
```

**배포 스택에서는 `curl`로 뜰 수 없다** ([ADR-028](../decisions/ADR-028-round-snapshot-collection-path.md), #197
실기동에서 드러났다). 위 "VPC 안에서 뜬다"는 전제가 성립하지 않는다 — **앱 인스턴스에는 Public IP도
SSH도 없고**(#150) 노트북에서 그 주소로 곧장 칠 자리가 없으며, AI 서버(8000)는 컨테이너 네트워크
안에만 있다(`docker-compose.app.yml`). **SSM 셸이 생긴 뒤에도(#165) 이 경로는 그대로다** — 셸은
사람이 들어가 보는 통로이고, 회차 수집은 사람이 붙어 있지 않아도 돌아야 한다.
그래서 수집을 인스턴스 안으로 들여왔다 —
`scripts/measure/round-snapshot-agent.sh`가 긁어 `s3://<상태 버킷>/snapshots/result/`에 올리고,
노트북은 요청 마커를 놓고 결과를 받는다. **부팅 기록이 유일한 관측 경로인 것과 같은 규약이고**
(ADR-014), 앞단 설정도 IAM도 망 구성도 바뀌지 않는다.

**프리플라이트 가드가 스크립트 안에 있다.** 스텁 여부 · `impl` · `tomcat.threads.config.max` ·
부하 전 `recommendation.pending`이 어긋나면 종료 코드 3으로 멈춘다 — 스텁인 줄 알고 돌린 실호출
회차가 약 399,000원이다(ADR-004). 판정은 `apps/ai/tests/test_round_snapshot.py`가 고정한다.

**Kafka 회차(`impl=kafka`)에는 앱·AI 지표에 없는 상태가 더 있다** (#286, [ADR-038](../decisions/ADR-038-kafka-snapshot-collection-path.md)) —
토픽이 몇 개 파티션으로 만들어졌는지, 컨슈머 그룹에 누가 붙어 파티션을 배정받았는지, `max.poll.records`가
몇으로 떴는지. **브로커를 내리면 로그도 그룹 상태도 같이 사라진다.** 같은 스크립트가 브로커의 CLI 출력(`kafka-topics.sh` ·
`kafka-consumer-groups.sh`)을 더 떠서 `kafka-<회차키>-{before,after}.json`으로 남기고, `__consumer_offsets` 누락 ·
토픽 파티션 수 불일치 · 그룹 배정 실패 · `queue.process` 무반응을 부하를 걸기 전에 종료 코드 3으로 막는다
(`contracts/load-test.md` 7절). 브로커에는 SSH도 SSM 셸도 없어서 **앱 인스턴스와 같은 규약의 에이전트가 브로커 인스턴스에도
하나 있다**(`kafka-snapshot-agent.sh`). 이 CLI는 요청이 올 때만 돈다 — JVM 하나를 띄우는 일이라 주기 조회를 붙이면 측정 대상 위에
관측 비용이 얹힌다. `impl`이 `kafka`가 아니면 이 확장은 스킵한다.

지표가 비어 있지 않은지는 사람이 아니라 `observability/MetricsExposureTest`가 매 검증마다 본다.
Tomcat 지표는 `server.tomcat.mbeanregistry.enabled`가 꺼지면 **엔드포인트가 200을 주면서 값만
통째로 사라지는** 종류의 실패라, 눈으로 확인하는 절차로 두지 않았다. 의미 있는 수치는 예비
회차(#119)에서 나온다.

### 시계열 관측은 별도 인스턴스에서, 진단 회차에서만 쓴다 (#405)

> 근거: [ADR-039](../decisions/ADR-039-timeseries-observability-outside-in-diagnostic-rounds.md). **구현됐다(#414)** —
> `infra/terraform/obs.tf` · `infra/compose/docker-compose.obs.yml` · `scripts/ops/start-obs.ps1`. 배치와 메모리 예산은
> 7절 "관측 인스턴스"에 있다. **첫 진단 회차는 아직 안 돌았다** — 시리즈 수 · 관측 부하는 그 회차의 첫 일이 잰다(ADR-039 결정 3).

위 표의 지표를 부하 중 시간축으로 보려면 Prometheus + Grafana가 필요하다. **측정 대상 인스턴스에도 발생기에도
얹지 않고**, 별도 `obs` 인스턴스(`t4g.small` Spot, 회차에만 기동)가 앱 `/actuator/prometheus`와 AI
`/internal/metrics`를 **밖에서** 5초 주기로 긁는다. 분산 추적(OTel · Tempo)은 보류다. **판정 회차(1차 · 2차)에는
넣지 않는다** — `contracts/load-test.md` 10절. 회차 전 · 후 스냅샷(ADR-028 · ADR-038)은 이것으로 대체되지 않고 그대로다.

### 측정은 세 회차다 (#119 · #35 · #36)

> 근거: [ADR-019](../decisions/ADR-019-measurement-schedule-shift.md) (#7 자문)

**예비(10월, #119) → 1차 본 측정(11월, #35) → 2차(12월 초, #36)** 순이다. 위 표의 측정 지점은
**예비 회차에서 이미 다 켜져 있어야 한다** — 병목의 위치를 찾는 게 그 회차의 목적이라,
지점이 비어 있으면 "느리다"까지만 알고 "어디가"를 모른다. 회차별 판정 범위는
`SPEC.md` "측정 회차" 절에 있다.

### 스레드 반납 전/후 비교 (#35)

계획서 산출물의 "Spring Boot Thread Pool 최적화 전후 비교 데이터"가 이것이다.
**큐 구현을 자체 큐로 고정하고 스레드 전략만 바꾼다** — 둘을 같이 움직이면 개선이 어디서
나왔는지 분리할 수 없다. `K-7`(큐 비교)은 arm C를 고정한 뒤에 시작한다.

| arm | 구성 | 무엇을 보이나 |
| --- | --- | --- |
| **A** | 동기 블로킹 + `maxThreads` 기본값 | 계획서가 말한 **Thread Pool 고갈의 실물** |
| **B** | 동기 블로킹 + `maxThreads` 증설 | 증설이 어디까지 밀어내고 어디서 다시 막히는가 |
| **C** | **`DeferredResult` 서블릿 비동기** | 상한이 스레드 수에서 AI 처리량으로 옮겨갔는가 |
| **D** | **동기 블로킹 + `spring.threads.virtual.enabled=true`** | 코드를 안 고치고 **런타임만 바꿨을 때** 상한이 풀리는가 (ADR-031) |

동일해야 하는 것: 질의 세트, AI 스텁 지연, 큐 용량·워커 수, VUser·think time.
**A와 C의 `maxThreads`는 같은 값**이어야 한다. B만 그 값을 움직인다.

**arm D는 arm C 위에 얹지 않는다.** `recommendation.dispatch.impl`은 arm A와 같은 `blocking`이고
바뀌는 것은 `spring.threads.virtual.enabled` 하나뿐이다 — 그래야 `D vs A`가 "같은 코드, 런타임만
교체"로 변수가 하나가 되고, `D vs C`가 "스레드를 애플리케이션이 반납하나(C) 런타임이 반납하나(D)"의
비교가 된다. **자체 큐 워커는 arm D에서도 그대로 플랫폼 스레드다** — `RecommendationWorkerPool`이
`Executors.newFixedThreadPool()`로 직접 만들어 이 설정의 영향권 밖이고, 그래서 #27이 재려는 큐의
경합 조건이 네 arm에서 같게 남는다.

**핀닝은 런타임이 Java 25라 문제가 되지 않는다**(JEP 491, #315). 확인한 것은 다음과 같다 — 같은
프로그램(`synchronized` 안에서 블로킹, 캐리어 1개)이 **JDK 21에서 627ms 핀닝**되고
(`jdk.tracePinnedThreads`가 `reason:MONITOR`로 찍는다) **JDK 25에서는 6ms**에 다음 가상 스레드가
돈다. 요청 경로의 서드파티(Tomcat NIO · Lettuce/Netty · PostgreSQL JDBC)는 전부 순수 Java이고
네이티브 전송(`netty-transport-native-epoll` · `tomcat-native`)이 클래스패스에 없어, JDK 24 이후
유일하게 남은 핀닝 원인인 **네이티브 프레임**도 이 경로에 없다. 회차에서 확인할 때는
`jdk.tracePinnedThreads`가 아니라 **JFR 이벤트 `jdk.VirtualThreadPinned`**를 쓴다 — 그 속성은
JDK 24에서 없어졌고, 이벤트가 있다는 것은 실제 런타임(Temurin 25.0.4.1)에서 확인했다.

**세 arm의 설정값과 부하 프로파일은 [`contracts/load-test.md`](contracts/load-test.md) 3·4절에
표로 있다**(#206). 여기는 "왜 세 arm인가"까지고, 회차마다 어느 키에 무슨 값을 넣는지와
원본 파일 이름은 저쪽이 정본이다 — #35와 #36이 **같은 조건으로 돌았다는 근거**가 회차 실행
뒤에 만들어지면 그건 근거가 아니다.

**LLM arm도 설정 한 곳에서만 움직인다.** `LLM_PROVIDER`와 `LLM_STUB_LATENCY_MS`가 그 노브이고,
compose가 두 값을 `ai` 컨테이너로 그대로 넘긴다(#175). 실제로 무엇으로 떴는지는 스냅샷의
`recommendation_llm_config_info` 라벨이 말한다 — `maxThreads`와 같은 이유로, 설정 파일이 아니라
측정 원본에서 확인해야 나중에 "그 회차가 스텁이었나"를 되짚을 수 있다.

**임베딩 arm도 마찬가지다.** `EMBEDDING_BACKEND`와 `EMBEDDING_MAX_CONCURRENCY`가 노브이고,
compose가 두 값을 `ai` 컨테이너로 넘긴다(#177). 임베딩 계층을 고정한 회차(`stub`)는 큐 실험의
주 arm이 아니지만(#119 예비 회차), 이 값이 안 넘어가면 `.env`가 조용히 무시된 채 `local`로
뜨고 — 재려던 대상이 아닌 임베딩 CPU를 잰 값이 "스텁 회차"로 리포트에 들어간다. 실제로 무엇으로
떴는지는 `recommendation_embedding_config_info` 라벨이 말한다.

**배포 인스턴스에서는 이 노브들이 `.env`가 아니라 SSM Parameter Store에서 온다**(#185).
앱 인스턴스에는 저장소 루트 `.env`가 없어서, 부팅이 `/cbnu-frontier/app/` 경로를 읽어 `.env`를
만든다(#186). 회차를 고를 때 바꾸는 자리는 `terraform apply -var 'app_arm_knobs={...}'`이고
(스크립트로는 `start-stack.ps1 -ArmKnobs "KEY=VALUE,..."`, #344), 그 인자가 곧 "이 회차를 무엇으로
돌렸나"의 기록이다. **AI 인스턴스(#341)도 같은 경로를 읽어** AI 쪽 노브와 Spring 쪽 노브가 한 자리에서
정해진다. 값은 부팅 때만 읽히므로 떠 있는 인스턴스에는 인스턴스를 다시 만들어야 반영된다. **확인은 여기서도 설정이 아니라 위의
`*_config_info` 라벨로 한다** — 값이 SSM에서 컨테이너까지 오는 길이 로컬보다 한 단계 길어서,
중간에 빠져도 조용히 기본값으로 뜨는 실패 모양은 똑같다.

### 큐 실험과 캐시 실험을 나눈다 (#35 · #31)

> 근거: [ADR-012](../decisions/ADR-012-semantic-cache-similarity-backend.md) (#65)

**시맨틱 캐시가 큐 앞에 있으므로 히트한 요청은 큐를 지나가지 않는다.** 한 시나리오로 둘을 같이
재면 히트율이 곧 큐의 입력량이 되어, `K-7`의 개선 폭이 큐 때문인지 히트율 때문인지 분리되지 않는다.

| 실험 | 목적 | 캐시 | LLM | 임베딩 |
| --- | --- | --- | --- | --- |
| **큐·스레드 한계** (#35, `K-1`~`K-3`·`K-7`) | 큐 적체, Tomcat 스레드, 큐 구현 비교 | **끈다.** 전 요청 miss | 고정 지연 스텁 | **스텁** |
| **캐시·FinOps** (#31, `K-5`) | 히트율, 절감된 LLM 호출·토큰·큐 발행 | 켠다. **유사 질의 비율 0 / 25 / 50 / 75%** | 고정 지연 스텁 (토큰·비용은 환산) | 로컬 모델 |

두 실험 모두 LLM은 스텁이다. 실호출 1회가 약 40만 원이라 `K-5`가 한 번에 깨진다(ADR-004).

**큐 회차는 임베딩도 스텁이다.** 전 요청 miss면 임베딩이 요청마다 발생하는데 2 vCPU 로컬 모델은
수십 QPS라 `K-1`을 못 받친다 — 그대로 두면 재려던 대상(큐)이 아니라 **임베딩 CPU를 잰 값**이
된다(ADR-013). **그래서 이 회차의 수치는 캐시 지연·히트율의 근거로 쓰지 않는다.**

### 0초 고정 유입률 진단 발생기 (#485)

`#474`·`#475`는 기존 KPI용 고정VU 발생기와 분리한다(ADR-046).
Vegeta12.13.0의 고정 요청률·공식 binary SHA를 사용하며 별도 loadgen Agent에서 실행한다.
부팅 시 명시한 `arrival_runner_enabled=true`에서만 Python3.9 표준 라이브러리 작업 서비스가 켜진다.
S3 작업 입력/stop과압축원본/heartbeat/완료SHA를 사용하고 IAM 권한을 늘리지 않는다.
collector는원본의나노초지연·실제시작시각·시퀀스를집계한다. 목표서버의오류와발생기부족을구분한다.
세부프로파일/원본/중단규칙은 `contracts/load-test.md`14절이다. 기존 nGrinder/KPI와 과거 원본은 유지한다.
