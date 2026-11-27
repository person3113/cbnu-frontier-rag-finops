# 배포 검증 원본 — 밖에서 왕복 · Private 배치 · 원복 · 기동 시간 (2026-09-12)

- Issue: #188 · 부모 epic #34 · 선행 #187(앞단 프록시) · #186(앱 컨테이너) · #185(SSM)
- SPEC 참조: 기술 정책 > 배포 성격 — 온디맨드 · spec-version `v0.15-edge-entrypoint`
- 근거 문서: [`ARCHITECTURE.md` 1절 · 7절](../../updatable/ARCHITECTURE.md) ·
  [ADR-021](../../decisions/ADR-021-private-egress-nat-instance.md) ·
  [ADR-014](../../decisions/ADR-014-on-demand-state-persistence.md)
- 관련 KPI: `K-6`(단일 Public IP · 온디맨드 절감) · `K-5`(비용)
- 계정: 무료 플랜, 리전 `ap-northeast-2`, AZ `ap-northeast-2d`
- 조회 주체: `cbnu-frontier-terraform` IAM 사용자
- 회차 구간: **2026-09-12 08:09:06Z ~ 08:14:29Z (UTC), 인스턴스 가동 약 5분 23초**

> **이 파일은 확인 원본이다.** `#34`가 "배포됐다"고 말하기 위해 남겨 둔 완료 조건 —
> Private 배치 · 배포 URL · `destroy` 원복 · 원복 명령 · 월 예상 비용 — 이 실제로 충족됐다는
> 증거가 여기 있다. 결과보고서와 #40 FinOps 리포트가 이 표를 재사용한다.

---

## 1. 결론

| 확인 항목 | 결과 |
| --- | --- |
| 스택이 스크립트 한 줄로 뜨는가 | **뜬다** — `start-stack.ps1` 하나, 사람이 콘솔을 여는 단계 0 |
| 밖에서 추천 API가 왕복하는가 | **왕복한다** — `POST /api/v1/recommendations` → `200` · `outcome=ANSWERED` · **1.52초** |
| Private 배치 | **지켜진다** — 앱 인스턴스 `PublicIpAddress = null` |
| Public IPv4를 가진 리소스 수 | **1개** (앞단 ENI `eni-0476da2522fd27da9`). Elastic IP 0개 |
| 관리·문서 경로 차단 | **차단됨** — `/actuator/**` · `/swagger-ui` · `/v3/api-docs` 전부 `404` |
| 기동 총 소요 (apply → `healthy 5/5`) | **약 3분 10초** (구간 분해는 3절) |
| 이미지 레이어가 S3 Gateway로 나가는가 | **ECR 레이어는 그렇다.** 다만 **공개 레지스트리 몫은 앞단 NAT을 탄다** (4절) |
| 원복 | **남는 것 없이 내려간다** — 인스턴스 · 볼륨 · ENI · EIP · 스냅샷 전부 0 (5절) |
| 이 회차에 든 비용 | **약 5원** (6절) |

**판정 대상은 "경로가 왕복하는가"이지 답변 품질이 아니다.** RAG 적재(#136)가 끝나지 않았고
벡터 스냅샷도 없어서(`vectors=skipped-no-snapshot`) 검색은 여전히 고정 fixture다. 아래의
추천 응답은 **그 fixture 위에서 LLM이 답을 만든 결과**이고, 근거 품질은 #137이 판정한다.

---

## 2. 이번에 뜬 것

| 리소스 | 값 | Public IPv4 | 과금 |
| --- | --- | --- | --- |
| 앞단 인스턴스 | `i-0d3e02b0c0a410fe6` `t4g.small` Spot | **3.39.245.206** | 과금 |
| 앱 인스턴스 | `i-01e83c75e954e6d39` `m7i-flex.large` Spot | **없음** (`10.20.10.10`) | 과금 |
| Public Subnet | `subnet-0258feaaa78722056` | — | 없음 |
| Private Subnet | `subnet-075259ae5c9572191` | — | 없음 |
| S3 Gateway 엔드포인트 | `vpce-0112d971e601398e0` | — | **없음** |
| 상태 버킷 · ECR · 예산 | 켜 둔 채로 둔다 | — | 소액 상시 |

**주소를 문서에 박지 않는다.** Elastic IP를 쓰지 않으므로(`CONVENTIONS.md` 1절) 기동마다
바뀌고, 위의 `3.39.245.206`은 **이 회차의 기록이지 배포 URL이 아니다.** 시연(#41)은
그때 `terraform output -raw edge_public_ip`로 읽는다.

### 2.1 Private 배치 재확인

```
aws ec2 describe-instances --filters Name=instance-state-name,Values=pending,running
```

| 인스턴스 | Subnet | Private IP | **Public IP** | Lifecycle |
| --- | --- | --- | --- | --- |
| `...-app` | `subnet-075259ae5c9572191` (Private) | `10.20.10.10` | **`null`** | spot |
| `...-edge` | `subnet-0258feaaa78722056` (Public) | `10.20.0.85` | `3.39.245.206` | spot |

계정 전체에서 Public IPv4를 가진 ENI를 다시 세면 **하나뿐이다.**

```
aws ec2 describe-network-interfaces \
  --query "NetworkInterfaces[?Association.PublicIp!=null]"
→ eni-0476da2522fd27da9 / 3.39.245.206 / subnet-0258feaaa78722056 (앞단)

aws ec2 describe-addresses → []   # Elastic IP 없음
```

**이것이 `K-6` 서술의 "Public IP는 끝까지 하나다"에 대한 실측 근거다.**

---

## 3. 기동 시간 — 구간별

`start-stack.ps1`이 밖에서 잰 구간과, 부팅 기록(`boot/i-01e83c75e954e6d39.json`)이 인스턴스
안에서 잰 구간을 합친 값이다. **안쪽 구간은 이번 회차에 계측을 넣어서 처음 나왔다** —
#186까지는 `deploySeconds` 한 덩어리뿐이었다.

| # | 구간 | 잰 곳 | 소요 |
| --- | --- | --- | --- |
| ① | `terraform apply` (앞단 + 앱 동시) | 밖 | **42초** |
| ② | 앞단 `/healthz` 200까지 (NAT + Nginx) | 밖 | **61초** |
| ③ | 앱 인스턴스 `running`까지 | 밖 | **2초** |
| ④ | 부팅 기록 도착까지 (아래 ⑤~⑨ 전체) | 밖 | **82초** |
| ⑤ | ㄴ 수집 원본 복원 (529개 / 47.1 MB) | 안 | 4초 |
| ⑥ | ㄴ Docker 설치 + Compose 플러그인 | 안 | **39초** |
| ⑦ | ㄴ 이미지 `pull` (987 MiB 수신) | 안 | **27초** |
| ⑧ | ㄴ `compose up -d` | 안 | 12초 |
| ⑨ | ㄴ 전부 `healthy`가 될 때까지 대기 | 안 | **40초** |
| | **합계 (①+②+③+④)** | | **약 187초 = 3분 7초** |

- **②와 ④는 겹친다.** 앱 인스턴스는 앞단이 준비되는 동안 이미 부팅 중이고, 실제로
  `natWaitSeconds=0`이다 — **앱이 NAT을 필요로 하는 시점에는 앞단이 이미 열려 있었다.**
  그래서 187초는 상한이고, 벽시계 기준 `apply` 시작부터 `healthy 5/5`까지는 약 3분 10초다.
- **`deploySeconds=132`가 ⑥~⑨의 합(118초)보다 큰 것은** 그 사이에 compose 파일 내려받기와
  SSM `.env` 생성, ECR 로그인, 벡터 복원 시도가 들어 있어서다. 개별 계측을 넣지 않은 구간이고
  합쳐서 14초다.
- **가장 큰 몫은 이미지 pull이 아니라 Docker 설치(39초)와 헬스체크 대기(40초)다.**
  줄일 여지가 있다면 그 둘이고, pull은 27초로 이미 작다. AMI를 굽는 선택지가 여기서 나오지만
  **이번 범위가 아니다** — 별도 Issue로 뺀다.
- **ADR-014의 산정 2~3분 안에 들어온다.** 7절이 적어 둔 "재기동 35초"는 복원까지의 값이었고,
  컨테이너 몫을 포함한 값이 여기 처음 나온 187초다.

### 3.1 부팅 기록 원본

```json
{
  "instanceId": "i-01e83c75e954e6d39",
  "restoreStatus": "ok", "restoreFiles": 529, "restoreBytes": 49393634,
  "restoreSeconds": 4, "natWaitSeconds": 0,
  "imageTag": "latest", "composeRevision": "fabd7ff4c83e395df207bf0725e1f0ea",
  "deployStatus": "ok", "deploySeconds": 132,
  "dockerSeconds": 39, "pullSeconds": 27, "pullRxBytes": 1034887177, "upSeconds": 12,
  "containersHealthy": "5/5", "healthWaitSeconds": 40,
  "secretsUnset": "", "vectors": "skipped-no-snapshot",
  "spotWatch": "active", "spotDrill": "ok", "spotDrillSeconds": 1,
  "bootedAt": "2026-09-12T08:11:55Z"
}
```

---

## 4. 이미지 레이어는 어느 길로 나가나

**질문의 뜻**: 레이어 본체가 앞단 `t4g.small`의 NIC를 지나면 재기동 시간이 앞단 사양에
묶인다. 그러면 7절이 전제한 "상태는 인스턴스 수명 밖에 둔다"의 비용 구조가 달라진다.

### 4.1 라우팅 — ECR 레이어는 앞단을 지날 수 없다

Private 라우팅 테이블 `rtb-0d02a6beb9798e3c5`:

| 목적지 | 다음 홉 |
| --- | --- |
| `10.20.0.0/16` | `local` |
| **S3 prefix list `pl-78a54011`** | **`vpce-0112d971e601398e0` (S3 Gateway)** |
| `0.0.0.0/0` | `eni-0476da2522fd27da9` (앞단 NAT) |

ECR 레이어를 실제로 내려주는 호스트는 S3다.

```
prod-ap-northeast-2-starport-layer-bucket.s3.ap-northeast-2.amazonaws.com
  → CNAME s3-r-w.ap-northeast-2.amazonaws.com
  → 3.5.185.8 · 3.5.189.81 · 3.5.187.78 · 3.5.189.92 · 3.5.187.127 · 3.5.185.96
    52.219.204.50 · 52.219.206.46
```

이 여덟 주소가 전부 AWS가 공개하는 `ap-northeast-2`의 S3 대역 안이다
(`3.5.184.0/21` · `52.219.204.0/22`, 출처 `ip-ranges.amazonaws.com/ip-ranges.json`).
관리형 prefix list `pl-78a54011`이 담는 것이 이 대역이고, **VPC 라우팅은 더 긴 프리픽스를
먼저 고르므로 `0.0.0.0/0`(앞단 ENI)보다 이쪽이 항상 이긴다.**

> **CloudWatch로 앞단 `NetworkOut`을 직접 대조하지 못했다.** `cbnu-frontier-terraform`
> 사용자에게 `cloudwatch:GetMetricStatistics`가 없다(`ec2:GetManagedPrefixListEntries`도
> 없어서 prefix list 내용은 공개 `ip-ranges.json`으로 갈음했다). **권한 확대는 사람만 하는
> 일이라 이 회차에서 열지 않았다** — 별도 Issue로 뺀다. 다만 위 라우팅은 결정적이라
> 바이트 대조는 보강이지 근거의 본체가 아니다.

### 4.2 그런데 pull 전체가 S3로 나가는 것은 아니다

`pullRxBytes = 1,034,887,177` (**987 MiB**)를 27초에 받았다 — 약 36.6 MB/s.
그런데 **이 스택의 다섯 컨테이너 중 ECR에서 오는 것은 둘(`api` · `ai`)뿐이다.**

| 이미지 | 출처 | 경로 |
| --- | --- | --- |
| `api` · `ai` | ECR (약 629 MiB, `CONVENTIONS.md` 1절 실측) | **S3 Gateway** |
| `chroma` · `postgres` · `redis` | 공개 레지스트리 | **앞단 NAT** |

**차액 약 358 MiB가 앞단 `t4g.small`의 NIC를 지났다는 뜻이다.** 즉

- **"레이어가 앞단을 안 탄다"는 ECR 몫에만 맞는 말이다.** 앱 이미지가 커져도 그 증가분은
  앞단 사양에 묶이지 않는다 — 재기동 시간의 지배 항목이 앞단이 되지 않는다.
- **공개 레지스트리 몫은 묶인다.** 지금은 358 MiB라 27초 안에 흡수됐지만, 여기에 무거운
  이미지를 더 얹으면 그때는 앞단이 병목이 된다. 그 경우의 수단은 **그 이미지들도 ECR로
  미러링하는 것**이고, 필요해지면 그때 정한다.

**#186이 적어 둔 "약 2.8 GB"는 디스크에 풀린 크기이고 회선으로 오는 양이 아니다.**
실제 수신량은 987 MiB다. 관련 문구를 이 값으로 고쳤다.

---

## 5. 밖에서 왕복 — 실제 요청과 응답

### 5.1 앞단만 보는 경로

```
$ curl http://3.39.245.206/healthz
edge ok
HTTP=200  time=0.019s
```

### 5.2 추천 API — **이 회차의 판정 항목**

```
$ curl -X POST http://3.39.245.206/api/v1/recommendations \
    -H 'Content-Type: application/json; charset=utf-8' \
    -d '{"query":"가족이랑 주말에 갈 만한 대전 실내 여행지"}'

HTTP=200  time=1.518s
```

```json
{
  "outcome": "ANSWERED",
  "answer": "국립중앙과학관은 유성구에 위치하며 여러 상설 전시관과 실내 체험 구역을 갖추어 …",
  "items": [
    {"contentId":"126508","contentType":"TOURIST_SPOT","title":"국립중앙과학관", "…": "…"},
    {"contentId":"128456","contentType":"TOURIST_SPOT","title":"대전시립미술관", "…": "…"},
    {"contentId":"132277","contentType":"TOURIST_SPOT","title":"한밭수목원",     "…": "…"},
    {"contentId":"140912","contentType":"CULTURAL_EVENT","title":"대전사이언스페스티벌","…":"…"},
    {"contentId":"141830","contentType":"CULTURAL_EVENT","title":"대전 0시 축제",  "…": "…"}
  ],
  "degradedReason": null
}
```

**밖(개발 PC) → 앞단 Nginx → 앱 Spring → 큐 → AI 서버 → LLM → 되돌아오는 전 구간이
한 번 돌았다.** `outcome=ANSWERED` · `degradedReason=null`이므로 저하 경로가 아니라
정상 경로로 답했다. 계약은 [`recommend-public-api.md`](../../updatable/contracts/recommend-public-api.md) 5절.

같은 질문을 한 번 더 보내면 **1.92초**였다 — 첫 요청(1.52초)보다 빠르지 않다.
**캐시 히트가 아니다.** 시맨틱 캐시 확인은 #140의 몫이고 여기서 판정하지 않는다.

### 5.3 공개하지 않기로 한 경로

| 경로 | 응답 |
| --- | --- |
| `/actuator/health` | `404` |
| `/actuator/prometheus` | `404` |
| `/swagger-ui/index.html` | `404` |
| `/v3/api-docs` | `404` |

**Actuator에는 인증이 없다**(ADR-008). 막는 수단이 망 구성과 Nginx 설정이고, 그 집행이
실제로 동작하는 것을 밖에서 확인한 값이 이 표다.

---

## 6. 원복 — 남는 것이 없는가

```powershell
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1
```

**70초 걸렸다** (08:13:44Z → 08:14:54Z). 스크립트가 스스로 잔여를 확인하고
`살아 있는 인스턴스 없음`을 출력했고, 따로 다시 조회한 결과도 같다.

| 확인 | 결과 |
| --- | --- |
| 인스턴스 (`pending`~`shutting-down`) | **0개** |
| EBS 볼륨 | **0개** — 루트 볼륨이 `delete_on_termination`으로 함께 사라졌다 |
| ENI | **0개** |
| Elastic IP | **0개** |
| EBS 스냅샷 | **0개** |

### 의도적으로 남는 것

| 남는 것 | 왜 | 월 비용 |
| --- | --- | --- |
| VPC · 서브넷 · IGW · SG · S3 Gateway 엔드포인트 | 무과금이고, 지우면 다음 기동이 느려진다 | **0원** |
| 상태 버킷 (약 47 MB) | 재수집 10일치가 들어 있다. `prevent_destroy` | 50원 이하 |
| ECR 리포지토리 | 이미지가 없으면 기동 자체가 안 된다 | 90~270원 |
| 예산 · 이상탐지 | **`K-5`의 1차 방어선이다.** 이게 지워지면 다음 초과를 아무도 못 본다 | 0원 |

- **`terraform destroy`를 쓰지 않는다.** 대상을 지정하지 않은 `destroy`는 위 표의 예산·망까지
  지운다 — 실제로 #147에서 그렇게 지워졌다. `stop-stack.ps1`은 `apply -var
  edge_instance_enabled=false -var app_instance_enabled=false`로 **과금되는 인스턴스만** 내린다.
- **정지가 곧 terminate다.** Spot을 `one-time`으로 요청했으므로 인스턴스가 멈추는 게 아니라
  사라진다. 인스턴스 위에서 만들고 S3에 안 올린 것은 여기서 없어진다 — `snapshot-state.ps1`이
  먼저다(ADR-014).

---

## 7. 이 회차의 비용

| 항목 | 가동 | Spot 단가 | 금액 |
| --- | --- | --- | --- |
| 앞단 `t4g.small` | 08:09:06Z ~ 08:14:29Z = **5분 23초** (0.090시) | $0.0059/시 | $0.00053 |
| 앱 `m7i-flex.large` | 08:09:20Z ~ 08:13:59Z = **4분 39초** (0.078시) | $0.0316/시 | $0.00245 |
| 데이터 전송 (인바운드) | 987 MiB pull | 인바운드 무료 | $0 |
| S3 요청 · 전송 | 529개 GET 등 | — | 1원 미만 |
| **합계** | | | **약 $0.003 = 5원** |

- **Issue가 잡았던 1,000~2,000원의 1/300이다.** 그 산정은 검증에 최대 4시간을 쓴다는
  전제였는데, 실제로는 **5분 23초**로 끝났다. 기동·정지가 스크립트 한 줄이라 손으로 확인할
  구간이 없었기 때문이고, 이건 `K-6`의 "가동시간 축소" 축이 실제로 작동한다는 방증이다.
- **9월 상한 20,000원 대비 무시할 수 있는 금액이다.** 이 회차 이전 9월 누적 gross가
  1원이었으므로(`aws-cost-2026-09.md`) 누적은 여전히 상한의 1% 아래다.
- 확정값은 다음 달 초 `collect-aws-cost.ps1 -Month 2026-09`가 덮는다.

---

## 8. 이번 회차가 닫은 것과 남긴 것

### 닫힌 것 (`#34` 완료 조건)

| `#34` 항목 | 결과 |
| --- | --- |
| Private Subnet 배치 확인 | **닫힘** — 2.1절 |
| 배포 URL 확보 | **닫힘** — 앞단 Public IP로 왕복. **IP는 기동마다 바뀌므로 문서에 박지 않는다** |
| `destroy`/`down`으로 원복되는지 확인 | **닫힘** — 6절, 잔여 0 |
| 원복 명령 | `powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1` |
| 월 예상 비용 | 회차당 **약 5원**. 10월 검증·시연을 20회 잡아도 100원 규모 |

### 남긴 것

- **`cloudwatch:GetMetricStatistics` 권한이 없다.** 앞단 NIC를 실제로 지나간 바이트를 대조할
  수단이 없고, #35 부하 회차에서는 앞단 CPU·네트워크가 필수 지표다
  (`ARCHITECTURE.md` 8절). **IAM 권한은 사람만 여는 것이라** 별도 Issue로 뺀다.
- **Docker 설치 39초 + 헬스체크 대기 40초가 기동 시간의 42%다.** 줄이려면 AMI를 굽거나
  헬스체크 간격을 조정해야 하고, 둘 다 이번 범위가 아니다.
- **공개 레지스트리 이미지 약 358 MiB가 앞단 NAT을 탄다.** 지금은 문제가 아니지만,
  앞단이 병목이 되면 그 이미지들도 ECR로 미러링한다.
- **RAG 적재(#136)와 캐시(#140)는 여전히 미확인이다.** 이 회차는 경로만 봤다.
