# scripts/ops

## 병렬도 스윕 (#289)

`run-queue-round.ps1 -Arm c -Parallelism 6 -ImageTag <고정 커밋 SHA> -FreshCorpus`로
자체 큐를, 여기에 `-Impl kafka`를 더해 Kafka를 잰다. `-Parallelism`은 `3`·`6`·`12`만
허용하며 회차 키와 Terraform의 `dispatch_parallelism`에 함께 반영한다.
`-FreshCorpus`는 회차 전용 Chroma 컬렉션만 비우고 제공된 청크로 스텁 재적재한다.
운영 S3 벡터 스냅샷은 바꾸지 않는다. 부하 전에 JVM 스레드 이름도 수집한다.
재시도는 `-RunLabel <새 이름>`으로 이전 S3 표본과 분리할 수 있다.
다른 날 재개할 때는 `-ChunkDir <보존된 청크 폴더>`로 앞 점과 같은 입력을 넘긴다.
기본 경로는 `data/chunks`이며 측정용 사본을 지정해도 일일 갱신 데이터는 바꾸지 않는다.
Python 회차 오류는 traceback 전체를 원본의 `run-<회차키>.txt`에 보존한다.
회차 기동은 `start-stack.ps1 -RequireHealthy`로 배포 실패를 즉시 중단한다.
앱·AI 이미지 다운로드 실패 원문은 상태 버킷의 `boot/<instance-id>-pull.log`에 남는다.

각 점 사이에는 원본을 받은 뒤 `stop-stack.ps1 -KeepEdge`로 앱·AI·브로커를 내리고
다음 점을 띄운다. 앞단이 온디맨드면 기동·중간 정지 모두 `-OnDemand`를 붙인다.
발생기는 먼저 별도로 띄우고, 모든 점이 끝나면 `stop-stack.ps1`로 전체 인스턴스를 내린다.
실패한 단계의 종료 코드는 회차 실패로 처리하며 자동으로 다음 점을 시작하지 않는다.
기준선 재측정의 근거는 [ADR-043](../../_docs/decisions/ADR-043-parallelism-sweep-new-baselines.md)이다.

되돌릴 수 있는 로컬 운영 액션을 스크립트 한 줄로 만든다. Terraform은 정의, 여기는 실행이다.

## 스택 기동·정지 (#150)

**전체 스택이 스크립트 한 줄로 뜨고 내려가야 한다.** 편의 기능이 아니라 `K-6`의 설계
요구사항이다 — 절감률 89.0%의 두 축이 Spot 할인과 **가동시간 축소**인데, 손으로 콘솔을 여는
구성이면 두 번째 축이 지켜지지 않는다([ADR-003](../../_docs/decisions/ADR-003-on-demand-deployment.md)).

```powershell
# 띄우기 — 앞단(Nginx·NAT) + 앱 인스턴스 + AI 인스턴스(#341). 복원과 컨테이너 배포까지 기다린 뒤 결과를 찍는다
powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1

# 내리기 — 둘 다 terminate. 남는 건 무과금 망과 예산·상태 버킷뿐이다
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1

# 앞단만 (망·NAT·Nginx만 확인할 때)
powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1 -EdgeOnly

# 앱만 내리고 앞단은 남긴다 (앞단 Public IP를 유지하고 싶을 때)
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1 -KeepEdge

# 앞단을 -OnDemand로 띄웠으면 남길 때도 같이 준다 (안 주면 앞단이 Spot으로 교체된다). 발생기는 그대로 둔다 (#412)
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1 -KeepEdge -OnDemand

# 브로커(Kafka)까지 — 2차 큐 회차와 시연에만 쓴다 (#197)
powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1 -WithBroker
```

**브로커는 기본으로 뜨지 않는다**(#197). 2차 큐(`impl=kafka`) 회차와 시연에만 필요하고,
`-WithBroker`가 `c7i-flex.large` 한 대를 Private Subnet에 **Kafka 단독으로** 올린다 —
시간당 약 16원이고 ADR-003의 11월 산정 안이라 추가 비용이 아니다. 기동 스크립트가 브로커
부팅 기록의 `topicStatus` · `partitions` · `memAvailableMb`를 같이 찍는다.

> **스위치 하나로는 2차 큐 회차가 되지 않는다.** 큐 구현체는 SSM의
> `RECOMMENDATION_DISPATCH_IMPL`(기본 `inmemory`)이 정하므로, 앱 인스턴스를
> `-var 'app_arm_knobs={...RECOMMENDATION_DISPATCH_IMPL="kafka"...}'`로 다시 만들어야 한다.
> 안 바꾸면 **1차 큐로 돌면서 브로커 요금만 내는 회차**가 된다
> ([`infra/terraform/README.md`](../../infra/terraform/README.md)의 `ssm.tf` 절).

**정지는 셋 다 내린다.** `stop-stack.ps1`은 `-KeepEdge`로도 브로커를 남기지 않는다 — 앞단을
남기는 이유는 Public IP 유지인데 브로커 주소는 상수이고(`network.tf`), 토픽과 오프셋은 애초에
보존 대상이 아니다([`ARCHITECTURE.md` 9절](../../_docs/updatable/ARCHITECTURE.md)).

**정지는 terminate다.** Spot을 `one-time`으로 요청했으므로 인스턴스가 멈추는 게 아니라
사라지고 루트 볼륨도 함께 사라진다. **인스턴스 위에서 만든 것 중 S3에 올리지 않은 것은
여기서 없어진다** — 먼저 `snapshot-state.ps1`을 돌린다.

| 단계 | 담당 | 왜 |
| --- | --- | --- |
| 인스턴스 생성·삭제 | Terraform | Spot `one-time`이라 정지 = 리소스 삭제다. CLI로 만들거나 지우면 state와 어긋난다 |
| 기다리기·상태 확인 | AWS CLI | `ec2 wait` · `s3 cp` |

- **앞단이 먼저 준비돼야 한다.** Private Subnet의 기본 경로가 앞단 ENI를 가리키므로,
  앞단 부팅(`dnf install` · Docker · Nginx 컨테이너)이 끝나기 전에는 앱 인스턴스가 S3 밖으로
  나가지 못한다. `start-stack.ps1`이 `/healthz` 200을 먼저 기다리는 이유다 — 그게 200이면
  NAT도 열렸다. 앞단이 Nginx를 컨테이너로 띄우게 된 건 #187이고, 기본 대기가 600초인 것도
  그때 올린 값이다.
- **부팅 결과는 `s3://<상태 버킷>/boot/<인스턴스 ID>.json`에 쓰인다.** 앱 인스턴스에는
  Public IP도 SSH도 없어서 **부팅이 끝난 뒤가 아니라 부팅 중에** 볼 수 있는 경로는 이것뿐이다.
  기동 스크립트가 그 파일을 읽어 복원 파일 수·소요·NAT 대기 시간을 찍어 준다.
  뜬 뒤에 안을 들여다보는 것은 아래 "인스턴스 셸 접속"이다(#165).
- **컨테이너 배포도 이 부팅 경로에 있다**(#186). 기록에 `deployStatus` · `imageTag` ·
  `composeRevision` · `deploySeconds` · `containersHealthy`가 함께 남고, 기동 스크립트가
  그것도 찍는다. **그래서 기본 대기 시간이 900초다** — 배포가 복원(실측 4초)보다 훨씬 오래
  걸린다. **정상 회차 실측은 82초이고**(#188) 그 안쪽이 Docker 설치 39초 · 이미지 pull 27초
  (987 MiB) · `up -d` 12초 · 헬스체크 대기 40초로 갈린다. 절차는
  [`infra/compose/README.md`](../../infra/compose/README.md), 구간 원본은
  [`260912-deploy-verification.md`](../../_docs/reports/raw/260912-deploy-verification.md).
- **인스턴스 타입은 Free Tier 적격 목록 안에서만 고른다** —
  [ADR-023](../../_docs/decisions/ADR-023-free-tier-eligible-instance-types.md).

---

## 인스턴스 셸 접속 (#165)

**앱·브로커 인스턴스에 들어가는 유일한 통로다.** 컨테이너가 왜 안 뜨는지, `docker logs`에 뭐가
찍혔는지는 부팅 기록(`boot/<인스턴스 ID>.json`)이 말해 주지 않는다. 이게 없으면 로그 한 줄을
보려고 인스턴스를 다시 만들게 된다.

```powershell
# 앱 인스턴스 ID (브로커는 broker_instance_id, AI는 ai_instance_id)
cd infra\terraform; terraform output -raw app_instance_id

# 셸 열기. exit 또는 Ctrl+D로 끝낸다
aws ssm start-session --target <인스턴스 ID> --region ap-northeast-2

# 들어가서 보는 것들 (`ssm-user`로 들어가므로 전부 sudo가 필요하다)
sudo docker ps
sudo docker logs --tail 50 <컨테이너 이름>
sudo cat /var/log/cloud-init-output.log        # 부팅 스크립트가 어디서 멈췄나
sudo cat /tmp/boot-record.json                 # S3로 올라간 것과 같은 기록
```

`docker compose`로 묶어 보려면 **부팅이 쓴 인자를 그대로 준다.** compose 파일이 `:?`로 비밀값을
요구해서 `--env-file` 없이는 `logs`조차 해석 단계에서 죽고, `--project-name`이 다르면 볼륨과
컨테이너를 못 찾는다(`app-user-data.sh.tftpl`의 `COMPOSE` 변수가 원본이다).

```bash
sudo docker compose --env-file /opt/app/.env --project-name compose \
  -f /opt/app/compose/docker-compose.yml \
  -f /opt/app/compose/docker-compose.app.yml \
  logs --tail 50
```

- **SSH도 키페어도 없다.** 키페어를 만들면 개인키가 로컬에 남고 저장소에 커밋하면 안 되는
  물건이 하나 늘며, 앞단을 bastion으로 쓰면 22번 포트를 여는 데다 앞단이 Spot이라 재기동마다
  주소가 바뀐다. **세션은 인스턴스 쪽 에이전트가 바깥으로 거는 연결이라 열린 포트가 없다.**
- **월 비용은 0원이다.** SSM 인터페이스 엔드포인트(시간당 과금)를 만들지 않았고, 세션은
  앞단 NAT을 타고 나간다(ADR-021). **그래서 앞단이 꺼져 있으면 셸도 안 열린다** — 그게
  정상이다. 세션 로그를 S3·CloudWatch로 남기지도 않는다(#165 범위 제외).
- **`TargetNotConnected`는 아직 등록 전이라는 뜻이다.** 인스턴스가 `running`인 것과 SSM이
  관리 대상으로 잡은 것은 다르고, 등록이 앞단 NAT을 통해 이뤄져 1~2분 늦는다. 먼저 확인한다:
  `aws ssm describe-instance-information --region ap-northeast-2 --filters Key=InstanceIds,Values=<ID>`
- **`AccessDeniedException`이면 로컬 키 정책이 아직 안 올라간 것이다.** `SsmStartShellSession`
  Statement를 사람이 콘솔에 붙여넣어야 한다 —
  [`infra/iam/README.md`](../../infra/iam/README.md)의 "정책 갱신 절차".
- **AWS CLI의 Session Manager 플러그인이 따로 설치돼 있어야 한다.** `loadgen-ui.ps1`과 같은
  조건이다. 없으면 `SessionManagerPlugin is not found`가 뜬다.
- **고친 것은 인스턴스에 남지 않는다.** Spot 회수든 `terraform apply`든 인스턴스는 재생성되고
  루트 볼륨도 같이 사라진다(ADR-014). **셸에서 고친 것은 진단이지 배포가 아니다** — 고쳐야
  할 것이 있으면 저장소의 compose·user-data를 고치고 다시 띄운다.

---

## 부하 발생기 기동·정지 (#208)

**측정 회차에만 뜬다.** 스택 기동과 합치지 않은 이유는 수명이 달라서다 — 앱·브로커는 개발·시연에도
뜨지만 발생기는 회차에만 뜨고, 합치면 발생기가 얹혀 도는 시간이 생긴다.

```powershell
# 발생기 기동 (nGrinder Controller 1대 + Agent 1대). 앞단이 먼저 떠 있어야 한다
powershell -ExecutionPolicy Bypass -File scripts\ops\start-loadgen.ps1

# Controller 콘솔 열기 — 이 창이 살아 있는 동안만 열린다. Ctrl+C로 끝낸다
powershell -ExecutionPolicy Bypass -File scripts\ops\loadgen-ui.ps1

# 회차 중 발생기 자신의 CPU·네트워크 (CloudWatch, 5분 단위)
powershell -ExecutionPolicy Bypass -File scripts\ops\loadgen-vitals.ps1 -HoursBack 3

# 발생기만 내린다. 측정 대상은 그대로 둔다
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-loadgen.ps1
```

- **발생기를 측정 대상 위에 올리지 않는 것이 이 구성의 전부다**
  ([`ARCHITECTURE.md` 1절](../../_docs/updatable/ARCHITECTURE.md)). 앱 인스턴스는 2 vCPU뿐이라
  발생기가 얹히는 순간 그 절반이 부하를 만드는 데 쓰이고, `K-1`~`K-3`이 무엇을 잰 값인지
  설명할 수 없게 된다.
- **콘솔은 SSM 포트 포워딩으로만 열린다.** 발생기에는 Public IP가 없고 앞단 Nginx에도 경로를
  얹지 않았다 — 앞단의 80 포트가 `0.0.0.0/0`이라 거기 붙이면 기본 계정(admin/admin)의 콘솔이
  인터넷에 열린다. **AWS CLI의 Session Manager 플러그인이 따로 설치돼 있어야 한다**
  (`loadgen-ui.ps1`이 없으면 먼저 알려 준다).
- **세션도 앞단 NAT을 탄다.** SSM 인터페이스 엔드포인트는 시간당 과금이라 만들지 않았다
  (ADR-021). 그래서 **앞단이 꺼져 있으면 콘솔도 안 열린다** — 그게 정상이다.
- **부팅 결과는 여기도 `boot/<인스턴스 ID>.json`이다.** Controller 기록의 `attachedAgents`가
  nGrinder `/agent/api`에게 직접 물어본 값이라, 콘솔을 열지 않고도 "agent가 붙었나"를 확인한다.
  `linkStatus`가 `agents-attached`(Controller) · `connected`(Agent)면 정상이다.
- **기본 대기가 1,200초로 스택 기동보다 길다.** Controller 이미지가 779 MB이고 첫 기동에 war
  압축 해제가 붙으며, agent는 Controller가 뜬 **뒤에야** 자기 바이너리를 받아 간다.
- **결과는 내리기 전에 받는다.** 정지는 terminate라 콘솔 안의 테스트 결과가 함께 사라진다.
  원본은 `_docs/reports/raw/`에 남긴다.
- **발생기 스크립트는 발생기 리소스만 건드린다**(`-target`, #211). 전체 apply로 두면 앱 · AI의
  arm 노브 · 측정 작업 변수가 기본값으로 돌아가 떠 있는 회차 대상이 재생성된다. 반대로
  `start-stack.ps1`은 발생기의 현재 상태를 읽어 그대로 넘긴다 — arm을 바꾸려고 스택을 다시 띄워도
  발생기와 그 안의 앞 arm 결과가 남는다.
- **`loadgen-ui.ps1`은 `--parameters`를 JSON이 아니라 단축 문법(`portNumber=80,localPortNumber=18080`)으로
  넘긴다**(#349). Windows PowerShell 5.1이 JSON의 큰따옴표를 깨뜨려 `Invalid JSON: {portNumber:[80]...}`로
  끝나던 문제(#211)를 따옴표 없는 문법으로 피했다. 발생기를 다시 만든 뒤 같은 로컬 포트가 이전 세션에
  잡혀 있으면 `-LocalPort`로 포트를 바꾼다.

### 큐 부하 회차 — arm 하나를 한 줄로 (#211)

**기존 네트워크 보존(#483)**: 코드의 기본 AZ는 `ap-northeast-2d`다. 기존 서브넷이 다른 AZ면
기동·관측·발생기·정리를 수행할 프로세스에 `TF_VAR_availability_zone`을 기존 값으로 고정한다.
예를 들어 #483 실행은 기존 `ap-northeast-2b`를 유지한다. 새 manifest의
`build --availability-zone ap-northeast-2b` 및 실행 계획에도 같은 값을 기록하고,
실기동 plan에 서브넷 교체가 없는지 확인한다. AZ 전환을 측정 준비에 섞지 않는다.

**방식 비교 준비(#481)**: `run-queue-round.ps1 -Diag`는 워커 `40`과
`-AiFixedDelay -AiFixedDelayMs 1100`을 지원한다. 이 조합은 AI 검색·임베딩·LLM을 생략하고
서킷을 끈다. 실행 전 새 manifest에도 `build --ai-fixed-delay --ai-fixed-delay-ms 1100`을
기록한다. 모드·지연·서킷의 실제 설정이 다르면 부하를 걸지 않는다.

새 진단 회차는 앱·AI·발생기 두 대의 호스트 표본을 감시한다. 발생기는 새 부팅 템플릿으로
떠야 한다. 템플릿 변경은 `user_data_replace_on_change`로 반영하며 기존 인스턴스에
수집기만 수동 설치하지 않는다. 신선한 5열 호스트 표본이 없으면 회차 생성 전에 멈춘다.
호스트 가용 메모리 `5% 이하·60초`, 발생기 CPU `95% 이상·120초`, 호스트 표본 단절
`180초 초과`가 추가 중단 조건이다. 앱·AI CPU와 짧은 발생기 CPU 튐은 중단하지 않는다.
대기는 스크립트 내부에서 수행한다. 중단 원본 수신 뒤 종료 코드 `4`가 반환되므로
배치에서는 이를 확인하고 다음 회차를 시작하지 않는다. 스택 종료·비용·총 가동시간 상한은
별도로 관리해야 한다. #474·#475 본회차의 상한 승인을 대신하지 않는다.

```powershell
# 발생기와 포트 포워딩이 떠 있는 상태에서. arm마다 앱 · AI를 그 arm의 노브로 다시 띄운다
powershell -ExecutionPolicy Bypass -File scripts\ops\run-queue-round.ps1 -Arm b -NgrinderBase http://localhost:18081
```

순서는 **자산 업로드 → `start-stack -MeasureJob ai-capacity --targets hold -ArmKnobs <arm 표>` →
`holding` 표식(코퍼스 적재 · 스텁 가드) → `round_snapshot --phase before`(가드) → nGrinder 회차 →
원본 수신 → 7분 대기 → `--phase after` → `release` → 에이전트 CPU 표본 수신**이다. arm 표의 정본은
[`contracts/load-test.md`](../../_docs/updatable/contracts/load-test.md) 3절이고, 무엇으로 떴는지는
가드가 측정 원본에서 확인한다. nGrinder 조작은 [`scripts/measure/ngrinder_round.py`](../measure/ngrinder_round.py)다.

- **같은 날 같은 회차를 다시 돌면 원본 접두사가 `<YYMMDD>-2`, `-3` ...이 된다**(#361). 두 회차 스크립트가
  시작할 때 `state-common.ps1`의 `Get-FreeRawStamp`로 고르고 첫 줄에 `원본 접두사`로 찍는다. 규칙의 정본은
  [`contracts/load-test.md`](../../_docs/updatable/contracts/load-test.md) 8절이다.

**진단·튜닝 회차 `-Diag`(#458).** arm 문자 대신 노브 값으로 회차 키를 만든다. 계약은
[`contracts/load-test.md`](../../_docs/updatable/contracts/load-test.md) 13절, 결정은 ADR-044다.

```powershell
# 먼저 키 · 노브 · 상한만 확인한다 — 아무것도 띄우지 않는다
powershell -ExecutionPolicy Bypass -File scripts\ops\run-queue-round.ps1 -Diag -Impl blocking -Threads 400 -Obs -Issue 459 -Manifest <manifest> -ImageTag <SHA> -FreshCorpus -DryRun
# 워커 탐색의 한 점 — 회차 키 dx-inmemory-t200-p48-vu1000-obs1-imp0-r1
powershell -ExecutionPolicy Bypass -File scripts\ops\run-queue-round.ps1 -Diag -Impl inmemory -Threads 200 -Parallelism 48 -Obs -Issue 460 -Manifest <manifest> -ImageTag <SHA> -FreshCorpus -NgrinderBase http://localhost:18081
```

- 본회차는 `-Manifest`(`scripts/measure/diag_manifest.py build`) · `-FreshCorpus` · manifest와 같은 `-ImageTag`가 있어야 걸린다.
- 상한 장부(`_docs/reports/raw/diag-ledger.jsonl`)를 부하 직전에 한 줄 남긴다. 실패한 회차도 센다. 반복은 `-Rep 2`.
- 회차 끝에 `diag_manifest.py check`로 실제 digest · JVM · 적재 건수를 manifest와 대조한다. 어긋나도 원본은 지우지 않는다.

**2차 큐(Kafka) 회차와 스모크(#287).** arm C의 큐 구현만 바꾸는 `-Impl kafka`와 경로 확인용 축소 회차 `-Smoke`가 있다.

```powershell
# Kafka 스모크 — 브로커까지 같이 뜬다(-WithBroker 자동). VUser 10 · 120초 · 회차 키 kafka-c-vu10
powershell -ExecutionPolicy Bypass -File scripts\ops\run-queue-round.ps1 -Arm c -Impl kafka -Smoke -NgrinderBase http://localhost:18081
# 자체 큐로 돌아오는지 — -Impl 없이 같은 스모크. 브로커가 안 뜬다
powershell -ExecutionPolicy Bypass -File scripts\ops\run-queue-round.ps1 -Arm c -Smoke -NgrinderBase http://localhost:18081
```

- **`-Impl kafka`는 arm C에서만 된다.** 스텁 · Tomcat 200 · 캐시 off는 arm C와 같고 `RECOMMENDATION_DISPATCH_IMPL`만
  `kafka`다 — `K-7`의 "차이는 큐 구현 때문"이 이 동일성에 기댄다. 브로커 주소 · 파티션 수는 노브가 아니라
  Terraform이 넣는다(`dispatch_parallelism` 하나).
- **`-Smoke` 수치는 증빙이 아니다.** 회차 키가 `<impl>-c-vu10`이라 본 회차 원본과 이름이 겹치지 않는다. 가드는 본 회차와 같다.
- **앞단을 `-OnDemand`로 띄웠으면 `-OnDemand`를 같이 준다.** 안 주면 이 스크립트의 `start-stack`이 앞단을 Spot으로 교체하려 든다.
  `stop-stack.ps1 -KeepEdge`도 마찬가지다 — 온디맨드 앞단을 남기려면 `-OnDemand`를 같이 준다(#412).
- 순서와 이번 실측은 [`261005-kafka-switch-verification.md`](../../_docs/reports/raw/261005-kafka-switch-verification.md).

### 캐시 효과 회차 — 임베딩 arm 하나를 한 줄로 (#145)

```powershell
# Spot 용량이 있으면: 발생기 · 포트 포워딩을 먼저 띄우고
powershell -ExecutionPolicy Bypass -File scripts\ops\run-cache-round.ps1 -Embedding local -NgrinderBase http://localhost:18081

# 온디맨드면: 스택 -> 발생기(-OnDemand) -> 회차 순서다
powershell -ExecutionPolicy Bypass -File scripts\ops\run-cache-round.ps1 -Embedding local -OnDemand -StartOnly
powershell -ExecutionPolicy Bypass -File scripts\ops\start-loadgen.ps1 -OnDemand
powershell -ExecutionPolicy Bypass -File scripts\ops\run-cache-round.ps1 -Embedding local -SkipStart -NgrinderBase http://localhost:18081
```

회차마다 **캐시 초기화 → 워밍업 → `cache_effect.py capture --phase before`(가드) → nGrinder 회차 →
원본 수신 → `--phase after` → `report`**를 돈다. 회차 조건의 정본은
[`contracts/load-test.md`](../../_docs/updatable/contracts/load-test.md) 12절이다.

- **캐시 초기화는 S3 표식으로 한다.** 로컬이 `result/<label>/reset-request`에 nonce를 올리면 AI 인스턴스의
  hold 에이전트가 AI 컨테이너 안에서 `invalidate_all()`을 부르고 `ai/reset-done`에 같은 nonce로 답한다.
- **임베딩은 부팅 때만 읽혀** arm(`local` · `stub`)마다 스택을 다시 띄운다. 회차 구성 기본값은 스크립트 머리말이다.
- **스택을 `-OnDemand`로 띄웠으면 `start-loadgen.ps1`에도 `-OnDemand`를 준다.** 안 주면 발생기의 `-target`이
  앞단까지 닿아 `use_spot=true`로 앞단을 교체하려 들고, Spot 용량이 없으면 **앞단만 지워진 채 멈춘다**(#145 실측).

---

## 시계열 관측 기동·정지 (#414)

[ADR-039](../../_docs/decisions/ADR-039-timeseries-observability-outside-in-diagnostic-rounds.md). **진단 회차에만
쓴다 — 판정 회차(1차 · 2차)에는 띄우지 않는다.** 발생기와 같은 패턴이다.

```powershell
# 앞단 · 앱 · AI가 먼저 떠 있어야 한다. 이미지 pull · 기동이 끝나야 돌아온다(회차는 그 뒤에 시작한다)
powershell -ExecutionPolicy Bypass -File scripts\ops\start-obs.ps1

# Grafana 콘솔 (SSM 포트 포워딩, 로컬 http://localhost:13000). Prometheus 쿼리는 -RemotePort 9090
powershell -ExecutionPolicy Bypass -File scripts\ops\obs-ui.ps1

# 관측만 내린다. 시계열은 여기서 사라진다 — 남길 것은 먼저 옮긴다
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-obs.ps1
```

- **`start-obs.ps1`은 부팅 기록의 `deployStatus`가 `ok`일 때만 성공으로 끝난다.** 이미지 pull은 앞단 NAT을
  타고 앞단은 측정 경로에 있어서, 회차 중에 pull이 겹치지 않게 하려는 것이다. 기록이 안 올라오면 종료
  코드 1이다.
- **읽히는 대상이 줄어 있으면 경고가 뜬다**(`targetsUp` < `targetsTotal`). 앱이 obs보다 늦게 뜬 것이면
  정상이다. 회차를 시작하기 전에 콘솔의 `up` 패널로 확인한다.
- **스택 스크립트는 obs의 현재 상태를 그대로 넘긴다.** `start-stack.ps1` · `restart-stack.ps1`은 항상,
  `stop-stack.ps1`은 `-KeepEdge`일 때만 — 앞단까지 내리는 정지는 obs도 같이 내린다.
- **`-OnDemand`로 띄운 스택에는 start/stop-obs에도 `-OnDemand`를 준다.** 이유는 발생기와 같다(#145).
- **정책 JSON(`prometheus-grafana` 태그)을 `update-iam-policy.ps1`로 올려야 `obs-ui.ps1`이 열린다**(아래 "IAM 정책 갱신", #297).

---

## 인스턴스 측정 회차 — 임베딩 실측(#276) · AI 경로 상한(#335)

**회차는 스택 기동의 입력이다**(#339, ADR-033). `start-stack.ps1 -MeasureJob <작업>`으로 띄우면
앱 인스턴스가 배포를 마친 뒤 `measure/<작업>/assets/<작업>-agent.sh`를 root로 한 번 돌리고,
에이전트가 결과와 **자기 로그**를 `measure/<작업>/result/<label>/`로 주기적으로 올린다.
SSM 셸에 들어갈 일이 없다.

**작업마다 도는 인스턴스가 정해져 있다**(#341, `infra/terraform/ai.tf`의 `ai_measure_jobs`) —
`embedding-bench`는 Chroma 옆인 AI 인스턴스, `ai-capacity`는 **두 인스턴스 모두**다(#344) — 앱 쪽은
발생기 · 프로브, AI 쪽(`--role ai`)은 코퍼스 확인과 ai · chroma 컨테이너 CPU 표본이다. 결과는
`result/<label>/`(앱)과 `result/<label>/ai/`(AI)로 나뉘어 올라온다.

**arm 조건은 `-ArmKnobs`로 준다**(`app_arm_knobs` → SSM `.env`). 두 인스턴스가 같은 `.env`를 부팅 때
읽으므로 에이전트는 컨테이너를 재기동하지 않는다. 값은 `run-ai-capacity.ps1`이 기동 명령째 찍어 준다.

```powershell
# 1. 자산 업로드 (인스턴스가 꺼져 있어도 된다)
powershell -ExecutionPolicy Bypass -File scripts\ops\run-ai-capacity.ps1        # 또는 run-embedding-bench.ps1

# 2. 측정 작업과 함께 기동 — 이미 떠 있으면 인스턴스가 다시 만들어진다. -ArmKnobs 값은 1이 찍어 준다
powershell -ExecutionPolicy Bypass -File scripts\ops\start-stack.ps1 -MeasureJob ai-capacity -MeasureArgs "--label split" -ArmKnobs "LLM_PROVIDER=stub,..."

# 3. 결과 수신 -> _docs/reports/raw/<YYMMDD>-ai-capacity-<label>/
powershell -ExecutionPolicy Bypass -File scripts\ops\run-ai-capacity.ps1 -Fetch

# 4. 회차 종료 = stop-stack.ps1. 빠뜨리면 상시 과금이다
powershell -ExecutionPolicy Bypass -File scripts\ops\stop-stack.ps1
```

- **무엇을 돌렸는지는 두 곳에 남는다** — apply 인자(`app_measure_job` · `app_measure_job_args`)와
  부팅 기록(`boot/<인스턴스 ID>.json`의 `measureJob` · `measureStatus`). `measureStatus`가
  `started`가 아니면 에이전트가 안 돈 것이다(`skipped-deploy-*` · `fetch-failed` · `start-failed`).
- **`ssm:SendCommand`는 여전히 없다.** 명령을 밀어 넣는 통로를 여는 대신 부팅 입력을 하나
  늘렸다 — "인스턴스는 부팅 스크립트대로만 뜬다"(ADR-014)가 그대로다.
- **손으로 띄우는 경로는 남아 있지만 예외다.** 그때는 리다이렉트까지 `sudo sh -c '…'` 안에 둔다 —
  `sudo nohup bash … > /var/log/…`는 리다이렉트를 ssm-user가 열어 에이전트가 시작도 안 한다(#339).
- **임베딩 실측(#276)은 2시간이 넘는다. AI 경로 상한(#335)은 약 25분이다.** 마이크로 벤치 약 30분 + 1만 건 적재 60~80분이고, 인스턴스 시간으로
  **약 100~150원**이다. 에이전트가 30초마다 중간 결과를 S3로 올리므로 Spot 회수가 나도 거기까지는 남는다.
- 절차와 구간 구성은 [`scripts/measure/README.md`](../measure/README.md)에 있다.

---

## 상태 스냅샷·복원 (#149)

**인스턴스는 전부 Spot이고 Spot 회수는 종료(terminate)라 루트 볼륨이 함께 사라진다.**
재수집은 복구 수단이 될 수 없으므로(일 1,000콜 × 10,000건 = 10일) 상태를 S3 버킷에 남긴다.
근거는 [ADR-014](../../_docs/decisions/ADR-014-on-demand-state-persistence.md), 버킷 정의는
[`infra/terraform/s3-state.tf`](../../infra/terraform/s3-state.tf).

```powershell
# 올리기 — 수집 원본·정제본 + Chroma 벡터 인덱스
powershell -ExecutionPolicy Bypass -File scripts\ops\snapshot-state.ps1

# 내리기 — 버전이 맞는 벡터 스냅샷이 없으면 원본만 되살리고 건너뛴다
powershell -ExecutionPolicy Bypass -File scripts\ops\restore-state.ps1

# 원본만 다루기 (적재 전 · 인덱스를 일부러 다시 만들 때)
powershell -ExecutionPolicy Bypass -File scripts\ops\snapshot-state.ps1 -SkipVectors
```

**실행 위치는 로컬 Windows다.** 지금 보호해야 할 원본이 `data/raw/`에 쌓이고 있고(#99가 매일
돌린다) Chroma도 로컬 compose 볼륨(`compose_chroma-data`)에 있다.

**인스턴스 위의 복원은 별도로 있다** — `infra/terraform/app-user-data.sh.tftpl`이 부팅할 때
수집 원본을 `/opt/state/raw/`로 되살린다(#150). 벡터 인덱스는 아직 안 되살린다. 경로에 박힌
임베딩 모델·리비전의 원본이 `apps/ai/app/config.py`인데 인스턴스에는 저장소도 컨테이너도
없어서(#34 범위) 버전을 알 방법이 없기 때문이다. **모르는 채로 아무 스냅샷이나 되살리는 것이
버전 가드가 막으려던 바로 그 동작이다.**

| 대상 | S3 키 | 보존 |
| --- | --- | --- |
| TourAPI 수집 원본·정제본 | `source/tourapi/` | **필수.** 재수집 10일, `K-4` 증빙의 원천 |
| 문화정보 수집 원본 | `source/culture/` | 행사 1,044건이 `K-4`에 얹힌다 (ADR-017) |
| Chroma 벡터 인덱스 | `rag/<모델>@<리비전>/<chunkerVersion>/chroma.tar.gz` | 재생성 가능하지만 수십 분 |
| **PostgreSQL 회원 데이터** | — | **폐기 대상이다** (ADR-018). 재생성이 가입 요청 한 번이다 |

- **경로에 버전을 박는 것이 버전 가드다.** 임베딩 모델이나 리비전이 바뀌면 키가 달라져
  복원이 스냅샷을 못 찾고, 그때는 **되살리지 않고 원본에서 재생성한다**(적재 배치 #26).
  낡은 벡터를 조용히 되살리는 쪽이 지우는 쪽보다 위험하기 때문이다.
- 모델·리비전은 `apps/ai/app/config.py`에서 읽는다. 값을 스크립트에 복사해 두지 않는다.
  가상환경이 없으면 `-EmbeddingModel` · `-EmbeddingRevision`으로 직접 준다.
- `chunkerVersion`은 청킹 구현(#26)이 들어올 때까지 기본값 `v1`이다.
- **벡터를 묶는 동안 Chroma 컨테이너를 잠시 세운다.** 도는 중에 묶으면 SQLite와 HNSW의 시점이
  어긋난 스냅샷이 나오고, 그건 복원할 때까지 멀쩡해 보인다. 끝나면 다시 올린다.
- 업로드는 `aws s3 sync`에 `--delete`를 붙이지 않는다. 로컬이 빈 상태로 한 번 잘못 돌면
  버킷의 10일치가 같이 지워지기 때문이다. **스냅샷은 쌓는 방향으로만 동작한다.**
- 자동 스케줄은 여기 없다. 회수 시점 스냅샷은 아래 #151이 인스턴스 안에서 맡는다.

---

## Spot 회수 대응 (#151)

**Spot 회수는 사고가 아니라 정상 시나리오다.** 통지를 받고 종료까지 2분이고, 그 안에 루트
볼륨에만 있는 것을 S3로 옮기지 못하면 측정 회차가 통째로 무효가 된다
([ADR-014](../../_docs/decisions/ADR-014-on-demand-state-persistence.md)).

```powershell
# 회수당한 앱 인스턴스를 다시 띄우고 재기동 시간을 잰다
powershell -ExecutionPolicy Bypass -File scripts\ops\restart-stack.ps1

# 회수를 흉내 내서(terminate) 복구 경로 전체를 재 본다
powershell -ExecutionPolicy Bypass -File scripts\ops\restart-stack.ps1 -SimulateInterruption
```

**떠 있던 것은 인자 없이 그대로 유지된다**(#349). 스크립트가 `terraform show -json`으로 회수 직전
state를 읽어 발생기 · 브로커 · Spot 여부 · arm 노브(SSM `app_config`) · 측정 작업(AI · 앱 user_data)을
현재 값 그대로 넘긴다. 첫 줄 `현재 상태 유지: ...`가 그 값이다. 전에는 발생기와 노브 · 측정 작업을
안 넘겨서, 회차 중 회수를 복구하면 **발생기가 terminate되며 앞 arm 결과가 사라지고 앱이 기본 노브로
떴다.** `-WithBroker`는 이제 꺼져 있던 브로커를 새로 띄울 때만 쓴다.

**브로커 자체가 회수되면 그 회차는 무효다.** 재기동은 `start-stack.ps1 -WithBroker`이고
(빈 브로커에서 다시 시작하는 것이 정상 절차다), 중단 대응 절차는 #22가 소유한다.

| 단계 | 어디서 도나 | 무엇이 남나 |
| --- | --- | --- |
| 회수 감시 · 통지 시 스냅샷 | **인스턴스 안** — `spot-interruption-watch.sh` (systemd) | `interruptions/<인스턴스 ID>-<시각>.json` |
| 앞단 회수 기록 (#167) | **앞단 인스턴스 안** — 같은 스크립트, `--record-only` | 같은 경로, `"tier": "edge"` |
| 재기동 · 실측 | 로컬 — `restart-stack.ps1` | 콘솔 출력, `boot/<인스턴스 ID>.json` |

- **앞단 회수도 같은 곳에 남는다(#167).** 앞단은 상태가 없어 스냅샷도, 스스로 전원 내리기도
  하지 않고 기록 한 줄만 남긴다. 앱 기록과 섞이므로 **`tier`로 가른다**(`app` · `edge`). 앞단
  회수를 한 건이라도 보면 `ARCHITECTURE.md` 7절 "앞단 인스턴스가 단일 장애점이다"의 재판정 ①이다.

  ```powershell
  # 앞단 회수 기록만 — kind가 notice인 것이 실제 회수, drill은 부팅마다 생기는 점검 기록이다
  aws s3 ls s3://<상태 버킷>/interruptions/
  aws s3 cp s3://<상태 버킷>/interruptions/<키> -
  ```

  **`aws ec2 describe-spot-instance-requests`로 사후에 확인하는 방법은 믿지 않는다** — 요청이
  닫히고 4시간이 지나면 AWS가 지운다. 역할 권한은 `interruptions/*` 쓰기와 감시 스크립트 한 파일
  읽기뿐이다(`infra/terraform/iam.tf` `edge_instance`).
- **감시는 인스턴스 안에 둔다.** EventBridge·Lambda를 쓰지 않는다 — AWS 리소스가 늘고, 2분
  안에 할 일이 "내 디스크를 올리고 죽기"라 밖에서 도는 것보다 경로가 짧다.
- **부팅할 때마다 드릴이 한 번 돈다.** 이 인스턴스는 SSH도 SSM도 없어 나중에 손으로 확인할
  방법이 없고, 실제 회수를 기다려서 검증할 수도 없다. 드릴은 통지를 흉내 내 스냅샷·기록까지
  돌려 보고 전원만 안 내린다. 결과는 부팅 기록의 `spotWatch` · `spotDrill` 필드에 있다 —
  **`spotWatch`가 `active`가 아니면 그 인스턴스는 감시 없이 떠 있는 것이다.**
- **AWS FIS(Fault Injection)의 Spot 중단 시뮬레이션은 쓰지 않는다.** 실험 템플릿에 붙일 IAM
  역할이 필요한데 자격증명·권한 발급은 사람 몫이다(`AGENTS.md` 1절). 그래서 검증이 둘로
  갈린다 — **통지를 받은 뒤의 경로는 드릴이, 인스턴스가 사라진 뒤의 복구는
  `-SimulateInterruption`이 검증한다. IMDS가 실제로 200을 돌려주는 구간만 실측이 아니다.**
- `-SimulateInterruption`은 **AWS CLI로 인스턴스를 terminate 한다.** 다른 곳은 Terraform으로
  내리는데 여기만 다른 이유는, 회수가 곧 **Terraform이 모르는 채로 인스턴스가 사라지는 사건**
  이고 그 drift를 다음 `apply`가 복구하는 것까지가 재려는 경로이기 때문이다.

## 월별 비용 집계 (#152)

**`K-6`(온디맨드 대비 70% 절감)은 실제로 쓴 금액만으로 증명되지 않는다.** 같은 구성을
온디맨드로 24시간 돌렸다면 얼마였는지(반사실 기준선)가 같이 있어야 비율이 나오고, 그 기준선은
**그 달의 인스턴스 구성과 가동시간을 알아야** 만들어진다. 12월에 몰아서 복원할 수 없다.

```powershell
# 이번 달 (진행 중이면 잠정값으로 나온다)
powershell -ExecutionPolicy Bypass -File scripts\ops\collect-aws-cost.ps1

# 특정 달 — 청구가 확정된 다음 달 초에 다시 돌려 확정값으로 덮는다
powershell -ExecutionPolicy Bypass -File scripts\ops\collect-aws-cost.ps1 -Month 2026-09

# 파일에 쓰지 않고 화면으로만
powershell -ExecutionPolicy Bypass -File scripts\ops\collect-aws-cost.ps1 -Month 2026-09 -Print
```

산출물은 `_docs/reports/raw/aws-cost-<yyyy-MM>.md`이고, **12월 FinOps 비용 분석
보고서(#40)가 이 파일들을 재료로 쓴다.** 산식은
[ADR-024](../../_docs/decisions/ADR-024-cost-baseline-method.md)에 고정돼 있다.

- **집계는 크레딧 차감 전 gross다.** Cost Explorer는 기본적으로 크레딧을 음수 라인으로 섞어
  주므로 필터 없이 뽑으면 합계가 0에 가깝게 나온다. 그 숫자를 적으면 `K-5`·`K-6` 증빙이
  무의미해진다 ([ADR-003](../../_docs/decisions/ADR-003-on-demand-deployment.md) "비용 집계 규칙").
- **절감은 두 축으로 나눠 적힌다** — Spot 할인분과 가동시간 축소분. 합쳐 놓으면 ADR-003이
  상시 가동을 62.6%로 탈락시킨 근거가 리포트에서 사라진다.
- **온디맨드 단가는 스크립트의 `$OnDemandUsd` 상수다.** 이 계정엔 `pricing:GetProducts` 권한이
  없어서, 인증 없이 받을 수 있는 AWS 공개 가격 파일에서 읽어 박아 두었다
  ([ADR-037](../../_docs/decisions/ADR-037-on-demand-rate-constant-from-public-price-list.md)).
  예전에 쓰던 Spot 요청의 상한값은 AWS가 닫힌 요청을 지우면 사라져서 월초 확정 재실행에서
  기준선이 비었다(#395). 청구서에 `BoxUsage`(온디맨드 폴백)가 있으면 그 실효 단가와 상수를
  대조해 1% 넘게 어긋날 때 리포트에 경고를 적는다. 표에 없는 타입은 `미확인`으로 남는다.
- **월별 인스턴스 구성은 스크립트의 `$Lineup`에 사본으로 있다.** 원본은
  [`ARCHITECTURE.md` 7절](../../_docs/updatable/ARCHITECTURE.md)이고, 그 표를 고치는 PR에서
  스크립트도 같이 고친다.
- **리포트의 `손으로 적는 구간`은 재실행해도 보존된다.** 잔여 크레딧·프리티어처럼 API로 못
  읽는 값이 거기 들어가는데, 확정값을 덮을 때 같이 날아가면 매달 다시 조사하게 된다.
- **Cost Explorer API는 요청당 $0.01이다.** 한 번 돌면 3~5콜이라 60~70원이고 **월 1~2회가
  전제**다. 감시 용도로 반복 실행하지 않는다.

---

## 일일 데이터 파이프라인 스케줄 (#99 · #267 · #136)

**수집부터 적재까지를 사람의 기억에 걸지 않는다.** 매일 00:05에 다섯 단계가 순서대로 돈다 —
관광지 상세 수집(#54) -> 행사 스냅샷 재수집(#56) -> 정제(#55) -> 청킹(#135) -> 적재(#136).
EC2 cron을 쓰지 않는 이유는 이슈 #99 본문·[ADR-003](../../_docs/decisions/ADR-003-on-demand-deployment.md) 참고.

| 단계 | 배치 | 왜 매일인가 |
| --- | --- | --- |
| 1. 관광지 상세 수집 | `batch.collect_tour_detail --max-calls 1000` | 개발계정 하루 1,000콜 한도라 21,103건을 약 21일에 걸쳐 이어받는다 (#54) |
| 2. 행사 스냅샷 재수집 | `batch.collect_culture --max-calls 5` | **전량 2콜**이라 통째로 다시 받는다. 주기 근거는 비용이 아니라 `fetchedAt`의 허용 낡음이다 (#267) |
| 3. 정제 | `batch.refine` | 1·2의 결과가 매일 바뀌므로 정제본도 매일 다시 쓴다 (#55) |
| 4. 청킹 | `batch.chunk` | 정제본이 매일 바뀌므로 청크도 매일 다시 만든다 (#135) |
| 5. 적재 | `batch.ingest` | **정제본만 새로 써 봐야 검색 대상은 안 바뀐다.** `rag_documents`에 들어가야 추천에 나온다 (#136). **무언가 바뀌었으면 끝에서 캐시 Redis 세 노드(6379~6381)와 `semantic_cache`를 비운다** — 못 비우면 `적재(1)` 실패다 (#144) |

```powershell
# 등록 — 매일 00:05, PC가 꺼져 있어 놓쳤으면 다음 기동 때 그날 몫을 실행한다
powershell -ExecutionPolicy Bypass -File scripts\ops\register-daily-data-schedule.ps1

# 해제
powershell -ExecutionPolicy Bypass -File scripts\ops\unregister-daily-data-schedule.ps1

# 상세 수집 진행 상황을 한 번에 보기 (checkpoint.json·quota.json 요약)
powershell -ExecutionPolicy Bypass -File scripts\ops\show-tour-detail-progress.ps1
```

- `run-daily-data-pipeline.ps1` — 작업 스케줄러가 매일 호출하는 실행 래퍼. 등록 없이 동작만
  확인하고 싶으면 이 파일을 직접 실행해도 된다.
- 실행 로그: `logs/daily-pipeline/YYYY-MM-DD.log` (단계별 시작·종료 코드와 각 배치의 출력, 커밋 안 됨)
- 등록된 작업 이름: `CBNU-DailyDataPipeline` — `Get-ScheduledTaskInfo -TaskName CBNU-DailyDataPipeline`으로
  마지막 실행 시각(`LastRunTime`)과 결과(`LastTaskResult`)를 본다

**수집이 실패해도 정제는 돈다.** 한도 소진은 계약상 정상 종료이고
([`culture-collection.md` 4절](../../_docs/updatable/contracts/culture-collection.md)), 그날 못
받았다고 어제까지 받은 것을 정제하지 않을 이유가 없다. 단계들은 서로를 막지 않고, 하나라도
실패하면 회차 전체가 종료 코드 1로 끝난다. 앞 단계가 실패하면 뒤 단계는 어제 산출물을 그대로
쓰는데, 그게 안 도는 것보다 낫고 낡았다는 사실은 실패 줄이 남긴다.

**적재만 외부 컨테이너를 요구한다.** Chroma(`localhost:8001`)에 닿지 못하면 배치를 아예
부르지 않고 **건너뛰되 실패로 센다** — 조용히 넘기면 며칠째 낡은 인덱스로 추천이 나가고
아무도 모른다. 로그에서 `!! 적재 건너뜀`을 찾으면 된다. 원인을 고친 뒤
`Start-ScheduledTask CBNU-DailyDataPipeline`으로 다시 돌리면 그날 몫이 들어간다 — 스크립트를
직접 실행해도 들어가지만, 그러면 스케줄러의 `LastTaskResult`(= `hq jobs`)에는 실패가 남는다.

**그 컨테이너는 스크립트가 띄우고 내린다**(#403). 사람이 Docker를 켜 두기를 기대하지 않는다 —
09-28 재부팅 뒤 Docker Desktop이 안 떠서 적재가 6일 연속 건너뛰어졌다. 적재 직전에:

1. Docker 엔진이 안 받으면 `docker desktop start`로 띄우고 응답할 때까지 기다린다(최대 5분)
2. 로컬 compose에서 **`chroma`, `redis-0~2`만** 안 떠 있는 것을 `up -d --wait`로 띄운다
   (ai · api · postgres는 적재가 안 쓰므로 띄우지 않는다)
3. 적재가 끝나면(실패·예외여도) **이 회차가 띄운 것만** `compose stop` → `docker desktop stop`
   순으로 내린다. 이미 떠 있던 Docker·서비스는 사람이 쓰던 중일 수 있어 그대로 둔다
4. 단, **Docker Desktop을 이 회차가 켰다면 이 프로젝트 compose 전체를 stop한 뒤 끈다.** 켜는 순간
   `restart: unless-stopped`인 서비스가 마지막 상태대로 전부(ai · api · postgres까지) 되살아나는데,
   엔진만 끄면 그 상태가 기억돼 매일 무거운 스택이 같이 뜬다. 그 결과 **사람이 Docker를 켜도
   이 프로젝트 컨테이너는 안 뜬 상태**이고, 쓰려면 compose `up`을 다시 한다

로그의 `[도커]` 줄이 무엇을 띄우고 내렸는지 남긴다. 작업이 "사용자가 로그온했을 때만 실행"
(Interactive)으로 등록돼 있어야 Docker Desktop을 띄울 수 있다 — 등록 스크립트의 기본값이 그렇다.

**배치 python은 UTF-8 표준출력으로 돈다**(#366). 스크립트가 `PYTHONIOENCODING=utf-8`과
`[Console]::OutputEncoding`(UTF-8)을 **함께** 건다. 안 걸면 python이 파이프에 cp949로 쓰다가
`—` 같은 글자에서 `UnicodeEncodeError`로 죽고(09-18 ~ 09-25 적재가 매일 이렇게 실패했다),
앞의 것만 걸면 안 죽는 대신 PowerShell이 받은 바이트를 cp949로 읽어 로그의 한글이 전부 깨진다.
배치를 손으로 부를 때도 같은 조건이면 `PYTHONIOENCODING=utf-8`을 붙인다(`scripts/measure/README.md`와 같다).

**`K-4` 판정은 로그 표면에 올라온다.** 자동화가 붙으면서 사람이 정제 결과를 눈으로 보던 자리가
없어졌는데, 미달이 안 보이면 자동화가 낡은 정제본을 매일 덮어 두기만 한다. 로그에서 `!!`로
시작하는 줄을 찾으면 된다.

```
2026-09-17 21:09:33 [정제] K-4 total=11633 threshold=10000 satisfied=True snapshot=snapshot-2026-09-17.json 기준일=2026-09-17
```

- 판정을 `stats.json`이 아니라 **방금 돈 정제의 출력**에서 읽는다. 정제가 트레이스백으로 죽으면
  `stats.json`은 이전 회차 그대로 남아 있어서, 그걸 읽으면 실패한 회차 로그에 `satisfied=True`가
  찍힌다 — 조용한 실패보다 나쁜 틀린 안심이다. 그 경우엔 `!! 정제가 요약을 내지 못했다`가 뜬다.
- **작업 이름이 #99의 `CBNU-TourDetailCollect`에서 바뀌었다**(#267). 스케줄이 하는 일이 셋으로
  늘었기 때문이다. register 스크립트가 등록 전에 옛 이름을 먼저 지운다 — 남겨 두면 없는 파일을
  가리킨 채 매일 조용히 실패한다. #99 시절 로그는 `logs/tour-detail/`에 그대로 있다.

---

## IAM 정책 갱신 (#297)

**`infra/iam/terraform-agent-policy.json`을 고쳤으면 이걸 돌려야 효력이 생긴다.** 콘솔에 있는
것이 진짜고 저장소 JSON은 사본이다 — 사본만 고치고 끝내면 "머지는 됐는데 그 기능만
`AccessDeniedException`"인 구간이 생기고, 그 구간은 권한 문제로 안 보인다.

```powershell
# 무엇이 바뀌는지만 본다 (추가·삭제되는 Sid를 찍는다)
powershell -ExecutionPolicy Bypass -File scripts\ops\update-iam-policy.ps1 -WhatIfOnly

# 올린다. 같은 내용이면 올리지 않고 끝난다
powershell -ExecutionPolicy Bypass -File scripts\ops\update-iam-policy.ps1
```

- **최초 1회는 사람이 콘솔에서 붙여넣어야 한다.** 이 스크립트를 인가하는
  `IamSelfPolicyUpdate` Statement 자체가 콘솔에 올라가 있어야 돌기 때문이다.
  절차는 [`infra/iam/README.md`](../../infra/iam/README.md)의 "정책 갱신 절차".
- **이 스크립트가 도는 것 자체가 권한 상승 경로다.** 자기 정책을 다시 쓸 수 있는 키는 사실상
  관리자와 같고, IAM에는 정책 본문을 제한하는 조건 키가 없다. 받아들인 근거는 같은 문서의
  "남은 위험" 절에 있다. 그래서 **올리기 전에 바뀌는 Sid를 먼저 찍는다.**
- **원복은 콘솔에서 한다.** `iam:SetDefaultPolicyVersion`을 일부러 안 받았다 — 되돌리는 일은
  "방금 올린 것이 잘못됐다"를 사람이 판단한 뒤의 행동이다.
- **버전은 5개가 상한이다.** 꽉 찼을 때만 가장 오래된 비기본 버전을 지운다. 매번 지우면
  되돌릴 자리가 직전 하나로 줄어든다.

---

`state-common.ps1`은 위 스크립트들이 dot-source하는 값 해석기다. 단독 실행 대상이 아니다.

> **스크립트 파일은 BOM 있는 UTF-8로 저장한다.** `powershell -File`(Windows PowerShell 5.1)이
> BOM 없는 UTF-8을 ANSI로 읽어 한글 주석이 깨지고 파서가 죽는다.

## 사용자 대기0초·고정 요청률 진단 (#485)

`#474`·`#475`는 Vegeta12.13.0을 별도 Agent에서 실행한다. 기존 KPI용 nGrinder의3초는 유지한다.

```powershell
. apps/ai/.venv/Scripts/Activate.ps1
python scripts/measure/arrival_assets.py
# 예비 선정 결과는 300건/초다. 실제 실행 전 최신 비용을 확인한다.
# 본회차는 고정된 manifest와 필수2b 환경으로 아래 실행기를 사용한다.
$env:TF_VAR_availability_zone = 'ap-northeast-2b'
powershell -ExecutionPolicy Bypass -File scripts/ops/run-arrival-round.ps1 -Manifest _docs/reports/raw/261113-zero-manifest-m8.json -Impl blocking -Threads 100 -DryRun
```

새 manifest의 `profile.engine=vegeta-fixed-arrival-v1`, `thinkMs=0`이어야 한다.
`run-queue-round.ps1`은 이 manifest를 거부한다. 기존3초 경로를0초 프로파일로 가장해 실행하지 않는다.

실제 고정 유입 Agent는 `start-loadgen.ps1 -ArrivalRunner`로 기동한다. 별도 권한이나 키를 만들지 않는다.
`arrival_runner_enabled`는 실제 Agent 태그에서 읽어 대상 arm 변경·관측target apply 동안 보존한다.
`start-stack`과 `stop-stack -KeepEdge`도 이 값을 유지한다. 기본 KPI 경로에서는 새 서비스가 켜지지 않는다.

발생기는S3의 유한 job 입력만 실행하며 `rate=0`, `duration=0`, 해시 불일치, 같은jobId 재실행을 거부한다.
원본은 완료 후 파일별 SHA를 확인하고, 실제 시작률99%·예정 시각 지연250ms·전수 시퀀스로 입력을 검증한다.
새 진단의 목표 서버 오류는 측정값이고, 발생기·수집기·메모리·OOM 등은 중단 사유다. 상세는load-test14절이다.

고정 요청률을 선택하려면 `arrival_round.py pilot`, 본회차는 `arrival_round.py run`을 사용한다.
실제 본회차 실행기는 부하 전후 원본, manifest, 호스트, Prometheus 시계열을 수신한 뒤 스택을 종료한다.
독립 종료 장치 `stack-deadline.ps1`도 실행한다. 종료 명령은 네트워크가 필요하므로 연결을 끊기 전에
IaC 종료와 실행 중 EC2가 없는지 확인한다.0초 적용은 AI 지연0초나 무제한 요청률을 뜻하지 않는다.

## 공개 저장소 내용물 만들기 (#19)

12월 제출용 공개 저장소(https://github.com/person3113/cbnu-frontier-rag-finops)에 올릴 것만 골라 로컬 저장소를 만든다. 공개 범위는
[`CONVENTIONS.md`](../../_docs/updatable/CONVENTIONS.md) 7절 표다.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\ops\export-public.ps1            # %TEMP%\frontier-public
powershell -ExecutionPolicy Bypass -File scripts\ops\export-public.ps1 -OutDir D:\pub
# 이미 공개한 뒤 갱신 — 공개 저장소 위에 새 커밋 하나를 쌓는다
powershell -ExecutionPolicy Bypass -File scripts\ops\export-public.ps1 -UpdateFrom https://github.com/person3113/cbnu-frontier-rag-finops.git
git -C "$env:TEMP\frontier-public" push origin main
```

- **커밋된 내용(HEAD)만** 나간다. 미커밋 리포트가 있으면 먼저 커밋한다.
- private 히스토리는 가져가지 않는다. 활동 증빙 히스토리는 이 private 저장소에 남는다.
- 처음에는 커밋 하나짜리 새 저장소, `-UpdateFrom`을 주면 공개 저장소를 clone해 `.git`만 가져와 내용물을 갈아끼우고
  새 커밋을 쌓는다. force push가 필요 없고, private에서 지운 파일은 공개본에서도 지워진다. 바뀐 게 없으면 커밋하지 않는다.
- AWS 계정 ID를 `000000000000`으로 가린다(지금 자격증명으로 조회, `-AccountId`로 직접 줄 수도 있다).
  가린 뒤 하나라도 남으면 멈춘다.
- README는 내부 문서를 가리키는 루트 README 대신 [`public-README.md`](public-README.md)로 바꿔 넣는다.
- 끝에 gitleaks로 파일과 커밋을 다시 본다. 탐지되면 멈춘다.
- **push는 하지 않는다.** 결과를 확인한 뒤 처음이면 `gh repo create <이름> --public --source <폴더> --push`,
  갱신이면 `git -C <폴더> push origin main`으로 올린다.
