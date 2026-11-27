#!/bin/bash
#
# 이 스크립트는 브로커 인스턴스 안에서 Kafka 스냅샷 요청을 기다리다가, 요청이 오면 브로커의 CLI
# 출력을 모아 S3 상태 버킷에 올린다(#286).
#
# 상위(호출자): systemd 유닛 `kafka-snapshot-agent.service`
#               (infra/terraform/broker-user-data.sh.tftpl이 부팅 때 깔고 켠다)
# 하위(협력 모듈): kafka 컨테이너의 `kafka-topics.sh` · `kafka-consumer-groups.sh`(`docker exec`) ·
#                  AWS CLI v2(`s3 cp` · `s3 ls`) · 상태 버킷
# 워크플로우 단계: scripts/measure/round_snapshot.py가 요청을 올린다 -> [여기서 CLI 출력을 모은다] ->
#                  결과를 S3에 올린다 -> 같은 스크립트가 받아 파싱·가드 판정 후 `_docs/reports/raw/`에 저장
#
# BUSINESS: **브로커 인스턴스에는 SSH도 SSM 셸도 `ssm:SendCommand`도 없다**(ADR-028 · ADR-033).
#           Kafka CLI는 브로커 컨테이너 안에만 있고 앱 인스턴스에는 없다 — 앱 인스턴스에 Kafka 이미지를
#           따로 받으면 그 인스턴스의 메모리 예산(`ARCHITECTURE.md` 7절) 밖이다. 그래서 앱 인스턴스의
#           `round-snapshot-agent.sh`와 **같은 규약**(S3 요청 마커 -> 결과 -> nonce)으로 수집을 이 인스턴스
#           안에 둔다. 요청 접두사는 `kafka-request/` · `kafka-result/`로 따로 둔다 — 앱 에이전트가 같은
#           접두사를 폴링하는 날 서로의 요청을 처리해 결과를 덮어쓰기 때문이다.
#
# BUSINESS: **이 에이전트는 요청이 올 때만 일한다 — 부하 중에 스스로 돌지 않는다.** CLI 한 번이 JVM 하나를
#           띄우므로, 주기 조회를 붙이면 측정 대상 위에 관측 비용을 얹는다(`queue.md` 7절의 "컨슈머 랙을
#           Admin API로 계산하지 않는다"와 같은 이유). 스냅샷은 부하 전·후 두 번뿐이고 둘 다 부하가 없는
#           구간이다.
#
# BUSINESS: **`docker exec`의 CLI 힙을 따로 제한한다.** 컨테이너 환경에 `KAFKA_HEAP_OPTS=-Xms1g -Xmx1g`가
#           있어 CLI 스크립트가 그 값을 물려받고, 컨테이너 상한(1.5 GiB)에서 브로커 힙 1 GiB 위에 1 GiB를
#           더 잡으면 **브로커가 OOM으로 죽는다.** 브로커가 죽으면 그 점은 버린다(`load-test.md` 6절).
#
# NOTE: `set -e`를 쓰지 않는다. round-snapshot-agent.sh와 같은 이유다 — CLI 하나가 실패해도 실패를
#       결과 파일에 적어 올려야, 밖에서 "왜 스냅샷이 비었는지"를 볼 수 있다.
set -uo pipefail

BUCKET="${STATE_BUCKET:-}"
REGION="${AWS_REGION:-ap-northeast-2}"
POLL_INTERVAL="${POLL_INTERVAL:-5}"

# compose 서비스 이름으로 브로커 컨테이너를 찾는다. 컨테이너 이름은 프로젝트 이름이 붙은 형태라
# 배치가 바뀌면 달라지지만, 서비스 라벨(`com.docker.compose.service`)은 `kafka`로 고정이다.
# `kafka-init`은 서비스 이름이 달라 걸리지 않는다.
KAFKA_SERVICE="${KAFKA_SERVICE:-kafka}"
# 컨테이너 안에서 붙는 PLAINTEXT 리스너. 컨테이너 밖 주소(EXTERNAL)는 쓰지 않는다 — 인스턴스 안이다.
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
CLI_DIR="${KAFKA_CLI_DIR:-/opt/kafka/bin}"
CLI_HEAP="${KAFKA_CLI_HEAP:--Xms32m -Xmx128m}"
# CLI 하나의 상한. 리밸런스 중이면 `--describe`가 오래 걸리거나 멈춘다.
CLI_TIMEOUT="${KAFKA_CLI_TIMEOUT:-30}"

REQUEST_PREFIX="snapshots/kafka-request"
RESULT_PREFIX="snapshots/kafka-result"

WORK_DIR="${WORK_DIR:-/var/lib/kafka-snapshot}"
ONCE=0

usage() {
  cat <<'USAGE'
사용법: kafka-snapshot-agent.sh [--once]

  (인자 없음)  요청 접두사를 폴링하며 처리하지 않은 요청을 스냅샷한다.
  --once       한 바퀴만 돌고 끝낸다. 부팅 때 경로가 도는지 확인하는 데 쓴다.

환경변수: STATE_BUCKET(필수) · AWS_REGION · POLL_INTERVAL · KAFKA_SERVICE · KAFKA_BOOTSTRAP ·
          KAFKA_CLI_DIR · KAFKA_CLI_HEAP · KAFKA_CLI_TIMEOUT · WORK_DIR
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --once) ONCE=1 ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "모르는 인자: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if [ -z "$BUCKET" ]; then
  echo "STATE_BUCKET 이 필요하다." >&2
  exit 2
fi

mkdir -p "$WORK_DIR"

TOKEN=$(curl -s -X PUT "http://169.254.169.254/latest/api/token" \
  -H "X-aws-ec2-metadata-token-ttl-seconds: 300" 2>/dev/null)
IID=$(curl -s -H "X-aws-ec2-metadata-token: $TOKEN" \
  "http://169.254.169.254/latest/meta-data/instance-id" 2>/dev/null)
IID="${IID:-unknown}"

# JSON 한 줄에서 키 하나를 꺼낸다. round-snapshot-agent.sh와 같은 sed다 — 값에 `,`가 들어가면 잘리므로
# 요청의 `groups`는 쉼표가 아니라 **공백**으로 잇는다.
json_field() {
  sed -n "s/.*\"$2\"[[:space:]]*:[[:space:]]*\"\{0,1\}\([^\",}]*\)\"\{0,1\}.*/\1/p" <<<"$1" | head -1
}

result_nonce() {
  local body
  body=$(aws s3 cp "s3://$BUCKET/$RESULT_PREFIX/$1.json" - --region "$REGION" 2>/dev/null)
  [ -z "$body" ] && return 0
  json_field "$body" "nonce"
}

broker_container() {
  docker ps --filter "label=com.docker.compose.service=$KAFKA_SERVICE" --format '{{.ID}}' 2>/dev/null | head -1
}

# 브로커 컨테이너 안에서 CLI 하나를 돌린다. 표준출력과 표준오류를 같이 낸다 — "그룹이 없다" ·
# "멤버가 없다" 같은 판정 사유가 표준오류로 나오고, 그 문구가 가드 판정의 입력이다.
kafka_cli() {
  local cid="$1" script="$2"
  shift 2
  timeout "$CLI_TIMEOUT" docker exec -e KAFKA_HEAP_OPTS="$CLI_HEAP" "$cid" \
    "$CLI_DIR/$script" --bootstrap-server "$BOOTSTRAP" "$@" 2>&1
}

# 한 구간을 `===== <라벨> =====` 머리로 구분해 한 파일에 쌓는다. 파일 하나로 올려 업로드가 한 번이고,
# 받는 쪽(round_snapshot.py)이 같은 머리로 나눈다.
#
# NOTE: 반환값은 **CLI의 종료 코드**다. 묶음의 마지막 명령(`echo`)의 코드를 돌려주면 CLI가 실패해도
#       항상 0이라 호출자의 `failed` 기록이 영원히 비어 있다.
section() {
  local out="$1" label="$2" rc
  shift 2
  {
    echo "===== $label ====="
    "$@"
    rc=$?
    echo
  } >>"$out"
  return "$rc"
}

take_snapshot() {
  local stem="$1" nonce="$2" groups="$3"
  local out="$WORK_DIR/$stem.txt"
  local status="ok" failed="" cid group

  : >"$out"
  cid=$(broker_container)
  if [ -z "$cid" ]; then
    status="failed"
    failed="no-broker-container"
  else
    section "$out" "topics-list" kafka_cli "$cid" kafka-topics.sh --list || failed="topics-list"
    section "$out" "topics-describe" kafka_cli "$cid" kafka-topics.sh --describe || failed="${failed:+$failed,}topics-describe"

    for group in $groups; do
      # 오프셋(lag) · 멤버와 배정 · 상태가 CLI 세 번이다. 한 번으로 합칠 수 없다 — 옵션마다 출력 표가 다르다.
      section "$out" "group:$group:offsets" kafka_cli "$cid" kafka-consumer-groups.sh --describe --group "$group" \
        || failed="${failed:+$failed,}$group:offsets"
      section "$out" "group:$group:members" kafka_cli "$cid" kafka-consumer-groups.sh --describe --group "$group" --members --verbose \
        || failed="${failed:+$failed,}$group:members"
      section "$out" "group:$group:state" kafka_cli "$cid" kafka-consumer-groups.sh --describe --group "$group" --state \
        || failed="${failed:+$failed,}$group:state"
    done
    [ -n "$failed" ] && status="partial"
  fi

  aws s3 cp "$out" "s3://$BUCKET/$RESULT_PREFIX/$stem.txt" \
    --region "$REGION" --only-show-errors

  # **결과 JSON을 마지막에 올린다.** 이 파일이 완료 신호다(round-snapshot-agent.sh와 같다).
  cat >"$WORK_DIR/$stem.json" <<JSON
{
  "stem": "$stem",
  "nonce": "$nonce",
  "status": "$status",
  "failed": "$failed",
  "instanceId": "$IID",
  "capturedAt": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
JSON
  aws s3 cp "$WORK_DIR/$stem.json" "s3://$BUCKET/$RESULT_PREFIX/$stem.json" \
    --region "$REGION" --only-show-errors

  echo "Kafka 스냅샷 완료: $stem (status=$status nonce=$nonce)"
}

process_once() {
  local keys key stem body nonce groups done_nonce

  keys=$(aws s3 ls "s3://$BUCKET/$REQUEST_PREFIX/" --region "$REGION" 2>/dev/null \
    | awk '{print $4}' | grep '\.json$')
  [ -z "$keys" ] && return 0

  for key in $keys; do
    stem="${key%.json}"
    body=$(aws s3 cp "s3://$BUCKET/$REQUEST_PREFIX/$key" - --region "$REGION" 2>/dev/null)
    [ -z "$body" ] && continue
    nonce=$(json_field "$body" "nonce")
    [ -z "$nonce" ] && continue

    # 처리 여부는 결과 쪽 nonce로 판정한다. 인스턴스 역할에 DeleteObject가 없어 요청 파일이 남는다.
    done_nonce=$(result_nonce "$stem")
    if [ "$done_nonce" = "$nonce" ]; then
      continue
    fi

    groups=$(json_field "$body" "groups")
    take_snapshot "$stem" "$nonce" "$groups"
  done
}

if [ "$ONCE" -eq 1 ]; then
  process_once
  echo "agent-status=once-done"
  exit 0
fi

while true; do
  process_once
  sleep "$POLL_INTERVAL"
done
