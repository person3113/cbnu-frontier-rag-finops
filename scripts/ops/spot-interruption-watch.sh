#!/bin/bash
#
# 이 스크립트는 인스턴스 안에서 Spot 회수 통지를 감시하다가, 통지가 오면 상태를 S3로 올리고
# 스스로 내려간다(#151).
#
# 상위(호출자): systemd 유닛 `spot-interruption-watch.service`
#               (infra/terraform/app-user-data.sh.tftpl이 부팅 때 깔고 켠다.
#                앞단은 edge-user-data.sh.tftpl이 `--record-only`로 켠다 — #167)
# 하위(협력 모듈): IMDSv2(`spot/instance-action`), AWS CLI v2(`s3 sync` · `s3 cp`), 상태 버킷
# 워크플로우 단계: 기동·복원 -> [회수 감시] -> 통지 -> 스냅샷 -> 정상 종료 -> restart-stack.ps1
#
# BUSINESS: **Spot 회수는 사고가 아니라 정상 시나리오다**(ADR-014). 통지를 받고 종료까지 2분,
#           그 안에 루트 볼륨에만 있는 것을 S3로 옮기지 못하면 그 회차 측정이 통째로 무효가 된다.
#           그래서 감시는 밖(EventBridge·Lambda)이 아니라 인스턴스 안에 있다 —
#           2분 안에 해야 할 일이 "내 디스크를 올리고 죽기"라 밖에서 도는 것보다 경로가 짧고,
#           새 AWS 리소스가 하나도 늘지 않는다.
#
# NOTE: `set -e`를 쓰지 않는다. app-user-data.sh.tftpl과 같은 이유다 — 스냅샷이 일부 실패해도
#       회수 기록까지는 남겨야 밖에서 "왜 실패했는지"를 볼 수 있다. 통지 후 2분 안에 중간에
#       죽으면 기록이 아예 안 남아 원인이 인스턴스와 함께 사라진다.
set -uo pipefail

BUCKET="${STATE_BUCKET:-}"
REGION="${AWS_REGION:-ap-northeast-2}"
STATE_DIR="${STATE_DIR:-/opt/state}"
POLL_INTERVAL="${POLL_INTERVAL:-5}"
# 회수 기록의 `tier`. 앞단과 앱의 기록이 같은 `interruptions/`에 쌓이므로, 인스턴스 ID만으로는
# 어느 쪽이 회수됐는지 셀 수 없다(앞단에는 대조할 `boot/` 기록이 없다).
INSTANCE_TIER="${INSTANCE_TIER:-app}"

IMDS="http://169.254.169.254"
DRILL=0
RECORD_ONLY=0

usage() {
  cat <<'USAGE'
사용법: spot-interruption-watch.sh [--drill] [--record-only]

  (인자 없음)    IMDS를 폴링하며 회수 통지를 기다린다. 통지가 오면 스냅샷 후 전원을 내린다.
  --drill        통지를 흉내 내 경로를 한 번만 돌고 끝낸다. 전원을 내리지 않는다.
  --record-only  스냅샷도 전원 내리기도 하지 않고 회수 기록만 남긴다. 상태가 없는 앞단용(#167).

환경변수: STATE_BUCKET(필수) · AWS_REGION · STATE_DIR · POLL_INTERVAL · INSTANCE_TIER
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --drill) DRILL=1 ;;
    --record-only) RECORD_ONLY=1 ;;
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
  echo "STATE_BUCKET이 비어 있다. 어디로 스냅샷할지 알 수 없으므로 시작하지 않는다." >&2
  exit 2
fi

log() { echo "[spot-watch] $(date -u +%Y-%m-%dT%H:%M:%SZ) $*"; }

get_token() {
  curl -s -X PUT "$IMDS/latest/api/token" \
    -H "X-aws-ec2-metadata-token-ttl-seconds: 300" --max-time 5
}

# ---- 스냅샷 ----
#
# BUSINESS: `--delete`를 붙이지 않는다. 복원이 절반만 된 인스턴스가 회수당하면, 지우는 sync는
#           버킷의 10일치를 로컬의 빈 상태에 맞춰 버린다. **스냅샷은 쌓는 방향으로만 동작한다**
#           — snapshot-state.ps1 · app-user-data.sh.tftpl과 같은 규약이고, 역할에 DeleteObject를
#           주지 않은 것(iam.tf)이 그 규약의 두 번째 자물쇠다.
#
# NOTE: 아래 쌍은 app-user-data.sh.tftpl의 복원 루프와 같은 목록이다. 한쪽만 고치면 올린 곳과
#       되살리는 곳이 어긋나므로 함께 고친다. (9월엔 이 인스턴스에 쓰기 주체가 없어 사실상
#       복원한 것을 그대로 되올리지만, 애플리케이션이 올라가는 10월(#34)부터 실제 증분이 생긴다.)
snapshot_state() {
  local status="ok" pair key dest

  for pair in "tourapi:tour" "culture:culture"; do
    key="${pair%%:*}"
    dest="${pair##*:}"
    if [ ! -d "$STATE_DIR/raw/$dest" ]; then
      continue
    fi
    if ! aws s3 sync "$STATE_DIR/raw/$dest" "s3://$BUCKET/source/$key/" \
      --region "$REGION" --only-show-errors; then
      status="failed-$key"
    fi
  done

  echo "$status"
}

# ---- 회수 기록 ----
#
# 키에 인스턴스 ID와 시각을 넣어 쌓는다. 덮어쓰지 않는 이유는 **이 파일들이 회수 빈도의
# 관측 데이터이기 때문이다** — ARCHITECTURE.md 7절이 "앞단을 온디맨드로 올릴지"를 실제 빈도로
# 판정하겠다고 남겨 뒀고, 그 판정의 재료가 여기 쌓인다.
write_record() {
  local iid="$1" action="$2" notice_time="$3" snapshot_status="$4" elapsed="$5" kind="$6"

  cat >/tmp/spot-interruption.json <<JSON
{
  "instanceId": "$iid",
  "tier": "$INSTANCE_TIER",
  "kind": "$kind",
  "action": "$action",
  "noticeTime": "$notice_time",
  "snapshotStatus": "$snapshot_status",
  "snapshotSeconds": $elapsed,
  "recordedAt": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
JSON

  aws s3 cp /tmp/spot-interruption.json \
    "s3://$BUCKET/interruptions/$iid-$(date -u +%Y%m%dT%H%M%SZ).json" \
    --region "$REGION" --only-show-errors
}

# ---- 통지 이후의 경로 ----
#
# 여기서부터 남은 시간이 2분이다. 순서가 곧 우선순위다 — 잃으면 못 되찾는 것(수집 원본)이 먼저,
# 관측 기록이 다음, 전원 내리기가 마지막이다.
handle_notice() {
  local iid="$1" action="$2" notice_time="$3" kind="$4"
  local started snapshot_status elapsed

  log "회수 통지: action=$action time=$notice_time (kind=$kind)"

  started=$(date +%s)
  if [ "$RECORD_ONLY" -eq 1 ]; then
    snapshot_status="skipped"
  else
    snapshot_status=$(snapshot_state)
  fi
  elapsed=$(($(date +%s) - started))
  log "스냅샷 $snapshot_status (${elapsed}초)"

  write_record "$iid" "$action" "$notice_time" "$snapshot_status" "$elapsed" "$kind"
  echo "drill-elapsed=$elapsed drill-status=$snapshot_status"

  if [ "$DRILL" -eq 1 ]; then
    log "드릴이므로 전원을 내리지 않는다."
    return 0
  fi

  # BUSINESS: **앞단은 스스로 내려가지 않는다**(#167). 올릴 상태가 없으니 먼저 내려갈 이유가 없고,
  #           앞단이 내려가는 순간 진입점과 Private 아웃바운드가 같이 끊긴다 — 남은 2분을
  #           앞당겨 버리면 그동안 처리될 수 있던 요청까지 잃는다.
  if [ "$RECORD_ONLY" -eq 1 ]; then
    log "기록 전용이므로 전원을 내리지 않는다. 종료는 AWS가 한다."
    return 0
  fi

  # 애플리케이션 레벨 graceful shutdown은 여기 없다. 9월엔 이 인스턴스에 올라간 컨테이너가
  # 없고(#34 이후), 회수 통지 후에는 어차피 AWS가 2분 뒤 강제로 종료한다.
  log "정상 종료한다."
  shutdown -h now
}

# ---- 진입점 ----

TOKEN=$(get_token)
IID=$(curl -s -H "X-aws-ec2-metadata-token: $TOKEN" --max-time 5 \
  "$IMDS/latest/meta-data/instance-id")
IID="${IID:-unknown}"

if [ "$DRILL" -eq 1 ]; then
  # BUSINESS: **회수를 기다려서 검증할 수 없다.** AWS FIS의 Spot 중단 시뮬레이션은 별도 IAM
  #           역할이 필요해 에이전트 권한 밖이고(AGENTS.md 1절), 이 인스턴스에는 SSH도 SSM도
  #           없어 나중에 손으로 돌려볼 수도 없다. 그래서 **부팅할 때마다 통지를 흉내 내
  #           경로를 한 번 돌리고 결과를 S3에 남긴다.** 실제 회수에서 처음 도는 코드로 두지
  #           않는 것이 목적이다 — 안 도는 복구 경로는 필요할 때도 안 돈다.
  handle_notice "$IID" "terminate" "drill" "drill"
  exit 0
fi

log "감시 시작 (인스턴스 $IID · ${POLL_INTERVAL}초 간격 · 버킷 $BUCKET)"

while true; do
  # 토큰 TTL(300초)보다 짧게 매번 새로 받는다. 링크 로컬 호출이라 비용도 지연도 없고,
  # 만료를 따로 관리하다 틀리면 정작 통지가 온 순간에 401을 받는다.
  TOKEN=$(get_token)
  CODE=$(curl -s -o /tmp/spot-action.json -w "%{http_code}" --max-time 5 \
    -H "X-aws-ec2-metadata-token: $TOKEN" \
    "$IMDS/latest/meta-data/spot/instance-action")

  # 통지가 없는 동안 IMDS는 404를 준다. 그게 정상 분기다.
  if [ "$CODE" = "200" ]; then
    ACTION=$(sed -n 's/.*"action"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' /tmp/spot-action.json)
    NOTICE_TIME=$(sed -n 's/.*"time"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' /tmp/spot-action.json)
    handle_notice "$IID" "${ACTION:-unknown}" "${NOTICE_TIME:-unknown}" "notice"
    exit 0
  fi

  sleep "$POLL_INTERVAL"
done
