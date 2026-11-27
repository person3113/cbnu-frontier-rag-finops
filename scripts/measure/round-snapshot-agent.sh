#!/bin/bash
#
# 이 스크립트는 앱 인스턴스 안에서 회차 스냅샷 요청을 기다리다가, 요청이 오면 두 서버의 지표를
# 긁어 S3 상태 버킷에 올린다(#210).
#
# 상위(호출자): systemd 유닛 `round-snapshot-agent.service`
#               (infra/terraform/app-user-data.sh.tftpl이 부팅 때 깔고 켠다)
# 하위(협력 모듈): 앱 `/actuator/prometheus`(localhost:8080) · AI `/internal/metrics`(컨테이너 IP) ·
#                  Spring 컨테이너 로그(`docker logs`, 부하 후 스냅샷만 — #357) ·
#                  AWS CLI v2(`s3 cp` · `s3 ls`) · 상태 버킷
# 워크플로우 단계: scripts/measure/round_snapshot.py가 요청을 올린다 -> [여기서 스냅샷] ->
#                  결과를 S3에 올린다 -> 같은 스크립트가 받아 `_docs/reports/raw/`에 저장
#
# BUSINESS: **배포 스택에서 두 지표에 밖에서 닿는 경로가 없다**(ADR-028). 앱 인스턴스에는 Public
#           IP도 SSH도 SSM도 없고(#150 · #165), 앞단 Nginx는 `/actuator`를 404로 끊으며(#187),
#           AI 서버(8000)는 Private 안에만 있다(#341부터 AI 인스턴스, docker-compose.ai.yml). 그래서 수집을
#           인스턴스 안으로 들여왔다 — 부팅 기록(`boot/<id>.json`)이 유일한 관측 경로인 것과
#           같은 규약이고, 앞단 설정도 IAM도 망 구성도 건드리지 않는다.
#
# NOTE: **처리 여부를 결과 쪽 `nonce`로 판정한다.** 인스턴스 역할에 DeleteObject가 없어
#       (infra/terraform/iam.tf) 요청 파일을 지울 수 없다. 로컬 디스크에 처리 마커를 두면
#       Spot 회수로 인스턴스가 새로 뜬 뒤 **지난 회차의 요청을 전부 다시 떠서 결과를 덮어쓴다.**
#
# NOTE: `set -e`를 쓰지 않는다. spot-interruption-watch.sh와 같은 이유다 — 한쪽 지표를 못 받아도
#       실패를 결과 파일에 적어 올려야, 밖에서 "왜 스냅샷이 비었는지"를 볼 수 있다.
set -uo pipefail

BUCKET="${STATE_BUCKET:-}"
REGION="${AWS_REGION:-ap-northeast-2}"
POLL_INTERVAL="${POLL_INTERVAL:-15}"

# 컨테이너 이름으로 AI 서버를 찾는다. compose 프로젝트 이름이 붙어 `compose-ai-1` 형태가 되므로
# 가운데 마디로 고른다. `docker compose ps`를 쓰지 않는 이유는 그쪽이 `--env-file`과 compose
# 파일 두 개를 다시 요구해서, 배치가 바뀔 때 이 스크립트가 같이 깨지기 때문이다.
AI_CONTAINER_MATCH="${AI_CONTAINER_MATCH:--ai-}"
AI_PORT="${AI_PORT:-8000}"
# AI 서버가 다른 호스트에 있으면 그 주소다(#341 — AI 인스턴스). 앱 부팅이 적어 준다. 비어 있으면
# 예전처럼 이 호스트의 컨테이너를 찾는다(로컬 · 분리 이전 배치).
AI_BASE_URL="${AI_BASE_URL:-}"
API_METRICS_URL="${API_METRICS_URL:-http://localhost:8080/actuator/prometheus}"
# Spring 컨테이너. 이름 규칙은 AI_CONTAINER_MATCH와 같다 — 부하 후 스냅샷에 조회 로그를 붙일 때 쓴다(#357).
API_CONTAINER_MATCH="${API_CONTAINER_MATCH:--api-}"

REQUEST_PREFIX="snapshots/request"
RESULT_PREFIX="snapshots/result"

WORK_DIR="${WORK_DIR:-/var/lib/round-snapshot}"
ONCE=0

usage() {
  cat <<'USAGE'
사용법: round-snapshot-agent.sh [--once]

  (인자 없음)  요청 접두사를 폴링하며 처리하지 않은 요청을 스냅샷한다.
  --once       한 바퀴만 돌고 끝낸다. 부팅 때 경로가 도는지 확인하는 데 쓴다.

환경변수: STATE_BUCKET(필수) · AWS_REGION · POLL_INTERVAL · AI_CONTAINER_MATCH · API_CONTAINER_MATCH · AI_PORT ·
          API_METRICS_URL · WORK_DIR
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

# JSON 한 줄에서 키 하나를 꺼낸다. 인스턴스에 jq가 없고(AL2023 최소 설치), 요청·결과 파일은
# 이 스크립트와 round_snapshot.py만 쓰는 납작한 객체라 sed로 충분하다.
json_field() {
  sed -n "s/.*\"$2\"[[:space:]]*:[[:space:]]*\"\{0,1\}\([^\",}]*\)\"\{0,1\}.*/\1/p" <<<"$1" | head -1
}

# 결과 쪽 nonce. 없으면 빈 문자열이고, 그건 "아직 안 떴다"다.
result_nonce() {
  local body
  body=$(aws s3 cp "s3://$BUCKET/$RESULT_PREFIX/$1.json" - --region "$REGION" 2>/dev/null)
  [ -z "$body" ] && return 0
  json_field "$body" "nonce"
}

# AI 서버는 호스트 NIC에 없다. 컨테이너 IP로 직접 붙는다 — 브리지 네트워크라 호스트에서
# 닿는다. 컨테이너에 curl이 있다고 가정하지 않으려고 `docker exec`을 쓰지 않는다.
scrape_ai() {
  local cid ip
  if [ -n "$AI_BASE_URL" ]; then
    curl -sf --max-time 10 "$AI_BASE_URL/internal/metrics"
    return
  fi
  cid=$(docker ps --filter "name=$AI_CONTAINER_MATCH" --format '{{.ID}}' 2>/dev/null | head -1)
  [ -z "$cid" ] && return 1
  ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$cid" 2>/dev/null)
  [ -z "$ip" ] && return 1
  curl -sf --max-time 10 "http://$ip:$AI_PORT/internal/metrics"
}

# 부하 후 스냅샷에 **같은 회차의 부하 전 스냅샷 이후** Spring 캐시 조회 로그를 붙인다(#357).
# 지표는 회차 합계뿐이라 조회 타임아웃 · 격벽 생략이 시간대로 몰리는지, 유사 질의가 몇 번째
# 요청에서 처음 미스가 됐는지를 못 낸다. `queryDigest=`가 든 줄이 조회 완료 · 격벽 생략 두 종류다.
#
# NOTE: `--timestamps`로 도커가 찍은 UTC 시각을 앞에 붙인다. Spring 로그 패턴의 시각은 컨테이너
#       시간대를 따라, 분석 쪽이 두 형식을 다 알아야 하는 일을 만들지 않는다.
#
# 출력: 결과 JSON의 `lookupLog` 값 — `ok` · `absent`(부하 전 스냅샷 기록이 없음) · `failed`.
upload_lookup_log() {
  local stem="$1"
  local before_json="$WORK_DIR/${stem%-after}-before.json"
  local log_file="$WORK_DIR/$stem-api-lookup.log"
  local since cid

  if [ ! -f "$before_json" ]; then
    echo "absent"
    return
  fi
  since=$(json_field "$(cat "$before_json")" "capturedAt")
  cid=$(docker ps --filter "name=$API_CONTAINER_MATCH" --format '{{.ID}}' 2>/dev/null | head -1)
  if [ -z "$since" ] || [ -z "$cid" ]; then
    echo "failed"
    return
  fi
  # `docker logs`는 컨테이너의 stdout · stderr를 둘 다 낸다. Spring 로그는 stdout이지만 한쪽만
  # 받으면 설정이 바뀌는 날 조용히 빈 파일이 된다.
  docker logs --timestamps --since "$since" "$cid" 2>&1 | grep -a 'queryDigest=' | gzip >"$log_file.gz"
  if aws s3 cp "$log_file.gz" "s3://$BUCKET/$RESULT_PREFIX/$stem-api-lookup.log.gz" \
    --region "$REGION" --only-show-errors; then
    echo "ok"
  else
    echo "failed"
  fi
}

# 스냅샷 한 건. 실패해도 결과 JSON은 올린다 — 밖에서 기다리는 쪽이 상한까지 이유 없이
# 대기하지 않게 하는 것이 목적이다.
take_snapshot() {
  local stem="$1" nonce="$2"
  local api_file="$WORK_DIR/$stem-api.txt"
  local ai_file="$WORK_DIR/$stem-ai.txt"
  local status="ok"
  local failed=""

  if ! curl -sf --max-time 10 "$API_METRICS_URL" >"$api_file"; then
    status="partial"
    failed="api"
    : >"$api_file"
  fi

  if ! scrape_ai >"$ai_file"; then
    status="partial"
    failed="${failed:+$failed,}ai"
    : >"$ai_file"
  fi

  aws s3 cp "$api_file" "s3://$BUCKET/$RESULT_PREFIX/$stem-api.txt" \
    --region "$REGION" --only-show-errors
  aws s3 cp "$ai_file" "s3://$BUCKET/$RESULT_PREFIX/$stem-ai.txt" \
    --region "$REGION" --only-show-errors

  local lookup_log="absent"
  case "$stem" in
    *-after) lookup_log=$(upload_lookup_log "$stem") ;;
  esac

  # **결과 JSON을 마지막에 올린다.** 이 파일이 완료 신호라, 먼저 올리면 기다리는 쪽이 아직
  # 안 올라온 지표 본문을 받으러 간다.
  cat >"$WORK_DIR/$stem.json" <<JSON
{
  "stem": "$stem",
  "nonce": "$nonce",
  "status": "$status",
  "failed": "$failed",
  "lookupLog": "$lookup_log",
  "apiMetricsUrl": "$API_METRICS_URL",
  "instanceId": "$IID",
  "capturedAt": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
JSON
  aws s3 cp "$WORK_DIR/$stem.json" "s3://$BUCKET/$RESULT_PREFIX/$stem.json" \
    --region "$REGION" --only-show-errors

  echo "스냅샷 완료: $stem (status=$status nonce=$nonce)"
}

process_once() {
  local keys key stem body nonce done_nonce

  keys=$(aws s3 ls "s3://$BUCKET/$REQUEST_PREFIX/" --region "$REGION" 2>/dev/null \
    | awk '{print $4}' | grep '\.json$')
  [ -z "$keys" ] && return 0

  for key in $keys; do
    stem="${key%.json}"
    body=$(aws s3 cp "s3://$BUCKET/$REQUEST_PREFIX/$key" - --region "$REGION" 2>/dev/null)
    [ -z "$body" ] && continue
    nonce=$(json_field "$body" "nonce")
    [ -z "$nonce" ] && continue

    done_nonce=$(result_nonce "$stem")
    if [ "$done_nonce" = "$nonce" ]; then
      continue
    fi

    take_snapshot "$stem" "$nonce"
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
