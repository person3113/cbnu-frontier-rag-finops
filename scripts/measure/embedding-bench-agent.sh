#!/bin/bash
#
# 이 스크립트는 앱 인스턴스 안에서 임베딩 실측 회차를 처음부터 끝까지 돌리고, 결과를 구간마다
# S3 상태 버킷으로 올린다 (#276).
#
# 상위(호출자): 사람이 SSM 셸에서 `nohup`으로 한 번 띄운다 (scripts/ops/run-embedding-bench.ps1이
#               그 한 줄을 찍어 준다)
# 하위(협력 모듈): S3 상태 버킷(자산 내려받기 · 결과 올리기) · Docker(배포 이미지로 일회성 컨테이너) ·
#                  scripts/measure/embedding_bench.py(마이크로 벤치마크) · apps/ai/batch(1만 건 적재)
# 워크플로우 단계: 스택 기동(#150) -> [여기서 회차] -> S3 -> run-embedding-bench.ps1 -Fetch ->
#                  `_docs/reports/raw/` 판정 리포트
#
# BUSINESS: **`ssm:SendCommand`가 정책에서 빠져 있다**(infra/iam/README.md). 그래서 로컬에서
#           인스턴스에 명령을 밀어 넣을 수 없고, 사람이 대화형 셸로 들어와 이 스크립트를 한 번
#           띄우는 것이 유일한 경로다. **띄운 뒤에는 사람이 붙어 있지 않아도 된다** — 회차가
#           2시간이 넘는데 셸을 붙잡아 두면 세션이 끊기는 순간 회차가 같이 죽는다.
#
# BUSINESS: **배포된 `ai` 컨테이너 안에서 재지 않는다.** 그쪽 `mem_limit`이 1,536 MiB인데
#           모델만 1.2 GiB라(#136), 같은 컨테이너에 두 번째 모델을 올리면 cgroup 상한에 걸려
#           측정 대상인 서버가 같이 죽는다. 같은 이미지로 일회성 컨테이너를 따로 띄우고,
#           호스트 CPU는 배포 스택과 그대로 나눠 쓴다 — 그게 "같이 뜬 상태"의 조건이다.
#
# BUSINESS: **적재(`batch/`)는 배포 이미지에 없다**(apps/ai/Dockerfile). 온라인 경로 이미지에
#           오프라인 적재 코드를 섞지 않는다는 결정을 뒤집지 않으려고, 적재용 코드와 청크를
#           S3에서 받아 일회성 컨테이너에 **마운트만** 한다. 배포 이미지도 compose도 안 바뀐다.
#
# NOTE: `set -e`를 쓰지 않는다. round-snapshot-agent.sh와 같은 이유다 — 한 구간이 깨져도
#       거기까지의 결과를 올려야, 밖에서 "어디서 멈췄는지"를 볼 수 있다.
set -uo pipefail

# 부팅이 회차 스냅샷 에이전트(#210)용으로 이미 적어 둔 파일이다. 버킷 이름과 리전의 원본이
# terraform이고, 여기서 읽으면 이 스크립트를 위해 user-data를 고칠 이유가 없어진다.
AGENT_ENV_FILE="${AGENT_ENV_FILE:-/etc/default/round-snapshot-agent}"
# shellcheck source=/dev/null
[ -f "$AGENT_ENV_FILE" ] && . "$AGENT_ENV_FILE"

REGION="${AWS_REGION:-ap-northeast-2}"
S3_PREFIX="${S3_PREFIX:-measure/embedding-bench}"
WORK_DIR="${WORK_DIR:-/opt/measure/embedding-bench}"
APP_ENV_FILE="${APP_ENV_FILE:-/opt/app/.env}"

LABEL="costack"
MEM_LIMIT="1536m"
SUSTAINED_SECONDS="600"
CONCURRENCY_SECONDS="45"
SAMPLES="200"
RUN_BENCH=1
RUN_INGEST=1
UPLOAD_INTERVAL="${UPLOAD_INTERVAL:-30}"

usage() {
  cat <<'USAGE'
사용법: embedding-bench-agent.sh [옵션]

  --label <이름>              회차 이름. 결과 파일 이름과 JSON에 그대로 박힌다 (기본 costack)
  --mem-limit <값>            벤치 컨테이너 메모리 상한 (기본 1536m — 계약의 ai 예산과 같다)
  --sustained-seconds <초>    지속 처리량 구간 길이 (기본 600. 줄이면 버스트만 재게 된다)
  --concurrency-seconds <초>  동시성 교차 표의 칸당 길이 (기본 45)
  --samples <수>              단건 구간 호출 수 (기본 200)
  --skip-bench                마이크로 벤치마크를 건너뛴다 (적재만 다시 잴 때)
  --skip-ingest               1만 건 적재를 건너뛴다 (벤치만 다시 잴 때)
  -h, --help                  이 도움말

띄우는 법 (SSM 셸에서. 붙어 있지 않아도 된다):

  sudo nohup bash /tmp/embedding-bench-agent.sh > /var/log/embedding-bench.log 2>&1 &
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --label) LABEL="$2"; shift 2 ;;
    --mem-limit) MEM_LIMIT="$2"; shift 2 ;;
    --sustained-seconds) SUSTAINED_SECONDS="$2"; shift 2 ;;
    --concurrency-seconds) CONCURRENCY_SECONDS="$2"; shift 2 ;;
    --samples) SAMPLES="$2"; shift 2 ;;
    --skip-bench) RUN_BENCH=0; shift ;;
    --skip-ingest) RUN_INGEST=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "모르는 인자: $1" >&2; usage; exit 2 ;;
  esac
done

log() { echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*"; }

OUT_DIR="$WORK_DIR/out"
ASSET_DIR="$WORK_DIR/assets"
MODEL_CACHE="$WORK_DIR/models"

# ---- 준비 ----

resolve_ai_image() {
  grep -E '^AI_IMAGE=' "$APP_ENV_FILE" 2>/dev/null | head -1 | cut -d= -f2-
}

resolve_network() {
  # compose 프로젝트 이름이 배치마다 바뀔 수 있어 상수로 적지 않는다. 적재 컨테이너가 닿아야
  # 하는 건 Chroma 하나뿐이라, 그 컨테이너가 붙어 있는 네트워크를 그대로 따라 붙는다.
  local chroma
  chroma=$(docker ps --filter "name=-chroma-" --format '{{.Names}}' | head -1)
  [ -z "$chroma" ] && return 1
  docker inspect "$chroma" --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' \
    | head -1
}

instance_id() {
  local token
  token=$(curl -s -X PUT "http://169.254.169.254/latest/api/token" \
    -H "X-aws-ec2-metadata-token-ttl-seconds: 60" --max-time 3)
  [ -z "$token" ] && return 1
  curl -s -H "X-aws-ec2-metadata-token: $token" --max-time 3 \
    "http://169.254.169.254/latest/meta-data/instance-id"
}

snapshot_host() {
  # BUSINESS: **"같이 뜬 상태에서 쟀다"는 증빙이 여기 하나다.** 회차가 끝난 뒤 인스턴스는
  #           terminate라(ADR-003), 어떤 컨테이너가 같이 떠 있었는지는 지금 적지 않으면 없다.
  local when="$1"
  {
    echo "{"
    echo "  \"phase\": \"$when\","
    echo "  \"label\": \"$LABEL\","
    echo "  \"capturedAt\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\","
    echo "  \"instanceId\": \"$(instance_id)\","
    echo "  \"instanceType\": \"$(cat /sys/devices/virtual/dmi/id/product_name 2>/dev/null)\","
    echo "  \"nproc\": $(nproc),"
    echo "  \"memTotalKb\": $(awk '/^MemTotal:/ {print $2}' /proc/meminfo),"
    echo "  \"memAvailableKb\": $(awk '/^MemAvailable:/ {print $2}' /proc/meminfo),"
    echo "  \"loadAverage\": \"$(cut -d' ' -f1-3 /proc/loadavg)\","
    echo "  \"containers\": ["
    docker ps --format '{{.Names}}' | sed 's/.*/    "&",/' | sed '$ s/,$//'
    echo "  ]"
    echo "}"
  } > "$OUT_DIR/$LABEL-host-$when.json"
}

download_assets() {
  log "자산 내려받기: s3://$BUCKET/$S3_PREFIX/"
  aws s3 sync "s3://$BUCKET/$S3_PREFIX/assets/" "$ASSET_DIR/" --region "$REGION" --only-show-errors
}

upload_results() {
  aws s3 sync "$OUT_DIR/" "s3://$BUCKET/$S3_PREFIX/result/$LABEL/" \
    --region "$REGION" --only-show-errors
}

# 구간이 끝날 때까지 기다리지 않고 주기적으로 올린다. Spot 회수가 회차 도중에 나면
# (관측 경로는 #167이고 아직 없다) 마지막으로 올라간 파일까지가 그 회차의 전부다.
upload_loop() {
  while true; do
    sleep "$UPLOAD_INTERVAL"
    upload_results
  done
}

# ---- 회차 ----

run_bench() {
  log "마이크로 벤치마크 시작 (label=$LABEL mem=$MEM_LIMIT sustained=${SUSTAINED_SECONDS}s)"
  docker run --rm \
    --name "embedding-bench-$LABEL" \
    --memory "$MEM_LIMIT" \
    -v "$ASSET_DIR:/bench:ro" \
    -v "$OUT_DIR:/out" \
    -v "$MODEL_CACHE:/models" \
    -e EMBEDDING_CACHE_DIR=/models \
    "$AI_IMAGE" \
    python /bench/embedding_bench.py \
      --out "/out/$LABEL-bench.json" \
      --label "$LABEL" \
      --query-file /bench/load-queries.txt \
      --samples "$SAMPLES" \
      --concurrency-seconds "$CONCURRENCY_SECONDS" \
      --sustained-seconds "$SUSTAINED_SECONDS" \
    2>&1 | tee "$OUT_DIR/$LABEL-bench.log"

  local code=${PIPESTATUS[0]}
  log "마이크로 벤치마크 종료 code=$code"
  # NOTE: 137은 cgroup OOM kill이다. **그 자체가 판정 결과다** — 계약의 1,536 MiB 예산 안에
  #       모델이 안 들어간다는 뜻이고, #276 판정표의 "메모리 초과 -> ONNX int8"로 간다.
  [ "$code" = "137" ] && log "OOM kill로 보인다 (mem-limit=$MEM_LIMIT). 부분 결과는 남아 있다"
  echo "$code" > "$OUT_DIR/$LABEL-bench.exit"
}

run_ingest() {
  if [ ! -d "$ASSET_DIR/batch" ] || [ ! -d "$ASSET_DIR/chunks" ]; then
    log "적재 자산(batch/ · chunks/)이 없어 건너뛴다"
    return 0
  fi
  if [ -z "$NETWORK" ]; then
    log "Chroma 컨테이너를 못 찾아 적재를 건너뛴다"
    return 0
  fi

  log "1만 건 적재 시작 (network=$NETWORK)"
  local started
  started=$(date +%s)
  docker run --rm \
    --name "embedding-ingest-$LABEL" \
    --network "$NETWORK" \
    -v "$ASSET_DIR/batch:/app/batch:ro" \
    -v "$ASSET_DIR/chunks:/data/chunks:ro" \
    -v "$OUT_DIR/ingest:/data/ingest" \
    -v "$MODEL_CACHE:/models" \
    -e EMBEDDING_CACHE_DIR=/models \
    -e CHROMA_HOST=chroma \
    -e CHROMA_PORT=8000 \
    -e CACHE_INVALIDATION_ENABLED=false \
    "$AI_IMAGE" \
    python -m batch.ingest --chunk-dir /data/chunks --state-dir /data/ingest --reset \
    2>&1 | tee "$OUT_DIR/$LABEL-ingest.log"

  local code=${PIPESTATUS[0]}
  log "적재 종료 code=$code elapsed=$(( $(date +%s) - started ))s"
  echo "$code" > "$OUT_DIR/$LABEL-ingest.exit"
}

# ---- 실행 ----

BUCKET="${STATE_BUCKET:-}"
AI_IMAGE=$(resolve_ai_image)

if [ -z "$BUCKET" ] || [ -z "$AI_IMAGE" ]; then
  echo "STATE_BUCKET($AGENT_ENV_FILE) 또는 AI_IMAGE($APP_ENV_FILE)를 못 읽었다." >&2
  echo "배포가 끝난 앱 인스턴스가 맞는지 확인한다 — 부팅 중이면 두 파일이 아직 없다." >&2
  exit 1
fi

mkdir -p "$OUT_DIR" "$ASSET_DIR" "$MODEL_CACHE" "$OUT_DIR/ingest"
# 에이전트 자신의 출력도 결과 폴더에 남긴다(#339). 부팅이 띄운 회차는 셸에 들어가지 않으므로,
# 멈춘 자리를 밖에서 보는 길이 이 파일 하나다.
exec > >(tee -a "$OUT_DIR/$LABEL-agent.log") 2>&1
NETWORK=$(resolve_network)

log "bucket=$BUCKET image=$AI_IMAGE network=${NETWORK:-none}"
download_assets || { echo "자산을 못 받았다" >&2; exit 1; }
snapshot_host before
upload_results

upload_loop &
UPLOADER_PID=$!
trap 'kill "$UPLOADER_PID" 2>/dev/null' EXIT

[ "$RUN_BENCH" = "1" ] && run_bench
[ "$RUN_INGEST" = "1" ] && run_ingest

# 컨테이너가 떠 있는 동안의 상태가 아니라 회차 뒤의 상태도 남긴다 — 적재가 메모리를 얼마나
# 되돌려 놓는지가 다음 회차의 전제다.
snapshot_host after
kill "$UPLOADER_PID" 2>/dev/null
upload_results
log "끝났다. 결과: s3://$BUCKET/$S3_PREFIX/result/$LABEL/"
