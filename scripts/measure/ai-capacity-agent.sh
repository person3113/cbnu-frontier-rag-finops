#!/bin/bash
#
# 이 스크립트는 AI 경로 처리 상한 회차를 앱 인스턴스와 AI 인스턴스에서 나눠 돌리고, 결과를
# 주기적으로 S3 상태 버킷에 올린다 (#335 · #344).
#
# 상위(호출자): 두 인스턴스의 부팅 스크립트 — `start-stack.ps1 -MeasureJob ai-capacity`가 배포 뒤에
#               root로 한 번씩 띄운다(#339, ADR-033). 앱 쪽은 `--role app`(기본), AI 쪽은 부팅이
#               `--role ai`를 붙인다(infra/terraform/ai.tf)
# 하위(협력 모듈): S3 상태 버킷(자산 내려받기 · 결과 올리기 · 종료 신호) · scripts/measure/ai_capacity_probe.py
#                  (앱 쪽 일회성 컨테이너 안에서 부하) · AI 인스턴스의 `/internal/recommend`
# 워크플로우 단계: 스택 기동(start-stack.ps1 -ArmKnobs) -> [AI: 코퍼스 · CPU 표본] ∥ [앱: 가드 · 대상마다 프로브]
#                  -> 앱이 `done`을 올린다 -> S3 -> run-ai-capacity.ps1 -Fetch -> `_docs/reports/raw/` 리포트
#
# BUSINESS: **`ssm:SendCommand`가 정책에서 빠져 있다**(infra/iam/README.md). 그래서 사람이 셸에서
#           띄우지 않고 부팅 입력(`app_measure_job`)으로 띄운다 — 무엇을 돌렸는지가 apply 인자와
#           부팅 기록에 남는다(ADR-033). 진행은 결과 폴더의 `<label>-agent.log`로 본다.
#
# BUSINESS: **역할이 둘인 이유는 #341이 AI 서버와 Chroma를 다른 인스턴스로 뗐기 때문이다**(ADR-034).
#           발생기는 앱 인스턴스에 둔다 — Spring 경유 대상(`api`)이 거기 있고, AI 인스턴스의 2 vCPU를
#           발생기와 나눠 쓰지 않아야 그 인스턴스의 천장을 잰다. 대신 **코퍼스 확인과 ai · chroma
#           컨테이너 CPU는 AI 인스턴스에서만 볼 수 있어** 그쪽에서 같은 스크립트를 한 번 더 띄운다.
#           요청당 CPU는 두 호스트의 표본을 합쳐 계산한다(ai · chroma는 AI 쪽, api · 발생기는 앱 쪽).
#
# BUSINESS: **arm 조건은 컨테이너 재기동이 아니라 SSM `.env`로 준다**(`app_arm_knobs`). 두 인스턴스가
#           같은 `.env`를 읽으므로(ai-user-data.sh.tftpl) 이 스크립트는 아무것도 재기동하지 않는다.
#           대신 **스텁으로 뜨지 않았으면 부하를 걸지 않는다**(가드) — 무료 티어라 과금은 없지만,
#           그건 스텁 지연 1.1초가 아닌 다른 입력을 잰 회차다.
#
# BUSINESS: **uvicorn 워커 수 축이 없다**(ADR-034 4항 — 인스턴스에서 워커 2의 이득이 없었다).
#
# NOTE: 두 역할은 **S3 표식 두 개로** 맞춘다 — AI 쪽이 코퍼스를 다 채우면 `ai/ready`, 앱 쪽이
#       부하를 끝내면 `done`. 가드(`ANSWERED` 한 건)만으로는 준비 신호가 되지 못한다 — 첫 회차에서
#       `--reset` 적재가 도는 중에 일부 청크만으로 `ANSWERED`가 나와, 적재 CPU와 겹친 계단을 쟀다.
#       지난 회차의 표식은 run-ai-capacity.ps1이 **스택을 띄우기 전에** 지운다(경쟁이 없다).
#       AI 쪽은 거기에 더해 **자기가 시작한 뒤에 올라온** `done`만 믿는다.
#
# BUSINESS: **캐시 효과 회차(#145)도 hold 모드를 쓴다.** 다른 점은 둘이다. 임베딩이 로컬 모델이라
#           가드가 기대하는 백엔드를 `--embedding`으로 받는다. 그리고 회차 사이에 캐시를 비워야
#           하는데(`contracts/load-test.md` 12절) 로컬에서 인스턴스로 명령을 보낼 길이 없어
#           (`ssm:SendCommand` 없음), AI 쪽이 `done`을 기다리는 동안 S3의 `reset-request`를 보고
#           AI 컨테이너 안에서 `invalidate_all()`을 부른 뒤 `ai/reset-done`에 같은 nonce로 답한다.
#
# NOTE: `set -e`를 쓰지 않는다. embedding-bench-agent.sh와 같은 이유다 — 한 조건이 깨져도
#       거기까지의 결과를 올려야 밖에서 "어디서 멈췄는지"를 본다.
set -uo pipefail

# 앱 인스턴스는 부팅이 회차 스냅샷 에이전트(#210)용으로 적어 둔 이 파일에서 버킷 이름을 읽는다.
# AI 인스턴스에는 이 파일이 없고, 부팅이 같은 값을 환경변수(`STATE_BUCKET`)로 넘긴다.
AGENT_ENV_FILE="${AGENT_ENV_FILE:-/etc/default/round-snapshot-agent}"
# shellcheck source=/dev/null
[ -f "$AGENT_ENV_FILE" ] && . "$AGENT_ENV_FILE"

REGION="${AWS_REGION:-ap-northeast-2}"
S3_PREFIX="${S3_PREFIX:-measure/ai-capacity}"
WORK_DIR="${WORK_DIR:-/opt/measure/ai-capacity}"
APP_DIR="${APP_DIR:-/opt/app}"

ROLE="app"
LABEL="split"
TARGETS="ai api"
CONCURRENCY="10,20,40,80,160,240,320"
LEVEL_SECONDS="30"
PROCS="2"
AI_BASE=""
# 가드가 기대하는 임베딩 백엔드. 큐 · 처리 상한 회차는 stub, 캐시 효과 회차(#145)는 local이다.
EXPECT_EMBEDDING="stub"
FRESH_CORPUS=false
CONNECTION_SMOKE=false
CONNECTION_SMOKE_ON_TRIGGER=false
CONNECTION_SMOKE_REQUESTS=1600
CONNECTION_SMOKE_RATE=0
CONNECTION_SMOKE_METRIC_SAMPLES=60
UPLOAD_INTERVAL="${UPLOAD_INTERVAL:-30}"
# 앱 쪽 가드가 코퍼스 적재(스텁 임베딩 약 100초)와 AI 인스턴스 부팅을 기다리는 상한.
PREFLIGHT_WAIT_SECONDS="${PREFLIGHT_WAIT_SECONDS:-1800}"
# AI 쪽이 `done`을 기다리는 상한. 앱 쪽이 죽어도 표본 루프가 영원히 돌지 않게 한다.
DONE_WAIT_SECONDS="${DONE_WAIT_SECONDS:-5400}"

usage() {
  cat <<'USAGE'
사용법: ai-capacity-agent.sh [옵션]

  --role <app|ai>         app = 발생기 · 프로브(앱 인스턴스, 기본), ai = 코퍼스 · CPU 표본(AI 인스턴스)
  --label <이름>          회차 이름. 결과 파일 이름에 그대로 박힌다 (기본 split)
  --targets "<t t>"       프로브 대상 목록 — ai(AI 직접) · api(Spring 경유) (기본 "ai api")
  --connection-smoke     hold 준비 중 유한 연결 점검(기본1600건 동시 시작)
  --connection-smoke-requests <수>  유한 요청 수(1~1600)
  --connection-smoke-rate <수>      시작 유입률(0=동시, 최대244건/초)
  --connection-smoke-metric-samples <수> 관측 표본 상한(1~60)
                          hold = 프로브 없이 가드만 통과시키고 release가 올 때까지 CPU 표본만 뜬다(#211)
  --concurrency <목록>    동시성 계단, 쉼표 구분 (기본 10,20,40,80,160,240,320 — 상한은 프로브가 400으로 막는다)
  --seconds <초>          단계 하나의 길이 (기본 30)
  --procs <수>            발생기 프로세스 수 (기본 2)
  --ai-base <URL>         AI 서버 주소 (기본: 앱 `.env`의 AI_HOST로 만든 http://<AI_HOST>:8000)
  --embedding <stub|local> 가드가 기대하는 임베딩 백엔드 (기본 stub — 캐시 효과 회차만 local)
  --hold-seconds <초>     hold · done을 기다리는 상한 (기본 5400). 캐시 회차 여러 개를 한 기동에 돌 때 늘린다
  --fresh-corpus         회차 전용 컬렉션을 비우고 제공된 청크를 스텁으로 다시 적재한다(#289)
  -h, --help              이 도움말

역할 ai는 --targets · --concurrency · --seconds · --procs를 읽지 않는다.

띄우는 법 (로컬에서. arm 조건은 -ArmKnobs, 인자는 -MeasureArgs로 넘긴다):

  scripts\ops\run-ai-capacity.ps1 -Label split    # 자산 업로드 + 기동 명령 안내
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --role) ROLE="$2"; shift 2 ;;
    --label) LABEL="$2"; shift 2 ;;
    --targets) TARGETS="$2"; shift 2 ;;
    --concurrency) CONCURRENCY="$2"; shift 2 ;;
    --seconds) LEVEL_SECONDS="$2"; shift 2 ;;
    --procs) PROCS="$2"; shift 2 ;;
    --ai-base) AI_BASE="$2"; shift 2 ;;
    --embedding) EXPECT_EMBEDDING="$2"; shift 2 ;;
    --hold-seconds) DONE_WAIT_SECONDS="$2"; shift 2 ;;
    --fresh-corpus) FRESH_CORPUS=true; shift ;;
    --connection-smoke) CONNECTION_SMOKE=true; shift ;;
    --connection-smoke-on-trigger) CONNECTION_SMOKE=true; CONNECTION_SMOKE_ON_TRIGGER=true; shift ;;
    --connection-smoke-requests) CONNECTION_SMOKE_REQUESTS="$2"; shift 2 ;;
    --connection-smoke-rate) CONNECTION_SMOKE_RATE="$2"; shift 2 ;;
    --connection-smoke-metric-samples) CONNECTION_SMOKE_METRIC_SAMPLES="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "모르는 인자: $1" >&2; usage; exit 2 ;;
  esac
done

case "$ROLE" in
  app|ai) ;;
  *) echo "--role은 app 또는 ai다: $ROLE" >&2; exit 2 ;;
esac
case "$EXPECT_EMBEDDING" in
  stub|local) ;;
  *) echo "--embedding은 stub 또는 local이다: $EXPECT_EMBEDDING" >&2; exit 2 ;;
esac

log() { echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] [$ROLE] $*"; }

OUT_DIR="$WORK_DIR/out"
ASSET_DIR="$WORK_DIR/assets"
ENV_FILE="$APP_DIR/.env"
RESULT_URI="s3://${STATE_BUCKET:-}/$S3_PREFIX/result/$LABEL"
# 역할마다 결과 폴더를 나눈다. 두 호스트의 `docker stats`가 같은 파일 이름으로 서로 덮지 않게 한다.
if [ "$ROLE" = "ai" ]; then
  UPLOAD_URI="$RESULT_URI/ai"
  FILE_PREFIX="$LABEL-ai"
else
  UPLOAD_URI="$RESULT_URI"
  FILE_PREFIX="$LABEL"
fi
DONE_URI="$RESULT_URI/done"
READY_URI="$RESULT_URI/ai/ready"
HOLDING_URI="$RESULT_URI/holding"
RELEASE_KEY="$S3_PREFIX/result/$LABEL/release"
RESET_REQUEST_URI="$RESULT_URI/reset-request"
RESET_DONE_URI="$RESULT_URI/ai/reset-done"
STARTED_EPOCH=$(date +%s)

env_value() {
  grep -E "^$1=" "$ENV_FILE" 2>/dev/null | head -1 | cut -d= -f2-
}

resolve_network() {
  # embedding-bench-agent.sh와 같다 — compose 프로젝트 네트워크를 상수로 적지 않고 따라 붙는다.
  # 앱 쪽은 `api`(Spring 경유 대상)가, AI 쪽은 `chroma`(적재 대상)가 있는 네트워크다.
  local anchor
  anchor=$(docker ps --filter "name=-$1-" --format '{{.Names}}' | head -1)
  [ -z "$anchor" ] && return 1
  docker inspect "$anchor" --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' \
    | head -1
}

snapshot_host() {
  # 회차가 끝나면 인스턴스는 terminate라(ADR-003) 같이 뜬 컨테이너와 코어 수는 지금 적어 둔다.
  local when="$1"
  {
    echo "phase=$when"
    echo "role=$ROLE"
    echo "capturedAt=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "instanceType=$(cat /sys/devices/virtual/dmi/id/product_name 2>/dev/null)"
    echo "nproc=$(nproc)"
    echo "loadAverage=$(cut -d' ' -f1-3 /proc/loadavg)"
    # 레지스트리 주소에는 계정 ID가 들어 있어 이미지 이름:태그만 남긴다.
    echo "aiImage=${AI_IMAGE##*/}"
    docker ps --format "container={{.Names}} {{.Image}}" \
      | sed 's#[0-9]\{12\}\.dkr\.ecr\.[a-z0-9-]*\.amazonaws\.com/##'
    # BUSINESS: **태그가 아니라 실제로 뜬 digest를 되읽는다**(#458). 같은 태그를 다시 push하면 이름은 같고
    #           내용은 다르다 — 진단 회차 manifest(`diag_manifest.py check`)가 이 줄과 ECR digest를 대조한다.
    local name image
    for name in $(docker ps --format '{{.Names}}'); do
      image=$(docker inspect "$name" --format '{{.Image}}')
      echo "digest=$name $(docker image inspect "$image" --format '{{join .RepoDigests " "}}' \
        | sed 's#[0-9]\{12\}\.dkr\.ecr\.[a-z0-9-]*\.amazonaws\.com/##g')"
    done
    echo "memTotalKb=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
  } > "$OUT_DIR/$FILE_PREFIX-host-$when.txt"
  # BUSINESS: 이미지 이름이 같아도 패키지가 같다는 근거는 실제 컨테이너에서 읽는다(#472).
  #           앱/모델은 실행하지 않고 pip 메타데이터만 읽으며, 누락은 manifest check가 거부한다.
  if [ "$ROLE" = "ai" ]; then
    local ai_container
    ai_container=$(docker ps --filter 'name=-ai-' --format '{{.Names}}' | head -1)
    docker exec "$ai_container" python -m pip freeze --all \
      > "$OUT_DIR/$FILE_PREFIX-packages-$when.txt"
  fi
}

upload_results() {
  aws s3 sync "$OUT_DIR/" "$UPLOAD_URI/" --region "$REGION" --only-show-errors
}

upload_loop() {
  while true; do
    sleep "$UPLOAD_INTERVAL"
    upload_results
  done
}

stats_loop() {
  # 프로브 컨테이너 안에는 `docker`가 없어 컨테이너 CPU를 여기서 뜬다. 시각(epoch 초)을 붙여
  # 두면 프로브 JSON의 단계 창과 나중에 맞춰 자를 수 있다 — 두 호스트 모두 Amazon Time Sync를
  # 쓰므로 같은 epoch로 자른다.
  echo "epoch|container|cpu_percent|mem_usage" > "$OUT_DIR/$FILE_PREFIX-docker.csv"
  # BUSINESS: **호스트 전체를 컨테이너 합과 따로 남긴다**(#458). docker stats는 컨테이너만 보여 에이전트 ·
  #           Docker 데몬 · 페이지 캐시 몫이 빠진다. `/proc/stat`의 누적 tick과 `MemAvailable`을 같은 주기로 적고,
  #           사용률은 이웃한 두 줄의 차이로 리포트가 계산한다(누적값이라 표본 하나가 빠져도 구간 평균이 남는다).
  echo "epoch|cpu_busy_ticks|cpu_total_ticks|mem_available_kb|mem_total_kb" > "$OUT_DIR/$FILE_PREFIX-host.csv"
  # BUSINESS: **재시작 · OOM은 docker stats로 안 보인다**(#463). `restart: unless-stopped`라 같은 이름으로
  #           다시 떠서 표본이 끊기지 않는다. 회차 중 자동 중단기(round_abort.py)가 재시작 횟수 · OOMKilled ·
  #           상태를 같은 주기로 읽는다. compose 라벨로 좁혀 에이전트의 일회성 컨테이너(`--rm`)는 뺀다.
  echo "epoch|container|restart_count|oom_killed|status" > "$OUT_DIR/$FILE_PREFIX-containers.csv"
  while true; do
    docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}' \
      | sed "s/^/$(date +%s)|/" >> "$OUT_DIR/$FILE_PREFIX-docker.csv"
    docker ps -aq --filter label=com.docker.compose.project \
      | xargs -r docker inspect --format '{{.Name}}|{{.RestartCount}}|{{.State.OOMKilled}}|{{.State.Status}}' \
      | sed "s#^/##; s/^/$(date +%s)|/" >> "$OUT_DIR/$FILE_PREFIX-containers.csv"
    awk -v now="$(date +%s)" -v avail="$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)" \
      -v memtotal="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)" \
      '/^cpu / {total=0; for (i=2; i<=9; i++) total+=$i; idle=$5+$6; print now "|" total-idle "|" total "|" avail "|" memtotal; exit}' \
      /proc/stat >> "$OUT_DIR/$FILE_PREFIX-host.csv"
    sleep 3
  done
}

run_python() {
  # 프로브와 가드는 배포와 같은 이미지의 일회성 컨테이너에서 돈다 — 호스트에 파이썬 의존성을
  # 설치하지 않는다. 자산은 `scripts/measure/` 모양으로 마운트해야 프로브의 기본 경로가 풀린다.
  local name="$1"; shift
  docker run --rm --name "$name" --network "$NETWORK" \
    -v "$ASSET_DIR:/work/scripts/measure:ro" \
    -v "$OUT_DIR:/out" \
    -e PYTHONIOENCODING=utf-8 \
    "$AI_IMAGE" python "$@"
}

# ---- 역할 ai ----

ensure_corpus() {
  # BUSINESS: 복원된 운영 벡터와 스텁 벡터가 섞이지 않게 회차 전용 컬렉션만 다시 만든다.
  if [ "$FRESH_CORPUS" = true ]; then
    [ "$EXPECT_EMBEDDING" = stub ] || { log "fresh-corpus는 스텁 회차 전용이다"; return 1; }
    run_python "ai-capacity-reset" -c '
import chromadb
client = chromadb.HttpClient(host="chroma", port=8000)
if any(c.name == "rag_documents" for c in client.list_collections()):
    client.delete_collection("rag_documents")
' || return 1
    sha256sum "$ASSET_DIR/chunks/"*.jsonl > "$OUT_DIR/$FILE_PREFIX-chunks.sha256"
  fi
  # BUSINESS: **`rag_documents`가 비어 있으면 스텁 임베딩으로 채운다.** 벡터 스냅샷이 없는 날의
  #           부팅은 빈 컬렉션으로 뜨고(`skipped-no-snapshot`), 그러면 전 요청이 `NO_EVIDENCE`다.
  #           이 회차는 스텁 arm이라 질의 벡터도 해시 벡터이고, Chroma 조회 비용은 벡터 값이 아니라
  #           **컬렉션 크기와 차원**에 달린다 — 실모델 적재(#276, 40분)를 기다릴 이유가 없다.
  #           적재 코드는 배포 이미지에 없어(apps/ai/Dockerfile) #276처럼 마운트만 한다.
  local count
  count=$(run_python "ai-capacity-count" -c '
import chromadb
try:
    print(chromadb.HttpClient(host="chroma", port=8000).get_collection("rag_documents").count())
except Exception:
    print(0)
' 2>/dev/null | tail -1)
  log "rag_documents count=${count:-?}"
  echo "rag_documents_before=${count:-unknown}" > "$OUT_DIR/$FILE_PREFIX-corpus.txt"
  [ "${count:-0}" -gt 0 ] 2>/dev/null && return 0

  if [ ! -d "$ASSET_DIR/batch" ] || [ ! -d "$ASSET_DIR/chunks" ]; then
    log "빈 컬렉션인데 적재 자산(batch/ · chunks/)이 없다"
    return 1
  fi
  log "빈 컬렉션 — 스텁 임베딩으로 적재한다"
  mkdir -p "$WORK_DIR/ingest-state" && chmod 0777 "$WORK_DIR/ingest-state"
  docker run --rm --name "ai-capacity-ingest" --network "$NETWORK" \
    -v "$ASSET_DIR/batch:/app/batch:ro" \
    -v "$ASSET_DIR/chunks:/data/chunks:ro" \
    -v "$WORK_DIR/ingest-state:/data/ingest" \
    -e EMBEDDING_BACKEND=stub \
    -e CHROMA_HOST=chroma \
    -e CHROMA_PORT=8000 \
    -e CACHE_INVALIDATION_ENABLED=false \
    "$AI_IMAGE" \
    python -m batch.ingest --chunk-dir /data/chunks --state-dir /data/ingest --reset \
    2>&1 | tail -5 | tee -a "$OUT_DIR/$FILE_PREFIX-corpus.txt"
  local status=$?
  # 실제 적재 건수다(#458). manifest의 청크 줄 수와 대조한다 — 적재가 일부만 끝난 채 `ready`가 나가면 안 된다.
  count=$(run_python "ai-capacity-count-after" -c '
import chromadb
try:
    print(chromadb.HttpClient(host="chroma", port=8000).get_collection("rag_documents").count())
except Exception:
    print(0)
' 2>/dev/null | tail -1)
  log "rag_documents after ingest=${count:-?}"
  echo "rag_documents_after=${count:-unknown}" >> "$OUT_DIR/$FILE_PREFIX-corpus.txt"
  return "$status"
}

marker_is_fresh() {
  # 이 스크립트가 시작한 뒤에 올라온 표식만 참이다(머리말 NOTE).
  local modified modified_epoch
  modified=$(aws s3api head-object --bucket "$STATE_BUCKET" --key "$1" \
    --region "$REGION" --query LastModified --output text 2>/dev/null) || return 1
  modified_epoch=$(date -d "$modified" +%s 2>/dev/null) || return 1
  [ "$modified_epoch" -ge "$STARTED_EPOCH" ]
}

done_is_fresh() {
  marker_is_fresh "$S3_PREFIX/result/$LABEL/done"
}

handle_reset_request() {
  # 요청 파일의 첫 줄이 nonce다. 인스턴스 역할에 DeleteObject가 없어 요청이 남으므로, 처리한
  # nonce를 기억해 같은 요청을 두 번 비우지 않는다(round-snapshot-agent.sh와 같은 규약).
  local nonce ai_container result
  nonce=$(aws s3 cp "$RESET_REQUEST_URI" - --region "$REGION" 2>/dev/null | head -1)
  [ -z "$nonce" ] && return 0
  [ "$nonce" = "${LAST_RESET_NONCE:-}" ] && return 0
  LAST_RESET_NONCE="$nonce"
  ai_container=$(docker ps --filter "name=-ai-" --format '{{.Names}}' | head -1)
  if [ -z "$ai_container" ]; then
    result="failed no-ai-container"
  else
    # 서버 프로세스와 같은 설정(Redis 노드 · Chroma 주소)을 읽어야 해서 떠 있는 컨테이너 안에서 부른다.
    result=$(docker exec "$ai_container" python -c \
      'from app.cache.lifecycle import invalidate_all; r = invalidate_all(); print("ok" if not r.redis_failed_nodes and not r.semantic_failed else "failed", r)' \
      2>&1 | tail -1)
  fi
  log "reset nonce=$nonce -> $result"
  printf '%s\n%s\n' "$nonce" "$result" | aws s3 cp - "$RESET_DONE_URI" --region "$REGION" --only-show-errors
}

run_ai_role() {
  local corpus="ok"
  if ! ensure_corpus; then
    corpus="failed"
    log "코퍼스를 채우지 못했다 — 앱 쪽이 ready=failed를 보고 멈춘다"
  fi
  echo "$corpus" | aws s3 cp - "$READY_URI" --region "$REGION" --only-show-errors
  log "ready=$corpus를 올렸다"
  log "CPU 표본을 뜨며 앱 쪽의 done을 기다린다 (상한 ${DONE_WAIT_SECONDS}s)"
  # 에이전트가 뜨기 전에 남은 요청은 앞 기동의 것이다 — 그 nonce는 처리한 것으로 친다.
  LAST_RESET_NONCE=$(aws s3 cp "$RESET_REQUEST_URI" - --region "$REGION" 2>/dev/null | head -1)
  local waited=0
  until done_is_fresh; do
    handle_reset_request
    if [ "$waited" -ge "$DONE_WAIT_SECONDS" ]; then
      log "done이 오지 않아 표본을 끊는다"
      return 1
    fi
    sleep 15
    waited=$((waited + 15))
  done
  log "앱 쪽 done을 받았다"
}

# ---- 역할 app ----

preflight() {
  # BUSINESS: **부하 전에 두 가지를 본다.** 스텁으로 떴는가(설정 지표) · 한 건이 `ANSWERED`로
  #           끝나는가(`RETRIEVAL_MAX_DISTANCE=2.0` · 적재된 `rag_documents`). 후자가 아니면 전
  #           요청이 약 70ms `NO_EVIDENCE`로 끝나 스텁 지연을 한 번도 안 탄다(#119).
  local tag="$1"
  run_python "ai-capacity-preflight" -c '
import sys, uuid, datetime, httpx
base = sys.argv[1]
m = httpx.get(base + "/internal/metrics", timeout=10).text
ok_llm = any(l.startswith("recommendation_llm_config_info") and "provider=\"stub\"" in l for l in m.splitlines())
ok_emb = any(l.startswith("recommendation_embedding_config_info") and f"backend=\"{sys.argv[2]}\"" in l for l in m.splitlines())
exp = (datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=60)).isoformat()
r = httpx.post(base + "/internal/recommend", timeout=30, json={"correlationId": str(uuid.uuid4()), "query": "청주 가볼만한 곳", "expiresAt": exp})
outcome = r.json().get("outcome") if r.status_code == 200 else f"HTTP_{r.status_code}"
print(f"llm_stub={ok_llm} embedding_{sys.argv[2]}={ok_emb} outcome={outcome}")
sys.exit(0 if ok_llm and ok_emb and outcome == "ANSWERED" else (4 if ok_llm and ok_emb else 3))
' "$AI_BASE" "$EXPECT_EMBEDDING" 2>&1 | tee "$OUT_DIR/$FILE_PREFIX-preflight-$tag.txt"
  return "${PIPESTATUS[0]}"
}

wait_ready() {
  # AI 쪽 적재가 끝났다는 표식을 기다린다(머리말 NOTE). 적재 중에 걸린 부하는 적재 CPU를 같이 잰다.
  local waited=0 state
  while true; do
    state=$(aws s3 cp "$READY_URI" - --region "$REGION" 2>/dev/null | head -1)
    if [ -n "$state" ]; then
      log "AI 쪽 ready=$state"
      [ "$state" = "ok" ]
      return
    fi
    if [ "$waited" -ge "$PREFLIGHT_WAIT_SECONDS" ]; then
      log "AI 쪽 ready가 ${PREFLIGHT_WAIT_SECONDS}s 안에 오지 않았다"
      return 1
    fi
    sleep 15
    waited=$((waited + 15))
  done
}

wait_preflight() {
  # 스텁이 아니면(코드 3) 기다려도 바뀌지 않는다 — arm 노브가 SSM에서 빠진 회차라 바로 멈춘다.
  # 스텁인데 `ANSWERED`가 아니면(코드 4 · 연결 실패) AI 인스턴스가 아직 부팅 · 적재 중일 수 있다.
  local waited=0 code
  while true; do
    preflight "remote"
    code=$?
    [ "$code" -eq 0 ] && return 0
    if [ "$code" -eq 3 ]; then
      log "스텁으로 뜨지 않았다 — start-stack.ps1 -ArmKnobs를 확인한다"
      return 1
    fi
    if [ "$waited" -ge "$PREFLIGHT_WAIT_SECONDS" ]; then
      log "가드가 ${PREFLIGHT_WAIT_SECONDS}s 안에 통과하지 않았다"
      return 1
    fi
    sleep 20
    waited=$((waited + 20))
  done
}

run_probe() {
  local target="$1"
  log "프로브 시작 ($target · $AI_BASE · 동시성 $CONCURRENCY · ${LEVEL_SECONDS}s · 발생기 ${PROCS}프로세스)"
  run_python "ai-capacity-probe" /work/scripts/measure/ai_capacity_probe.py \
    --target "$target" \
    --ai-base "$AI_BASE" \
    --api-base http://api:8080 \
    --concurrency "$CONCURRENCY" \
    --seconds "$LEVEL_SECONDS" \
    --procs "$PROCS" \
    --label "$LABEL-$target" \
    --out-dir /out \
    2>&1 | tee -a "$OUT_DIR/$LABEL-probe.log"
  log "프로브 종료 ($target) code=${PIPESTATUS[0]}"
}

hold_until_release() {
  # NOTE: 부하 전에만 JVM 스레드를 덤프한다. 측정 중에는 SIGQUIT를 보내지 않는다.
  local api_cid
  api_cid=$(docker ps --filter "name=-api-" --format '{{.ID}}' | head -1)
  if [ -n "$api_cid" ]; then
    docker kill --signal=QUIT "$api_cid" >/dev/null || return 1
    sleep 2
    docker logs "$api_cid" 2>&1 | grep '^"recommendation-queue-worker-' \
      > "$OUT_DIR/$LABEL-queue-workers.txt"
    if [ "$(env_value RECOMMENDATION_DISPATCH_IMPL)" = inmemory ]; then
      local workers expected_workers
      workers=$(wc -l < "$OUT_DIR/$LABEL-queue-workers.txt")
      expected_workers=$(env_value RECOMMENDATION_DISPATCH_PARALLELISM)
      if [ "$workers" != "$expected_workers" ]; then
        log "워커 수 불일치: actual=$workers expected=$expected_workers"
        return 1
      fi
    fi
    upload_results || return 1
  else
    log "스레드 확인 대상 API 컨테이너가 없다"
    return 1
  fi
  # BUSINESS: **본 측정 회차(#211)는 부하를 이 에이전트가 아니라 nGrinder가 건다.** 그래도 코퍼스
  #           적재 · 스텁 가드 · 두 호스트의 컨테이너 CPU 표본은 이 에이전트의 몫이라 그대로 쓰고,
  #           프로브 자리에서 `release`를 기다린다. `holding`은 "가드를 통과했으니 부하를 걸어도
  #           된다"는 신호이고, `release`는 회차를 돈 쪽(scripts/measure/ngrinder_round.py)이 올린다.
  if [ "$CONNECTION_SMOKE" = true ]; then
    if [ "$CONNECTION_SMOKE_ON_TRIGGER" = true ]; then
      # 관측 서버가 준비된 뒤 고정된 한 묶음만 실행한다. 임의 명령/인자는 S3에서 받지 않는다.
      echo ready | aws s3 cp - "$RESULT_URI/smoke-ready" --region "$REGION" --only-show-errors || return 1
      local trigger_waited=0
      while ! aws s3api head-object --bucket "$STATE_BUCKET" \
        --key "$S3_PREFIX/result/$LABEL/smoke-run" --region "$REGION" >/dev/null 2>&1; do
        [ "$trigger_waited" -lt "$DONE_WAIT_SECONDS" ] || { log "포화 검증 trigger 대기 상한 초과"; return 1; }
        sleep 5
        trigger_waited=$((trigger_waited + 5))
      done
    fi
    # #483: 요청1600건1묶음만 보낸다. 실패 자료도 업로드하고 nGrinder 본부하는 시작하지 않는다.
    run_python "connection-smoke" /work/scripts/measure/connection_smoke.py \
      --ai-base "$AI_BASE" --requests "$CONNECTION_SMOKE_REQUESTS" --label "$LABEL" --out-dir /out \
      --api-metrics-base "http://api:${API_MANAGEMENT_PORT:-8080}" \
      --rate-rps "$CONNECTION_SMOKE_RATE" --metric-samples "$CONNECTION_SMOKE_METRIC_SAMPLES"
    probe_status=$?
    upload_results || return 1
    [ "$probe_status" -eq 0 ] || return "$probe_status"
  fi
  date -u +%Y-%m-%dT%H:%M:%SZ | aws s3 cp - "$HOLDING_URI" --region "$REGION" --only-show-errors
  log "holding을 올렸다 — release를 기다린다 (상한 ${DONE_WAIT_SECONDS}s)"
  local waited=0
  until marker_is_fresh "$RELEASE_KEY"; do
    if [ "$waited" -ge "$DONE_WAIT_SECONDS" ]; then
      log "release가 오지 않아 표본을 끊는다"
      return 1
    fi
    sleep 15
    waited=$((waited + 15))
  done
  log "release를 받았다"
}

signal_done() {
  # 성공 · 실패 어느 쪽으로 끝나든 AI 쪽 표본 루프를 끊는다. 안 올리면 그쪽이 상한까지 돈다.
  date -u +%Y-%m-%dT%H:%M:%SZ | aws s3 cp - "$DONE_URI" --region "$REGION" --only-show-errors
}

run_app_role() {
  if [ -z "$AI_BASE" ]; then
    local ai_host
    ai_host=$(env_value AI_HOST)
    [ -n "$ai_host" ] && AI_BASE="http://$ai_host:8000"
  fi
  if [ -z "$AI_BASE" ]; then
    log "AI 주소를 못 정했다 — .env의 AI_HOST가 없고 --ai-base도 없다"
    return 1
  fi
  if ! wait_ready; then
    log "AI 쪽 코퍼스가 준비되지 않아 부하를 걸지 않는다"
    return 1
  fi
  if ! wait_preflight; then
    log "가드에 걸려 부하를 걸지 않는다 (preflight 파일 참고)"
    return 1
  fi
  if [ "$TARGETS" = "hold" ]; then
    hold_until_release
    return
  fi
  local target
  for target in $TARGETS; do
    run_probe "$target"
    # 단계 사이의 잔여 연결·요청이 다음 대상의 첫 단계에 섞이지 않게 잠깐 쉰다.
    sleep 10
  done
}

# ---- 실행 ----

AI_IMAGE=$(env_value AI_IMAGE)

if [ -z "${STATE_BUCKET:-}" ] || [ -z "$AI_IMAGE" ]; then
  echo "STATE_BUCKET 또는 AI_IMAGE($ENV_FILE)를 못 읽었다." >&2
  echo "배포가 끝난 인스턴스가 맞는지 확인한다 — 부팅 중이면 두 값이 아직 없다." >&2
  exit 1
fi

mkdir -p "$OUT_DIR" "$ASSET_DIR"
# 프로브 컨테이너가 이미지의 사용자로 돌아도 결과를 쓸 수 있어야 한다.
chmod 0777 "$OUT_DIR"
# 에이전트 자신의 출력도 결과 폴더에 남긴다(#339). 부팅이 띄운 회차는 셸에 들어가지 않으므로,
# 멈춘 자리를 밖에서 보는 길이 이 파일 하나다.
exec > >(tee -a "$OUT_DIR/$FILE_PREFIX-agent.log") 2>&1

if [ "$ROLE" = "ai" ]; then
  NETWORK=$(resolve_network chroma)
else
  NETWORK=$(resolve_network api)
fi
if [ -z "$NETWORK" ]; then
  echo "배포 스택의 컨테이너를 못 찾았다 — 스택이 떠 있는지 확인한다." >&2
  [ "$ROLE" = "app" ] && signal_done
  exit 1
fi

log "image=${AI_IMAGE##*/} network=$NETWORK"
if ! aws s3 sync "s3://$STATE_BUCKET/$S3_PREFIX/assets/" "$ASSET_DIR/" --region "$REGION" --only-show-errors; then
  echo "자산을 못 받았다" >&2
  [ "$ROLE" = "app" ] && signal_done
  exit 1
fi
sha256sum "$ASSET_DIR/ai-capacity-agent.sh" "$ASSET_DIR/connection_smoke.py" > "$OUT_DIR/$FILE_PREFIX-measure-code.sha256"
snapshot_host before
upload_results

upload_loop &
UPLOADER_PID=$!
stats_loop &
STATS_PID=$!
trap 'kill "$UPLOADER_PID" "$STATS_PID" 2>/dev/null' EXIT

if [ "$ROLE" = "ai" ]; then
  run_ai_role
else
  run_app_role
  signal_done
fi

snapshot_host after
kill "$UPLOADER_PID" "$STATS_PID" 2>/dev/null
upload_results
log "끝났다. 결과: <상태 버킷>/$S3_PREFIX/result/$LABEL/"
