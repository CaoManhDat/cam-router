#!/usr/bin/env bash
# One-shot, wall-capped GPU (or local simulator) benchmark session.
# Usage: MODE=rehearse ./scripts/gpu-run.sh
#        MODE=gpu PRICE_PER_HOUR=2.50 ./scripts/gpu-run.sh
set -Eeuo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
export PATH="$HOME/.cargo/bin:$PATH"

INTERNAL_RESET=0
if [[ "${1:-}" == "--reset-engines" ]]; then
  INTERNAL_RESET=1
  shift
fi

MODE=${MODE:-rehearse}
if [[ "$INTERNAL_RESET" == 1 ]]; then
  MODE=${GPU_RUN_MODE:?GPU_RUN_MODE is required for an engine reset}
fi
ENGINES=${ENGINES:-4}
WALL_MIN=${WALL_MIN:-120}
PRICE_PER_HOUR=${PRICE_PER_HOUR:-0}
PHASES=${PHASES:-"metrics calib h2h qscale policies pd"}
# Extra cam-router policies benched against the default after h2h (pipeline
# specs). `pd` (last: it replaces the engines) runs a NIXL prefill/decode
# pair on GPUs 0 and 1 behind cam-router's pd_aware with PD_CONNECTOR=nixl.
POLICIES=${POLICIES:-"pipeline:preset=cost"}
H2H_ROUTERS=${H2H_ROUTERS:-"cam-router llm-d vllm-router"}
H2H_PHASES=${H2H_PHASES:-"pressure normal overload"}
REPEATS=${REPEATS:-3}
CALIB_N=${CALIB_N:-200}
QSCALES=${QSCALES:-"1 0.5 0.25"}
NORMAL_CELLS=${NORMAL_CELLS:-"skewed:256:16 partial:192:12 mixed:256:16"}
OVERLOAD_CELLS=${OVERLOAD_CELLS:-"skewed:384:64"}
SIM_IMAGE=ghcr.io/llm-d/llm-d-inference-sim:v1.2.0
VLLM_IMAGE=${VLLM_IMAGE:-vllm/vllm-openai:latest}
CURL_IMAGE=curlimages/curl:8.10.1
FORWARD_IMAGE=alpine/socat:1.7.4.4-r0
MODEL=${MODEL:-Qwen/Qwen3-8B}
HF_HOME=${HF_HOME:-$HOME/.cache/huggingface}
ENGINE_READY_TIMEOUT=${ENGINE_READY_TIMEOUT:-1800}
RESET_SETTLE=${RESET_SETTLE:-5}
# Must hold the longest multiturn chat (about 4.4k tokens at 68 sessions)
# plus MAX_TOKENS; size-pressure.py refuses to size a cell that would not fit.
MAX_MODEL_LEN=${MAX_MODEL_LEN:-8192}
# cam-router's precise prefix path: engines publish KV events to cam-router (ZMQ,
# via a NodePort on the kind node) and cam-router tokenizes with the model's
# own tokenizer so event blocks map onto its prefix index. KV_EVENTS=0 runs
# cam-router without them (as llm-d runs its approximate prefix scorer).
KV_EVENTS=${KV_EVENTS:-1}
KV_NODEPORT=${KV_NODEPORT:-30557}
KV_ENDPOINT=""
if [[ "$MODE" == gpu ]]; then
  MODEL_NAME=${MODEL_NAME:-qwen3-8b}
  MAX_TOKENS=${MAX_TOKENS:-64}
  MIN_DISK_GB=${MIN_DISK_GB:-60}
  ENGINE_IMAGE=$VLLM_IMAGE
else
  MODEL_NAME=${MODEL_NAME:-sim-model}
  MAX_TOKENS=${MAX_TOKENS:-8}
  MIN_DISK_GB=${MIN_DISK_GB:-5}
  ENGINE_IMAGE=$SIM_IMAGE
fi

START_EPOCH=$(date +%s)
START_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
RUN_DIR=${RUN_DIR:-gpu-results/$(date -u +%Y%m%dT%H%M%SZ)-$MODE}
RUN_DIR=${RUN_DIR%/}
TARBALL="$RUN_DIR.tar.gz"
ENGINE_NAMES=()
ENGINE_TARGET_LIST=()
ENGINE_TARGETS=""
ENGINE_IMAGE_ID=""
ENGINE_IMAGE_DIGEST=""
CURL_IMAGE_ID=""
GPU_LIST=""
GPU_COUNT=0
SHARED_GPU=0
H2H_DEPLOYED=0
POLICY_CHANGED=0
WATCHDOG_PID=""
TIMED_OUT=0

log() {
  printf '[gpu-run] %s\n' "$*"
}

show_status() {
  local now
  now=$(date +%s)
  awk -v start="$START_EPOCH" -v now="$now" -v price="$PRICE_PER_HOUR" \
    'BEGIN { minutes = (now - start) / 60; printf "[gpu-run] elapsed %.1f min | estimated cost $%.2f\n", minutes, minutes / 60 * price }'
}

phase() {
  local name=$1
  shift
  log "== phase: $name =="
  show_status
  "$@"
  log "== finished: $name =="
  show_status
}

validate_config() {
  case "$MODE" in
    rehearse|gpu) ;;
    *) echo "MODE must be rehearse or gpu (got $MODE)" >&2; exit 2 ;;
  esac
  local value
  for value in ENGINES WALL_MIN CALIB_N ENGINE_READY_TIMEOUT MIN_DISK_GB; do
    [[ "${!value}" =~ ^[1-9][0-9]*$ ]] || {
      echo "$value must be a positive integer (got ${!value})" >&2
      exit 2
    }
  done
  [[ "$PRICE_PER_HOUR" =~ ^[0-9]+([.][0-9]+)?$ ]] || {
    echo "PRICE_PER_HOUR must be a non-negative number" >&2
    exit 2
  }
}

preflight() {
  local tool
  for tool in docker kind kubectl python3 curl cargo tar; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool" >&2; return 1; }
  done
  if [[ "$MODE" == gpu ]]; then
    command -v nvidia-smi >/dev/null || { echo "missing required tool: nvidia-smi" >&2; return 1; }
    GPU_LIST=$(nvidia-smi -L)
    GPU_COUNT=$(nvidia-smi -L | wc -l | tr -d ' ')
  fi
  docker info >/dev/null

  local available
  available=$(df -Pk "$ROOT" | awk 'NR == 2 {print int($4 / 1048576)}')
  log "disk available on $ROOT: ${available} GiB (minimum $MIN_DISK_GB GiB)"
  [[ "$available" =~ ^[0-9]+$ && "$available" -ge "$MIN_DISK_GB" ]] || {
    echo "insufficient disk space; free space or lower MIN_DISK_GB after checking it" >&2
    return 1
  }
  log "mode=$MODE engines=$ENGINES model=$MODEL_NAME wall=${WALL_MIN}m"
}

ensure_cluster() {
  if ! kind get clusters | grep -qx '^camrouter$'; then
    log "creating kind cluster camrouter (an existing cluster is never replaced)"
    kind create cluster --name camrouter
  else
    log "reusing existing kind cluster camrouter"
  fi
}

reset_engines() {
  local i name running
  local names=()
  for ((i = 0; i < ENGINES; i++)); do
    names+=("camrouter-engine-$i")
  done

  if [[ "$MODE" == rehearse ]]; then
    docker restart "${names[@]}" >/dev/null
    for name in "${names[@]}"; do
      running=""
      for _ in $(seq 1 30); do
        running=$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null || true)
        [[ "$running" == true ]] && break
        sleep 1
      done
      [[ "$running" == true ]] || { echo "$name did not stay running after restart" >&2; return 1; }
    done
    # Simulator health is checked through the routers after the forwards restart.
    sleep "$RESET_SETTLE"
    return 0
  fi

  for name in "${names[@]}"; do
    docker exec "$name" python3 -c \
      'import urllib.request; r = urllib.request.Request("http://127.0.0.1:8000/reset_prefix_cache", data=b"", method="POST"); urllib.request.urlopen(r, timeout=30).read()'
  done
}

wait_engines() {
  local deadline=$((SECONDS + ENGINE_READY_TIMEOUT))
  local target all_ready attempt=0
  while ((SECONDS < deadline)); do
    all_ready=1
    local name
    for name in "${ENGINE_NAMES[@]}"; do
      if [[ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" != true ]]; then
        echo "engine container $name is not running; last log lines:" >&2
        docker logs --tail 20 "$name" >&2 || true
        return 1
      fi
    done
    for target in "${ENGINE_TARGET_LIST[@]}"; do
      if ! docker run --rm --network kind "$CURL_IMAGE" \
        -sfS --max-time 5 "http://$target/v1/models" >/dev/null 2>&1; then
        all_ready=0
      fi
    done
    [[ "$all_ready" == 1 ]] && { log "all engines serve /v1/models"; return 0; }
    if ((attempt % 6 == 0)); then
      log "waiting for engines (timeout ${ENGINE_READY_TIMEOUT}s)"
    fi
    attempt=$((attempt + 1))
    sleep 5
  done
  echo "engines did not become ready before ENGINE_READY_TIMEOUT" >&2
  return 1
}

# IPv4 address for engine $1 inside the kind network's subnet, high in the
# range (offset ENGINE_IP_OFFSET, default 240) to stay clear of kind nodes.
engine_ip() {
  local subnet
  subnet=$(docker network inspect kind -f '{{range .IPAM.Config}}{{.Subnet}} {{end}}' \
    | tr ' ' '\n' | grep -m1 '\.')
  python3 -c 'import ipaddress,sys; n=ipaddress.ip_network(sys.argv[1]); print(n[int(sys.argv[2])+int(sys.argv[3])])' \
    "$subnet" "${ENGINE_IP_OFFSET:-240}" "$1"
}

start_engines() {
  ensure_cluster
  docker pull "$ENGINE_IMAGE"
  docker pull "$CURL_IMAGE"
  # Fail in the first minute, not after the paid h2h phases.
  if [[ "$MODE" == gpu && " $PHASES " == *" pd "* ]]; then
    docker run --rm --entrypoint python3 "$ENGINE_IMAGE" -c "import nixl" \
      || { echo "pd phase needs nixl in $ENGINE_IMAGE" >&2; return 1; }
  fi
  ENGINE_IMAGE_ID=$(docker image inspect -f '{{.Id}}' "$ENGINE_IMAGE")
  ENGINE_IMAGE_DIGEST=$(docker image inspect -f \
    '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$ENGINE_IMAGE")
  CURL_IMAGE_ID=$(docker image inspect -f '{{.Id}}' "$CURL_IMAGE")

  local gpu_util=0.90 i name ip
  local args=()
  if [[ "$KV_EVENTS" == 1 ]]; then
    KV_ENDPOINT="tcp://$(docker inspect -f '{{with index .NetworkSettings.Networks "kind"}}{{.IPAddress}}{{end}}' camrouter-control-plane):$KV_NODEPORT"
    log "engines publish KV events to $KV_ENDPOINT (topic kv@sim-<i>@$MODEL_NAME)"
  fi
  if [[ "$MODE" == gpu ]]; then
    mkdir -p "$HF_HOME"
    if ((GPU_COUNT >= ENGINES)); then
      SHARED_GPU=0
    else
      SHARED_GPU=1
      gpu_util=$(awk -v n="$ENGINES" 'BEGIN {printf "%.4f", 0.90 / n}')
      log "WARNING: only $GPU_COUNT GPU(s) for $ENGINES engines; ALL ENGINES SHARE GPUs"
      log "WARNING: using --gpus all and --gpu-memory-utilization=$gpu_util; comparison is weaker"
    fi
  fi

  for ((i = 0; i < ENGINES; i++)); do
    name="camrouter-engine-$i"
    ENGINE_NAMES+=("$name")
    if docker container inspect "$name" >/dev/null 2>&1; then
      log "removing stale engine container $name"
      docker rm -f "$name" >/dev/null
    fi

    # Fixed IP per engine: stable across `docker restart` (rehearsal resets)
    # and known before start, which the simulator needs as POD_IP.
    ip=$(engine_ip "$i")
    args=(docker run -d --name "$name" --network kind --ip "$ip")
    if [[ "$MODE" == rehearse ]]; then
      args+=(--env "POD_IP=$ip" --env "POD_NAME=$name" --env NAMESPACE=h2h
        "$ENGINE_IMAGE"
        "--model=$MODEL_NAME"
        --port=8000
        --enable-kvcache
        --block-size=8
        --kv-cache-size=1024
        --prefill-overhead=40ms
        --prefill-time-per-token=1ms
        --inter-token-latency=5ms
        --max-num-seqs=4
        --max-waiting-queue-length=256
        --seed=42)
      if [[ -n "$KV_ENDPOINT" ]]; then
        args+=("--zmq-endpoint=$KV_ENDPOINT" "--zmq-topic=kv@sim-$i@$MODEL_NAME")
      fi
    else
      # Shared vLLM cache: torch.compile artifacts survive engine restarts
      # (the P/D phase restarts engines on the same model).
      mkdir -p "$HOME/.cache/vllm"
      args+=(--env VLLM_SERVER_DEV_MODE=1 --env HF_HOME=/root/.cache/huggingface
        --volume "$HF_HOME:/root/.cache/huggingface" --volume "$HOME/.cache/vllm:/root/.cache/vllm")
      if [[ -n "${HF_TOKEN:-}" ]]; then
        export HF_TOKEN
        args+=(--env HF_TOKEN)
      fi
      if ((SHARED_GPU)); then
        args+=(--gpus all)
      else
        args+=("--gpus" "device=$i")
      fi
      args+=("$ENGINE_IMAGE"
        --model "$MODEL"
        --served-model-name "$MODEL_NAME"
        --host 0.0.0.0
        --port 8000
        --enable-prefix-caching
        --max-model-len "$MAX_MODEL_LEN"
        --gpu-memory-utilization "$gpu_util")
      if [[ -n "$KV_ENDPOINT" ]]; then
        args+=(--kv-events-config
          "{\"enable_kv_cache_events\":true,\"publisher\":\"zmq\",\"endpoint\":\"$KV_ENDPOINT\",\"topic\":\"kv@sim-$i@$MODEL_NAME\"}")
      fi
    fi
    "${args[@]}" >/dev/null
  done

  for name in "${ENGINE_NAMES[@]}"; do
    ip=$(docker inspect -f '{{with index .NetworkSettings.Networks "kind"}}{{.IPAddress}}{{end}}' "$name")
    [[ -n "$ip" ]] || { echo "could not determine $name IP on docker network kind" >&2; return 1; }
    ENGINE_TARGET_LIST+=("$ip:8000")
  done
  ENGINE_TARGETS="${ENGINE_TARGET_LIST[*]}"
  export ENGINE_TARGETS
  wait_engines
}

configure_h2h() {
  GPU_RUN_MODE=$MODE
  FLEET=external
  FLEET_SIZE=$ENGINES
  printf -v RESET_CMD '%q --reset-engines' "$ROOT/scripts/gpu-run.sh"
  export GPU_RUN_MODE ENGINES RESET_SETTLE FLEET FLEET_SIZE MODEL_NAME ENGINE_TARGETS RESET_CMD
  export NORMAL_CELLS OVERLOAD_CELLS MAX_TOKENS ENGINE_IMAGE ENGINE_IMAGE_DIGEST
}

ensure_bench_pod() {
  if ! kubectl --context kind-camrouter -n h2h get pod h2h-bench >/dev/null 2>&1; then
    kubectl --context kind-camrouter -n h2h run h2h-bench --image=cam-router-tools:h2h \
      --image-pull-policy=IfNotPresent --restart=Never \
      --command -- sleep 1000000000 >/dev/null
  fi
  kubectl --context kind-camrouter -n h2h wait --for=condition=Ready \
    pod/h2h-bench --timeout=120s >/dev/null
}

# Point cam-router at the engines' KV events and the model tokenizer (see
# KV_EVENTS). Block size comes from the engine itself (cache_config_info).
configure_cam_router_kv() {
  [[ "$KV_EVENTS" == 1 ]] || return 0
  local tok="" block
  # TOKENIZE_REMOTE: route on the engine's own token IDs (chat template
  # included), so routing chains match the engines' BlockStored chains.
  local envs=(ZMQ_KV_BIND=tcp://0.0.0.0:5557 "TOKENIZE_REMOTE=${TOKENIZE_REMOTE:-1}")
  kubectl --context kind-camrouter -n h2h apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Service
metadata: {name: cam-router-kv, namespace: h2h}
spec:
  type: NodePort
  selector: {app: cam-router}
  ports: [{name: zmq, port: 5557, targetPort: 5557, nodePort: $KV_NODEPORT}]
EOF
  block=$(docker run --rm --network kind "$CURL_IMAGE" -sf --max-time 30 \
      "http://${ENGINE_TARGET_LIST[0]}/metrics" \
    | grep -m1 '^vllm:cache_config_info' | grep -oE '[{,]block_size="[0-9]+"' | grep -oE '[0-9]+' || true)
  [[ -n "$block" ]] && envs+=("VLLM_BLOCK_IDS=$block")
  if [[ -n "${TOKENIZER_FILE:-}" ]]; then
    tok=$TOKENIZER_FILE
  elif [[ "$MODE" == gpu ]]; then
    tok=$(ls -1 "$HF_HOME/hub/models--${MODEL//\//--}"/snapshots/*/tokenizer.json 2>/dev/null | head -1 || true)
  fi
  if [[ -n "$tok" ]]; then
    docker exec camrouter-control-plane mkdir -p /cam-router-tokenizer
    docker cp -L "$tok" camrouter-control-plane:/cam-router-tokenizer/tokenizer.json >/dev/null
    # Its chat template lets cam-router tokenize chats in-process instead of
    # calling the engine's /tokenize per request (TOKENIZE_REMOTE fallback).
    if [[ -f "$(dirname "$tok")/tokenizer_config.json" ]]; then
      docker cp -L "$(dirname "$tok")/tokenizer_config.json" camrouter-control-plane:/cam-router-tokenizer/ >/dev/null
    fi
    if ! kubectl --context kind-camrouter -n h2h get deploy cam-router \
        -o jsonpath='{.spec.template.spec.volumes[*].name}' | grep -qw cam-router-tok; then
      kubectl --context kind-camrouter -n h2h patch deploy cam-router --type=json -p \
        '[{"op":"add","path":"/spec/template/spec/volumes/-","value":{"name":"cam-router-tok","hostPath":{"path":"/cam-router-tokenizer"}}},{"op":"add","path":"/spec/template/spec/containers/0/volumeMounts/-","value":{"name":"cam-router-tok","mountPath":"/cam-router-tokenizer","readOnly":true}}]' >/dev/null
    fi
    envs+=(TOKENIZER_PATH=/cam-router-tokenizer/tokenizer.json)
  elif [[ "$MODE" == gpu ]]; then
    log "WARNING: no tokenizer.json for $MODEL under $HF_HOME; KV events cannot steer cam-router"
  fi
  kubectl --context kind-camrouter -n h2h set env deploy/cam-router "${envs[@]}" >/dev/null
  kubectl --context kind-camrouter -n h2h rollout status deploy/cam-router --timeout=180s >/dev/null
  log "cam-router KV path: ${envs[*]} tokenizer=${tok:-none}"
  printf '%s\n' "${envs[@]}" "tokenizer_source=${tok:-none}" >"$RUN_DIR/cam-router-kv-config.txt"
}

# Longest request seen vs the drain grace period: a router SIGTERM must not
# cut a generation, so the grace period must cover the slowest one.
report_longest_request() {
  local grace
  grace=$(awk '/^terminationGracePeriodSeconds:/ {print $2}' "$ROOT/charts/cam-router/values.yaml")
  python3 - "$RUN_DIR" "$grace" <<'PY' | while read -r line; do log "$line"; done
import json, pathlib, sys
worst = 0.0
for p in pathlib.Path(sys.argv[1]).rglob("*.json"):
    try:
        worst = max(worst, float(json.loads(p.read_text()).get("max_ms") or 0))
    except (ValueError, AttributeError, OSError):
        pass
if worst:
    grace = float(sys.argv[2])
    verdict = "ok" if worst / 1000 + 3 < grace else "WARNING: raise terminationGracePeriodSeconds"
    print(f"longest request {worst / 1000:.1f}s (+3s accept delay) vs drain grace {grace:.0f}s: {verdict}")
PY
}

# Save the live policy (cam_router_policy_info) so each cell proves its setting.
record_policy() {
  local out=$1 want=$2
  kubectl --context kind-camrouter get --raw \
    /api/v1/namespaces/h2h/services/cam-router:8000/proxy/metrics 2>/dev/null \
    | grep '^cam_router_policy_info' >"$out" || true
  grep -q -- "$want" "$out" || log "WARNING: live policy lacks $want (see $out)"
}

# Snapshot cam-router's KV-event counters (proof the precise path was live).
record_kv_events() {
  [[ "$KV_EVENTS" == 1 ]] || return 0
  local out="$RUN_DIR/h2h/cam-router-kv-events.txt"
  mkdir -p "$RUN_DIR/h2h"
  kubectl --context kind-camrouter get --raw \
    /api/v1/namespaces/h2h/services/cam-router:8000/proxy/metrics 2>/dev/null \
    | grep '^cam_router_kv_events_total' >"$out" || true
  if grep -q 'type="stored"' "$out"; then
    log "cam-router received KV events: $(awk '/stored/ {s += $NF} END {print s}' "$out") stored"
  else
    log "WARNING: cam-router received no KV events (see $out)"
  fi
}

ensure_h2h_deployed() {
  if [[ "$H2H_DEPLOYED" == 0 ]]; then
    log "building cam-router and deploying external h2h fleet"
    OUTDIR="$RUN_DIR/h2h" BUILD=1 ./scripts/h2h.sh deploy
    configure_cam_router_kv
    H2H_DEPLOYED=1
  fi
  ensure_bench_pod
}

run_h2h_bench() {
  local outdir=$1 repeats=$2 h2h_phases=$3 routers=$4
  OUTDIR="$outdir" REPEATS="$repeats" PHASES="$h2h_phases" ROUTERS="$routers" \
    ./scripts/h2h.sh bench
}

phase_metrics() {
  local dir="$RUN_DIR/metrics" i target
  mkdir -p "$dir"
  for ((i = 0; i < ENGINES; i++)); do
    target=${ENGINE_TARGET_LIST[$i]}
    docker run --rm --network kind "$CURL_IMAGE" \
      -sfS --max-time 30 "http://$target/metrics" >"$dir/engine-$i.txt"
  done

  python3 - "$dir" "$ENGINES" <<'PY' | tee "$dir/metric-check.txt"
from pathlib import Path
import sys

required = [
    "vllm:num_requests_waiting",
    "vllm:num_requests_running",
    "vllm:kv_cache_usage_perc",
    "vllm:prefix_cache_queries_total",
    "vllm:prefix_cache_hits_total",
]


def has_metric(text, name):
    for line in text.splitlines():
        if line.startswith("#") or not line.startswith(name):
            continue
        suffix = line[len(name):]
        if not suffix or suffix[0].isspace() or suffix[0] == "{":
            return True
    return False


reference = Path("docs/vllm-metrics-sample.txt").read_text()
for name in required:
    if not has_metric(reference, name):
        print(f"reference sample missing metric: {name}")
for i in range(int(sys.argv[2])):
    text = (Path(sys.argv[1]) / f"engine-{i}.txt").read_text()
    missing = [name for name in required if not has_metric(text, name)]
    if missing:
        print(f"engine-{i} missing metrics before any traffic: {', '.join(missing)} (counters may be created on first request; h2h metric snapshots confirm them)")
    else:
        print(f"engine-{i}: all required metric names present")
PY
}

run_calib_cell() {
  local name=$1 workload=$2 max_tokens=$3 stream=$4
  local dir="$RUN_DIR/calib"
  local args=(bench --base-url http://sim-0.sim.h2h.svc.cluster.local:8000
    --n "$CALIB_N" --concurrency 1 --workload "$workload"
    --model "$MODEL_NAME" --max-tokens "$max_tokens")
  [[ "$stream" == 1 ]] && args+=(--stream)
  kubectl --context kind-camrouter -n h2h exec h2h-bench -- \
    "${args[@]}" --out "/tmp/gpu-calib-$name.json" >"$dir/$name.stdout.json"
  kubectl --context kind-camrouter -n h2h exec h2h-bench -- \
    cat "/tmp/gpu-calib-$name.json" >"$dir/$name.json"
}

phase_calib() {
  ensure_h2h_deployed
  local dir="$RUN_DIR/calib"
  mkdir -p "$dir"
  # Hit/miss split by workload, not by a per-request header (stock vLLM
  # sends no x-mock-hit): `skewed` reuses 8 hot preambles, so after the
  # first 8 requests every prompt is a prefix-cache hit (median = hit);
  # `random` never repeats (every request = miss). All cells stream so TTFT
  # is first-chunk time, not end-to-end. reset_engines between cells keeps
  # the miss cells cold.
  reset_engines
  run_calib_cell cell_hit_ttft skewed 5 1
  reset_engines
  run_calib_cell cell_miss_ttft random 5 1
  reset_engines
  run_calib_cell cell_hit_tpot skewed 200 1
  reset_engines
  run_calib_cell cell_miss_tpot random 200 1
  reset_engines
  run_calib_cell cell_prefill prefill-heavy 5 1

  python3 - "$dir" <<'PY'
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
cells = ("cell_hit_ttft", "cell_miss_ttft", "cell_hit_tpot", "cell_miss_tpot", "cell_prefill")
r = {}
for name in cells:
    with (root / f"{name}.json").open() as fh:
        r[name] = json.load(fh)
    if not r[name].get("ok_2xx"):
        raise SystemExit(f"{name} produced no 2xx responses")
calibration = {
    "hit_ttft_ms": r["cell_hit_ttft"].get("ttft_p50_ms"),
    "miss_ttft_ms": r["cell_miss_ttft"].get("ttft_p50_ms"),
    "hit_tpot_ms": r["cell_hit_tpot"].get("tpot_p50_ms"),
    "miss_tpot_ms": r["cell_miss_tpot"].get("tpot_p50_ms"),
}
with (root / "calibrate.json").open("w") as fh:
    json.dump(calibration, fh, indent=2)
    fh.write("\n")
print("calibration:", json.dumps(calibration))
PY
  ./scripts/calibrate.sh "$dir/calibrate.json" | tee "$dir/calibrate.env"
}

phase_h2h() {
  ensure_h2h_deployed
  # Size the pressure cells to the engines' measured KV cache (GPU caches
  # are 4-40x the simulator's; unsized cells fit everywhere and tie).
  if [[ -z "${PRESSURE_ARGS:-}" ]]; then
    # GPU VM: the host reaches engines on the kind network directly. The
    # rehearsal (Docker Desktop/colima) cannot, so it goes via the API proxy.
    local engine_arg=(--kube-pod sim-0)
    [[ "$MODE" == gpu ]] && engine_arg=(--url "http://${ENGINE_TARGET_LIST[0]}")
    PRESSURE_ARGS=$(python3 scripts/size-pressure.py --engines "$ENGINES" \
      "${engine_arg[@]}" --model "$MODEL_NAME" --max-tokens "$MAX_TOKENS" \
      2>"$RUN_DIR/pressure-sizing.json") \
      || { log "pressure sizing failed: $(tail -1 "$RUN_DIR/pressure-sizing.json")"; exit 1; }
  fi
  # Each prefix/session must recur ~10x or cold misses swamp the routing
  # signal: scale request counts with the sized working set (big GPUs).
  if [[ -z "${PRESSURE_CELLS:-}" && -n "$PRESSURE_ARGS" ]]; then
    local p sess
    p=$(sed -E 's/.*--prefixes ([0-9]+).*/\1/' <<<"$PRESSURE_ARGS")
    sess=$(sed -E 's/.*--sessions ([0-9]+).*/\1/' <<<"$PRESSURE_ARGS")
    PRESSURE_CELLS="many-prefix:$(( p * 10 > 1200 ? p * 10 : 1200 )):16 multiturn:$(( sess * 16 > 1024 ? sess * 16 : 1024 )):16"
    export PRESSURE_CELLS
  fi
  log "pressure args: ${PRESSURE_ARGS:-<defaults>} cells: ${PRESSURE_CELLS:-<defaults>}"
  export PRESSURE_ARGS
  run_h2h_bench "$RUN_DIR/h2h" "$REPEATS" "$H2H_PHASES" "$H2H_ROUTERS"
  record_kv_events
}

restore_policy() {
  [[ "$POLICY_CHANGED" == 1 ]] || return 0
  kubectl --context kind-camrouter -n h2h set env deployment/cam-router POLICY=pipeline
  kubectl --context kind-camrouter -n h2h rollout status deployment/cam-router --timeout=180s
  POLICY_CHANGED=0
}

# The queue floor is max(qfloor, qscale x mean load); on real engines the
# mean term dominates, so qscale is the knob. Overload is included: on the
# sim, qscale=1 let the hot prefix split 104/88 there (docs/notes/benchmark-log.md).
phase_qscale() {
  ensure_h2h_deployed
  local q
  for q in $QSCALES; do
    log "qscale=$q"
    kubectl --context kind-camrouter -n h2h set env deployment/cam-router "POLICY=pipeline:qscale=$q"
    POLICY_CHANGED=1
    kubectl --context kind-camrouter -n h2h rollout status deployment/cam-router --timeout=180s
    record_policy "$RUN_DIR/qscale-$q.policy.txt" "qscale=$q,"
    NORMAL_CELLS="partial:192:12 skewed:256:16" \
      run_h2h_bench "$RUN_DIR/qscale-$q" 2 "normal overload" cam-router
  done
  restore_policy
}

# Each POLICIES spec on the same cells as h2h, cam-router only; compare with
# h2h/ (the default policy) from the same run.
phase_policies() {
  ensure_h2h_deployed
  local spec
  for spec in $POLICIES; do
    log "policy $spec"
    kubectl --context kind-camrouter -n h2h set env deployment/cam-router "POLICY=$spec"
    POLICY_CHANGED=1
    kubectl --context kind-camrouter -n h2h rollout status deployment/cam-router --timeout=180s
    # policy_info shows a preset expanded, so only the policy name is checkable.
    local want=${spec#pipeline:}
    [[ "$want" == preset=* ]] && want='policy="pipeline"'
    record_policy "$RUN_DIR/policy-${spec//[:=,]/_}.policy.txt" "$want"
    run_h2h_bench "$RUN_DIR/policy-${spec//[:=,]/_}" 2 "$H2H_PHASES" cam-router
  done
  restore_policy
}

# NIXL prefill/decode: P on GPU 0, D on GPU 1, cam-router (pd_aware) in front.
# Two passes over the same request shape: PD_CONNECTOR=nixl (D pulls P's KV)
# and unset (no sidecar, so D recomputes): D's prefill time is the proof.
phase_pd() {
  if [[ "$MODE" == gpu ]] && ((GPU_COUNT < 2)); then
    log "pd: needs 2 GPUs, skipped"
    return 0
  fi
  local dir="$RUN_DIR/pd" i ip name role router_ip connector targets=()
  mkdir -p "$dir"
  docker rm -f "${ENGINE_NAMES[@]}" >/dev/null 2>&1 || true
  ENGINE_NAMES=()
  ENGINE_TARGET_LIST=()
  for i in 0 1; do
    role=$([[ $i == 0 ]] && echo prefill || echo decode)
    name="camrouter-pd-$role"
    ip=$(engine_ip "$i")
    docker rm -f "$name" >/dev/null 2>&1 || true
    # Shared IPC and PID namespaces are meant to let UCX use CUDA IPC between
    # the two containers. shortcut: on Lambda 2x A6000 (PCIe, 2026-12-05) the
    # transfer still ran at ~35 MB/s, also with both GPUs visible; profile UCX
    # (UCX_LOG_LEVEL=info, UCX_TLS) before timing P/D latency.
    if [[ "$MODE" == rehearse ]]; then
      # The simulator answers kv_transfer_params like vLLM and charges a
      # transfer instead of a prefill: exercises the same router path.
      docker run -d --name "$name" --network kind --ip "$ip" "$ENGINE_IMAGE" \
        "--model=$MODEL_NAME" --port=8000 --max-model-len=8192 \
        --prefill-overhead=40ms --prefill-time-per-token=1ms --inter-token-latency=5ms \
        --kv-cache-transfer-latency=20ms >/dev/null
    else
      docker run -d --name "$name" --network kind --ip "$ip" --ipc host --pid host --gpus "device=$i" \
        --env HF_HOME=/root/.cache/huggingface --env "VLLM_NIXL_SIDE_CHANNEL_HOST=$ip" \
        --volume "$HF_HOME:/root/.cache/huggingface" --volume "$HOME/.cache/vllm:/root/.cache/vllm" "$ENGINE_IMAGE" \
        --model "$MODEL" --served-model-name "$MODEL_NAME" --host 0.0.0.0 --port 8000 \
        --enable-prefix-caching --max-model-len "$MAX_MODEL_LEN" --gpu-memory-utilization 0.9 \
        --kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_both"}' >/dev/null
    fi
    ENGINE_NAMES+=("$name")
    ENGINE_TARGET_LIST+=("$ip:8000")
    targets+=("$role=http://$ip:8000")
  done
  wait_engines
  cat >"$dir/cam-router-pd.yaml" <<CFG
listen: 0.0.0.0:8000
policy: pd_aware
telemetry_interval_secs: 1
discovery:
  mode: static
  backends:
    - { id: prefill, url: "http://${ENGINE_TARGET_LIST[0]}", cluster: local, role: prefill }
    - { id: decode, url: "http://${ENGINE_TARGET_LIST[1]}", cluster: local, role: decode }
CFG
  router_ip=$(engine_ip 8)
  for connector in nixl none; do
    docker rm -f camrouter-pd-router >/dev/null 2>&1 || true
    docker run -d --name camrouter-pd-router --network kind --ip "$router_ip" \
      --volume "$(cd "$dir" && pwd):/cfg:ro" --env CONFIG=/cfg/cam-router-pd.yaml \
      --env "PD_CONNECTOR=$([[ $connector == nixl ]] && echo nixl)" cam-router:h2h router >/dev/null
    sleep 3
    # In a container on the kind network: Docker Desktop hosts cannot reach it.
    docker run --rm --network kind --volume "$ROOT/scripts:/s:ro" \
      --volume "$(cd "$dir" && pwd):/out" python:3.12-alpine python3 /s/pd-check.py \
      --router "http://$router_ip:8000" --engine "${targets[0]}" --engine "${targets[1]}" \
      --model "$MODEL_NAME" --out "/out/pd-$connector.json" | tee "$dir/pd-$connector.log"
    docker logs camrouter-pd-router >"$dir/router-$connector.log" 2>&1
  done
  docker rm -f camrouter-pd-router >/dev/null 2>&1 || true
  for name in "${ENGINE_NAMES[@]}"; do
    docker logs --tail 200 "$name" >"$dir/$name.log" 2>&1
  done
}

write_run_metadata() {
  local exit_status=$1 run_status=success now end_utc
  now=$(date +%s)
  end_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  if [[ "$TIMED_OUT" == 1 ]]; then
    run_status=timed_out
  elif [[ "$exit_status" != 0 ]]; then
    run_status=failed
  fi
  START_EPOCH="$START_EPOCH" END_EPOCH="$now" START_UTC="$START_UTC" END_UTC="$end_utc" \
  RUN_STATUS="$run_status" EXIT_STATUS="$exit_status" RUN_DIR="$RUN_DIR" MODE="$MODE" \
  MODEL="$MODEL" MODEL_NAME="$MODEL_NAME" ENGINE_IMAGE="$ENGINE_IMAGE" \
  ENGINE_IMAGE_ID="$ENGINE_IMAGE_ID" ENGINE_IMAGE_DIGEST="$ENGINE_IMAGE_DIGEST" \
  CURL_IMAGE="$CURL_IMAGE" CURL_IMAGE_ID="$CURL_IMAGE_ID" FORWARD_IMAGE="$FORWARD_IMAGE" \
  GPU_LIST="$GPU_LIST" GPU_COUNT="$GPU_COUNT" SHARED_GPU="$SHARED_GPU" ENGINES="$ENGINES" \
  PRICE_PER_HOUR="$PRICE_PER_HOUR" WALL_MIN="$WALL_MIN" \
  CAM_ROUTER_GIT=$(git rev-parse HEAD 2>/dev/null || echo unknown) python3 - <<'PY'
import json
import os

def integer_or_raw(name):
    try:
        return int(os.environ[name])
    except ValueError:
        return os.environ[name]


start = int(os.environ["START_EPOCH"])
end = int(os.environ["END_EPOCH"])
elapsed_minutes = (end - start) / 60
try:
    price = float(os.environ["PRICE_PER_HOUR"])
    estimated_cost = round(elapsed_minutes / 60 * price, 4)
except ValueError:
    # Even invalid configuration is recorded in the failure metadata.
    price = os.environ["PRICE_PER_HOUR"]
    estimated_cost = None
metadata = {
    "mode": os.environ["MODE"],
    "status": os.environ["RUN_STATUS"],
    "exit_status": int(os.environ["EXIT_STATUS"]),
    "model": os.environ["MODEL"] if os.environ.get("MODE") == "gpu" else "simulator (" + os.environ["MODEL_NAME"] + ")",
    "served_model_name": os.environ["MODEL_NAME"],
    "engine_count": integer_or_raw("ENGINES"),
    "engine_image": os.environ["ENGINE_IMAGE"],
    "engine_image_id": os.environ["ENGINE_IMAGE_ID"],
    "engine_image_digest": os.environ["ENGINE_IMAGE_DIGEST"],
    "curl_image": os.environ["CURL_IMAGE"],
    "curl_image_id": os.environ["CURL_IMAGE_ID"],
    "forward_image": os.environ["FORWARD_IMAGE"],
    "gpu_list": os.environ["GPU_LIST"].splitlines(),
    "gpu_count": int(os.environ["GPU_COUNT"]),
    "shared_gpus": os.environ["SHARED_GPU"] == "1",
    "start_utc": os.environ["START_UTC"],
    "end_utc": os.environ["END_UTC"],
    "elapsed_minutes": round(elapsed_minutes, 3),
    "wall_minutes": integer_or_raw("WALL_MIN"),
    "price_per_hour": price,
    "estimated_cost": estimated_cost,
    "cam_router_git": os.environ["CAM_ROUTER_GIT"],
}
with open(os.path.join(os.environ["RUN_DIR"], "run-metadata.json"), "w") as fh:
    json.dump(metadata, fh, indent=2)
    fh.write("\n")
PY
}

on_term() {
  [[ -f "$RUN_DIR/.wall-expired" ]] && TIMED_OUT=1
  exit 124
}

start_watchdog() {
  local main_pid=$$ initial_children pid watchdog_pid
  (
    watchdog_pid=$BASHPID
    sleep "$((WALL_MIN * 60))"
    : >"$RUN_DIR/.wall-expired"
    echo "WALL_MIN=$WALL_MIN exceeded; terminating the run" >&2
    # Signal the active command tree as well as the parent so Bash can run its
    # EXIT trap immediately. Exclude this watchdog's own process branch.
    initial_children=$(python3 - "$main_pid" "$watchdog_pid" <<'PY'
import os
import signal
import subprocess
import sys

root = int(sys.argv[1])
watchdog = int(sys.argv[2])
children = {}
for line in subprocess.check_output(["ps", "-eo", "pid=,ppid="], text=True).splitlines():
    fields = line.split()
    if len(fields) == 2:
        pid, parent = map(int, fields)
        children.setdefault(parent, []).append(pid)
ordered = []


def visit(parent):
    for child in children.get(parent, []):
        if child == watchdog:
            continue
        visit(child)
        ordered.append(child)


visit(root)
for pid in [*ordered, root]:
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
print(" ".join(map(str, ordered)))
PY
)
    # Bash can defer its TERM trap behind a child that ignores TERM. Escalate
    # only those original children, never newer cleanup/tar processes and never
    # the parent: the parent must survive to write metadata and the tarball.
    for _ in $(seq 1 10); do
      kill -0 "$main_pid" >/dev/null 2>&1 || exit 0
      sleep 1
    done
    echo "watchdog graceful wait expired; killing stuck pre-watchdog children" >&2
    for pid in $initial_children; do
      kill -KILL "$pid" >/dev/null 2>&1 || true
    done
  ) &
  WATCHDOG_PID=$!
}

finalize() {
  local status=$?
  trap - EXIT INT TERM
  set +e
  [[ -f "$RUN_DIR/.wall-expired" ]] && TIMED_OUT=1
  if [[ -n "$WATCHDOG_PID" ]]; then
    kill "$WATCHDOG_PID" >/dev/null 2>&1
  fi
  if [[ "$POLICY_CHANGED" == 1 && "$H2H_DEPLOYED" == 1 ]]; then
    restore_policy
  fi
  if ((${#ENGINE_NAMES[@]})); then
    docker rm -f "${ENGINE_NAMES[@]}" >/dev/null 2>&1
  fi
  # The external sim fleet forwards to the engines just removed; put the
  # simulator fleet back so later kind runs don't hit dead IPs (all 502s).
  if [[ "$H2H_DEPLOYED" == 1 ]]; then
    kubectl --context kind-camrouter -n h2h delete statefulset/sim service/sim --ignore-not-found >/dev/null
    kubectl --context kind-camrouter apply -k "$ROOT/k8s/h2h" >/dev/null
  fi
  if command -v python3 >/dev/null 2>&1; then
    report_longest_request
    write_run_metadata "$status" || status=1
  fi
  if tar -czf "$TARBALL" -C "$(dirname "$RUN_DIR")" "$(basename "$RUN_DIR")"; then
    printf '[gpu-run] results: %s\n' "$TARBALL"
  else
    echo "failed to create $TARBALL" >&2
    status=1
  fi
  show_status
  exit "$status"
}

if [[ "$INTERNAL_RESET" == 1 ]]; then
  [[ $# == 0 ]] || { echo "--reset-engines takes no additional arguments" >&2; exit 2; }
  reset_engines
  exit 0
fi
mkdir -p "$RUN_DIR"
trap finalize EXIT
trap on_term TERM
trap 'exit 130' INT
[[ $# == 0 ]] || { echo "usage: $0 (configure with environment variables)" >&2; exit 2; }
validate_config
start_watchdog
phase preflight preflight
phase engines start_engines
configure_h2h
for selected in $PHASES; do
  case "$selected" in
    metrics) phase metrics phase_metrics ;;
    calib) phase calib phase_calib ;;
    h2h) phase h2h phase_h2h ;;
    qscale) phase qscale phase_qscale ;;
    policies) phase policies phase_policies ;;
    pd) phase pd phase_pd ;;
    *) echo "unknown phase: $selected (expected metrics calib h2h qscale policies pd)" >&2; exit 2 ;;
  esac
done
