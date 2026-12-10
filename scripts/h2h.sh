#!/usr/bin/env bash
# Reproducible cam-router vs llm-d standalone EPP/Envoy head-to-head on kind.
# Usage: ./scripts/h2h.sh [all|deploy|bench]
# Environment: REPEATS=3, PHASES="normal overload" (also: pressure), ROUTERS="cam-router llm-d vllm-router",
# FLEET=sim|external, FLEET_SIZE=4, MODEL_NAME=sim-model.
set -Eeuo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
export PATH="$HOME/.cargo/bin:$PATH"

MODE=${1:-all}
FLEET=${FLEET:-sim}
FLEET_SIZE=${FLEET_SIZE:-4}
MODEL_NAME=${MODEL_NAME:-sim-model}
REPEATS=${REPEATS:-3}
PHASES=${PHASES:-"normal overload"}
ROUTERS=${ROUTERS:-"cam-router llm-d vllm-router"}
OUTDIR=${OUTDIR:-bench-results/h2h}
NORMAL_CELLS=${NORMAL_CELLS:-"skewed:256:16 partial:192:12 mixed:256:16"}
OVERLOAD_CELLS=${OVERLOAD_CELLS:-"skewed:384:64"}
# Cache-pressure cells: the prefix working set fits the fleet's KV cache but
# not one engine's, so the engine hit rate depends on the router.
PRESSURE_CELLS=${PRESSURE_CELLS:-"many-prefix:1200:16 multiturn:1024:16"}
# Extra bench args for pressure cells, e.g. from scripts/size-pressure.py
# ("--prefixes P --sessions S --zipf 0.5") so the working set matches the
# engines' real cache size.
PRESSURE_ARGS=${PRESSURE_ARGS:-}
CAM_ROUTER_PORT=${CAM_ROUTER_PORT:-18000}
LLMD_PORT=${LLMD_PORT:-18081}
MAX_TOKENS=${MAX_TOKENS:-8}
STREAM=${STREAM:-1}
DISCOVERY_WAIT=${DISCOVERY_WAIT:-2}
METRICS_SETTLE=${METRICS_SETTLE:-0.2}
BUILD=${BUILD:-1}
PULL=${PULL:-1}
BENCH=./target/release/bench
METRICS_HELPER=scripts/h2h-sim-metrics.py
FORWARD_IMAGE=alpine/socat:1.7.4.4-r0
IMAGES=()
case "$FLEET" in
  sim) IMAGES+=(ghcr.io/llm-d/llm-d-inference-sim:v1.2.0) ;;
  external) IMAGES+=("$FORWARD_IMAGE") ;;
  *) echo "unknown FLEET: $FLEET (expected sim or external)" >&2; exit 2 ;;
esac
IMAGES+=(
  ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.0.0
  docker.io/envoyproxy/envoy:distroless-v1.33.2
  docker.io/vllm/vllm-router:nightly
)
export FLEET FLEET_SIZE MODEL_NAME
PIDS=()

FWD_PIDS=()

cleanup() {
  local pid
  for pid in "${PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true
  done
  for pid in "${PIDS[@]:-}"; do
    [[ -n "$pid" ]] && wait "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT

require_tools() {
  local tool
  for tool in docker kind kubectl python3 curl cargo; do
    command -v "$tool" >/dev/null || { echo "missing required tool: $tool" >&2; exit 1; }
  done
  kind get clusters | grep -qx "$KIND_CLUSTER" || {
    echo "required kind cluster '$KIND_CLUSTER' does not exist; refusing to create or replace it" >&2
    exit 1
  }
  kubectl --context kind-$KIND_CLUSTER get node "$KIND_CLUSTER-control-plane" >/dev/null
}

render_external_fleet() {
  FLEET_SIZE="$FLEET_SIZE" ENGINE_TARGETS="$ENGINE_TARGETS" python3 - <<'PY'
import os
from pathlib import Path

path = Path("k8s/h2h/external-fleet.yaml.tmpl")
rendered = path.read_text()
for name in ("FLEET_SIZE", "ENGINE_TARGETS"):
    rendered = rendered.replace("${" + name + "}", os.environ[name])
print(rendered, end="")
PY
}

deploy() {
  if [[ "$BUILD" == 1 ]]; then
    cargo build --release
    docker build -t cam-router:h2h .
    docker build --target tools -t cam-router-tools:h2h .
  fi
  [[ -x "$BENCH" ]] || { echo "$BENCH missing; run with BUILD=1" >&2; exit 1; }
  if [[ "$PULL" == 1 ]]; then
    local image
    for image in "${IMAGES[@]}"; do
      docker pull "$image"
    done
  fi
  # Loading every image makes rollout resets independent of registry access.
  # Save one platform to a tarball: `kind load docker-image` imports with
  # --all-platforms and fails on multi-arch images whose other platforms were
  # never pulled ("content digest ... not found").
  # An image missing locally (pruned) is skipped: the kind node keeps its copy.
  local tar image present=()
  for image in "${IMAGES[@]}"; do
    if docker image inspect "$image" >/dev/null 2>&1; then present+=("$image"); else echo "skip $image: not in local docker, kind keeps its copy" >&2; fi
  done
  tar="$(mktemp "${TMPDIR:-/tmp}/h2h-images.XXXXXX").tar"
  docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" \
    -o "$tar" cam-router:h2h cam-router-tools:h2h ${present[@]+"${present[@]}"}
  kind load image-archive "$tar" --name "$KIND_CLUSTER"
  rm -f "$tar"
  # Env and volumes that earlier runs added with `set env` / `patch` survive
  # `kubectl apply`; recreate the router from its manifest every deploy, and
  # the bench pod so it runs the image just loaded.
  kubectl --context kind-$KIND_CLUSTER -n h2h delete deployment/cam-router --ignore-not-found >/dev/null
  kubectl --context kind-$KIND_CLUSTER -n h2h delete pod/h2h-bench --ignore-not-found --grace-period=1 >/dev/null
  if [[ "$FLEET" == sim ]]; then
    # Prune only a previous external fleet. On a normal sim-only cluster this
    # branch performs no mutations and the original apply path is unchanged.
    if kubectl --context kind-$KIND_CLUSTER -n h2h get statefulset/sim >/dev/null 2>&1; then
      kubectl --context kind-$KIND_CLUSTER -n h2h delete statefulset/sim --ignore-not-found >/dev/null
      # The external Service is headless; recreate it to obtain a ClusterIP.
      kubectl --context kind-$KIND_CLUSTER -n h2h delete service/sim --ignore-not-found >/dev/null
    fi
    kubectl --context kind-$KIND_CLUSTER apply -k k8s/h2h
    kubectl --context kind-$KIND_CLUSTER -n h2h rollout status deployment/sim --timeout=180s
  else
    : "${ENGINE_TARGETS:?ENGINE_TARGETS is required when FLEET=external}"
    kubectl --context kind-$KIND_CLUSTER apply \
      -f k8s/h2h/namespace.yaml -f k8s/h2h/cam-router.yaml -f k8s/h2h/llmd.yaml -f k8s/h2h/vllm-router.yaml
    # Do not leave a same-labelled simulator Deployment behind when reusing a
    # kind cluster that previously ran the sim fleet.
    kubectl --context kind-$KIND_CLUSTER -n h2h delete deployment/sim --ignore-not-found >/dev/null
    # clusterIP cannot change in place when replacing the sim Service with the
    # headless Service used for stable StatefulSet DNS.
    kubectl --context kind-$KIND_CLUSTER -n h2h delete service/sim --ignore-not-found >/dev/null
    render_external_fleet | kubectl --context kind-$KIND_CLUSTER apply -f -
    kubectl --context kind-$KIND_CLUSTER -n h2h rollout status statefulset/sim --timeout=180s
  fi
  kubectl --context kind-$KIND_CLUSTER -n h2h rollout status deployment/cam-router --timeout=180s
  kubectl --context kind-$KIND_CLUSTER -n h2h rollout status deployment/llmd-epp --timeout=180s
  kubectl --context kind-$KIND_CLUSTER -n h2h rollout status deployment/vllm-router --timeout=180s
  kubectl --context kind-$KIND_CLUSTER -n h2h get pods -o wide
}

wait_cam_router_endpoints() {
  local value
  for _ in $(seq 1 120); do
    # Read the body first: piping into an early-exiting awk SIGPIPEs curl
    # once /metrics is large, and pipefail then reports a false miss.
    local body
    body=$(curl -sf --max-time 2 "http://127.0.0.1:$CAM_ROUTER_PORT/metrics" 2>/dev/null) || body=""
    value=$(awk '/^cam_router_ready_endpoints[[:space:]]/{print $2; exit}' <<<"$body")
    [[ "$value" == "$FLEET_SIZE" ]] && return 0
    sleep 0.25
  done
  echo "cam-router did not discover all $FLEET_SIZE sim pods" >&2
  return 1
}

chat_smoke() {
  local port=$1 payload
  payload=$(MODEL_NAME="$MODEL_NAME" python3 - <<'PY'
import json
import os

print(json.dumps({
    "model": os.environ["MODEL_NAME"],
    "messages": [{"role": "user", "content": "h2h readiness probe"}],
    "stream": False,
    "max_tokens": 1,
}, separators=(",", ":")))
PY
)
  curl -sf --max-time 10 "http://127.0.0.1:$port/v1/chat/completions" \
    -H 'content-type: application/json' \
    -d "$payload" >/dev/null
}

start_forwards() {
  mkdir -p "$OUTDIR/logs"
  kubectl --context kind-$KIND_CLUSTER -n h2h port-forward --address 127.0.0.1 \
    service/cam-router "$CAM_ROUTER_PORT:8000" >>"$OUTDIR/logs/port-forward-cam-router.log" 2>&1 &
  PIDS+=("$!"); FWD_PIDS+=("$!")
  kubectl --context kind-$KIND_CLUSTER -n h2h port-forward --address 127.0.0.1 \
    service/llmd-epp "$LLMD_PORT:8081" >>"$OUTDIR/logs/port-forward-llm-d.log" 2>&1 &
  PIDS+=("$!"); FWD_PIDS+=("$!")

  local ready=0
  for _ in $(seq 1 120); do
    if curl -sf --max-time 2 "http://127.0.0.1:$CAM_ROUTER_PORT/healthz" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.25
  done
  [[ "$ready" == 1 ]] || { cat "$OUTDIR/logs/port-forward-cam-router.log" >&2; return 1; }
  wait_cam_router_endpoints

  ready=0
  for _ in $(seq 1 120); do
    if chat_smoke "$LLMD_PORT"; then
      ready=1
      break
    fi
    sleep 0.25
  done
  [[ "$ready" == 1 ]] || {
    cat "$OUTDIR/logs/port-forward-llm-d.log" >&2
    echo "llm-d Envoy/EPP smoke request failed" >&2
    return 1
  }
  chat_smoke "$CAM_ROUTER_PORT"
}

# kubectl port-forward tunnels die under overload ("lost connection to
# pod") and after the sim rollout; recreate both per cell so a dead tunnel
# never fails a run or skews the next cell.
restart_forwards() {
  local pid
  for pid in "${FWD_PIDS[@]:-}"; do
    # wait reports the killed tunnel's 143; never let errexit see it.
    [[ -n "$pid" ]] || continue
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  FWD_PIDS=()
  start_forwards
}

reset_fleet() {
  if [[ "$FLEET" == sim ]]; then
    kubectl --context kind-$KIND_CLUSTER -n h2h rollout restart deployment/sim >/dev/null
    kubectl --context kind-$KIND_CLUSTER -n h2h rollout status deployment/sim --timeout=180s >/dev/null
  else
    : "${RESET_CMD:?RESET_CMD is required when FLEET=external}"
    bash -c "$RESET_CMD"
  fi
  restart_forwards
  # The EPP has no public ready-endpoint gauge in this configuration. Its Pod
  # watch normally converges before cam-router's gauge; this also covers the
  # direct endpoint watch and Envoy's original-destination path.
  sleep "$DISCOVERY_WAIT"
}

# IN_CLUSTER=1 (default): the bench runs in a pod and hits each router's
# Service directly, so no kubectl port-forward tunnel sits in the request
# path (the tunnel is single-stream, dies under overload, and adds noise to
# both routers). IN_CLUSTER=0 keeps the old local-binary-through-tunnel mode.
IN_CLUSTER=${IN_CLUSTER:-1}
BENCH_POD=h2h-bench

ensure_bench_pod() {
  [[ "$IN_CLUSTER" == 1 ]] || return 0
  if ! kubectl --context kind-$KIND_CLUSTER -n h2h get pod "$BENCH_POD" >/dev/null 2>&1; then
    kubectl --context kind-$KIND_CLUSTER -n h2h run "$BENCH_POD" --image=cam-router-tools:h2h \
      --image-pull-policy=IfNotPresent --restart=Never \
      --command -- sleep 1000000000 >/dev/null
  fi
  kubectl --context kind-$KIND_CLUSTER -n h2h wait --for=condition=Ready "pod/$BENCH_POD" --timeout=120s >/dev/null
}

router_url() {
  if [[ "$IN_CLUSTER" == 1 ]]; then
    case "$1" in
      cam-router) echo "http://cam-router.h2h.svc.cluster.local:8000" ;;
      llm-d) echo "http://llmd-epp.h2h.svc.cluster.local:8081" ;;
      vllm-router) echo "http://vllm-router.h2h.svc.cluster.local:8000" ;;
      *) echo "unknown router: $1" >&2; return 1 ;;
    esac
    return
  fi
  case "$1" in
    cam-router) printf 'http://127.0.0.1:%s\n' "$CAM_ROUTER_PORT" ;;
    llm-d) printf 'http://127.0.0.1:%s\n' "$LLMD_PORT" ;;
    *) echo "unknown router: $1" >&2; return 1 ;;
  esac
}

run_bench() {
  local result=$1; shift
  if [[ "$IN_CLUSTER" == 1 ]]; then
    kubectl --context kind-$KIND_CLUSTER -n h2h exec "$BENCH_POD" -- bench "$@" --out /tmp/result.json --trace /tmp/trace.csv
    kubectl --context kind-$KIND_CLUSTER -n h2h exec "$BENCH_POD" -- cat /tmp/result.json >"$result"
    kubectl --context kind-$KIND_CLUSTER -n h2h exec "$BENCH_POD" -- cat /tmp/trace.csv >"${result%.json}.trace.csv"
  else
    "$BENCH" "$@" --out "$result" --trace "${result%.json}.trace.csv"
  fi
}

run_cell() {
  local phase=$1 workload=$2 n=$3 concurrency=$4 router=$5 repeat=$6
  local dir="$OUTDIR/$phase"
  local stem="${workload}__${router}__r${repeat}"
  local result="$dir/$stem.json"
  local metric_dir="$OUTDIR/metrics/$phase"
  mkdir -p "$dir" "$metric_dir"
  if [[ "$repeat" == 1 ]]; then
    # Do not let a previous REPEATS=3 invocation leak r2/r3 into a later
    # REPEATS=1 summary. Only files for this exact cell/router are removed.
    rm -f "$dir/${workload}__${router}__r"*.json
  fi

  echo "== $phase/$workload $router r$repeat (n=$n c=$concurrency) =="
  reset_fleet
  python3 "$METRICS_HELPER" snapshot --output "$metric_dir/${stem}.before.json"
  local stream_args=()
  [[ "$STREAM" == 1 ]] && stream_args+=(--stream)
  # shellcheck disable=SC2206 # word-split the flag string on purpose
  [[ "$phase" == pressure && -n "$PRESSURE_ARGS" ]] && stream_args+=($PRESSURE_ARGS)
  run_bench "$result" --base-url "$(router_url "$router")" --n "$n" --concurrency "$concurrency" \
    --workload "$workload" --model "$MODEL_NAME" --max-tokens "$MAX_TOKENS" \
    "${stream_args[@]}" >"$OUTDIR/logs/$stem.stdout.json"
  sleep "$METRICS_SETTLE"
  python3 "$METRICS_HELPER" snapshot --output "$metric_dir/${stem}.after.json"
  python3 "$METRICS_HELPER" merge --result "$result" \
    --before "$metric_dir/${stem}.before.json" --after "$metric_dir/${stem}.after.json" \
    --router "$router" --phase "$phase" --repeat "$repeat" --max-tokens "$MAX_TOKENS"
}

write_metadata() {
  mkdir -p "$OUTDIR"
  REPEATS="$REPEATS" PHASES="$PHASES" ROUTERS="$ROUTERS" OUTDIR="$OUTDIR" \
    NORMAL_CELLS="$NORMAL_CELLS" OVERLOAD_CELLS="$OVERLOAD_CELLS" \
    MAX_TOKENS="$MAX_TOKENS" STREAM="$STREAM" python3 - <<'PY'
import datetime
import json
import os
import subprocess
metadata = {
    "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "cam_router_git": (subprocess.run(["git", "rev-parse", "HEAD"], text=True, capture_output=True).stdout.strip() or "unknown"),
    "kind_context": "kind-$KIND_CLUSTER",
    "fleet": os.environ["FLEET"],
    "fleet_size": int(os.environ["FLEET_SIZE"]),
    "model_name": os.environ["MODEL_NAME"],
    "sim_image": "ghcr.io/llm-d/llm-d-inference-sim:v1.2.0" if os.environ["FLEET"] == "sim" else None,
    "backend_image": (
        "ghcr.io/llm-d/llm-d-inference-sim:v1.2.0"
        if os.environ["FLEET"] == "sim"
        else os.environ.get("ENGINE_IMAGE", "external")
    ),
    "backend_image_digest": os.environ.get("ENGINE_IMAGE_DIGEST") if os.environ["FLEET"] == "external" else None,
    "forward_image": "alpine/socat:1.7.4.4-r0" if os.environ["FLEET"] == "external" else None,
    "epp_image": "ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.0.0",
    "envoy_image": "docker.io/envoyproxy/envoy:distroless-v1.33.2",
    "standalone_chart": "oci://ghcr.io/llm-d/charts/llm-d-router-standalone:v1.0.0",
    "chart_digest": "sha256:c1d1af55382ef1097188d188070385c6de02b771f34681678e658a59e975024c",
    "repeats": int(os.environ["REPEATS"]),
    "phases": os.environ["PHASES"],
    "routers": os.environ["ROUTERS"],
    "normal_cells": os.environ["NORMAL_CELLS"],
    "overload_cells": os.environ["OVERLOAD_CELLS"],
    "stream": os.environ["STREAM"] == "1",
    "max_tokens": int(os.environ["MAX_TOKENS"]),
}
with open(os.path.join(os.environ["OUTDIR"], "run-metadata.json"), "w") as fh:
    json.dump(metadata, fh, indent=2)
    fh.write("\n")
PY
}

bench() {
  [[ -x "$BENCH" ]] || { echo "$BENCH missing; run $0 deploy" >&2; exit 1; }
  mkdir -p "$OUTDIR"
  ensure_bench_pod
  start_forwards
  write_metadata
  local phase cell workload n concurrency router repeat cells
  for phase in $PHASES; do
    case "$phase" in
      normal) cells=$NORMAL_CELLS ;;
      overload) cells=$OVERLOAD_CELLS ;;
      pressure) cells=$PRESSURE_CELLS ;;
      *) echo "unknown phase: $phase" >&2; return 1 ;;
    esac
    for repeat in $(seq 1 "$REPEATS"); do
      for cell in $cells; do
        IFS=: read -r workload n concurrency <<<"$cell"
        for router in $ROUTERS; do
          run_cell "$phase" "$workload" "$n" "$concurrency" "$router" "$repeat"
        done
      done
    done
  done
  python3 scripts/summarize-bench.py "$OUTDIR" --md "$OUTDIR/summary.md"
}

require_tools
case "$MODE" in
  deploy) deploy ;;
  bench) bench ;;
  all) deploy; bench ;;
  *) echo "usage: $0 [all|deploy|bench]" >&2; exit 2 ;;
esac
