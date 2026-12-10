#!/bin/bash
# Measure the router's own overhead: direct-to-mock baseline vs the same
# workload through cam-router, for round_robin and pipeline.
#
#   cargo build --release
#   ./scripts/bench-overhead.sh
#   python3 scripts/summarize-overhead.py
#
# The mock has zero TTFT (HIT_TTFT_MS=0 MISS_TTFT_MS=0), so all measured
# latency is client + router + mock CPU on one machine. Output:
#   bench-results/overhead/<label>__r<k>.json
#   bench-results/overhead/cpu_<policy>.txt
set -euo pipefail

BIN=./target/release
OUTDIR=bench-results/overhead
MOCK_PORT=19001
ROUTER_PORT=19000
WORKLOAD=random
N=5000
CONCURRENCY=64
REPEATS=3

mkdir -p "$OUTDIR"

MOCK_PID=""
ROUTER_PID=""

cleanup() {
  if [ -n "$ROUTER_PID" ]; then
    kill "$ROUTER_PID" 2>/dev/null || true
    wait "$ROUTER_PID" 2>/dev/null || true
    ROUTER_PID=""
  fi
  if [ -n "$MOCK_PID" ]; then
    kill "$MOCK_PID" 2>/dev/null || true
    wait "$MOCK_PID" 2>/dev/null || true
    MOCK_PID=""
  fi
}
trap cleanup EXIT

wait_up() { # $1 url
  for _ in $(seq 1 100); do
    curl -sf "$1" >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  echo "timeout waiting for $1" >&2
  return 1
}

cpu_time() { # $1 pid
  ps -o time= -p "$1" | tr -d '[:space:]'
}

run_bench() { # $1 base-url, $2 label
  local url="$1" label="$2"
  for r in $(seq 1 "$REPEATS"); do
    "$BIN/bench" --base-url "$url" --workload "$WORKLOAD" --n "$N" \
      --concurrency "$CONCURRENCY" --out "$OUTDIR/${label}__r${r}.json" >/dev/null
  done
}

PORT="$MOCK_PORT" MOCK_ID=a HIT_TTFT_MS=0 MISS_TTFT_MS=0 RUST_LOG=warn \
  "$BIN/mock" >/dev/null 2>&1 &
MOCK_PID=$!
wait_up "http://127.0.0.1:${MOCK_PORT}/metrics"

echo "== direct (mock only) =="
run_bench "http://127.0.0.1:${MOCK_PORT}" direct

for POLICY in round_robin pipeline; do
  echo "== ${POLICY} =="
  LISTEN="127.0.0.1:${ROUTER_PORT}" \
    BACKENDS="a:http://127.0.0.1:${MOCK_PORT}" \
    POLICY="$POLICY" MAX_INFLIGHT=100000 TELEMETRY_INTERVAL=0 RUST_LOG=warn \
    "$BIN/cam-router" >/dev/null 2>&1 &
  ROUTER_PID=$!
  wait_up "http://127.0.0.1:${ROUTER_PORT}/healthz"

  cpu_before=$(cpu_time "$ROUTER_PID")
  run_bench "http://127.0.0.1:${ROUTER_PORT}" "$POLICY"
  cpu_after=$(cpu_time "$ROUTER_PID")

  {
    echo "pid=$ROUTER_PID"
    echo "before=$cpu_before"
    echo "after=$cpu_after"
  } >"$OUTDIR/cpu_${POLICY}.txt"

  kill "$ROUTER_PID" 2>/dev/null || true
  wait "$ROUTER_PID" 2>/dev/null || true
  ROUTER_PID=""
done

echo "done -> $OUTDIR"
