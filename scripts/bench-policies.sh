#!/bin/bash
# Multi-policy bench: every policy x repeat gets FRESH mocks + router
# (warm mock caches would otherwise leak hits from one policy's run into
# the next). Two phases per run:
#   normal   — default mocks, no router queueing
#   overload — capacity-limited mocks (MOCK_MAX_RUNNING) + bounded router
#              queue, high concurrency: tail latency + shed under pressure
#   flow     — overload fleet, every 4th request priority 10 ("high"),
#              1/4 of the rest flow "quiet" vs "noisy": per-class latency
#              in by_class (flow control, src/flow.rs)
#
#   cargo build --release
#   ./scripts/bench-policies.sh                      # defaults below
#   POLICIES="round_robin pipeline" REPEATS=1 ./scripts/bench-policies.sh
#   python3 scripts/summarize-bench.py bench-results/pipeline
#
# Output: $OUTDIR/<phase>/<workload>__<policy-label>__r<k>.json
# Uses ports 18000-18003 so it never collides with a dev router on 8000.
set -euo pipefail

OUTDIR="${OUTDIR:-bench-results/pipeline}"
REPEATS="${REPEATS:-3}"
PHASES="${PHASES:-normal overload flow}"
POLICIES="${POLICIES:-round_robin least_inflight prefix_affinity pipeline pipeline:prefix=3,queue=2,kv=2,gate=0.8}"
BIN=./target/release
PORT0=18000
BACKENDS="a:http://127.0.0.1:18001,b:http://127.0.0.1:18002,c:http://127.0.0.1:18003"

# workload n concurrency
NORMAL_CELLS="skewed:256:16 partial:192:12 mixed:256:16 size-skewed:128:16"
OVERLOAD_CELLS="skewed:384:64 size-skewed:192:48"
FLOW_CELLS="skewed:384:64"

PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && wait "$p" 2>/dev/null || true; done
  PIDS=()
}
trap cleanup EXIT

wait_up() {
  for _ in $(seq 1 100); do
    curl -sf "$1" >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  echo "timeout waiting for $1" >&2
  return 1
}

start_fleet() { # $1 policy, $2 mock max running (empty = mock default 1000), $3 router max inflight, $4 queue ms, $5 flow control (1|0, default 1)
  local i=1
  for id in a b c; do
    PORT=$((PORT0 + i)) MOCK_ID=$id MOCK_MAX_RUNNING="${2:-1000}" \
      RUST_LOG=warn "$BIN/mock" >/dev/null 2>&1 &
    PIDS+=($!)
    i=$((i + 1))
  done
  for i in 1 2 3; do wait_up "http://127.0.0.1:$((PORT0 + i))/metrics"; done
  LISTEN="127.0.0.1:$PORT0" BACKENDS="$BACKENDS" POLICY="$1" \
    MAX_INFLIGHT="$3" QUEUE_WAIT_MS="$4" FLOW_CONTROL="${5:-1}" TELEMETRY_INTERVAL=1 \
    RUST_LOG=warn "$BIN/cam-router" >/dev/null 2>&1 &
  PIDS+=($!)
  wait_up "http://127.0.0.1:$PORT0/healthz"
  sleep 1.2 # one telemetry scrape before traffic
}

run_cells() { # $1 phase, $2 label, $3 repeat, $4 cells, $5.. extra bench args
  local phase="$1" label="$2" rep="$3" cells="$4"
  shift 4
  mkdir -p "$OUTDIR/$phase"
  for cell in $cells; do
    IFS=: read -r wl n c <<<"$cell"
    "$BIN/bench" --base-url "http://127.0.0.1:$PORT0" --n "$n" --concurrency "$c" \
      --workload "$wl" --out "$OUTDIR/$phase/${wl}__${label}__r${rep}.json" "$@" >/dev/null
  done
}

for policy in $POLICIES; do
  label=$(echo "$policy" | tr ':,=' '_-.')
  for r in $(seq 1 "$REPEATS"); do
    echo "== $policy  repeat $r =="
    if [[ " $PHASES " == *" normal "* ]]; then
      start_fleet "$policy" "" 100 0
      run_cells normal "$label" "$r" "$NORMAL_CELLS"
      cleanup
    fi
    if [[ " $PHASES " == *" overload "* ]]; then
      start_fleet "$policy" 6 24 2000
      run_cells overload "$label" "$r" "$OVERLOAD_CELLS"
      cleanup
    fi
    if [[ " $PHASES " == *" flow "* ]]; then
      # Router cap 8/backend (24 slots) < concurrency 64: requests queue
      # at the ROUTER, where the gate acts (cap 24 queued in the mocks).
      for fc in 1 0; do
        start_fleet "$policy" 6 8 5000 "$fc"
        run_cells flow "${label}-fc${fc}" "$r" "$FLOW_CELLS" --high-every 4 --flows 4
        cleanup
      done
    fi
  done
done
echo "done -> $OUTDIR"
