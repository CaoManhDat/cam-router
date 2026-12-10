#!/usr/bin/env bash
# Scale-event test on the kind h2h cluster: one long many-prefix run per
# router while the engine fleet goes 4 -> 6 (UP_AT) -> 3 (DOWN_AT). Records
# the client's per-second latency/errors and the engines' own prefix-cache
# hit rate (live counters), then summarizes dip, recovery and lost requests.
#
# Prereq: ./scripts/h2h.sh deploy (bench image with --duration-s/--timeseries).
# Usage: ROUTERS="cam-router llm-d" DURATION=180 UP_AT=60 DOWN_AT=120 ./scripts/h2h-scale.sh
set -Eeuo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)
cd "$(dirname "${BASH_SOURCE[0]}")/.."

CTX=kind-$KIND_CLUSTER NS=h2h BENCH_POD=h2h-bench
ROUTERS=${ROUTERS:-"cam-router llm-d"}
DURATION=${DURATION:-180} UP_AT=${UP_AT:-60} DOWN_AT=${DOWN_AT:-120}
UP_TO=${UP_TO:-6} DOWN_TO=${DOWN_TO:-3} BASE=${BASE:-4}
CONCURRENCY=${CONCURRENCY:-16} MAX_TOKENS=${MAX_TOKENS:-8}
OUTDIR=${OUTDIR:-bench-results/h2h-scale}
export FLEET_SIZE=$BASE

k() { kubectl --context "$CTX" -n "$NS" "$@"; }
url() { case "$1" in cam-router) echo http://cam-router.h2h.svc.cluster.local:8000 ;;
  llm-d) echo http://llmd-epp.h2h.svc.cluster.local:8081 ;; esac; }

SAMPLER=""
cleanup() {
  [[ -n "$SAMPLER" ]] && kill "$SAMPLER" 2>/dev/null || true
  k scale deploy/sim --replicas="$BASE" >/dev/null 2>&1 || true
}
trap cleanup EXIT

for router in $ROUTERS; do
  out="$OUTDIR/$router"; mkdir -p "$out"; : >"$out/events.txt"
  echo "== $router: reset fleet to $BASE"
  k scale deploy/sim --replicas="$BASE" >/dev/null
  k rollout restart deploy/sim >/dev/null
  k rollout status deploy/sim --timeout=180s >/dev/null
  sleep 5
  python3 scripts/h2h-sim-metrics.py sample --output "$out/engine-ts.csv" --interval 2 &
  SAMPLER=$!
  t0=$(date +%s)
  k exec "$BENCH_POD" -- bench --base-url "$(url "$router")" --workload many-prefix \
    --duration-s "$DURATION" --concurrency "$CONCURRENCY" --model sim-model \
    --max-tokens "$MAX_TOKENS" --stream --timeseries /tmp/ts.csv --out /tmp/scale.json >/dev/null &
  bench_pid=$!
  sleep "$UP_AT"
  echo "$(( $(date +%s) - t0 )) up $UP_TO" >>"$out/events.txt"
  k scale deploy/sim --replicas="$UP_TO" >/dev/null
  sleep $(( DOWN_AT - UP_AT ))
  echo "$(( $(date +%s) - t0 )) down $DOWN_TO" >>"$out/events.txt"
  k scale deploy/sim --replicas="$DOWN_TO" >/dev/null
  wait "$bench_pid" || echo "bench exited non-zero (errors are recorded)"
  kill "$SAMPLER"; wait "$SAMPLER" 2>/dev/null || true; SAMPLER=""
  k exec "$BENCH_POD" -- cat /tmp/ts.csv >"$out/bench-ts.csv"
  k exec "$BENCH_POD" -- cat /tmp/scale.json >"$out/bench.json"
  echo "== $router done"; cat "$out/events.txt"
done
python3 scripts/summarize-scale.py "$OUTDIR" | tee "$OUTDIR/summary.md"
