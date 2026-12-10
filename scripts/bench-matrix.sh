#!/bin/bash
# Repeatable bench matrix. Runs both workloads against the CURRENTLY
# RUNNING router policy and saves JSON. Run once per policy:
#
#   cargo build
#   # terminal 1: 3 mocks + router
#   POLICY=round_robin cargo run -q --bin cam-router
#   # terminal 2:
#   POLICY=round_robin OUTDIR=bench-results/baseline ./scripts/bench-matrix.sh
#   # restart router with POLICY=prefix_affinity, then:
#   POLICY=prefix_affinity OUTDIR=bench-results/baseline ./scripts/bench-matrix.sh
#
# Output: $OUTDIR/{skewed,partial}_<policy>.json (4 files = README table).
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
OUTDIR="${OUTDIR:-bench-results/baseline}"
POLICY="${POLICY:-round_robin}"
# Telemetry-chain check: the after-snapshot must see a post-bench scrape,
# still show pre-bench counters (bench finishes in <1s, scraper ticks every
# TELEMETRY_INTERVAL). Set to 0 when the scraper is off (snapshots stay n/a).
TELEMETRY_SETTLE="${TELEMETRY_SETTLE:-2}"
mkdir -p "$OUTDIR"

run_row() {
  local workload="$1" n="$2" c="$3"
  local file="$OUTDIR/${workload}_${POLICY}.json"
  echo "== $workload x $POLICY (n=$n c=$c) -> $file =="
  # Snapshot router /metrics before/after so chart.py can compare the
  # bench's routed hit-rate (x-prefix-hit) against the backends' own
  # prefix-cache counters (ground truth). Gap = heuristic error.
  curl -s "$BASE_URL/metrics" -o "$OUTDIR/metrics_${workload}_${POLICY}_before.txt" || true
  ./target/debug/bench --base-url "$BASE_URL" --n "$n" --concurrency "$c" \
    --workload "$workload" --out "$file"
  sleep "$TELEMETRY_SETTLE"
  curl -s "$BASE_URL/metrics" -o "$OUTDIR/metrics_${workload}_${POLICY}_after.txt" || true
}

run_row skewed 128 16
run_row partial 96 12

echo "done -> $OUTDIR"
