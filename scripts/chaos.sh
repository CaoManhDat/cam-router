#!/bin/bash
# Chaos: kill 1 of 3 backends mid-bench, assert no lost requests.
# Uses docker compose. kind variant: replace `docker stop`
# with `kubectl scale deploy/mock-b --replicas=0` — same assertion.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== build =="
cargo build -q
docker compose up -d --build >/dev/null 2>&1 || docker-compose up -d --build >/dev/null
sleep 5
curl -sf http://localhost:8000/healthz >/dev/null || { echo "router not up"; exit 1; }

echo "== bench 300x12 in background, kill mock-b mid-run =="
./target/debug/bench --base-url http://localhost:8000 --n 300 --concurrency 12 \
  --workload mixed > /tmp/chaos-bench.json 2>&1 &
BENCH=$!
sleep 4
docker stop cam-router-mock-b-1 >/dev/null 2>&1 || docker stop cam-router_mock-b_1 >/dev/null 2>&1 || \
  (echo "mock-b container name unknown, trying compose stop" && docker compose stop mock-b)
echo "killed mock-b, waiting for bench..."
wait $BENCH

echo "== assert =="
python3 - <<'EOF'
import json, sys
d = json.load(open('/tmp/chaos-bench.json'))
print({k: d[k] for k in ['ok_2xx','shed_429','bad_502','retried','per_backend']})
# The bar: every request answered 2xx. Dead-backend picks must be rescued by
# the one-retry failover (retried > 0 expected); in-flight-at-kill may 502
# only if the kill lands between proxy-send and retry — allow <= 2%.
n = d['n']
assert d['ok_2xx'] + d['shed_429'] + d['bad_502'] + d.get('bad_4xx', 0) == n, "counts don't add up"
assert d['bad_502'] <= max(2, n * 0.02), f"too many 502s: {d['bad_502']}"
assert d['retried'] > 0, "no failover rescues observed — retry path dead?"
print("CHAOS PASS")
EOF

echo "== shed metrics =="
curl -s http://localhost:8000/metrics | grep -E "retry_total|shed_total" || true
docker compose restart mock-b >/dev/null 2>&1 || true
echo done
