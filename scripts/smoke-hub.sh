#!/bin/bash
# End-to-end smoke of multi-cluster hub routing and eviction on local mocks:
#   2 clusters (east, west) x 2 mocks, one child cam-router per cluster, two
#   hub cam-router replicas over the children (SESSION_RENDEZVOUS=1), and a
#   lone router over one slow mock for eviction.
#
#   cargo build --release && ./scripts/smoke-hub.sh
#
# Ports 18200-18230.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=./target/release
TMP=$(mktemp -d)
PIDS=()
FAILED=0
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT
pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }
wait_up() { for _ in $(seq 1 100); do curl -sf "$1" >/dev/null 2>&1 && return 0; sleep 0.1; done; return 1; }
mock() { PORT=$1 MOCK_ID=$2 HIT_TTFT_MS=5 MISS_TTFT_MS=5 RUST_LOG=warn "${@:3}" "$BIN/mock" >"$TMP/mock-$2.log" 2>&1 & PIDS+=($!); }
router() { LISTEN="127.0.0.1:$1" TELEMETRY_INTERVAL=1 RUST_LOG=warn "${@:2}" "$BIN/cam-router" >"$TMP/router-$1.log" 2>&1 & PIDS+=($!); }
# backend <port> [header...]: x-cam-router-backend of one chat request.
backend() {
  local port=$1; shift
  curl -s -o /dev/null -D - "http://127.0.0.1:$port/v1/chat/completions" -H 'content-type: application/json' "$@" \
    -d '{"model":"m","messages":[{"role":"user","content":"hub smoke"}]}' | tr -d '\r' | awk -F': ' 'tolower($1)=="x-cam-router-backend"{print $2}'
}
metric() { curl -s "http://127.0.0.1:$1/metrics" | { grep -E "^$2" || true; } | awk '{s+=$2} END {print s+0}'; }

echo "== start 4 mocks, 2 child routers, 2 hubs =="
mock 18201 e1; mock 18202 e2; mock 18203 w1; mock 18204 w2
for p in 18201 18202 18203 18204; do wait_up "http://127.0.0.1:$p/healthz"; done
router 18210 env BACKENDS="e1:http://127.0.0.1:18201,e2:http://127.0.0.1:18202"
router 18211 env BACKENDS="w1:http://127.0.0.1:18203,w2:http://127.0.0.1:18204"
cat >"$TMP/hub.yaml" <<EOF
policy: least_inflight
discovery:
  mode: static
  backends:
    - {id: east, url: "http://127.0.0.1:18210", cluster: east}
    - {id: west, url: "http://127.0.0.1:18211", cluster: west}
EOF
router 18200 env CONFIG="$TMP/hub.yaml" SESSION_RENDEZVOUS=1
router 18205 env CONFIG="$TMP/hub.yaml" SESSION_RENDEZVOUS=1
for p in 18210 18211 18200 18205; do wait_up "http://127.0.0.1:$p/healthz" || { fail "router $p down"; cat "$TMP/router-$p.log"; exit 1; }; done
sleep 2 # one scrape round so hubs read child load

echo "== 1. hub proxies through a child router =="
be=$(backend 18200)
if [ "$be" = east ] || [ "$be" = west ]; then pass "hub routed to cluster $be"; else fail "hub backend='$be'"; fi

echo "== 2. rendezvous: hub replicas agree per session, no shared state =="
agree=0; owners=""
for i in $(seq 1 12); do
  a=$(backend 18200 -H "x-claude-code-session-id: agent-$i")
  b=$(backend 18205 -H "x-claude-code-session-id: agent-$i")
  [ -n "$a" ] && [ "$a" = "$b" ] && agree=$((agree + 1))
  owners="$owners $a"
done
spread=$(echo "$owners" | tr ' ' '\n' | sort -u | grep -c . || true)
if [ "$agree" = 12 ] && [ "$spread" = 2 ]; then pass "12/12 sessions same cluster on both hubs, spread over 2"; else fail "agree=$agree spread=$spread owners:$owners"; fi

echo "== 3. session headers reach the child router =="
hits=$(( $(metric 18210 'cam_router_session_total\{result="hit"') + $(metric 18211 'cam_router_session_total\{result="hit"') ))
if [ "$hits" -gt 0 ]; then pass "child routers saw $hits sticky session hits"; else fail "no session hits on children"; fi

echo "== 4. cluster preference =="
bad=0
for i in $(seq 1 8); do [ "$(backend 18200 -H 'x-cam-router-cluster: west')" = west ] || bad=$((bad + 1)); done
if [ "$bad" = 0 ]; then pass "8/8 x-cam-router-cluster: west requests stayed in west"; else fail "$bad left west"; fi

echo "== 5. eviction: a normal request cancels a sheddable one in prefill =="
# A router slot lasts until response headers, so the victim is mid-prefill.
mock 18221 slow env MISS_TTFT_MS=3000 HIT_TTFT_MS=3000
wait_up "http://127.0.0.1:18221/healthz"
router 18220 env BACKENDS="slow:http://127.0.0.1:18221" MAX_INFLIGHT=1 QUEUE_WAIT_MS=5000
wait_up "http://127.0.0.1:18220/healthz"
chat() { curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:18220/v1/chat/completions" -H 'content-type: application/json' "$@" \
  -d '{"model":"m","messages":[{"role":"user","content":"evict"}]}'; }
chat -H 'x-cam-router-priority: -1' >"$TMP/shed.code" &
shed_pid=$!
sleep 0.5
code=$(chat)
wait "$shed_pid" || true
evicted=$(metric 18220 'cam_router_shed_total\{.*reason="evicted"')
if [ "$code" = 200 ] && [ "$(cat "$TMP/shed.code")" = 429 ] && [ "$evicted" = 1 ]; then
  pass "normal request 200, sheddable one evicted with 429"
else
  fail "normal=$code sheddable=$(cat "$TMP/shed.code") evicted=$evicted"
fi

[ "$FAILED" = 0 ] && echo "ALL PASS" || { echo "SOME FAILED"; exit 1; }
