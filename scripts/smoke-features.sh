#!/bin/bash
# End-to-end smoke of the router's feature surface against 3 real mocks:
# proxy routes, model filter, session affinity, metrics, async batch.
# No cluster, no Redis: only the release binaries + curl/python3.
#
#   cargo build --release && ./scripts/smoke-features.sh
#
# Ports 18100-18103 (router + a/b/c mocks) so it never collides with the
# dev router on 8000 or bench-policies.sh on 18000-18003.
# TELEMETRY_INTERVAL is whole seconds (config.rs parses u64), so 1 is the
# fastest discovery cadence; we poll /metrics instead of sleeping blindly.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=./target/release
PORT0=18100
BACKENDS="a:http://127.0.0.1:18101,b:http://127.0.0.1:18102,c:http://127.0.0.1:18103"
BASE="http://127.0.0.1:$PORT0"
TMP=$(mktemp -d)
PIDS=()
FAILED=0

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && wait "$p" 2>/dev/null || true; done
  PIDS=()
  rm -rf "$TMP"
}
trap cleanup EXIT

pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }

wait_up() {
  for _ in $(seq 1 100); do
    curl -sf "$1" >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  return 1
}

# Discovery is a background scrape; wait for all 3 endpoints AND a completed
# model list fetch (the scrape loop GETs /v1/models right after /metrics), so
# the model filter has data before check 4.
wait_discovery() {
  for _ in $(seq 1 150); do
    local m
    m=$(curl -s "$BASE/metrics" || true)
    if printf '%s' "$m" | grep -q 'cam_router_ready_endpoints 3' \
      && printf '%s' "$m" | grep -qE 'cam_router_telemetry_scrape_total\{[^}]*backend="c"[^}]*result="ok"'; then
      sleep 0.3
      return 0
    fi
    sleep 0.1
  done
  return 1
}

# POST helper: $1 path, $2 body, remaining args = extra curl flags.
# Body/headers land in $TMP/body and $TMP/head; prints the status code.
req() {
  local path=$1 body=$2
  shift 2
  curl -sS -o "$TMP/body" -D "$TMP/head" -w '%{http_code}' \
    -X POST "$BASE$path" -H 'content-type: application/json' --data "$body" "$@"
}

backend_hdr() {
  awk 'tolower($1) == "x-cam-router-backend:" { sub(/\r$/, "", $2); print $2 }' "$TMP/head"
}

model_hdr() {
  awk 'tolower($1) == "x-cam-router-model:" { sub(/\r$/, "", $2); print $2 }' "$TMP/head"
}

chat_body() { # $1 model, $2 user content
  printf '{"model":"%s","messages":[{"role":"user","content":"%s"}]}' "$1" "$2"
}

echo "== start 3 mocks + router =="
for id in a b c; do
  case "$id" in
    a) port=18101; models=m1 ;;
    b) port=18102; models=m2 ;;
    c) port=18103; models=m1,m2 ;;
  esac
  PORT=$port MOCK_ID=$id MOCK_MODELS=$models HIT_TTFT_MS=5 MISS_TTFT_MS=5 \
    RUST_LOG=warn "$BIN/mock" >"$TMP/mock-$id.log" 2>&1 &
  PIDS+=($!)
done
for i in 1 2 3; do wait_up "http://127.0.0.1:$((PORT0 + i))/healthz"; done

LISTEN="127.0.0.1:$PORT0" BACKENDS="$BACKENDS" POLICY=pipeline \
  MODEL_ALIASES='alias1=m2' TELEMETRY_INTERVAL=1 RUST_LOG=warn \
  "$BIN/cam-router" >"$TMP/router.log" 2>&1 &
PIDS+=($!)
if ! wait_up "$BASE/healthz"; then
  echo "FAIL: router did not become healthy"
  cat "$TMP/router.log"
  exit 1
fi
if ! wait_discovery; then
  echo "FAIL: backends/model discovery never completed"
  curl -s "$BASE/metrics" | grep -E 'ready_endpoints|telemetry_scrape' || true
  exit 1
fi
echo "ready (3 backends, models discovered)"

echo "== 1. chat completions =="
code=$(req /v1/chat/completions "$(chat_body m1 smoke-chat-1)")
be=$(backend_hdr)
if [ "$code" = 200 ] && [ -n "$be" ]; then
  pass "chat completions 200 via backend $be"
else
  fail "chat completions code=$code backend='${be}' body=$(head -c 200 "$TMP/body")"
fi

echo "== 2. completions (prompt string) =="
code=$(req /v1/completions '{"model":"m1","prompt":"smoke completion"}')
if [ "$code" = 200 ]; then
  pass "completions 200"
else
  fail "completions code=$code body=$(head -c 200 "$TMP/body")"
fi

echo "== 3. Anthropic messages =="
# The mock only routes OpenAI paths, so upstream answers 404. The router
# still picked a backend and proxied the raw body; the backend header on the
# 404 is the proof (a 200 is also accepted if a backend ever implements it).
code=$(req /v1/messages '{"model":"m1","max_tokens":16,"messages":[{"role":"user","content":"smoke anthropic"}]}')
be=$(backend_hdr)
if { [ "$code" = 200 ] || [ "$code" = 404 ]; } && [ -n "$be" ]; then
  pass "messages proxied (upstream $code) via backend $be"
else
  fail "messages code=$code backend='${be}' body=$(head -c 200 "$TMP/body")"
fi

echo "== 4. model filter =="
bad=""
for i in $(seq 1 20); do
  code=$(req /v1/chat/completions "$(chat_body m2 "filter-m2-$i")")
  be=$(backend_hdr)
  if [ "$code" != 200 ] || [ "$be" = a ]; then bad="$bad m2#$i:$code:$be"; fi
done
for i in $(seq 1 20); do
  code=$(req /v1/chat/completions "$(chat_body m1 "filter-m1-$i")")
  be=$(backend_hdr)
  if [ "$code" != 200 ] || [ "$be" = b ]; then bad="$bad m1#$i:$code:$be"; fi
done
if [ -z "$bad" ]; then
  pass "model filter: 20x m2 never on a, 20x m1 never on b"
else
  fail "model filter violations:$bad"
fi

echo "== 5. session affinity =="
SID="smoke-session-$$"
first=""
same=1
for i in $(seq 1 10); do
  code=$(req /v1/chat/completions "$(chat_body m1 "session-$SID-$i")" \
    -H "x-cam-router-session: $SID")
  be=$(backend_hdr)
  [ "$code" = 200 ] || same=0
  if [ -z "$first" ]; then
    first=$be
  elif [ "$be" != "$first" ]; then
    same=0
  fi
done
metrics=$(curl -s "$BASE/metrics")
hits=$(printf '%s\n' "$metrics" | python3 -c '
import sys
total = 0.0
for line in sys.stdin:
    if line.startswith("cam_router_session_total{") and "result=\"hit\"" in line:
        try:
            total += float(line.rsplit(" ", 1)[1])
        except (IndexError, ValueError):
            pass
print(int(total))
')
if [ "$same" = 1 ] && [ -n "$first" ] && [ "$hits" -ge 9 ]; then
  pass "10 session requests pinned to $first, session hit=$hits"
else
  fail "session affinity same=$same first='${first}' hit=$hits"
fi

echo "== 6. metrics =="
if printf '%s\n' "$metrics" | grep -q '^cam_router_model_requests_total{'; then
  pass "cam_router_model_requests_total exposed"
else
  fail "cam_router_model_requests_total missing"
fi
if printf '%s\n' "$metrics" | grep -q '^cam_router_burst_rate{'; then
  pass "cam_router_burst_rate exposed"
else
  fail "cam_router_burst_rate missing"
fi
if printf '%s\n' "$metrics" | grep -qE '^cam_router_flow_(queue_depth|dispatched_total)'; then
  pass "flow queue series exposed"
elif printf '%s\n' "$metrics" | grep -qE '^# HELP cam_router_flow_(queue_depth|dispatched_total)'; then
  pass "flow gate HELP exposed (no queueing, so no samples)"
else
  echo "NOTE: flow queue series absent (queue disabled) — skipping"
fi

echo "== 7. async batch =="
batch_body='{"requests":[{"model":"m1","messages":[{"role":"user","content":"batch item one"}]},{"model":"m2","messages":[{"role":"user","content":"batch item two"}]}]}'
code=$(curl -sS -o "$TMP/batch.json" -w '%{http_code}' \
  -X POST "$BASE/v1/batches" -H 'content-type: application/json' --data "$batch_body")
bid=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("id", ""))' "$TMP/batch.json" 2>/dev/null || true)
if [ "$code" != 202 ] || [ -z "$bid" ]; then
  fail "batch submit code=$code body=$(head -c 200 "$TMP/batch.json")"
else
  deadline=$((SECONDS + 10))
  status=""
  while [ "$SECONDS" -lt "$deadline" ]; do
    curl -s -o "$TMP/batch-status.json" "$BASE/v1/batches/$bid"
    status=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("status", ""))' "$TMP/batch-status.json" 2>/dev/null || true)
    [ "$status" = completed ] && break
    case "$status" in cancelled | interrupted) break ;; esac
    sleep 0.2
  done
  read -r st done_n total_n oks <<<"$(python3 - "$TMP/batch-status.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
items = d.get("results") or []
oks = sum(1 for it in items if isinstance(it, dict) and it.get("status") == 200)
print(d.get("status"), d.get("completed"), d.get("total"), oks)
PY
)"
  if [ "${st:-}" = completed ] && [ "${done_n:-0}" = 2 ] && [ "${total_n:-0}" = 2 ] && [ "${oks:-0}" = 2 ]; then
    pass "batch $bid completed 2/2 with 2x200"
  else
    fail "batch $bid status='${st:-}' completed=${done_n:-?}/2 results200=${oks:-?}"
  fi
fi

echo "== 8. model aliases =="
bad=""
for i in $(seq 1 10); do
  code=$(req /v1/chat/completions "$(chat_body alias1 "alias-$i")")
  be=$(backend_hdr)
  model=$(model_hdr)
  if [ "$code" != 200 ] || [ "$model" != m2 ] || [ "$be" = a ] || [ -z "$be" ]; then
    bad="$bad alias1#$i:$code:$model:$be"
  fi
done
if [ -z "$bad" ]; then
  pass "model alias: 10x alias1 resolved to m2, never on backend a"
else
  fail "model alias violations:$bad"
fi

echo
if [ "$FAILED" = 0 ]; then
  echo "SMOKE PASS"
else
  echo "SMOKE FAIL"
  exit 1
fi
