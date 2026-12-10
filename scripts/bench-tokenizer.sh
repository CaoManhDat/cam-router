#!/bin/bash
# Tokenizer-aware E2E: real tokenizer.json on mocks + router, skewed 128x16
# under prefix_affinity (then round_robin for contrast). Proves token-mode
# load + chunk + route + match + mock emission all agree.
#
#   TOKENIZER_PATH=/path/to/tokenizer.json ./scripts/bench-tokenizer.sh
#
# Defaults to the GPT-2 tokenizer (public, no gate); any HF tokenizer.json
# works — mock and router must load the SAME file.
set -euo pipefail
cd "$(dirname "$0")/.."

TOKENIZER_PATH="${TOKENIZER_PATH:-/tmp/gpt2-tokenizer.json}"
BASE_URL="${BASE_URL:-http://localhost:8100}"
[ -f "$TOKENIZER_PATH" ] || { echo "tokenizer.json not found: $TOKENIZER_PATH"; exit 1; }

cargo build -q --bins
pkill -f "target/debug/mock" 2>/dev/null; pkill -f "target/debug/cam-router" 2>/dev/null; sleep 1
export TOKENIZER_PATH
PORT=8001 MOCK_ID=a ./target/debug/mock & MOCK1=$!
PORT=8002 MOCK_ID=b ./target/debug/mock & MOCK2=$!
PORT=8003 MOCK_ID=c ./target/debug/mock & MOCK3=$!
sleep 1

run_policy() {
  LISTEN=127.0.0.1:8100 POLICY=$1 ./target/debug/cam-router & ROUTER=$!
  sleep 2
  ./target/debug/bench --base-url "$BASE_URL" --n 128 --concurrency 16 \
    --workload skewed --out "/tmp/tok_$1.json"
  kill $ROUTER 2>/dev/null; sleep 1
  kill $MOCK1 $MOCK2 $MOCK3 2>/dev/null; sleep 1
  PORT=8001 MOCK_ID=a ./target/debug/mock & MOCK1=$!
  PORT=8002 MOCK_ID=b ./target/debug/mock & MOCK2=$!
  PORT=8003 MOCK_ID=c ./target/debug/mock & MOCK3=$!
  sleep 1
}
trap 'kill $MOCK1 $MOCK2 $MOCK3 2>/dev/null' EXIT
run_policy prefix_affinity
run_policy round_robin
echo "compare: /tmp/tok_prefix_affinity.json vs /tmp/tok_round_robin.json"
