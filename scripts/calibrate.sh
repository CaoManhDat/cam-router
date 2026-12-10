#!/bin/bash
# Calibration stub. Takes a measured-results JSON and emits the mock
# env knobs that reproduce it. The JSON comes from the rented-GPU session
# (see docs/gpu-runbook.md); until then, dry-run on fake input:
#
#   echo '{"hit_ttft_ms":28,"miss_ttft_ms":210,"hit_tpot_ms":9,"miss_tpot_ms":34}' \
#     | ./scripts/calibrate.sh
#
# Schema: {hit_ttft_ms, miss_ttft_ms, hit_tpot_ms, miss_tpot_ms} (medians).
# Output: `export HIT_TTFT_MS=..` lines for the bench env.
set -euo pipefail

FILE="${1:-/dev/stdin}"
TMP=""
# `if`, not `[ ] && rm`: the && form returns 1 when TMP is empty, and as
# the EXIT trap's last command that became the script's exit status.
cleanup() { if [ -n "$TMP" ]; then rm -f "$TMP"; fi; }
trap cleanup EXIT
if [ "$FILE" = "/dev/stdin" ]; then
  # stdin is consumed on first read: slurp once so all checks see it.
  TMP=$(mktemp)
  cat > "$TMP"
  FILE="$TMP"
fi

python3 - "$FILE" <<'EOF'
import json, sys
try:
    d = json.load(open(sys.argv[1]))
except (json.JSONDecodeError, FileNotFoundError) as e:
    print(f"calibrate.sh: cannot parse {sys.argv[1]}: {e}", file=sys.stderr)
    sys.exit(1)
missing = [f for f in ("hit_ttft_ms", "miss_ttft_ms", "hit_tpot_ms", "miss_tpot_ms")
           if f not in d or d[f] is None]
if missing:
    # Partial cells are normal: non-stream runs have no TPOT signal
    # (bench reports tpot_* null). Emit what exists; the paid run merges
    # stream + non-stream cells before pasting the combined exports.
    print(f"calibrate.sh: skipping null/missing {missing}", file=sys.stderr)
for src, dst in [("hit_ttft_ms", "HIT_TTFT_MS"),
                 ("miss_ttft_ms", "MISS_TTFT_MS"),
                 ("hit_tpot_ms", "HIT_TPOT_MS"),
                 ("miss_tpot_ms", "MISS_TPOT_MS")]:
    if d.get(src) is not None:
        # Integer ms: the mock/predictor parse these as u64; a float like
        # 47.67 would fail to parse and silently fall back to defaults.
        print(f"export {dst}={max(0, round(float(d[src])))}")
EOF
