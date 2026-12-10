#!/bin/bash
# Structural check for k8s/autoscale/scaledobject.yaml. No cluster, no
# deps (bash + grep): asserts the KEDA shape and that every metric name in
# the trigger queries is a series the router actually registers.
set -euo pipefail
cd "$(dirname "$0")/.."
F=k8s/autoscale/scaledobject.yaml

echo "== shape =="
for want in "kind: ScaledObject" "name: decode" "namespace: llm-pd" \
            "kind: Deployment" "minReplicaCount:" "maxReplicaCount:" \
            "pollingInterval:" "cooldownPeriod:" "type: prometheus" \
            "serverAddress:" "query:" "threshold:"; do
  grep -qF "$want" "$F" || { echo "MISSING: $want"; exit 1; }
done
echo "shape ok"

echo "== queries reference real series =="
# Metric names = promql identifiers before { or ( or end-of-token.
queries=$(grep -aE "query:" "$F" | sed 's/.*query: //')
echo "$queries"
fail=0
for m in $(echo "$queries" | grep -aoE "cam_router_[a-z_0-9]*" | sort -u); do
  if grep -q "\"$m" src/metrics.rs; then
    echo "  ok: $m"
  else
    echo "  UNKNOWN SERIES: $m"; fail=1
  fi
done
[ "$fail" = 0 ] || exit 1

echo "== target exists in pd lab =="
grep -q "name: decode" k8s/pd/pd.yaml || { echo "decode Deployment missing in pd.yaml"; exit 1; }
echo "target ok"
echo "AUTOSCALE CHECK PASS"
