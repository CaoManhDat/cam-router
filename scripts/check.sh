#!/usr/bin/env bash
# Local pre-push check (stands in for CI): tests, chart lint, and every
# kustomize overlay + the chart render to valid objects. Schemas come from
# the current kube context (e.g. kind), so a cluster must be reachable.
# Usage: ./scripts/check.sh
set -euo pipefail
cd "$(dirname "$0")/.."
step() { echo "== $*"; }

step cargo test
out=$(cargo test -q 2>&1) || { echo "$out" | tail -30; exit 1; }
echo "$out" | grep '^test result' | grep -v ' 0 passed'

step helm lint
helm lint charts/cam-router >/dev/null

step render manifests
for k in $(find k8s -name kustomization.yaml -exec dirname {} \; | sort); do
  kubectl kustomize "$k" | kubectl apply --dry-run=client -f - >/dev/null
  echo "ok $k"
done
for pool in llm-d-pool ""; do
  helm template t charts/cam-router --set inferencePool="$pool" | kubectl apply --dry-run=client -f - >/dev/null
done
echo "ok charts/cam-router"
echo PASS
