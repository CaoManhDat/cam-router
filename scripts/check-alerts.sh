#!/usr/bin/env bash
# Check and unit-test the alert rules embedded in k8s/monitoring/prometheus.yaml
# with promtool from the Prometheus image (run in kind, so no local install).
set -euo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)
cd "$(dirname "$0")/.."
IMAGE=${IMAGE:-prom/prometheus:v3.5.0}
rules=$(awk '/^  rules.yml: \|/ {f=1; next} f && /^---/ {exit} f {print substr($0, 5)}' k8s/monitoring/prometheus.yaml)
{ printf '%s\n#---SPLIT---\n' "$rules"; cat k8s/monitoring/rules-test.yml; } |
  kubectl --context kind-$KIND_CLUSTER -n default run "check-alerts-$$" --rm -i --quiet --restart=Never \
    --image="$IMAGE" --image-pull-policy=IfNotPresent --command -- sh -ec '
      mkdir -p /tmp/a && cd /tmp/a && cat > all
      sed -n "1,/#---SPLIT---/p" all > rules.yml
      sed "1,/#---SPLIT---/d" all > test.yml
      promtool check rules rules.yml && promtool test rules test.yml'
