#!/usr/bin/env bash
# Deploy ease, measured: for each router, a fresh namespace with a ready
# 2-engine sim fleet, then time from the router's install command to the
# first HTTP 200 routed through its Service. Also counts what was installed.
# Both routers install from the checked-in manifests (llm-d: the rendered
# standalone chart, see k8s/h2h/README.md). Images must already be in kind
# (./scripts/h2h.sh deploy). Usage: ROUTERS="cam-router llm-d" ./scripts/deploy-time.sh
set -Eeuo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)
cd "$(dirname "${BASH_SOURCE[0]}")/.."

CTX=kind-$KIND_CLUSTER
ROUTERS=${ROUTERS:-"cam-router llm-d"}
CURL_IMAGE=${CURL_IMAGE:-curlimages/curl:8.10.1}
OUT=${OUT:-bench-results/deploy-time}
mkdir -p "$OUT"
kc() { kubectl --context "$CTX" "$@"; }
NSS=()
cleanup() { for ns in "${NSS[@]}"; do kc delete ns "$ns" --wait=false >/dev/null 2>&1 || true; done; }
trap cleanup EXIT

renamespace() { sed -E "s/^([[:space:]]*)namespace: h2h\$/\\1namespace: $1/" "$2"; }

echo '[' >"$OUT/result.json"; first=1
printf '| router | seconds to first 200 | install commands | objects | containers | images |\n|---|---:|---:|---:|---:|---|\n' >"$OUT/summary.md"
for router in $ROUTERS; do
  ns="dt-$router"; NSS+=("$ns")
  kc delete ns "$ns" --ignore-not-found --wait=true >/dev/null
  kc create ns "$ns" >/dev/null
  renamespace "$ns" k8s/h2h/sim.yaml | sed 's/replicas: 4/replicas: 2/' | kc apply -f - >/dev/null
  kc -n "$ns" rollout status deploy/sim --timeout=180s >/dev/null
  kc -n "$ns" run curl --image="$CURL_IMAGE" --image-pull-policy=IfNotPresent --restart=Never --command -- sleep 3600 >/dev/null
  kc -n "$ns" wait --for=condition=Ready pod/curl --timeout=120s >/dev/null
  case "$router" in
    cam-router) manifest=k8s/h2h/cam-router.yaml; url="http://cam-router.$ns.svc.cluster.local:8000" ;;
    llm-d) manifest=k8s/h2h/llmd.yaml; url="http://llmd-epp.$ns.svc.cluster.local:8081" ;;
  esac
  body='{"model":"sim-model","messages":[{"role":"user","content":"hello"}],"max_tokens":2}'
  t0=$(python3 -c 'import time; print(time.time())')
  renamespace "$ns" "$manifest" | kc apply -f - >/dev/null   # the one install command
  code=000
  for _ in $(seq 1 300); do
    code=$(kc -n "$ns" exec curl -- curl -s -o /dev/null -w '%{http_code}' --max-time 2 \
      "$url/v1/chat/completions" -H 'content-type: application/json' -d "$body" 2>/dev/null || true)
    [[ "$code" == 200 ]] && break
    sleep 0.5
  done
  secs=$(python3 -c "import time; print(round(time.time() - $t0, 1))")
  [[ "$code" == 200 ]] || secs="timeout"
  objects=$(renamespace "$ns" "$manifest" | grep -c '^kind:')
  containers=$(kc -n "$ns" get deploy -o json | python3 -c '
import json,sys
d=json.load(sys.stdin)["items"]
print(sum(len(x["spec"]["template"]["spec"]["containers"]) for x in d if x["metadata"]["name"]!="sim"))')
  images=$(grep -E '^\s+image:' "$manifest" | awk '{print $2}' | sort -u | paste -sd, -)
  echo "$router: first 200 after ${secs}s"
  printf '| %s | %s | 1 | %s | %s | %s |\n' "$router" "$secs" "$objects" "$containers" "$images" >>"$OUT/summary.md"
  [[ $first == 1 ]] || echo ',' >>"$OUT/result.json"; first=0
  printf '{"router":"%s","seconds_to_first_200":"%s","install_commands":1,"objects":%s,"containers":%s,"images":"%s"}' \
    "$router" "$secs" "$objects" "$containers" "$images" >>"$OUT/result.json"
  kc delete ns "$ns" --wait=false >/dev/null
done
echo ']' >>"$OUT/result.json"
cat "$OUT/summary.md"
