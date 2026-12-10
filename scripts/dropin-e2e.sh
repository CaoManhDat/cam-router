#!/usr/bin/env bash
# End-to-end check of k8s/llm-d-dropin on kind: upstream InferencePool CRD +
# pool over llm-d sim Pods, the overlay deployed unchanged except namespace
# and image, then chat requests through Service cam-router. Cleans up after.
# Usage: ./scripts/dropin-e2e.sh   (BUILD=0 to reuse cam-router:dropin)
set -euo pipefail
NS=${NS:-dropin}
CLUSTER=${CLUSTER:-camrouter}
IMAGE=cam-router:dropin
CRD_URL=${CRD_URL:-https://raw.githubusercontent.com/kubernetes-sigs/gateway-api-inference-extension/v1.1.0/config/crd/bases/inference.networking.k8s.io_inferencepools.yaml}
cd "$(dirname "$0")/.."

if [[ ${BUILD:-1} == 1 ]]; then
  tar=$(mktemp -t dropin.XXXX).tar
  docker build -q -t "$IMAGE" . >/dev/null
  docker save "$IMAGE" -o "$tar" && kind load image-archive "$tar" --name "$CLUSTER" >/dev/null
  rm -f "$tar"
fi

trap 'echo "FAIL at line $LINENO"' ERR
# A namespace left Terminating by a previous run would swallow this one.
kubectl wait --for=delete "ns/$NS" --timeout=120s >/dev/null 2>&1 || true
cleanup() { kubectl delete ns "$NS" --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
kubectl create ns "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl apply -f "$CRD_URL" >/dev/null
kubectl wait --for=condition=established crd/inferencepools.inference.networking.k8s.io --timeout=30s >/dev/null
sed "s/namespace: h2h/namespace: $NS/" k8s/h2h/sim.yaml | kubectl apply -f - >/dev/null
kubectl apply -f - >/dev/null <<P
apiVersion: inference.networking.k8s.io/v1
kind: InferencePool
metadata: {name: llm-d-pool, namespace: $NS}
spec:
  selector: {matchLabels: {app: sim}}
  targetPorts: [{number: 8000}]
  endpointPickerRef: {name: cam-router, port: {number: 9002}}
P
kubectl kustomize k8s/llm-d-dropin \
  | sed "s/namespace: llm-d\$/namespace: $NS/; s#image: cam-router:latest#image: $IMAGE#" \
  | kubectl apply -f - >/dev/null
kubectl -n "$NS" rollout status deploy/cam-router --timeout=120s >/dev/null
kubectl -n "$NS" wait --for=condition=ready pod -l app=sim --timeout=180s >/dev/null
sims=$(kubectl -n "$NS" get pods -l app=sim --no-headers | wc -l | tr -d ' ')
# Pool poll (5s) + reconcile: wait for the router to list every sim Pod.
backends=0
for _ in $(seq 30); do
  backends=$(kubectl -n "$NS" logs deploy/cam-router | sed $'s/\x1b\\[[0-9;]*m//g' | grep -o 'backends=[0-9]*' | tail -1 | cut -d= -f2 || true)
  [[ "${backends:-0}" == "$sims" ]] && break
  sleep 1
done
ok=$(kubectl -n "$NS" run curl --rm -i --restart=Never --image=curlimages/curl:8.10.1 -q -- sh -c \
  'n=0; for i in 1 2 3 4 5 6; do c=$(curl -s -o /dev/null -w "%{http_code}" http://cam-router:8000/v1/chat/completions -H "content-type: application/json" -d "{\"model\":\"sim-model\",\"messages\":[{\"role\":\"user\",\"content\":\"drop-in $i\"}],\"max_tokens\":4}"); [ "$c" = 200 ] && n=$((n+1)); done; echo $n' 2>/dev/null | tail -1)
echo "sims=$sims backends=$backends ok=$ok/6"
[[ "$backends" == "$sims" && "$ok" == 6 ]] || { echo FAIL; exit 1; }
echo PASS
