#!/usr/bin/env bash
# Scale-to-zero proof on kind (needs KEDA in the cluster):
#   fleet at 0 -> first request held by the router (no 503) -> KEDA wakes
#   the fleet -> it is served; burst scales past 1; idle -> back to 0.
# Usage: ./scripts/kind-s2z-verify.sh
#   IMAGE (default cam-router:s2z) built from this checkout and kind-loaded:
#   docker build -t cam-router:s2z . && kind load docker-image cam-router:s2z --name camrouter
set -euo pipefail
NS=s2z
IMAGE=${IMAGE:-cam-router:s2z}
cd "$(dirname "$0")/.."
trap 'echo "FAIL at line $LINENO"' ERR
kubectl get crd scaledobjects.keda.sh >/dev/null || { echo "KEDA missing"; exit 1; }
kubectl wait --for=delete "ns/$NS" --timeout=120s >/dev/null 2>&1 || true

kubectl kustomize k8s/autoscale/scale-to-zero | sed "s#image: cam-router:latest#image: $IMAGE#" | kubectl apply -f - >/dev/null
kubectl -n $NS rollout status deploy/cam-router --timeout=120s >/dev/null
kubectl -n $NS rollout status deploy/prometheus --timeout=180s >/dev/null
replicas() { local r; r=$(kubectl -n $NS get deploy sim -o jsonpath='{.status.readyReplicas}'); echo "${r:-0}"; }
for _ in $(seq 60); do [[ $(replicas) == 0 ]] && break; sleep 2; done
echo "idle fleet: $(replicas) ready sim Pods"

# Client: retry on 503 (honoring retry-after: 1) until the first 200, then
# a 60 s burst. Prints: rejected-before-first-200, seconds-to-first-200, burst ok.
kubectl -n $NS run client --rm -i --restart=Never --image=curlimages/curl:8.10.1 -q -- sh -c '
req() { curl -s -o /dev/null -w "%{http_code}" http://cam-router:8000/v1/chat/completions -H "content-type: application/json" -d "{\"model\":\"sim-model\",\"messages\":[{\"role\":\"user\",\"content\":\"wake $1\"}],\"max_tokens\":8}"; }
# A fresh Pod may not resolve/connect yet; that is not the router rejecting.
until curl -s -o /dev/null http://cam-router:8000/healthz; do sleep 1; done
t0=$(date +%s); rej=0
while c=$(req 0); [ "$c" != 200 ]; do rej=$((rej+1)); echo "rejected code=$c"; [ $rej -gt 300 ] && { echo "never served"; exit 1; }; sleep 1; done
echo "first_200_after_s=$(( $(date +%s) - t0 )) rejected=$rej"
end=$(( $(date +%s) + 60 )); ok=0; n=0
for w in 1 2 3 4; do (while [ $(date +%s) -lt $end ]; do [ "$(req $w)" = 200 ] && echo ok || echo bad; done) & done | sort | uniq -c
' 2>/dev/null | tee /tmp/s2z-client.txt
peak=$(replicas); echo "after burst: $peak ready sim Pods"

t0=$(date +%s)
for _ in $(seq 120); do [[ $(replicas) == 0 ]] && break; sleep 5; done
echo "back to 0 after $(( $(date +%s) - t0 ))s idle: $(replicas) ready sim Pods"
[[ $(replicas) == 0 && $peak -ge 2 ]] && grep -q 'rejected=0' /tmp/s2z-client.txt && echo PASS || { echo FAIL; exit 1; }
