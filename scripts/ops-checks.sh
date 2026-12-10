#!/usr/bin/env bash
# Operability checks on the kind h2h cluster, same procedure for both routers:
#  1. rolling restart under steady traffic: requests failed, seconds until
#     the new router Pod is serving (what an upgrade costs users);
#  2. bad config: does a typo fail fast (Pod not Ready, error in the log) or
#     get silently ignored? (cam-router: unknown POLICY; llm-d: unknown plugin
#     type in its EndpointPickerConfig). Manifests are re-applied afterwards.
# Prereq: ./scripts/h2h.sh deploy. Usage: ROUTERS="cam-router llm-d" ./scripts/ops-checks.sh
set -Eeuo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)
cd "$(dirname "${BASH_SOURCE[0]}")/.."

CTX=kind-$KIND_CLUSTER NS=h2h
ROUTERS=${ROUTERS:-"cam-router llm-d"}
CURL_IMAGE=${CURL_IMAGE:-curlimages/curl:8.10.1}
OUT=${OUT:-bench-results/ops-checks}
mkdir -p "$OUT"
k() { kubectl --context "$CTX" -n "$NS" "$@"; }
restore() { k apply -f k8s/h2h/cam-router.yaml -f k8s/h2h/llmd.yaml >/dev/null 2>&1 || true
  k rollout restart deploy/cam-router deploy/llmd-epp >/dev/null 2>&1 || true; }
trap restore EXIT

k get pod ops-curl >/dev/null 2>&1 || k run ops-curl --image="$CURL_IMAGE" --image-pull-policy=IfNotPresent --restart=Never --command -- sleep 86400 >/dev/null
k wait --for=condition=Ready pod/ops-curl --timeout=120s >/dev/null

url() { case "$1" in cam-router) echo http://cam-router:8000 ;; llm-d) echo http://llmd-epp:8081 ;; esac; }
dep() { case "$1" in cam-router) echo cam-router ;; llm-d) echo llmd-epp ;; esac; }
body='{"model":"sim-model","messages":[{"role":"user","content":"ops check"}],"max_tokens":2}'

printf '| router | restart: failed / sent | restart: s until rollout done | bad config caught | how |\n|---|---:|---:|---|---|\n' >"$OUT/summary.md"
for router in $ROUTERS; do
  d=$(dep "$router")
  echo "== $router: rolling restart under traffic (5 req/s)"
  k exec ops-curl -- sh -c "rm -f /tmp/codes; end=\$((\$(date +%s)+60)); while [ \$(date +%s) -lt \$end ]; do
      curl -s -o /dev/null -w '%{http_code}\n' --max-time 5 $(url "$router")/v1/chat/completions \
        -H 'content-type: application/json' -d '$body' >>/tmp/codes; sleep 0.2; done" &
  traffic=$!
  sleep 10
  t0=$(date +%s)
  k rollout restart "deploy/$d" >/dev/null
  k rollout status "deploy/$d" --timeout=180s >/dev/null
  rollout_s=$(( $(date +%s) - t0 ))
  wait "$traffic" || true
  sent=$(k exec ops-curl -- sh -c 'wc -l </tmp/codes' | tr -d ' ')
  failed=$(k exec ops-curl -- sh -c 'grep -vc "^200$" /tmp/codes || true' | tr -d ' ')
  echo "failed $failed / $sent, rollout ${rollout_s}s"

  echo "== $router: bad config"
  case "$router" in
    cam-router) k set env deploy/cam-router POLICY=no-such-policy >/dev/null ;;
    llm-d) k get cm llmd-epp -o json \
        | python3 -c 'import json,sys; d=json.load(sys.stdin); k=next(iter(d["data"])); d["data"][k]=d["data"][k].replace("type: queue-scorer","type: no-such-scorer",1); print(json.dumps(d))' \
        | k apply -f - >/dev/null
      k rollout restart deploy/llmd-epp >/dev/null ;;
  esac
  sleep 45
  pod=$(k get pod -l "app=$d" --sort-by=.metadata.creationTimestamp -o name 2>/dev/null | tail -1)
  [[ -n "$pod" ]] || pod=$(k get pod -o name | grep "$d" | tail -1)
  state=$(k get "$pod" -o jsonpath='{.status.containerStatuses[*].ready} {.status.containerStatuses[*].state.waiting.reason} restarts={.status.containerStatuses[*].restartCount}')
  logline=$(k logs "$pod" --all-containers --tail=200 2>/dev/null | grep -iE 'no-such|unknown|invalid|error' | head -1 | cut -c1-160)
  code=$(k exec ops-curl -- curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$(url "$router")/v1/chat/completions" -H 'content-type: application/json' -d "$body" || true)
  caught=no; [[ "$state" == *false* || "$state" == *CrashLoop* || "$state" == *Error* ]] && caught=yes
  echo "new pod: $state; traffic: $code; log: $logline"
  printf '| %s | %s / %s | %s | %s | new Pod: %s; Service still answers %s; log: `%s` |\n' \
    "$router" "$failed" "$sent" "$rollout_s" "$caught" "$state" "$code" "${logline:-none}" >>"$OUT/summary.md"
  restore
  k rollout status deploy/cam-router --timeout=180s >/dev/null; k rollout status deploy/llmd-epp --timeout=180s >/dev/null
done
k delete pod ops-curl --wait=false >/dev/null
cat "$OUT/summary.md"
