#!/usr/bin/env bash
# Live check of cam-router's Redis-backed features with two router replicas on
# the kind h2h cluster: session affinity sync, cross-replica batch status,
# and cross-replica prefix sync. Optionally (H2H=1) reruns the normal h2h
# cells with two replicas behind the Service to exercise foreign-load.
#
# Prereq: ./scripts/h2h.sh deploy. Leaves the cluster as it found it
# (one replica, no REDIS_URL, Redis removed) unless KEEP=1.
set -Eeuo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)

CTX=${CTX:-kind-$KIND_CLUSTER}
NS=h2h
REDIS_IMAGE=${REDIS_IMAGE:-redis:7.4.1-alpine}
CURL_IMAGE=${CURL_IMAGE:-curlimages/curl:8.10.1}
H2H=${H2H:-0}
KEEP=${KEEP:-0}
FAILS=0

k() { kubectl --context "$CTX" -n "$NS" "$@"; }
pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*"; FAILS=$((FAILS + 1)); }

teardown() {
  [[ "$KEEP" == 1 ]] && return 0
  echo "== teardown"
  k set env deploy/cam-router REDIS_URL- >/dev/null 2>&1 || true
  k scale deploy/cam-router --replicas=1 >/dev/null 2>&1 || true
  k delete deploy/redis svc/redis pod/h2h-curl --ignore-not-found --wait=false >/dev/null 2>&1 || true
  k rollout status deploy/cam-router --timeout=120s >/dev/null 2>&1 || true
}
trap teardown EXIT

for img in "$REDIS_IMAGE" "$CURL_IMAGE"; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img" >/dev/null
  kind load docker-image "$img" --name "$KIND_CLUSTER" >/dev/null 2>&1 || {
    tar="$(mktemp "${TMPDIR:-/tmp}/kind-img.XXXXXX").tar"
    docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" -o "$tar" "$img"
    kind load image-archive "$tar" --name "$KIND_CLUSTER" >/dev/null
    rm -f "$tar"
  }
done

echo "== redis + curl pod"
k apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: redis}
spec:
  replicas: 1
  selector: {matchLabels: {app: redis}}
  template:
    metadata: {labels: {app: redis}}
    spec:
      containers:
        - name: redis
          image: $REDIS_IMAGE
          imagePullPolicy: IfNotPresent
          ports: [{containerPort: 6379}]
---
apiVersion: v1
kind: Service
metadata: {name: redis}
spec:
  selector: {app: redis}
  ports: [{port: 6379, targetPort: 6379}]
EOF
k get pod h2h-curl >/dev/null 2>&1 || k run h2h-curl --image="$CURL_IMAGE" --image-pull-policy=IfNotPresent --restart=Never --command -- sleep 86400 >/dev/null
k rollout status deploy/redis --timeout=120s >/dev/null
k wait --for=condition=Ready pod/h2h-curl --timeout=120s >/dev/null

echo "== cam-router x2 with REDIS_URL"
k set env deploy/cam-router REDIS_URL="redis://redis.$NS.svc.cluster.local:6379" >/dev/null
k scale deploy/cam-router --replicas=2 >/dev/null
k rollout status deploy/cam-router --timeout=180s >/dev/null
sleep 15 # discovery + Redis subscribe
IPS=()
while read -r ip; do [[ -n "$ip" ]] && IPS+=("$ip"); done < <(k get pod -l app=cam-router --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}')
[[ ${#IPS[@]} -ge 2 ]] || { echo "expected 2 cam-router pods, got ${#IPS[@]}" >&2; exit 1; }
A="http://${IPS[0]}:8000"; B="http://${IPS[1]}:8000"
echo "replica A=$A B=$B"

curl_in() { k exec h2h-curl -- curl -s --max-time 30 "$@"; }
chat() { # url session prompt
  curl_in -o /dev/null -w '%{http_code}' "$1/v1/chat/completions" -H 'content-type: application/json' \
    ${2:+-H "x-cam-router-session: $2"} \
    -d "{\"model\":\"sim-model\",\"messages\":[{\"role\":\"user\",\"content\":\"$3\"}],\"max_tokens\":2}"
}
metric() { # url regex -> sum
  curl_in "$1/metrics" | awk -v re="$2" '$0 ~ re {s += $NF} END {print s + 0}'
}

echo "== 1. session affinity across replicas"
SID="redis-check-$RANDOM"
code=$(chat "$A" "$SID" "session seed")
before=$(metric "$B" '^cam_router_session_total\{.*result="hit"')
sleep 1
code2=$(chat "$B" "$SID" "session follow-up")
after=$(metric "$B" '^cam_router_session_total\{.*result="hit"')
if [[ "$code" == 200 && "$code2" == 200 && "$after" -gt "$before" ]]; then
  pass "session recorded on A is a hit on B ($before -> $after)"
else
  fail "session sync: codes $code/$code2, B hits $before -> $after"
fi

echo "== 2. batch status across replicas"
body='{"requests":['
for i in 1 2 3; do
  body+="{\"model\":\"sim-model\",\"messages\":[{\"role\":\"user\",\"content\":\"batch $i\"}],\"max_tokens\":2}"
  [[ $i -lt 3 ]] && body+=','
done
body+=']}'
id=$(curl_in "$A/v1/batches" -H 'content-type: application/json' -d "$body" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
status=""
for _ in $(seq 1 30); do
  status=$(curl_in "$B/v1/batches/$id" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status",""))' 2>/dev/null || true)
  [[ "$status" == completed ]] && break
  sleep 1
done
if [[ "$status" == completed ]]; then
  pass "batch $id submitted on A reads completed on B"
else
  fail "batch $id on B: status='$status'"
fi
missing=$(curl_in -o /dev/null -w '%{http_code}' "$B/v1/batches/does-not-exist")
[[ "$missing" == 404 ]] && pass "unknown batch id is 404 on B" || fail "unknown batch id on B: $missing"

echo "== 3. prefix sync across replicas"
P="redis-prefix-check-$RANDOM $(printf 'shared context %.0s' $(seq 1 60))"
chat "$A" "" "$P | q1" >/dev/null
sleep 2
hb=$(metric "$B" '^cam_router_prefix_hits_total')
chat "$B" "" "$P | q2" >/dev/null
ha=$(metric "$B" '^cam_router_prefix_hits_total')
if [[ "$ha" -gt "$hb" ]]; then
  pass "prefix learned on A is a hit on B ($hb -> $ha)"
else
  fail "prefix sync: B hits $hb -> $ha"
fi

if [[ "$H2H" == 1 ]]; then
  echo "== 4. h2h normal cells, cam-router x2 behind the Service"
  REPEATS=${REPEATS:-2} PHASES=normal ROUTERS=cam-router BUILD=0 PULL=0 \
    OUTDIR=${OUTDIR:-bench-results/h2h-2replica} ./scripts/h2h.sh bench || fail "h2h bench with 2 replicas"
fi

echo "== result: $FAILS failure(s)"
[[ "$FAILS" == 0 ]]
