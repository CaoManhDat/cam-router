#!/bin/bash
# KEDA decode-autoscale verify on kind cluster B (Ryzen). Push-button when
# the box holds still: needs a ~15 min quiet window (the host reboots
# often — check `uptime` first; abort if it just booted).
#
# What it proves: overload on the decode pool builds router queue depth,
# KEDA fires on sum(cam_router_queue_depth{role=decode}) > 4, `decode`
# scales 1 -> N, then settles back on cooldown.
#
# Prereqs: run from inside WSL on Ryzen (or adapt the kubectl context);
# kind cluster cam-router-b, repo at HEAD with image built + loaded
# (Dockerfile + `kind load docker-image cam-router:latest --name cam-router-b`).
set -u
cd "$(dirname "$0")/.." || exit 1
KCTX="--context kind-cam-router-b"
echo "box uptime: $(uptime | grep -oE 'up [^,]*' | head -1) (abort if just booted — the host reboots often)"
command -v kubectl >/dev/null || { echo "kubectl missing"; exit 1; }

echo "== 1. P/D lab (includes router Service) =="
kubectl $KCTX apply -f k8s/pd/pd.yaml
kubectl $KCTX rollout status deploy/router -n llm-pd --timeout=240s
kubectl $KCTX rollout status deploy/decode -n llm-pd --timeout=240s

echo "== 2. pressure knobs (re-runnable) =="
kubectl $KCTX set env deploy/router -n llm-pd MAX_INFLIGHT=1 QUEUE_WAIT_MS=8000
kubectl $KCTX rollout status deploy/router -n llm-pd --timeout=240s

echo "== 3. KEDA + Prometheus (skip if present) =="
kubectl $KCTX get ns keda >/dev/null 2>&1 || {
  TAG=$(curl -s https://api.github.com/repos/kedacore/keda/releases/latest | grep -o '"tag_name": "[^"]*"' | head -1 | cut -d'"' -f4)
  kubectl $KCTX apply -f "https://github.com/kedacore/keda/releases/download/${TAG}/keda-${TAG#v}.yaml"
  kubectl $KCTX wait deploy/keda-operator -n keda --for=condition=Available --timeout=600s
}
kubectl $KCTX apply -f k8s/monitoring/prometheus.yaml
kubectl $KCTX rollout status deploy/prometheus -n monitoring --timeout=600s

echo "== 4. ScaledObject =="
kubectl $KCTX apply -f k8s/autoscale/scaledobject.yaml
sleep 20
kubectl $KCTX get hpa -n llm-pd

echo "== 5. overload + watch (bench must exist: cargo build --bin bench) =="
kubectl $KCTX port-forward -n llm-pd svc/router 8100:8000 >/tmp/pf-pd.log 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null' EXIT
sleep 6
curl -sf -m 8 -o /dev/null http://localhost:8100/healthz || { echo "router not reachable"; exit 1; }
./target/debug/bench --base-url http://localhost:8100 --n 300 --concurrency 16 --workload decode-heavy --stream --out /tmp/kind_keda.json &
BENCH=$!
for i in $(seq 1 24); do
  REP=$(kubectl $KCTX get deploy decode -n llm-pd -o jsonpath='{.status.replicas}' 2>/dev/null)
  Q=$(curl -s -m 5 http://localhost:8100/metrics 2>/dev/null | grep -aE "^cam_router_queue_depth" | awk '{s+=$2} END {print s+0}')
  echo "t=$((i*10))s decode=$REP queue=$Q"
  sleep 10
done
wait $BENCH
python3 -c "import json; d=json.load(open('/tmp/kind_keda.json')); print({k: (round(d[k],2) if isinstance(d[k],float) else d[k]) for k in ['ok_2xx','errors','shed_429','mock_hit_rate','p50_ms']})"
echo "== PASS iff decode replicas grew past starting count on queue pressure =="
kubectl $KCTX get deploy decode -n llm-pd -o jsonpath='final_replicas:{.status.replicas}\n'
