#!/bin/bash
# Router overhead head-to-head on the kind h2h cluster: cam-router vs llm-d
# (EPP + Envoy) vs direct-to-backend, with the simulator at zero latency so
# the measured time is client + router + sim CPU.
#
# Prereq: ./scripts/h2h.sh deploy (cluster, both routers, bench pod).
#   ./scripts/h2h-overhead.sh            # 3 repeats, writes bench-results/h2h-overhead/
#
# CPU is cumulative container CPU from `crictl stats` on the kind node,
# delta across each label's runs, normalized to CPU-ms per 1000 requests.
# llm-d's cost is EPP + Envoy; it includes EPP's 50 ms metrics polling,
# which is reported separately as an idle rate.
set -euo pipefail
KIND_CLUSTER=${KIND_CLUSTER:-camrouter}  # kind cluster name (older checkouts: llmben)

CTX=${CTX:-kind-$KIND_CLUSTER}
NS=h2h
NODE=${NODE:-$KIND_CLUSTER-control-plane}
BENCH_POD=${BENCH_POD:-h2h-bench}
OUTDIR=${OUTDIR:-bench-results/h2h-overhead}
N=${N:-5000}
CONCURRENCY=${CONCURRENCY:-64}
REPEATS=${REPEATS:-3}
IDLE_SECS=${IDLE_SECS:-30}
LABELS=${LABELS:-"direct cam-router llm-d"}

k() { kubectl --context "$CTX" -n "$NS" "$@"; }

url_for() {
  case "$1" in
    direct) echo "http://sim.$NS.svc.cluster.local:8000" ;;
    cam-router) echo "http://cam-router.$NS.svc.cluster.local:8000" ;;
    llm-d) echo "http://llmd-epp.$NS.svc.cluster.local:8081" ;;
  esac
}

# Sum of cumulative CPU nanoseconds for containers whose pod name starts with
# $1 (and container name in $2, comma list; empty = all).
cpu_ns() {
  docker exec "$NODE" crictl stats -o json | python3 -c '
import json, sys
prefix, names = sys.argv[1], [n for n in sys.argv[2].split(",") if n]
total = 0
for s in json.load(sys.stdin)["stats"]:
    pod = s["attributes"]["labels"].get("io.kubernetes.pod.name", "")
    name = s["attributes"]["metadata"]["name"]
    if pod.startswith(prefix) and (not names or name in names):
        total += int(s["cpu"]["usageCoreNanoSeconds"]["value"])
print(total)' "$1" "${2:-}"
}

router_cpu() {
  case "$1" in
    cam-router) cpu_ns cam-router- router ;;
    llm-d) cpu_ns llmd-epp- epp,envoy-proxy ;;
    direct) echo 0 ;;
  esac
}

ORIG_ARGS=""
set_sim_args() {
  local args_json=$1
  k patch deploy sim --type=json \
    -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/args\",\"value\":$args_json}]" >/dev/null
  k rollout status deploy/sim --timeout=180s >/dev/null
}

restore() {
  if [[ -n "$ORIG_ARGS" ]]; then
    echo "restoring sim args"
    set_sim_args "$ORIG_ARGS" || true
  fi
}
trap restore EXIT

mkdir -p "$OUTDIR"
k get pod "$BENCH_POD" >/dev/null || { echo "no $BENCH_POD pod; run ./scripts/h2h.sh deploy first" >&2; exit 1; }

ORIG_ARGS=$(k get deploy sim -o jsonpath='{.spec.template.spec.containers[0].args}')
ZERO='["--model=sim-model","--port=8000","--prefill-overhead=0","--prefill-time-per-token=0","--inter-token-latency=0","--max-num-seqs=1024","--max-waiting-queue-length=4096","--seed=42"]'
echo "sim -> zero latency"
set_sim_args "$ZERO"
# Let both routers see the new pods (cam-router resyncs every 10 s).
sleep 20

# Idle CPU rate per router (llm-d's EPP polls pod metrics every 50 ms).
for label in cam-router llm-d; do
  a=$(router_cpu "$label"); sleep "$IDLE_SECS"; b=$(router_cpu "$label")
  python3 -c "print('$label idle cpu ms/s', round(($b-$a)/1e6/$IDLE_SECS, 2))" | tee "$OUTDIR/idle_$label.txt"
done

for label in $LABELS; do
  before=$(router_cpu "$label")
  for r in $(seq 1 "$REPEATS"); do
    echo "== $label r$r (n=$N c=$CONCURRENCY)"
    k exec "$BENCH_POD" -- bench --base-url "$(url_for "$label")" --n "$N" --concurrency "$CONCURRENCY" \
      --workload random --model sim-model --max-tokens 1 --out /tmp/oh.json >/dev/null
    k exec "$BENCH_POD" -- cat /tmp/oh.json >"$OUTDIR/${label}__r$r.json"
  done
  after=$(router_cpu "$label")
  echo "$before $after $((N * REPEATS))" >"$OUTDIR/cpu_$label.txt"
done

python3 - "$OUTDIR" $LABELS <<'PY'
import json, statistics as st, sys, glob, os
out, labels = sys.argv[1], sys.argv[2:]
rows = {}
for l in labels:
    rs = [json.load(open(f)) for f in sorted(glob.glob(f"{out}/{l}__r*.json"))]
    b, a, n = map(int, open(f"{out}/cpu_{l}.txt").read().split())
    rows[l] = dict(
        p50=st.median(r["p50_ms"] for r in rs), p99=st.median(r["p99_ms"] for r in rs),
        rps=st.median(r["throughput_rps"] for r in rs),
        ok=sum(r["ok_2xx"] for r in rs), n=sum(r["n"] for r in rs),
        cpu=None if l == "direct" else (a - b) / 1e6 / n * 1000,
    )
lines = ["| label | p50 ms | p99 ms | req/s | ok/n | router CPU ms / 1k req |", "|---|---:|---:|---:|---:|---:|"]
for l, r in rows.items():
    cpu = "—" if r["cpu"] is None else f"{r['cpu']:.0f}"
    lines.append(f"| {l} | {r['p50']:.2f} | {r['p99']:.2f} | {r['rps']:.0f} | {r['ok']}/{r['n']} | {cpu} |")
if "direct" in rows:
    for l in labels:
        if l != "direct":
            lines.append(f"| added by {l} | {rows[l]['p50']-rows['direct']['p50']:+.2f} | {rows[l]['p99']-rows['direct']['p99']:+.2f} | | | |")
md = "\n".join(lines)
open(f"{out}/summary.md", "w").write(md + "\n")
json.dump(rows, open(f"{out}/summary.json", "w"), indent=1)
print(md)
PY
