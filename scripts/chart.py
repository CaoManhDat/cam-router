#!/usr/bin/env python3
"""Render bench-matrix JSON into a README table + PNG charts.

Usage:
    python3 scripts/chart.py bench-results/baseline --out bench-results/final

Reads {skewed,partial}_{round_robin,prefix_affinity}.json, prints the
markdown table, writes p50/p95/p99 + hit_rate bar charts to --out.

If metrics_{workload}_{policy}_{before,after}.txt snapshots exist
(saved by bench-matrix.sh), also prints routed-hit vs backend-hit:
bench prefix_hit_rate (x-prefix-hit) against the backends' own
cam_router_backend_prefix_{queries,hits} deltas (ground truth).
"""

import json
import os
import re
import sys


def parse_series(text, name):
    """Sum all samples of a router gauge/counter series, keyed by backend."""
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        m = re.match(r"^([a-z_:]+)(\{([^}]*)\})?\s+([0-9.eE+-]+)$", line)
        if not m or m.group(1) != name:
            continue
        labels = m.group(3) or ""
        be = re.search(r'backend="([^"]+)"', labels)
        key = be.group(1) if be else ""
        out[key] = out.get(key, 0.0) + float(m.group(4))
    return out

INDIR = sys.argv[1] if len(sys.argv) > 1 else "bench-results/baseline"
OUTDIR = sys.argv[3] if len(sys.argv) > 3 and sys.argv[2] == "--out" else "bench-results/final"
os.makedirs(OUTDIR, exist_ok=True)

ROWS = [
    ("skewed", 128, 16, "round_robin"),
    ("skewed", 128, 16, "prefix_affinity"),
    ("partial", 96, 12, "round_robin"),
    ("partial", 96, 12, "prefix_affinity"),
]

data = {}
for workload, _, _, policy in ROWS:
    path = os.path.join(INDIR, f"{workload}_{policy}.json")
    with open(path) as f:
        data[(workload, policy)] = json.load(f)

print("| workload | policy | mock_hit | prefix_hit | dist |")
print("|---|---|---|---|---|")
for workload, _, _, policy in ROWS:
    d = data[(workload, policy)]
    dist = "/".join(str(v) for _, v in sorted(d["per_backend"].items()))
    print(f"| {workload} | {policy} | {d['mock_hit_rate']:.4f} "
          f"| {d['prefix_hit_rate']:.4f} | {dist} |")

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

labels = [f"{w}\n{p}" for w, _, _, p in ROWS]
p50 = [data[(w, p)]["p50_ms"] for w, _, _, p in ROWS]
p99 = [data[(w, p)]["p99_ms"] for w, _, _, p in ROWS]
hits = [data[(w, p)]["mock_hit_rate"] for w, _, _, p in ROWS]

fig, ax = plt.subplots(figsize=(8, 4))
x = range(len(ROWS))
ax.bar([i - 0.2 for i in x], p50, width=0.4, label="p50 ms")
ax.bar([i + 0.2 for i in x], p99, width=0.4, label="p99 ms")
ax.set_xticks(list(x), labels)
ax.set_ylabel("ms")
ax.legend()
fig.tight_layout()
fig.savefig(os.path.join(OUTDIR, "latency.png"))
print(f"wrote {OUTDIR}/latency.png")

fig, ax = plt.subplots(figsize=(8, 3))
ax.bar(x, hits)
ax.set_xticks(list(x), labels)
ax.set_ylabel("mock hit rate")
fig.tight_layout()
fig.savefig(os.path.join(OUTDIR, "hit_rate.png"))
print(f"wrote {OUTDIR}/hit_rate.png")

# Bench-observed hit (per-request, x-prefix-hit) vs backend-reported
# hit (per-token, scraped prefix_cache counters). Different units by design
# (real vLLM counts tokens, the router counts requests) — this validates the
# telemetry chain end-to-end and shows token-level efficiency, the number a
# prod dashboard would track. Both should move together across policies.
print("\n| workload | policy | bench_hit_req | backend_hit_tok |")
print("|---|---|---|---|")
bench_r, backend_r = [], []
for workload, _, _, policy in ROWS:
    d = data[(workload, policy)]
    rh = d["prefix_hit_rate"]
    bh = float("nan")
    try:
        pre = open(os.path.join(INDIR, f"metrics_{workload}_{policy}_before.txt")).read()
        post = open(os.path.join(INDIR, f"metrics_{workload}_{policy}_after.txt")).read()
        pre_q = parse_series(pre, "cam_router_backend_prefix_queries")
        post_q = parse_series(post, "cam_router_backend_prefix_queries")
        pre_h = parse_series(pre, "cam_router_backend_prefix_hits")
        post_h = parse_series(post, "cam_router_backend_prefix_hits")
        backends = set(post_q) | set(pre_q)
        dq = sum(post_q.get(k, 0) - pre_q.get(k, 0) for k in backends)
        dh = sum(post_h.get(k, 0) - pre_h.get(k, 0) for k in backends)
        if dq > 0:
            bh = dh / dq
    except FileNotFoundError:
        pass
    bench_r.append(rh)
    backend_r.append(bh)
    bhs = f"{bh:.4f}" if bh == bh else "n/a (no snapshots)"
    print(f"| {workload} | {policy} | {rh:.4f} | {bhs} |")

fig, ax = plt.subplots(figsize=(8, 3))
xb = [i for i in x if backend_r[i] == backend_r[i]]
ax.bar([i - 0.2 for i in xb], [bench_r[i] for i in xb], width=0.4, label="bench hit (per-req)")
ax.bar([i + 0.2 for i in xb], [backend_r[i] for i in xb], width=0.4, label="backend hit (per-token)")
ax.set_xticks(list(x), labels)
ax.set_ylabel("hit rate")
ax.legend()
fig.tight_layout()
fig.savefig(os.path.join(OUTDIR, "hit_compare.png"))
print(f"wrote {OUTDIR}/hit_compare.png")
