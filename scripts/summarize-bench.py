#!/usr/bin/env python3
"""Summarize scripts/bench-policies.sh output (stdlib only).

    python3 scripts/summarize-bench.py bench-results/pipeline [--md out.md]

Per phase x workload x policy: median across repeats of p50/p95/p99 ms,
backend cache-hit rate (mock_hit_rate), 429 sheds, throughput. Also
writes summary.json next to the inputs for charting.
"""
import json
import os
import statistics as st
import sys
from collections import defaultdict

root = sys.argv[1] if len(sys.argv) > 1 else "bench-results/pipeline"
md_out = sys.argv[3] if len(sys.argv) > 3 and sys.argv[2] == "--md" else None

cells = defaultdict(list)  # (phase, workload, policy) -> [result]
order = []
for phase in sorted(os.listdir(root)):
    pdir = os.path.join(root, phase)
    # logs/ and metrics/ hold harness side output, not bench results.
    if phase in ("logs", "metrics") or not os.path.isdir(pdir):
        continue
    for f in sorted(os.listdir(pdir)):
        if not f.endswith(".json"):
            continue
        wl, policy, _ = f[:-5].split("__")
        key = (phase, wl, policy)
        if key not in cells:
            order.append(key)
        with open(os.path.join(pdir, f)) as fh:
            cells[key].append(json.load(fh))

FIELDS = [("p50_ms", "p50"), ("p95_ms", "p95"), ("p99_ms", "p99"),
          ("mock_hit_rate", "hit"), ("shed_429", "shed"), ("throughput_rps", "rps")]
summary = []
for key in order:
    rs = cells[key]
    row = {"phase": key[0], "workload": key[1], "policy": key[2], "repeats": len(rs)}
    for f, short in FIELDS:
        vals = [r.get(f, 0) or 0 for r in rs]
        row[short] = st.median(vals)
        row[short + "_min"] = min(vals)
        row[short + "_max"] = max(vals)
    classes = {}
    for r in rs:
        for k, v in (r.get("by_class") or {}).items():
            classes.setdefault(k, []).append(v)
    if len(classes) > 1:
        row["by_class"] = {
            k: {m: st.median([x[m] for x in vs]) for m in ("p50_ms", "p95_ms", "shed_429")}
            for k, vs in classes.items()
        }
    summary.append(row)

with open(os.path.join(root, "summary.json"), "w") as fh:
    json.dump(summary, fh, indent=2)

lines = []
cur = None
for row in summary:
    head = (row["phase"], row["workload"])
    if head != cur:
        cur = head
        lines += ["", f"### {row['phase']} / {row['workload']}", "",
                  "| policy | p50 ms | p95 ms | p99 ms | cache hit | 429 | req/s |",
                  "|---|---:|---:|---:|---:|---:|---:|"]
    lines.append(
        f"| {row['policy']} | {row['p50']:.0f} | {row['p95']:.0f} | {row['p99']:.0f} "
        f"| {row['hit']:.3f} | {row['shed']:.0f} | {row['rps']:.0f} |")
    for k, v in sorted((row.get("by_class") or {}).items()):
        lines.append(
            f"| ↳ {k} | {v['p50_ms']:.0f} | {v['p95_ms']:.0f} | | | {v['shed_429']:.0f} | |")
text = "\n".join(lines).strip() + "\n"
print(text)
if md_out:
    with open(md_out, "w") as fh:
        fh.write(text)
