#!/usr/bin/env python3
"""Summarize scripts/bench-overhead.sh output (stdlib only).

    python3 scripts/summarize-overhead.py

Reads bench-results/overhead, prints a markdown table: median-of-3 p50/p99
latency and throughput per label, router-added latency (via-router minus
direct), and router CPU-ms per 1000 requests.
"""
import glob
import json
import os
import statistics as st
import sys

ROOT = "bench-results/overhead"
LABELS = ["direct", "round_robin", "pipeline"]
FIELDS = ["p50_ms", "p99_ms", "throughput_rps"]


def parse_ps_time(s):
    """Parse ps -o time= format [[dd-]hh:]mm:ss.ss into seconds."""
    s = s.strip()
    days = 0
    if "-" in s:
        d, s = s.split("-", 1)
        days = int(d)
    parts = s.split(":")
    if len(parts) == 2:
        hours, minutes, seconds = 0, parts[0], parts[1]
    elif len(parts) == 3:
        hours, minutes, seconds = parts
    else:
        raise ValueError(f"bad ps time: {s!r}")
    return days * 86400 + int(hours) * 3600 + int(minutes) * 60 + float(seconds)


def cpu_ms_per_1k(policy, requests):
    path = os.path.join(ROOT, f"cpu_{policy}.txt")
    if not os.path.exists(path):
        return None
    vals = {}
    with open(path) as fh:
        for line in fh:
            if "=" in line:
                k, v = line.strip().split("=", 1)
                vals[k] = v
    if "before" not in vals or "after" not in vals:
        return None
    delta_s = parse_ps_time(vals["after"]) - parse_ps_time(vals["before"])
    if requests <= 0:
        return None
    return delta_s * 1000.0 / requests * 1000.0


rows = {}
for label in LABELS:
    files = sorted(glob.glob(os.path.join(ROOT, f"{label}__r*.json")))
    if not files:
        continue
    runs = []
    for f in files:
        with open(f) as fh:
            runs.append(json.load(fh))
    rows[label] = {
        name: st.median([float(r.get(name, 0) or 0) for r in runs])
        for name in FIELDS
    }
    rows[label]["repeats"] = len(runs)
    rows[label]["requests"] = sum(int(r.get("n", 0)) for r in runs)

if not rows:
    sys.exit(f"no results under {ROOT}")


def fmt(v):
    return f"{v:.2f}" if v is not None else "—"


base = rows.get("direct")
print("| label | p50_ms | p99_ms | throughput_rps | cpu_ms_per_1k_req |")
print("|---|---:|---:|---:|---:|")

for label in LABELS:
    if label not in rows:
        continue
    r = rows[label]
    cpu = cpu_ms_per_1k(label, r["requests"]) if label != "direct" else None
    print(
        f"| {label} | {fmt(r['p50_ms'])} | {fmt(r['p99_ms'])} | "
        f"{fmt(r['throughput_rps'])} | {fmt(cpu)} |"
    )

for label in LABELS:
    if label == "direct" or label not in rows or base is None:
        continue
    r = rows[label]
    print(
        f"| router-added ({label}) | "
        f"{r['p50_ms'] - base['p50_ms']:+.2f} | "
        f"{r['p99_ms'] - base['p99_ms']:+.2f} | — | — |"
    )
