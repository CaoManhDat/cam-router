#!/usr/bin/env python3
"""Per-run routing post-mortem from bench --trace CSVs.

For each trace: request split per backend, how many prefixes were served by
both backends, total owner switches (consecutive requests of one prefix on
different backends), and the request-weighted share of hot prefixes on each
backend (to tell a pile-up from flapping).
"""
import csv
import sys
from collections import Counter, defaultdict

for path in sys.argv[1:]:
    rows = sorted(csv.DictReader(open(path)), key=lambda r: float(r["start_ms"]))
    by_prefix = defaultdict(list)
    for r in rows:
        by_prefix[r["prefix"]].append(r["backend"])
    split = Counter(r["backend"] for r in rows)
    switches = sum(sum(1 for a, b in zip(s, s[1:]) if a != b) for s in by_prefix.values())
    shared = sum(1 for s in by_prefix.values() if len(set(s)) > 1)
    # Majority owner per prefix, weighted by that prefix's request count.
    owner_load = Counter()
    for s in by_prefix.values():
        owner_load[Counter(s).most_common(1)[0][0]] += len(s)
    zero = sum(1 for r in rows if r["prefix_ratio"] in ("0.00", ""))
    print(path.split("/")[-1],
          f"n={len(rows)} split={dict(split)} prefixes={len(by_prefix)}",
          f"shared={shared} switches={switches} owner_load={dict(owner_load)}",
          f"cold_routes={zero}")
