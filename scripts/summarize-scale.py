#!/usr/bin/env python3
"""Summarize scripts/h2h-scale.sh output: per router and window (before the
scale-up, between up and down, after the scale-down): engine hit rate,
median per-second p95, client errors, and hit-rate recovery time after each
event (seconds until the 10 s rolling engine hit rate is back within 5
points of the pre-event window)."""
import csv
import os
import statistics
import sys


def rows(path):
    with open(path) as fh:
        return list(csv.DictReader(fh))


def window(router_dir, lo, hi, eng, ts):
    e = [r for r in eng if lo <= float(r["t"]) < hi]
    h = sum(float(r["hits_delta"]) for r in e)
    q = sum(float(r["queries_delta"]) for r in e)
    b = [r for r in ts if lo <= int(r["sec"]) < hi and int(r["completed"]) > 0]
    p95 = statistics.median(float(r["p95_ms"]) for r in b) if b else float("nan")
    errs = sum(int(r["errors"]) for r in b)
    done = sum(int(r["completed"]) for r in b)
    return (h / q if q else float("nan")), p95, errs, done


def recovery(eng, at, target, horizon):
    pts = [(float(r["t"]), float(r["hits_delta"]), float(r["queries_delta"])) for r in eng]
    for t, _, _ in pts:
        if t < at + 10 or t > horizon:
            continue
        w = [p for p in pts if t - 10 < p[0] <= t]
        q = sum(p[2] for p in w)
        if q and sum(p[1] for p in w) / q >= target - 0.05:
            return f"{t - at:.0f}s"
    return "not recovered"


def main(root):
    print("| router | window | engine hit rate | p95 ms (median/s) | errors | completed | hit-rate recovery |")
    print("|---|---|---:|---:|---:|---:|---|")
    for router in sorted(os.listdir(root)):
        d = os.path.join(root, router)
        if not os.path.isfile(os.path.join(d, "events.txt")):
            continue
        ev = [l.split() for l in open(os.path.join(d, "events.txt")) if l.strip()]
        up, down = float(ev[0][0]), float(ev[1][0])
        eng, ts = rows(os.path.join(d, "engine-ts.csv")), rows(os.path.join(d, "bench-ts.csv"))
        end = max(int(r["sec"]) for r in ts) + 1
        wins = [("before up", 10, up), (f"after up ({ev[0][2]})", up, down),
                (f"after down ({ev[1][2]})", down, end)]
        pre = window(d, 10, up, eng, ts)[0]
        mid = window(d, up, down, eng, ts)[0]
        rec = ["", recovery(eng, up, pre, down), recovery(eng, down, mid, end)]
        for (name, lo, hi), r in zip(wins, rec):
            hr, p95, errs, done = window(d, lo, hi, eng, ts)
            print(f"| {router} | {name} | {hr:.3f} | {p95:.0f} | {errs} | {done} | {r} |")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "bench-results/h2h-scale")
