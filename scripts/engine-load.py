#!/usr/bin/env python3
"""Sample each engine's queue over time, to see short-term load imbalance.

A router can split requests 50/50 over a whole run and still overload one
engine for seconds at a time. Average splits hide that; this does not.

  engine-load.py sample --out load.csv http://localhost:8101 http://localhost:8102
      polls vllm:num_requests_running / _waiting every --interval s until
      killed; CSV: t,engine,running,waiting
  engine-load.py summarize load.csv [--from T0 --to T1]
      per-window imbalance: mean |running_a - running_b|, share of samples
      where one engine queues (waiting > 0) while the other has spare
      batch room (running below the busiest engine's running)
  engine-load.py runs load.csv h2h.log
      one summary per bench run; h2h.log lines carry a leading unix
      timestamp ("== cell router rN ... ==" starts a run, the next
      {"result": ...} line ends it)
"""
import argparse
import json
import os
import signal
import csv
import re
import sys
import time
import urllib.request

RUN = re.compile(r'^vllm:num_requests_running(?:\{[^}]*\})? ([0-9.e+]+)', re.M)
WAIT = re.compile(r'^vllm:num_requests_waiting(?:\{[^}]*\})? ([0-9.e+]+)', re.M)


def sample(a):
    # Append (a restarted sampler keeps earlier samples); flush every round
    # so a kill loses nothing.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    new = not os.path.exists(a.out) or os.path.getsize(a.out) == 0
    f = open(a.out, "a", newline="")
    w = csv.writer(f)
    if new:
        w.writerow(["t", "engine", "running", "waiting"])
    while True:
        t = time.time()
        for i, url in enumerate(a.urls):
            try:
                text = urllib.request.urlopen(url + "/metrics", timeout=2).read().decode()
                r, q = RUN.search(text), WAIT.search(text)
                w.writerow([f"{t:.2f}", i, float(r.group(1)) if r else "", float(q.group(1)) if q else ""])
            except OSError:
                w.writerow([f"{t:.2f}", i, "", ""])
        f.flush()
        time.sleep(max(0.0, a.interval - (time.time() - t)))


def load(path, t0, t1):
    by_t = {}
    for row in csv.DictReader(open(path)):
        t = float(row["t"])
        if (t0 and t < t0) or (t1 and t > t1) or row["running"] == "":
            continue
        by_t.setdefault(row["t"], {})[int(row["engine"])] = (float(row["running"]), float(row["waiting"]))
    return [v for _, v in sorted(by_t.items()) if len(v) >= 2]


def summarize_rows(rows):
    """Mean |Δrunning|, share of samples where one engine queues while the
    other runs fewer requests, and mean total load (active samples only)."""
    active = [r for r in rows if sum(x[0] + x[1] for x in r.values()) > 0]
    if not active:
        return None
    diff = sum(abs(r[0][0] - r[1][0]) for r in active) / len(active)
    skew = sum(1 for r in active
               if (r[0][1] > 0 and r[1][0] < r[0][0]) or (r[1][1] > 0 and r[0][0] < r[1][0]))
    total = sum(sum(x[0] + x[1] for x in r.values()) for r in active) / len(active)
    return {"samples": len(active), "mean_abs_running_diff": round(diff, 2),
            "queued_while_other_idle_share": round(skew / len(active), 3),
            "mean_in_flight": round(total, 1)}


HEADER = re.compile(r'^([0-9.]+) == ([a-z-]+/[a-z-]+) (\S+) (r[0-9]+)')
RESULT = re.compile(r'^([0-9.]+) .*\{"result"')


def runs(a):
    start = None
    for line in open(a.log):
        h = HEADER.match(line)
        if h:
            start = (float(h.group(1)), f"{h.group(2)} {h.group(3)} {h.group(4)}")
        elif start and RESULT.match(line):
            t1 = float(RESULT.match(line).group(1))
            print(start[1], json.dumps(summarize_rows(load(a.csv, start[0], t1))))
            start = None


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("sample")
    s.add_argument("--out", required=True)
    s.add_argument("--interval", type=float, default=0.5)
    s.add_argument("urls", nargs="+")
    m = sub.add_parser("summarize")
    m.add_argument("csv")
    m.add_argument("--from", dest="t0", type=float)
    m.add_argument("--to", dest="t1", type=float)
    r = sub.add_parser("runs")
    r.add_argument("csv")
    r.add_argument("log")
    a = ap.parse_args()
    if a.cmd == "runs":
        return runs(a)
    if a.cmd == "sample":
        sample(a)
    else:
        print(summarize_rows(load(a.csv, a.t0, a.t1)))


if __name__ == "__main__":
    main()
