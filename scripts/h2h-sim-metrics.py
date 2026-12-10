#!/usr/bin/env python3
"""Snapshot llm-d simulator prefix-cache counters and annotate a bench result.

Only the Kubernetes API pod proxy is used; the distroless simulator image needs
no curl/wget sidecar and no extra local ports. All kubectl calls are pinned to
kind-camrouter.
"""
import argparse
import json
import math
import os
import subprocess
import sys

CONTEXT = "kind-" + __import__("os").environ.get("KIND_CLUSTER", "camrouter")
NAMESPACE = "h2h"
HITS = "vllm:prefix_cache_hits_total"
QUERIES = "vllm:prefix_cache_queries_total"
FLEET_SIZE = int(os.environ.get("FLEET_SIZE", "4"))
MODEL_NAME = os.environ.get("MODEL_NAME", "sim-model")


def kubectl(*args):
    return subprocess.check_output(
        ["kubectl", "--context", CONTEXT, "--request-timeout=20s", *args],
        text=True,
        stderr=subprocess.PIPE,
    )


def metric_total(text, name):
    total = 0.0
    for line in text.splitlines():
        if line.startswith("#") or not line.startswith(name):
            continue
        sample = line[len(name):]
        if sample and not (sample[0].isspace() or sample[0] == "{"):
            continue
        try:
            value = float(line.rsplit(None, 1)[1])
        except (IndexError, ValueError):
            continue
        if math.isfinite(value):
            total += value
    return total


def snapshot(output):
    pods = json.loads(kubectl("get", "pods", "-n", NAMESPACE, "-l", "app=sim", "-o", "json"))
    result = {"pods": {}, "hits": 0.0, "queries": 0.0}
    for pod in sorted(pods["items"], key=lambda p: p["metadata"]["name"]):
        name = pod["metadata"]["name"]
        conditions = pod.get("status", {}).get("conditions", [])
        ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions)
        # Right after a rollout an old Pod can still say Running+Ready while
        # it shuts down; its metrics read then fails and aborts the run.
        terminating = pod.get("metadata", {}).get("deletionTimestamp")
        if pod.get("status", {}).get("phase") != "Running" or not ready or terminating:
            continue
        text = kubectl("get", "--raw", f"/api/v1/namespaces/{NAMESPACE}/pods/{name}:8000/proxy/metrics")
        hits = metric_total(text, HITS)
        queries = metric_total(text, QUERIES)
        result["pods"][name] = {"hits": hits, "queries": queries}
        result["hits"] += hits
        result["queries"] += queries
    if len(result["pods"]) != FLEET_SIZE:
        raise RuntimeError(
            f"expected {FLEET_SIZE} Ready sim pods, found {len(result['pods'])}"
        )
    with open(output, "w") as fh:
        json.dump(result, fh, indent=2)
        fh.write("\n")


def ready_pod_counters():
    pods = json.loads(kubectl("get", "pods", "-n", NAMESPACE, "-l", "app=sim", "-o", "json"))
    out = {}
    for pod in pods["items"]:
        name = pod["metadata"]["name"]
        conds = pod.get("status", {}).get("conditions", [])
        if pod.get("metadata", {}).get("deletionTimestamp"):
            continue
        if not any(c.get("type") == "Ready" and c.get("status") == "True" for c in conds):
            continue
        try:
            text = kubectl("get", "--raw", f"/api/v1/namespaces/{NAMESPACE}/pods/{name}:8000/proxy/metrics")
        except subprocess.CalledProcessError:
            continue
        out[name] = (metric_total(text, HITS), metric_total(text, QUERIES))
    return out


def sample(args):
    """Poll the live fleet until SIGTERM; one CSV row per interval.

    Pods come and go during scale tests: a pod first seen after the sampler
    started counts from zero (its counters start with the process), a pod
    present at start counts from its first sample, a vanished pod stops
    contributing."""
    import signal
    import time
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    t0 = time.time()
    last = ready_pod_counters()
    with open(args.output, "w") as fh:
        fh.write("t,pods,hits_delta,queries_delta,hit_rate\n")
        while not stop:
            time.sleep(args.interval)
            cur = ready_pod_counters()
            dh = dq = 0.0
            for name, (h, q) in cur.items():
                h0, q0 = last.get(name, (0.0, 0.0))
                dh += max(0.0, h - h0)
                dq += max(0.0, q - q0)
            last = cur
            rate = dh / dq if dq > 0 else ""
            fh.write(f"{time.time() - t0:.1f},{len(cur)},{dh:.0f},{dq:.0f},{rate if rate == '' else round(rate, 4)}\n")
            fh.flush()


def read_json(path):
    with open(path) as fh:
        return json.load(fh)


def merge(args):
    result = read_json(args.result)
    before = read_json(args.before)
    after = read_json(args.after)
    hits = max(0.0, after["hits"] - before["hits"])
    queries = max(0.0, after["queries"] - before["queries"])
    rate = hits / queries if queries > 0 else 0.0
    per_pod = {}
    for name, end in after["pods"].items():
        start = before["pods"].get(name, {"hits": 0.0, "queries": 0.0})
        per_pod[name] = {
            "hits_delta": max(0.0, end["hits"] - start["hits"]),
            "queries_delta": max(0.0, end["queries"] - start["queries"]),
        }

    # Keep the bench's header-derived value, but feed the summarizer the real
    # simulator token-counter ratio because sim responses have no x-mock-hit.
    result["header_mock_hit_rate"] = result.get("mock_hit_rate", 0.0)
    result["mock_hit_rate"] = rate
    result["hit_rate_source"] = "sim prefix-cache token-counter deltas (hits / queries)"
    result["sim_prefix_cache"] = {
        "available": queries > 0,
        "hit_rate": rate,
        "hits_delta": hits,
        "queries_delta": queries,
        "before": {"hits": before["hits"], "queries": before["queries"]},
        "after": {"hits": after["hits"], "queries": after["queries"]},
        "per_pod": per_pod,
    }
    result.update({
        "router": args.router,
        "phase": args.phase,
        "repeat": args.repeat,
        "model": MODEL_NAME,
        "max_tokens": args.max_tokens,
    })
    with open(args.result, "w") as fh:
        json.dump(result, fh, indent=2)
        fh.write("\n")
    print(json.dumps({
        "result": args.result,
        "ok_2xx": result.get("ok_2xx"),
        "n": result.get("n"),
        "p50_ms": round(result.get("p50_ms", 0.0), 2),
        "p95_ms": round(result.get("p95_ms", 0.0), 2),
        "throughput_rps": round(result.get("throughput_rps", 0.0), 2),
        "sim_token_hit_rate": round(rate, 4),
    }))
    if not result.get("ok_2xx"):
        raise RuntimeError("run produced no 2xx responses")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    snap = sub.add_parser("snapshot")
    snap.add_argument("--output", required=True)
    smp = sub.add_parser("sample")
    smp.add_argument("--output", required=True)
    smp.add_argument("--interval", type=float, default=2.0)
    mer = sub.add_parser("merge")
    mer.add_argument("--result", required=True)
    mer.add_argument("--before", required=True)
    mer.add_argument("--after", required=True)
    mer.add_argument("--router", required=True)
    mer.add_argument("--phase", required=True)
    mer.add_argument("--repeat", type=int, required=True)
    mer.add_argument("--max-tokens", type=int, required=True)
    args = parser.parse_args()
    if args.command == "snapshot":
        snapshot(args.output)
    elif args.command == "sample":
        sample(args)
    else:
        merge(args)


if __name__ == "__main__":
    try:
        main()
    except (subprocess.CalledProcessError, RuntimeError) as exc:
        print(f"h2h metrics: {exc}", file=sys.stderr)
        sys.exit(1)
