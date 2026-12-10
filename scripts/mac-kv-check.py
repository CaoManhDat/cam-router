#!/usr/bin/env python3
"""M3: does a real vLLM KV event steer cam-router's routing?

For each trial: warm a brand-new prefix DIRECTLY on one engine (bypassing
the router, so cam-router can only learn about it from that engine's
BlockStored event), wait for the event, then send the same prefix through
cam-router. Pass = cam-router picks the warmed engine with a prefix match (its
`x-cam-router-prefix-ratio` > 0). The warmed engine is random, not alternating:
cam-router's least-recently-picked tie-break alternates too, so an alternating
check passed 6/6 with no match at all. Chance level is 1/len(engines).

  mac-kv-check.py --router http://localhost:18000 \
      --engine sim-0=http://localhost:8101 --engine sim-1=http://localhost:8102
"""
import argparse
import json
import random
import re
import time
import urllib.request


def post(url, prompt, model):
    body = json.dumps({"model": model, "max_tokens": 2,
                       "messages": [{"role": "user", "content": prompt}]}).encode()
    req = urllib.request.Request(url + "/v1/chat/completions", data=body,
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=300) as r:
        r.read()
        return r.headers.get("x-cam-router-backend", ""), float(r.headers.get("x-cam-router-prefix-ratio") or 0)


def hits(url):
    text = urllib.request.urlopen(url + "/metrics", timeout=30).read().decode()
    return sum(float(m) for m in re.findall(r"^vllm:prefix_cache_hits_total\{[^}]*\} (\S+)", text, re.M))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--router", required=True)
    ap.add_argument("--engine", action="append", required=True, help="name=url")
    ap.add_argument("--model", default="qwen3")
    ap.add_argument("--trials", type=int, default=6)
    ap.add_argument("--words", type=int, default=300)
    ap.add_argument("--wait", type=float, default=1.5)
    a = ap.parse_args()
    engines = [e.split("=", 1) for e in a.engine]
    tag = random.randrange(1 << 30)
    ok = 0
    for t in range(a.trials):
        name, url = random.choice(engines)
        prefix = " ".join(f"kv{tag}t{t}w{k}" for k in range(a.words))
        post(url, prefix + " first", a.model)          # warm directly on `name`
        time.sleep(a.wait)                               # BlockStored -> cam-router
        before = hits(url)
        picked, ratio = post(a.router, prefix + " second", a.model)
        gained = hits(url) - before
        good = picked == name and ratio > 0
        ok += good
        print(f"trial {t}: warmed {name}, cam-router picked {picked or '?'}, "
              f"prefix ratio {ratio:.2f}, hit tokens on {name}: {gained:.0f} -> {'PASS' if good else 'miss'}")
    print(f"result: {ok}/{a.trials} routed to the engine that holds the prefix "
          f"(chance {1 / len(engines):.0%})")


if __name__ == "__main__":
    main()
