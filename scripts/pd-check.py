#!/usr/bin/env python3
"""P/D check: streamed chats through cam-router (pd_aware), engine counters
before and after. With PD_CONNECTOR=nixl the decode engine should do almost
no prefill (its prefill time per request drops to the transfer), and the
replies must still be real text.

  pd-check.py --router http://R:8000 --engine p=http://P:8000 \
      --engine d=http://D:8000 --model qwen3-8b --out pd-nixl.json
"""
import argparse
import concurrent.futures as cf
import json
import random
import re
import statistics
import time
import urllib.error
import urllib.request

COUNTERS = ("vllm:prompt_tokens_total", "vllm:request_prefill_time_seconds_sum",
            "vllm:request_prefill_time_seconds_count", "vllm:request_success_total")


def scrape(url):
    text = urllib.request.urlopen(url + "/metrics", timeout=30).read().decode()
    out = {}
    for line in text.splitlines():
        m = re.match(r"^([a-zA-Z_:]+)(\{[^}]*\})? (\S+)$", line)
        if m and (m.group(1) in COUNTERS or "nixl" in m.group(1) or "kv_transfer" in m.group(1)):
            out[m.group(1)] = out.get(m.group(1), 0.0) + float(m.group(3))
    return out


def one(router, model, prompt, max_tokens):
    body = json.dumps({"model": model, "max_tokens": max_tokens, "stream": True,
                       "messages": [{"role": "user", "content": prompt}]}).encode()
    req = urllib.request.Request(router + "/v1/chat/completions", data=body,
                                 headers={"content-type": "application/json"})
    t0 = time.monotonic()
    ttft, text = None, []
    try:
        r = urllib.request.urlopen(req, timeout=600)
    except urllib.error.HTTPError as e:
        return e.headers.get("x-cam-router-backend", ""), None, f"HTTP {e.code}: {e.read()[:300]!r}"
    with r:
        backend = r.headers.get("x-cam-router-backend", "")
        for raw in r:
            line = raw.decode().strip()
            if not line.startswith("data:") or line == "data: [DONE]":
                continue
            delta = json.loads(line[5:])["choices"][0].get("delta", {})
            piece = delta.get("content") or delta.get("reasoning_content") or ""
            if piece and ttft is None:
                ttft = (time.monotonic() - t0) * 1000
            text.append(piece)
    return backend, ttft, "".join(text)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--router", required=True)
    ap.add_argument("--engine", action="append", required=True, help="name=url")
    ap.add_argument("--model", default="qwen3-8b")
    ap.add_argument("--n", type=int, default=32)
    ap.add_argument("--conc", type=int, default=4)
    ap.add_argument("--words", type=int, default=250)  # ~15.5 tokens a word: ~3.9k-token prompts
    ap.add_argument("--max-tokens", type=int, default=32)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    engines = dict(e.split("=", 1) for e in a.engine)
    before = {n: scrape(u) for n, u in engines.items()}
    tag = random.randrange(1 << 30)
    prompts = [" ".join(f"pd{tag}r{i}w{k}" for k in range(a.words)) for i in range(a.n)]
    with cf.ThreadPoolExecutor(a.conc) as pool:
        results = list(pool.map(lambda p: one(a.router, a.model, p, a.max_tokens), prompts))
    after = {n: scrape(u) for n, u in engines.items()}
    ttfts = [t for _, t, txt in results if t is not None and txt]
    summary = {
        "n": a.n,
        "ok": len(ttfts),
        "ttft_p50_ms": round(statistics.median(ttfts), 1) if ttfts else None,
        "served_by": {b: sum(1 for x, _, _ in results if x == b) for b in {x for x, _, _ in results}},
        "sample_reply": results[0][2][:120],
        "errors": sorted({txt for _, t, txt in results if t is None})[:5],
        "engine_delta": {n: {k: round(after[n].get(k, 0) - before[n].get(k, 0), 3)
                             for k in sorted(set(after[n]) | set(before[n]))} for n in engines},
    }
    print(json.dumps(summary, indent=1))
    with open(a.out, "w") as f:
        json.dump(summary, f, indent=1)


if __name__ == "__main__":
    main()
