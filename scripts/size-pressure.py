#!/usr/bin/env python3
"""Size the h2h pressure cells to the engines' real KV cache.

The pressure workloads only separate routers when the prefix working set
is larger than ONE engine's cache but fits the FLEET's. Engine cache size
differs wildly (simulator: 8k tokens; Qwen3-8B on a 24 GB GPU: ~35k; on an
80 GB GPU: ~350k), so measure instead of guessing:

  cache tokens per engine = num_gpu_blocks x block_size (vllm:cache_config_info)
  tokens per prompt        = usage.prompt_tokens of one probe request
                             (the engine's own tokenizer)

and print bench args for PRESSURE_ARGS:
  --prefixes P  so P x prefix_tokens   = FRAC x fleet cache
  --sessions S  so S x full-chat tokens = FRAC x fleet cache

Prompt text mirrors src/bin/bench.rs (many_prefix_prompt, multiturn_prompt).

  size-pressure.py --engines 4 --url http://ENGINE:8000           (direct)
  size-pressure.py --engines 4 --kube-pod sim-xyz --namespace h2h (pod proxy)
"""
import argparse
import os
import json
import math
import re
import subprocess
import sys
import urllib.error
import urllib.request

PREFIX_WORDS = 400
TURNS = 8


def many_prefix_prompt(prefix, i=0):
    system = " ".join(f"p{prefix}w{w}" for w in range(PREFIX_WORDS))
    return f"{system}\nquestion request {i} for prefix {prefix} give a short answer"


def multiturn_prompt(session, turn):
    system = " ".join(f"s{session}w{w}" for w in range(150))
    turns = " ".join(f"s{session}t{t}w{w}" for t in range(turn + 1) for w in range(60))
    return f"{system}\n{turns}"


class Engine:
    def __init__(self, args):
        self.a = args

    def _kube(self, verb, path, body=None):
        base = f"/api/v1/namespaces/{self.a.namespace}/pods/{self.a.kube_pod}:8000/proxy{path}"
        cmd = ["kubectl", "--context", self.a.context, verb, "--raw", base]
        if body is not None:
            cmd += ["-f", "-"]
        return subprocess.check_output(cmd, input=body, text=True)

    def get(self, path):
        if self.a.kube_pod:
            return self._kube("get", path)
        return urllib.request.urlopen(self.a.url + path, timeout=60).read().decode()

    def post(self, path, payload):
        body = json.dumps(payload)
        if self.a.kube_pod:
            return json.loads(self._kube("create", path, body))
        req = urllib.request.Request(self.a.url + path, data=body.encode(),
                                     headers={"content-type": "application/json"})
        try:
            return json.loads(urllib.request.urlopen(req, timeout=120).read())
        except urllib.error.HTTPError as e:
            sys.exit(f"engine rejected probe: HTTP {e.code}: {e.read()[:500]!r}")


def max_model_len(eng, model):
    """max_model_len from /v1/models (vLLM), or None if not reported."""
    try:
        for m in json.loads(eng.get("/v1/models")).get("data", []):
            if m.get("id") == model and m.get("max_model_len"):
                return int(m["max_model_len"])
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError):
        pass
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engines", type=int, required=True)
    ap.add_argument("--url")
    ap.add_argument("--kube-pod")
    ap.add_argument("--namespace", default="h2h")
    ap.add_argument("--context", default="kind-" + os.environ.get("KIND_CLUSTER", "camrouter"))
    ap.add_argument("--model", default="sim-model")
    ap.add_argument("--frac", type=float, default=0.75,
                    help="working set as a fraction of the fleet cache")
    ap.add_argument("--zipf", type=float, default=0.5)
    ap.add_argument("--max-tokens", type=int, default=64,
                    help="bench --max-tokens; prompt + this must fit max_model_len")
    a = ap.parse_args()
    if not (a.url or a.kube_pod):
        sys.exit("need --url or --kube-pod")
    eng = Engine(a)

    m = re.search(r'vllm:cache_config_info\{([^}]*)\}', eng.get("/metrics"))
    if not m:
        sys.exit("vllm:cache_config_info not found")
    labels = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
    cache = int(labels["num_gpu_blocks"]) * int(labels["block_size"])

    def tokens(prompt):
        r = eng.post("/v1/chat/completions", {
            "model": a.model, "max_tokens": 1,
            "messages": [{"role": "user", "content": prompt}]})
        return int(r["usage"]["prompt_tokens"])

    prefix_tokens = tokens(many_prefix_prompt(0))
    chat_tokens = tokens(multiturn_prompt(0, TURNS - 1))
    target = a.frac * cache * a.engines
    prefixes = max(a.engines + 1, math.ceil(target / prefix_tokens))
    sessions = max(a.engines + 1, math.ceil(target / chat_tokens))
    # Higher ids spell longer words (s67t7w12 vs s0t7w12): the last session
    # and prefix are the longest prompts. Every one must fit the engine's
    # context, or the engine answers 400 and the cell silently loses requests.
    longest_chat = tokens(multiturn_prompt(sessions - 1, TURNS - 1))
    longest_prefix = tokens(many_prefix_prompt(prefixes - 1))
    max_len = max_model_len(eng, a.model)
    need = max(longest_chat, longest_prefix) + a.max_tokens
    if max_len and need > max_len:
        sys.exit(f"longest prompt {max(longest_chat, longest_prefix)} + max_tokens "
                 f"{a.max_tokens} = {need} exceeds the engine's max_model_len {max_len}; "
                 "raise --max-model-len")
    info = {"cache_tokens_per_engine": cache, "engines": a.engines,
            "prefix_prompt_tokens": prefix_tokens, "chat_tokens_at_last_turn": chat_tokens,
            "longest_chat_tokens": longest_chat, "longest_prefix_tokens": longest_prefix,
            "max_model_len": max_len, "target_tokens": int(target), "prefixes": prefixes, "sessions": sessions,
            "zipf": a.zipf}
    print(json.dumps(info), file=sys.stderr)
    print(f"--prefixes {prefixes} --sessions {sessions} --zipf {a.zipf}")


if __name__ == "__main__":
    main()
