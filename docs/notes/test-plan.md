# Test plan: what we test, where, and what each test is worth

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

The question behind every test: **is cam-router a better router than llm-d on
the things operators care about?** Those are cache-hit rate, scaling up and
down, running it day to day, and deploying it. Each scenario below says
what it proves and what decision or claim it unlocks. Tests are ordered by
cost: free on kind, then cheap on this Mac, then one paid GPU session.

## Tier 1: kind + simulator engines (free, done)

The simulator (`llm-d-inference-sim`) implements vLLM's API, metrics, prefix
cache and KV events, with modelled latency. Good for router behaviour; it
cannot prove real latency or real tokenizer effects.

| # | Scenario | Measures | Value | Result (cam-router vs llm-d) |
|---|---|---|---|---|
| K1 | Cache pressure: multi-turn chat, sized to the cache | engine-side hit rate, p50/p95, req/s | the core claim: better routing = more cache hits = faster | **0.929 vs 0.879**, p95 -42 %, +42 % req/s |
| K2 | Cache pressure: 60 shared system prompts | same | shows where routing does *not* matter | tie (0.92 vs 0.90) |
| K3 | Normal and overload cells | latency, sheds | no regression on everyday traffic | ahead or tied in every cell |
| K4 | Scale 4 -> 6 -> 3 engines mid-run | hit-rate dip, recovery time, lost requests | "easy to scale" with numbers | recovers in 11 s; llm-d stays 9 points lower; 0 lost each (after a fix) |
| K5 | Deploy from an empty namespace | seconds to first answer, objects, containers | "easy to deploy" with numbers | 1.9 s vs 3.0 s; 1 container vs 2 |
| K6 | Rolling restart under traffic; config typo | failed requests; is the typo caught safely? | "easy to manage" with numbers | 0 / 230 vs 56 / 158 failed; typo caught with no outage vs outage |
| K7 | Router overhead (zero-latency engines) | added latency, CPU, throughput | cost of the router itself | +0.8 ms vs +3.3 ms; 5.6x less CPU |
| K8 | Two cam-router replicas with Redis | shared sessions, batches, prefixes | runs highly available | all checks pass |

These tests also found and fixed real cam-router bugs before any user hit
them; `docs/notes/benchmark-log.md` lists them.

## Tier 2: this Mac with real vLLM, small model (cheap, done 2026-12-02)

Result: M1, M2, M3 and M5 pass; M4 shows cam-router ahead on real engines
(multiturn 0.764 vs 0.557 hit rate). Details: `docs/notes/benchmark-log.md`, "Real vLLM on
a Mac". Engine: vllm-metal 0.34.0 (Mac GPU), CPU build as a fallback.

M4 Pro, 48 GB. The kind cluster runs in colima, a Linux VM with no access
to the Mac GPU, so the engine runs **natively on macOS**. Two options, to
be checked before relying on either: vLLM's CPU backend (documented for
Apple silicon) or the community Metal plugin for vLLM. The model is small
(Qwen3-0.6B or 1.7B). kind Pods reach the Mac at colima's host address, so
`h2h.sh FLEET=external` can point at these engines unchanged. Absolute
latency here is meaningless; correctness and direction are what count.

| # | Scenario | Measures | Value |
|---|---|---|---|
| M1 | Real vLLM `/metrics` against cam-router's parser | metric names, `cache_config_info` | removes the most likely way the paid run wastes time |
| M2 | **Real vLLM KV events (ZMQ) into cam-router** | events decoded per type, prefix index matches the engine | closes the biggest gap the GPU run does not cover; real vLLM bytes instead of captured samples |
| M3 | Real tokenizer: cam-router's prefix blocks vs vLLM's | hit predicted by cam-router vs hit reported by vLLM | checks that cam-router's hit prediction is right with a real tokenizer |
| M4 | Mini head-to-head: 2 engines, sized pressure cell | engine hit rate, cam-router vs llm-d | does the hit-rate lead appear with real prefix caching? (direction only) |
| M5 | `size-pressure.py` and the calibration path against real vLLM | sizing output, `/reset_prefix_cache`, `usage` fields | the GPU script's real-API code paths, tested for free |

Cost: an install (a Python environment with vLLM, a few GB) plus a few
hours of my time; no rental. If neither backend runs on this Mac, M1, M2
and M5 still work on a small cloud CPU or GPU box.

## Tier 3: one rented GPU VM (paid, one session, <= 2 h, $50 cap)

4 GPUs with >= 24 GB each, any interconnect (no NVLink needed), Qwen3-8B.
Prerequisites: Tier 2 passes and the local rehearsal passes (it did, 6.8
min).

| # | Scenario | Measures | Value |
|---|---|---|---|
| G1 | Calibration: cache hit vs cold miss | real TTFT and TPOT | turns "hit-rate points" into milliseconds and GPU time saved; replaces the simulator's guessed latencies |
| G2 | **Cache pressure, sized to the real KV cache** | engine hit rate, p50/p95, req/s, 3 repeats | **the headline claim, on real hardware** |
| G3 | Normal and overload cells | latency under real continuous batching | no regression on real engines |
| G4 | `qfloor` sweep 8/4/2/1 | queue-scorer setting at real batch sizes | confirms or fixes a default chosen on simulators |

Not repeated on GPUs: K4-K8. They test the router, not the engine, so the
simulator answers them.

## Later, only if wanted (separate rentals)

| Scenario | Why it is deferred |
|---|---|
| Tensor parallelism + NCCL (NVLink 4-GPU VM) | pricier machine; does not change the router comparison |
| Trainium (AWS trn1, vLLM Neuron backend) | needs the Neuron SDK and model compile; prefix-caching and metrics support to be checked first; no NCCL there |
| Prefill/decode disaggregation with NIXL | needs a prefill/decode engine pair; its own experiment |
| Multi-node | a cluster-sized spend |

## What we can claim after each tier

- **After Tier 1 (now):** on simulated engines, cam-router gets more cache hits
  on chat workloads, recovers faster after scale-down, restarts without
  dropping requests, catches config errors without an outage, deploys as
  one container, and adds a quarter of llm-d's latency overhead.
- **After Tier 2:** cam-router works with real vLLM end to end: real metrics,
  real KV events, a real tokenizer. The hit-rate lead shows with real prefix
  caching on a small model.
- **After Tier 3:** the hit-rate lead and its latency value, measured on
  real GPUs with a production-size model.
