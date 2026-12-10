# Results

What the benchmarks showed, in short. The full lab notebook, with every
run, setup detail and dead end, is [`notes/benchmark-log.md`](notes/benchmark-log.md).

Raw data: the `bench-results/` and `gpu-results/` paths named in these
docs are in [`bench-data.tar.gz`](https://github.com/CaoManhDat/cam-router/releases/tag/bench-data);
extract it at the repo root.

## What was compared

cam-router, [llm-d](https://github.com/llm-d/llm-d)'s endpoint picker and
[vllm-project/router](https://github.com/vllm-project/router), each in
front of the same engines, driven by the same client and workloads. Only
the router changed between runs.

| Environment | Engines | Runs |
|---|---|---|
| kind (one laptop) | 4 x `llm-d-inference-sim` | 3 repeats per cell |
| Mac, Apple Silicon | 2 x vllm-metal, Qwen3-0.6B, ~9k cached tokens each | 3-8 runs per cell |
| 2 x A6000 (rented, one session) | 2 x vLLM 0.34, Qwen3-8B | 1 run per cell |

vllm-project/router ran with `cache_aware` and `--balance-abs-threshold=2`.
Its default setting was 3-4x slower on these workloads.

## Hit rate and throughput

When every engine has room for the working set, all three routers tie:

| Kind, normal cells (p50 / p95 ms, req/s) | cam-router | llm-d | vllm-router |
|---|---|---|---|
| mixed | 64 / 96, 222 | 83 / 145, 180 | 62 / 90, 233 |
| skewed | 64 / 96, 224 | 71 / 121, 206 | 64 / 93, 228 |
| overload, after a fix to the queue scorer | p95 297, 246 | p95 313, 241 | p95 296, 247 |

Differences appear only when the working set fits the fleet but not one
engine, so where requests go decides the cache hit rate:

| Cache pressure (engine-reported hit, req/s) | cam-router | llm-d | vllm-router |
|---|---|---|---|
| kind, many-prefix | 0.899, 129 | 0.903, 135 | 0.774, 97 |
| kind, multi-turn | 0.590, 62 | 0.528, 51 | 0.346, 43 |
| 2 x A6000, many-prefix (1 run) | 0.889, 6.13 | 0.878, 6.07 | 0.580, 4.64 |
| 2 x A6000, multi-turn (1 run) | 0.888, 5.43 | 0.887, 5.50 | 0.470, 3.99 |
| Mac, many-prefix | 0.365, 2.49 | — | 0.370, 2.47 |
| Mac, multi-turn that fits the caches | 0.916, 7.39 | — | 0.916, 7.40 |

On real engines, cam-router and llm-d tie. vllm-router's hit rate falls
behind on kind and on the GPU run, but ties on the Mac. The GPU numbers
are one run each.

## Operations

| | cam-router | llm-d (standalone chart) |
|---|---|---|
| Containers / image size | 1 / 103 MB | 2 / 232 MB |
| Router-added p50 on a zero-latency backend | +0.80 ms | +3.34 ms |
| Router CPU per 1k requests | 55 ms | 309 ms |
| Failed requests during a rolling restart | 0 | 56 of 158 |

All on one laptop with client and routers sharing 8 vCPUs, so the ratios
mean more than the absolute numbers. llm-d's full gateway mode was not
deployed.

## What it means

- Routers tie whenever the cache is not under pressure. A routing policy
  matters only when it decides which engine's cache a request reuses.
- The one difference worth noting, hit rate under cache pressure against
  vllm-router, rests on one GPU run and was not seen on the Mac.
- Simulators and small engines found real bugs (see the log), but they
  cannot stand in for production traffic.

Why the cache-pressure rows differ: [`findings.md`](findings.md).

## Limits of this evidence

Small models, small caches, synthetic workloads, one machine per
environment, and one GPU session. Every claim above is about these
setups, not about production fleets.
