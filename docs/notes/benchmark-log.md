# Head-to-head: cam-router vs llm-d (kind, simulator)

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).
>
> Raw data: the `bench-results/` and `gpu-results/` paths named in these
> docs are in [`bench-data.tar.gz`](https://github.com/CaoManhDat/cam-router/releases/tag/bench-data);
> extract it at the repo root.

Same backend fleet, same client, same workloads; only the router changes.
Raw per-run JSON, sim metric snapshots and the summary live in
`bench-results/h2h/`. Reproduce with `REPEATS=3 ./scripts/h2h.sh`.

## Setup

| | |
|---|---|
| Cluster | kind (k8s v1.37), one node, in a colima VM (8 vCPU, 16 GiB, Apple Silicon) |
| Backends | 4 × `ghcr.io/llm-d/llm-d-inference-sim:v1.2.0`, model `sim-model`, `--max-num-seqs=4 --block-size=8 --kv-cache-size=1024 --prefill-overhead=40ms --prefill-time-per-token=1ms --inter-token-latency=5ms` |
| llm-d | `llm-d-router-standalone` chart v1.0.0: EPP `llm-d-router-endpoint-picker:v1.0.0` + Envoy `distroless-v1.33.2` sidecar, default profile (queue 2, kv-cache-utilization 2, prefix-cache 3), Pod discovery by label, no Gateway/CRD |
| cam-router | `POLICY=pipeline` (defaults then: prefix 3, queue 2, kv 2 — the same weights; kv is 0 since 2026-12-02, see Real GPUs), k8s Pod discovery, `TELEMETRY_INTERVAL=1`, `max_inflight 100`, no CPU limit |
| Client | `bench` in a Pod inside the cluster (`h2h-bench`); hits each router's Service directly. Streaming, `max_tokens=8` |
| Reset | Before every run, sim Deployment rollout-restarted (cold KV caches) and the router's view re-synced |
| Repeats | 3 per cell (repeat → cell → cam-router then llm-d); tables show the median across repeats of per-run p50/p95/p99/req/s |

Cells (`workload:requests:concurrency`): normal = `skewed:256:16`,
`partial:192:12`, `mixed:256:16`; overload = `skewed:384:64` (16 concurrent
per pod against 4 batch slots). Cache hit is the sims' own prefix-cache
token counters (hits/queries delta), not anything a router reports.

## Results (cam-router git `799e4d0`)

| Cell | cam-router p50 / p95 / p99 ms | llm-d p50 / p95 / p99 ms | req/s ben / d | cache hit ben / d |
|---|---|---|---|---|
| normal / mixed | **66 / 100 / 108** | 83 / 162 / 182 | **221** / 176 | 0.352 / 0.352 |
| normal / skewed | **66 / 100 / 111** | 73 / 116 / 144 | **220** / 204 | 0.562 / 0.562 |
| normal / partial | **58 / 90 / 134** | 77 / 133 / 165 | **175** / 141 | 0.911 / 0.916 |
| overload / skewed | 247 / **290 / 306** | 244 / 320 / 374 | **249** / 238 | 0.565 / 0.565 |

No 429s and no errors in any run. Per-repeat ranges are in
`bench-results/h2h/summary.json`; in every normal cell cam-router's worst
repeat p50 beats llm-d's best (e.g. partial 58–62 ms vs 64–85 ms).

### Where cam-router wins

- **All three normal cells**: −10% to −25% p50, −14% to −38% p95, +8% to +26%
  throughput. Traffic splits close to evenly across the four pods in every
  repeat; llm-d left one pod idle in two of three `partial` repeats
  (per-pod queries `[0, 4128, 5676, 6708]`).
- **Overload tail**: −9% p95, −18% p99, +5% throughput.

### Where cam-router does not win (stated plainly)

- **Overload p50**: 247 vs 244 ms. A tie within run-to-run noise
  (cam-router 246–247, llm-d 240–246), but not a win.
- **Overload tail is not stable across runs.** Re-runs on 2026-12-03 (same
  defaults, two builds) gave cam-router overload p95 of either ~290 or ~380 ms,
  against llm-d at 317-347. Slow runs split 104/96/96/88 across pods, fast
  runs 96/96/96/96, with the same 0.565 hit rate in both. Under overload the
  queue term (`qscale` 1, so floored at the mean load of ~16) penalises a
  4-request lead too little to beat the hot prefix's pull, so timing decides
  the split. A lower `qscale` would even it out on the sim, but `qscale=1`
  was chosen on real vLLM, where a small fixed floor broke cache affinity
  over noise (see `src/policy/pipeline.rs`). Only a GPU overload run can
  settle it (`bench-results/h2h-dec03`).
  After the tie-break race fix (`ed5ea0c`, see the Metal policy sweep
  below), 3 kind reruns split 95-97 per pod every time (no more 104/88),
  but p95 still ranged 287-370 ms, so the split was only part of it.
- **partial cache hit**: 0.911 vs 0.916. cam-router spreads the four prompt
  groups more evenly, giving up a sliver of prefix reuse for less queueing.
- These are simulator numbers on one node. They say cam-router's routing
  decisions and request path are at least as good as llm-d's on this setup,
  not that it is faster on GPUs (P3).

## Router overhead (same cluster, zero-latency backend)

`scripts/h2h-overhead.sh`: the four sims switched to zero prefill/decode
time, `bench` in-cluster, 5000 non-stream requests at concurrency 64, 3
repeats per label (medians). `direct` hits the sim Service with no router.
CPU is container CPU from `crictl stats` across each label's runs (llm-d =
EPP + Envoy), so it includes background work such as metrics polling.
Raw data: `bench-results/h2h-overhead/`.

| path | p50 ms | p99 ms | req/s | router CPU ms / 1k req | idle CPU ms/s |
|---|---:|---:|---:|---:|---:|
| direct | 0.30 | 11.46 | 64,656 | — | — |
| cam-router | 1.11 | 11.77 | 43,003 | **55** | **1.7** |
| llm-d (EPP + Envoy) | 3.64 | 12.62 | 14,587 | 309 | 59.7 |
| added by cam-router | **+0.80** | **+0.31** | | | |
| added by llm-d | +3.34 | +1.15 | | | |

cam-router adds ~4x less p50 latency, sustains ~3x the throughput and uses ~5.6x
less CPU per request; idle, llm-d's EPP spends ~60 ms CPU/s polling pod
metrics every 50 ms. Same caveat as above: one node, client and routers
share 8 vCPUs, so absolute numbers are laptop numbers; the ratios are the
claim. An earlier pass taken while another job loaded the machine gave the
same ordering with worse absolutes (+1.39 vs +5.15 ms p50).

## Deployment size

Counted from the manifests used here (`k8s/h2h/cam-router.yaml` vs the
rendered `llm-d-router-standalone` chart `k8s/h2h/llmd.yaml`):

| | k8s objects | YAML lines | containers | image size (arm64, uncompressed) |
|---|---:|---:|---:|---:|
| cam-router | 6 | 114 | 1 | 103 MB (distroless, no shell) |
| llm-d standalone | 7 | 397 | 2 (EPP + Envoy) | 232 MB (100 + 132) |

The cam-router image was 199 MB on debian-slim. reqwest now uses rustls
instead of OpenSSL, so the runtime image is `distroless/cc` with only the
router and mock; `bench` lives in a `--target tools` image for harness pods.
Sim h2h on the new image (`bench-results/sim-distroless`, 1 run):
all 704 requests OK, skewed 224 req/s, partial 180, mixed 229.

In standalone mode the difference is small: one extra container and ~3.5x
the config. llm-d's gateway mode (Gateway API + InferencePool CRDs + a
gateway implementation) is larger, but it was not deployed here, so it is
not counted.

## Scorecard: hit rate and scaling (2026-11-30)

The normal cells above cannot separate the routers on cache-hit rate: every
engine's cache holds every prefix, so both get identical engine hit rates
(0.352 / 0.562 / ~0.91). Two harder tests, engine-side hit rate from the
simulators' own `vllm:prefix_cache_*` counters:

**Cache pressure** (`PHASES=pressure`, 2 repeats, medians):

| cell | router | engine hit rate | p50 ms | p95 ms | req/s |
|---|---|---:|---:|---:|---:|
| many-prefix (60 Zipf prefixes) | cam-router | 0.915 | 92 | 456 | 137 |
| | llm-d | 0.905 | 87 | 464 | 137 |
| multiturn (64 chats, growing history) | cam-router | **0.591** | **142** | 1072 | **56** |
| | llm-d | 0.540 | 197 | 940 | 49 |

Sized to the cache (`scripts/size-pressure.py`: working set = 75 % of the
fleet's measured KV cache; 60 prefixes at Zipf 0.5, 39 sessions), 2 repeats:

| cell | router | engine hit rate | p50 ms | p95 ms | req/s |
|---|---|---:|---:|---:|---:|
| many-prefix | cam-router | 0.916 | 90 | 456 | 138 |
| | llm-d | 0.899 | 87 | 462 | 128 |
| multiturn | cam-router | **0.929** | **78** | **191** | **171** |
| | llm-d | 0.879 | 99 | 328 | 120 |

With the multiturn cell sized so the chats fit the fleet but not one
engine, cam-router's lead grows: +5 points of hit rate, p95 -42 %, +42 %
throughput. many-prefix stays near the ceiling for both: each router pins
every prefix to one engine, so both route it well.

Tried and rejected (2026-12-02, sims, 1-2 repeats): raising the queue
weight to close the unsized-multiturn p95 gap. `queue=3`/`4` cut that
cell's p95 1065 -> 793 / 722 ms (llm-d 940) at hit 0.592 -> 0.566 / 0.562,
but on the sized cells `queue=3` cost many-prefix hit 0.916 -> 0.846 and
req/s 142 -> 111, and multiturn hit 0.929 -> 0.914, p95 175 -> 234 ms.
Default stays `queue=2`: the overflow p95 is the price of keeping chats
on their owner when the cache fits.

Unsized first run (64 sessions overflowed the fleet cache):

Multi-turn chat is where routing matters: cam-router keeps each conversation
on the engine that holds its history (+5 points of hit rate, -28 % p50,
+13 % throughput); its p95 is worse (more queueing on the owning engine).
many-prefix is a tie: with Zipf(1) the hot prefixes dominate and fit
everywhere, so it is not yet a discriminating workload.

**Scale events** (`scripts/h2h-scale.sh`: 180 s many-prefix run, fleet
4 -> 6 at 60 s, 6 -> 3 at 120 s; one run per router):

| router | window | engine hit rate | p95 ms | lost requests | completed | hit-rate recovery |
|---|---|---:|---:|---:|---:|---|
| cam-router | 4 pods | 0.961 | 163 | 0 | 8269 | |
| | 6 pods | 0.961 | 169 | 0 | 9743 | 12 s |
| | 3 pods | **0.917** | **441** | 0 | **6614** | **11 s** |
| llm-d | 4 pods | 0.950 | 136 | 0 | 8897 | |
| | 6 pods | 0.947 | 134 | 0 | 10832 | 12 s |
| | 3 pods | 0.825 | 525 | 0 | 5339 | not recovered |

Scale-up is a tie. On scale-down cam-router re-homes the removed engines'
prefixes and recovers its hit rate in ~11 s; llm-d stays 9 points lower for
the rest of the run, and completes 24 % fewer requests.

The first scale run found a real bug: cam-router **lost 17 streamed requests**
at the scale-down (llm-d lost 0). Two fixes: discovery now drops a Pod as
soon as it has a `deletionTimestamp` (it reports Ready for seconds while
shutting down), and the one-retry failover now covers streams, since
`forward` only fails before the upstream answered (nothing was sent to the
client). After the fix: 0 lost for both.

**Deploy** (`scripts/deploy-time.sh`: fresh namespace with a ready 2-engine
fleet, one `kubectl apply` of the router, timed to the first routed 200):

| router | s to first 200 | install commands | objects | containers | images |
|---|---:|---:|---:|---:|---:|
| cam-router | **1.9** | 1 | 6 | 1 | 1 |
| llm-d (standalone chart) | 3.0 | 1 | 7 | 2 | 2 (EPP + Envoy) |

Both are one command in standalone mode; cam-router is one image and one
process to operate. llm-d's gateway mode (not measured here) additionally
needs Gateway API + InferencePool CRDs and a gateway implementation.

**Operations** (`scripts/ops-checks.sh`):

| check | cam-router | llm-d |
|---|---|---|
| rolling restart under 5 req/s: failed requests | **0 / 230** (rollout 1 s) | 56 / 158 (rollout 37 s) |
| typo in routing config | new Pod crash-loops with the error, old Pod keeps serving (200) | new Pod crash-loops, Service stopped answering (000) |

Two cam-router fixes came out of this check. Before them, a typo in the policy
name was silently replaced by round-robin, and 1 of 212 requests failed in
a restart. Now an unknown policy or bad `pipeline:` spec stops startup with
the reason, and on SIGTERM the router keeps serving for
`SHUTDOWN_DELAY_SECS` (default 3) while Service endpoints update, then
drains.

On real GPUs the KV cache is 4-40x the simulator's; `gpu-run.sh` sizes the
pressure cells from the engines' measured cache before the h2h phase.

## Real vLLM on a Mac (2026-12-02)

vLLM 0.34.0 on Apple silicon, two engines on one M4 Pro, Qwen3-0.6B, run
through the same kind harness (`FLEET=external`, engines reached at
`host.docker.internal`). Two backends were tried: vLLM's CPU build (from
source) and **vllm-metal 0.34.0** (MLX on the Mac GPU; vLLM's own
scheduler, paged block manager and prefix cache). Each engine's cache is
capped (`--num-gpu-blocks-override 584`, 16-token blocks, ~9.3k tokens) so
the sized pressure cells (7 prefixes / 4 chat sessions) overflow one engine
but fit both. cam-router ran with KV events over ZMQ and the Qwen3 tokenizer.

**Integration checks (all pass on real vLLM 0.34):**

| check | result |
|---|---|
| cam-router parses real `/metrics` | yes (unit test on captured output) |
| KV events over ZMQ decoded and mapped to the right backend | yes, CPU and Metal |
| Prefix warmed directly on one engine, then sent via cam-router (`scripts/mac-kv-check.py`) | **6/6** routed to the warmed engine with `TOKENIZER_PATH` + `VLLM_BLOCK_IDS`; **0/6** without (chance 50 %) |
| `size-pressure.py`, `/reset_prefix_cache` (needs `VLLM_SERVER_DEV_MODE=1`), `usage` | yes |

**Head-to-head on Metal** (engine-side hit rate, all alternating runs):

| cell | router | runs | mean hit | range | p50 ms | req/s |
|---|---|---:|---:|---|---:|---:|
| multiturn | **cam-router** | 3 | **0.764** | 0.74-0.80 | **421** | **5.1** |
| | llm-d | 3 | 0.557 | 0.53-0.61 | 993 | 3.1 |
| many-prefix | **cam-router** | 5 | **0.843** | 0.80-0.93 | | |
| | llm-d | 5 | 0.786 | 0.59-0.96 | | |

Multi-turn reproduces the simulator result on real engines. many-prefix
is bimodal at this size for both routers: 7 prefixes on 2 engines that
each hold 4, so early placement decides whether one engine thrashes. The
first 3 repeats alone favoured llm-d (0.90 vs 0.82); 2 more reversed it.
Treat it as "no cam-router weakness", not as a win.

The CPU build (`bench-results/mac-vllm-pressure`, 84-96 requests per run)
was too slow (0.3-0.5 req/s) to separate the routers; Metal ran 10-30x
faster.

**Deployment note:** KV events only steer cam-router when it tokenizes like
the engine: set `TOKENIZER_PATH` (the model's `tokenizer.json`) and
`VLLM_BLOCK_IDS` to the engine's KV block size (16 on GPU vLLM and Metal,
128 on the macOS CPU build).

## Metal head-to-head with the new defaults (2026-12-02)

Same Metal setup as above (2 engines, Qwen3-0.6B, 2880-block caches,
pressure cells sized to overflow one engine), cam-router at its new default
(`pipeline` = prefix 3, queue 2, scaled queue floor, kv off) against
llm-d's default profile, 5 runs each, interleaved
(`bench-results/mac-metal-h2h-kv0`):

| cell | router | hit | req/s | p95 s | lost |
|---|---|---|---|---|---:|
| many-prefix | cam-router | 0.882-0.889 (mean 0.887) | 5.11-5.26 (5.20) | 6.9-7.3 (7.1) | 0 |
| | llm-d | 0.882-0.883 (0.882) | 5.11-5.15 (5.12) | 8.0-8.1 (8.0) | 1 |
| multiturn | cam-router | 0.853-0.900 (0.891) | 3.59-4.07 (3.96) | 6.3-7.4 (6.6) | 0 |
| | llm-d | 0.765-0.845 (0.793) | 2.27-3.57 (3.01) | 7.2-9.3 (8.5) | 1 |

many-prefix: cam-router equal on hit, +2 % req/s, p95 -11 %, no collapsed
run (the old default lost about 1 run in 5). multiturn: +10 hit points,
+32 % req/s, p95 -23 %. Caveat: llm-d's multiturn here is below its
earlier Metal runs (0.867-0.889, 3.61-3.76 req/s); against those, the
multiturn lead is +2 hit points and +7 % req/s. 
Overload (skewed, 384 requests at concurrency 64, 4 runs each,
`bench-results/mac-metal-overload-kv0`) is a tie: cam-router 22.5-23.2
req/s, p50 2.7-3.0 s; llm-d 22.8-23.4 req/s (one run at 11.5), p50
2.7 s; hit 0.816-0.818 both. On GPUs before the fixes llm-d led this
cell by 7 %. Not yet confirmed on GPUs.

## Real GPUs: 2x A6000, Qwen3-8B (2026-12-02)

Lambda `gpu_2x_a6000` (48 GB each), vLLM 0.34 (CUDA), one engine per GPU,
`--max-model-len 4096`, KV block size 64, about 185k cache tokens per
engine. cam-router ran with KV events over ZMQ and the Qwen3 tokenizer (26,682
stored events received). 3 repeats per cell, alternating routers.
Results: `gpu-results/20261202T090722Z-gpu`. Cost of the session: about $4.60.

| cell | cam-router p95 ms / req/s | llm-d p95 ms / req/s | hit (ben / d) |
|---|---|---|---|
| normal/mixed | 1711 / 10 | 1741 / 9 | 0 / 0 |
| normal/partial | 1736 / 7 | 1803 / 7 | 0.733 / 0.749 |
| normal/skewed | 1733 / 9 | 1678 / 10 | 0.628 / 0.649 |
| overload/skewed | 2200 / 30.1 | **2047 / 32.5** | 0.641 / 0.655 |
| pressure/many-prefix | 4489 / 6.7 | **3862 / 6.8** | 0.873 / 0.872 |
| pressure/multiturn | 4068 / 7.3 | **3357 / 8.6** | 0.855 / 0.871 |

Repeats agree within 1-3 %, so the gaps are real. **On real GPUs llm-d led
on throughput and p95, with hit rates tied.** This is the opposite of the
simulator and Metal results. What we know:

- **The pressure was too weak.** 185k tokens per engine made the sized
  working set (120 prefixes, 68 sessions) fit easily. Both routers hit
  about 0.87, so the cache-hit advantage had nothing to work on. A rerun
  should cap the cache (`--num-gpu-blocks-override`), as on the Mac.
- **The multiturn cell was partly invalid.** 232 of 1,088 requests per
  repeat, for both routers alike, were vLLM 400s: late turns of
  higher-numbered sessions plus 64 output tokens exceeded max-model-len
  4096. bench counted them as "502". Fixed: bench reports `bad_4xx`
  separately, gpu-run uses `MAX_MODEL_LEN=8192`, and `size-pressure.py`
  refuses a cell whose longest prompt does not fit.
- **The throughput gap: found and fixed (not yet re-run on GPUs).** The
  queue scorer treated a 2-request gap as "busy" (`qfloor=2`, tuned on
  4-slot simulators). On vLLM engines batching 8+ requests that gap is
  noise, so cam-router left a session's cached engine over it. The one GPU
  qfloor=8 data point already matched llm-d (normal/skewed p95 1687 vs
  1678 ms, 9.71 vs 10 req/s). Reproduced at GPU shape on Metal (2
  engines, 46k cache tokens each, 16 in flight, 64 output tokens; queues
  sampled with `scripts/engine-load.py`):

  | Metal cell | cam-router, floor 2 (old) | cam-router, load-scaled (new default) | llm-d |
  |---|---|---|---|
  | multiturn hit | 0.900 / 0.810 | **0.900 / 0.886** | 0.889 / 0.867 |
  | multiturn req/s | 3.88 / 3.19 | **4.06 / 3.94** | 3.76 / 3.61 |
  | many-prefix req/s | 4.96 / 4.78 | 4.94-5.17 (4 of 5 runs) | 5.01 / 5.05 |

  The floor is now `max(qfloor, qscale x mean load)`, `qscale=1` by
  default (`pipeline:qscale=0` restores the fixed floor).
- **Costs and open issues of the fix:**
  - A first sim run showed the scaled floor costing 15-18 % req/s
    (`bench-results/sim-qscale-regression`). That was the harness, not the
    floor: the router still carried the Metal run's tokenizer/ZMQ env,
    which `kubectl apply` keeps. On a clean router (h2h now recreates it)
    `qscale=1` and `qscale=0` match: skewed 224 vs 224 req/s, partial
    178 vs 180, mixed 227 vs 229 (`bench-results/sim-clean-qscale1`,
    `bench-results/sim-distroless`). The default needs no sim override.
  - Switching to the fixed floor whenever an engine queues (tried for that
    sim cost) brought the flapping back on Metal (engines queue when the
    KV cache fills), so it was reverted.
  - many-prefix collapsed in about 1 of 5 Metal runs (hit 0.64-0.81).
    It was not a pile-up: per-request traces (`bench --trace`,
    `scripts/trace-stats.py`) show even request counts, but 12-15 owner
    switches in the bad run against 0-1 in good ones, all during a
    closed-loop convoy (in-flight swinging 15/0 between engines every
    ~5 s). Each switch copies a prefix to the other engine; with both
    KV caches full that evicts others, which cascades. queue 2 + kv 2
    could outvote a full prefix match (3); kv measures load a second
    time. Tested on Metal, 300 requests per run:

    | weights | runs | hit | req/s | owner switches |
    |---|---:|---|---|---:|
    | prefix 3, queue 2, kv 2 (old default) | 5 | 0.81-0.89 (1 bad) | 4.26-5.14 | 0-15 |
    | prefix 3, queue 3, kv 2 | 5 | 0.58-0.82 | 2.77-4.47 | 13-117 |
    | prefix 3, queue 2 (new default) | 13 | 0.86-0.89 | 4.81-5.25 | 0-4 |

    More load weight made it far worse: moving prefixes is the problem,
    not the cure (the reverted balance guard failed the same way,
    `bench-results/mac-metal-gpu-shape-balance`). kv is now 0 by default.
    multiturn with it: hit 0.867-0.900, 3.57-4.07 req/s over 8 runs (in
    line with before). Sims, 2 runs each, old vs new default: normal
    mixed 220/226 req/s, partial 179/179, skewed 218/230, overload
    skewed 241/232 (`bench-results/sim-kv`). KV pressure still sheds via
    `kv_shed_perc`; `kv=2` restores the old weights.

## What the harness found and fixed

The first runs had cam-router behind in every normal cell. Three router issues,
all fixed on master before the numbers above:

1. **TCP_NODELAY off on the client-facing socket** (`axum::serve` default).
   Tiny SSE writes waited for the client's delayed ACK: +30 ms per streamed
   request even at concurrency 1 (cam-router 90 ms, llm-d 65 ms, direct sim
   58 ms; identical TTFT). One line in `src/main.rs`.
2. **Queue scorer too gentle under load.** The cap-relative form
   `1 − load/(2·mean+1)` let a partial-match owner 16 requests ahead keep
   winning; overload p95 was 640–755 ms in 2/3 repeats with one pod at 3× another's
   share. Now floored min-max `1 − (load−min)/max(8, max−min)`
   (`src/policy/pipeline.rs`).
3. **Queue floor too high for small batches.** With a floor of 8, a weak
   shared-head match outvoted an idle pod, so `partial` left a pod idle
   (p50 86–96 ms). Sweep of `qfloor` 8/4/2/1 on these 4-slot sims gave p50
   ~91/60/58/59 ms; the default is now 2 and tunable as `pipeline:qfloor=N`.
   The right value scales with backend batch size; real vLLM pods with
   hundreds of slots may want a larger floor (P3 should re-sweep).

One more change, live local inflight + foreign-only scraped load in
`effective_load`, is correct (a 1 s-old scrape no longer overrides the
exact local count) but did not move these numbers by itself.

## TPOT

`bench` computes TPOT as (last chunk − first chunk) / (chunks − 1). Envoy
re-chunks the SSE stream, so llm-d's TPOT (~4.5 ms) and cam-router's (~2.2 ms,
same as direct-to-sim) are not directly comparable; compare E2E (the p50/p95
columns) instead.

## Caveats

- **Simulator, not vLLM.** Latency is the sim's model of prefill/decode;
  routing quality on real GPUs (KV pressure, preemption) is P3.
- **One kind node, shared CPU.** Routers, Envoy, sims and the client share 8
  vCPUs; no CPU limits. Overhead numbers belong to `docs/overhead.md`, not
  here.
- **Single router replica each** (except the two-replica section, 2026-12-08).
  The Redis sync path is not exercised.
- **Telemetry cadence differs.** cam-router scrapes every 1 s; llm-d's EPP
  refreshes metrics every 50 ms. cam-router compensates with exact local
  inflight counts, which only works as long as it is the main traffic source.
- **Short outputs** (`max_tokens=8`) make this prefill/routing-heavy.
- Three repeats; run-to-run spread is ~5 ms at p50 and up to ~25 ms at p95
  in the normal cells.

## Agent workload (shared system prompt), 2026-12-03

Every session shares one 600-word system prompt, then grows its own
history (30 sessions x 32 turns, 960 requests, c=16, kind fleet, medians
of 2 repeats, `bench-results/h2h-agent`). Reproduce:
`PHASES=pressure PRESSURE_CELLS="agent:960:16" PRESSURE_ARGS="--prefix-words 600 --sessions 30 --turns 32" REPEATS=2 ./scripts/h2h.sh bench`.

| router | p50 ms | p95 ms | p99 ms | cache hit | req/s |
|---|---:|---:|---:|---:|---:|
| cam-router | **2** | **197** | **281** | **0.899** | **460** |
| llm-d | 3 | 284 | 434 | 0.844 | 330 |

Bounded load (`system.md`, pipeline) lets the hot prompt replicate instead
of piling on its first owner, while each session's history stays on its
backend: +39 % req/s, p99 -35 %, +5.5 hit points.

Rerun at HEAD (`9eb220c`+, bounded load and KV-capacity weighting;
`bench-results/h2h-head*`): cam-router still wins every normal cell (p95
88-116 vs 109-157 ms) and agent (443 vs 303 req/s). Overload/skewed is
noisy at one repeat (one run lost, p95 418 vs 323); over 3 repeats the
medians are p95 288 vs 351, p99 305 vs 442, 249 vs 240 req/s, p50 tied.

Medians of 3 repeats at HEAD (`bench-results/h2h-head-n3`, `-agent3`):

| cell | cam-router p50/p95/p99 ms | llm-d p50/p95/p99 ms | req/s ben / d | hit ben / d |
|---|---|---|---|---|
| mixed | **62 / 91 / 103** | 85 / 146 / 184 | **228** / 176 | 0.352 / 0.352 |
| partial | **59 / 88 / 135** | 77 / 131 / 221 | **177** / 145 | 0.911 / 0.916 |
| skewed | **63 / 90 / 101** | 71 / 119 / 135 | **232** / 206 | 0.562 / 0.562 |
| agent | **2 / 207 / 320** | 3 / 304 / 448 | **429** / 314 | **0.896** / 0.848 |
| overload | 247 / **288 / 305** | 243 / 351 / 442 | **249** / 240 | 0.565 / 0.565 |

## Three-way: cam-router vs llm-d vs vllm-project/router, 2026-12-04

Same kind sim fleet, cam-router `8ffd009`, medians of 3 repeats. vllm-router
is `vllm/vllm-router:nightly-aarch64` (2026-11-21) with `cache_aware`, its
best policy without engine support: `kv_aware` needs vLLM's render endpoint
and `sha256_cbor` KV events, which the sim does not have. Raw results:
`bench-results/h2h-vllm-router{,-tuned,-pressure}`. Reproduce:
`./scripts/h2h.sh all` (default), then patch the deployment with
`--balance-abs-threshold=2` and rerun `ROUTERS=vllm-router` (tuned) and
`PHASES=pressure` (pressure, tuned vllm-router).

Default vllm-router sends every request to one of four sims: `cache_aware`
rebalances only when the load gap exceeds 64 requests, and the bench runs
16 at a time. Tuned, it spreads evenly.

| cell | cam-router p50/p95/p99 | llm-d p50/p95/p99 | vllm-router default | vllm-router tuned | req/s ben / d / vr-tuned |
|---|---|---|---|---|---|
| mixed | 64 / 96 / 112 | 83 / 145 / 186 | 252 / 291 / 304 | 62 / 90 / 100 | 222 / 180 / 233 |
| partial | 59 / 88 / 135 | 75 / 128 / 164 | 185 / 223 / 244 | 59 / 89 / 136 | 178 / 146 / 174 |
| skewed | 64 / 96 / 106 | 71 / 121 / 139 | 248 / 287 / 299 | 64 / 93 / 110 | 224 / 206 / 228 |
| overload | 247 / 377 / 402 | 245 / **311** / 389 | 990 / 1041 / 1057 | 248 / **295 / 312** | 237 / 247 / 245 |

Cache-pressure cells (the working set fits the fleet's cache but not one
engine's, so routing decides the hit rate; vllm-router tuned):

| cell | router | p50 / p95 / p99 ms | cache hit | req/s |
|---|---|---|---:|---:|
| many-prefix | cam-router | 92 / 463 / 497 | 0.899 | 129 |
| | llm-d | 89 / 463 / 500 | **0.903** | **135** |
| | vllm-router | 82 / 491 / 512 | 0.774 | 97 |
| multiturn | cam-router | **137 / 722 / 939** | **0.590** | **62** |
| | llm-d | 177 / 865 / 1129 | 0.528 | 51 |
| | vllm-router | 293 / 749 / 981 | 0.346 | 43 |

Read plainly:

- Out of the box vllm-router's `cache_aware` is unusable at this
  concurrency (3-4x slower). One flag fixes it, and then it ties cam-router on
  the normal cells, where hit rate is the same for every router.
- Where routing sets the hit rate, its text radix tree loses: 0.774 vs
  0.899 on many-prefix (-25 % req/s) and 0.346 vs 0.590 on multiturn
  (-31 % req/s). cam-router leads multiturn on every column; many-prefix is
  an cam-router/llm-d tie.
- Overload tail: this run lost to both (p95 377 vs 311 and 295). The
  previous 3-repeat run won it (288 vs 351), so the cell is noisy and
  needs more repeats before either claim stands.
- Not compared: vllm-router's `kv_aware` (exact vLLM block hashes from
  tokenized prompts and KV events, hybrid-attention layouts), its Program
  scheduling and P/D. Those need real vLLM and are its strongest parts.

### Follow-up: the overload tail (fixed)

Five more repeats confirmed the loss (cam-router p95 366 vs llm-d 313,
vllm-router 296; `bench-results/h2h-overload5`). Each repeat's p95 tracked
its split: an even 96/96/96/96 gave 289 ms, 89-107 gave 396 ms. The queue
scorer's floor scaled with mean load (`qscale=1`), and under overload that
mean is the waiting queue (~16), so a 7-request gap cost under half the
queue weight and prefix credit kept pulling onto owners. `qscale=0` proved
it (95-97 split, p95 293; `-qscale0`). The fix keeps `qscale=1` for
batching engines but counts a backend that reports waiting requests at
most at its running batch (`src/policy/pipeline.rs`).

| cam-router, overload/skewed (5 repeats) | p50 | p95 | p99 | req/s |
|---|---:|---:|---:|---:|
| before (`3c4b49a`) | 243 | 366 | 384 | 234 |
| after | 247 | **297** | 325 | **246** |
| llm-d | 244 | 313 | 366 | 241 |
| vllm-router (tuned) | 247 | 296 | **314** | **247** |

Normal cells unchanged (`bench-results/h2h-fix-normal`: p95 92/88/90 ms).
Pressure at 3 repeats: many-prefix flat; multiturn same hit rate (0.591)
and req/s 60 vs 62, tail p95 753 vs 722 ms, within the run-to-run spread
seen before. Not rerun on real vLLM.

## vllm-router parity features, 2026-12-05

**Exact engine tokens + parent-chained KV events (Metal, 2x Qwen3-0.6B,
vllm-metal 0.34).** A prompt is warmed directly on one engine in two steps,
so its second `BlockStored` event carries only the new blocks plus
`parent_block_hash`; then the full prompt goes through cam-router
(the same idea as `scripts/mac-kv-check.py`, which now warms a random engine):

| cam-router build | prefix ratio cam-router reports |
|---|---|
| no local tokenizer, no `TOKENIZE_REMOTE` | 0.00 (chains never match) |
| `TOKENIZE_REMOTE=1`, parent ignored (old gateway) | 0.50 (first event only) |
| `TOKENIZE_REMOTE=1`, parent chained | **1.00**, 8/8 on the warmed engine, 4688 engine hit tokens each |
| same, chat template rendered in-process (`6213dbd`) | **1.00**, 8/8, 4688 hit tokens each, **0** engine `/tokenize` calls |

The old alternating check passed 6/6 in all three rows: the warmed engine
alternated in step with cam-router's least-recently-picked tie-break. The
check now picks the engine at random and requires a match.

**`preset=cost` (vllm-router `kv_aware` cost) on the kind sim, 3 repeats,
medians:**

| cell | default p95 / req/s / hit | cost p95 / req/s / hit |
|---|---|---|
| normal skewed | 97 / 223 / – | 88 / 239 / – |
| overload skewed | 325 / 245 | **290** / 247 |
| many-prefix | 462 / **127** / **0.900** | 498 / 85 / 0.728 |
| multiturn | 716 / **64** / **0.591** | 721 / 45 / 0.377 |

The cost model prefers to spread under cache pressure, like vllm-router's
own `cache_aware` here (0.774 / 0.346). Its one win is the overload tail.
The default stays; `cost` is opt-in. A first version counted all in-flight
tokens as "active" (hit 0.68 / 0.22); counting only uncached tokens still
prefilling (dispatch to first byte) fixed part of that.

## Real vLLM: three-way and NIXL P/D, 2026-12-05

Lambda `gpu_2x_a6000` (PCIe, no NVLink), vLLM 0.34 `vllm-openai:latest`,
Qwen3-8B, one engine per GPU, `max_model_len` 8192. cam-router ran its full
KV path (ZMQ events, `TOKENIZE_REMOTE=1`, 64-token blocks); vllm-router ran
`cache_aware` with `--balance-abs-threshold=2`. Pressure cells sized by
`scripts/size-pressure.py` (108 prefixes, 61 sessions, zipf 0.5), 16
concurrent, 64 output tokens. **One repeat**: the run was stopped after
pressure r1 to spend the rest on P/D, so normal and overload cells were not
run on GPUs.

| cell | router | ok | p50 ms | p95 ms | req/s | engine hit |
|---|---|---|---|---|---|---|
| many-prefix | cam-router | 1200/1200 | 2381 | 4182 | **6.13** | **0.889** |
| many-prefix | llm-d | 1198/1200 | 2387 | 4139 | 6.07 | 0.878 |
| many-prefix | vllm-router | 1200/1200 | 3391 | 4519 | 4.64 | 0.580 |
| multiturn | cam-router | 1024/1024 | 2846 | 4110 | 5.43 | **0.888** |
| multiturn | llm-d | 1024/1024 | 2730 | 4118 | **5.50** | 0.887 |
| multiturn | vllm-router | 1024/1024 | 3510 | 6252 | 3.99 | 0.470 |

cam-router and llm-d tie within noise; both serve ~32-36% more requests per
second than vllm-router, whose cache_aware spreading halves the engine hit
rate (same shape as the kind sim, 0.774 / 0.346).

**NIXL P/D** (`PD_CONNECTOR=nixl`, `pd_aware`, prefill on GPU0, decode on
GPU1, both `NixlConnector kv_both`; `scripts/pd-check.py`, 32 streamed
chats of ~4.3k unique tokens, 4 concurrent, 32 output tokens):

| connector | ok | TTFT p50 | decode-side prefill time (sum) | KV moved |
|---|---|---|---|---|
| nixl | 32/32, real replies | 20.1 s | **1.3 s** | 20.5 GB, 621 MB/request |
| none (D recomputes) | 32/32 | 1.24 s | 30.2 s | – |

The handoff is correct end to end: P prefills (35 s total), D pulls the
blocks and skips its own prefill, replies are normal text. It is slow
because the transfer itself is: 18.2 s per 621 MB (~34 MB/s), host-staged
rather than GPU to GPU. Giving each container both GPUs did not change the
rate. The router part is done; fast P/D on this box needs UCX transport
work (`UCX_LOG_LEVEL=info`, `UCX_TLS`), then a latency comparison.

Bugs found in the GPU-only P/D path (fixed): the router container mounted
its config by relative path, and `pd-check.py` prompts exceeded the 8k
context (synthetic words are ~15 tokens each, not ~5).

Cost: ~85 min of instance time, about $3.10.

## Metal policy sweep: few sessions, small caches (2026-12-05)

Two vllm-metal engines, Qwen3-0.6B, capped at 584 blocks (~9.3k tokens
each), multiturn 4 sessions x 8 turns, concurrency 4, 5 seeds per row,
prefix cache reset between runs.

| policy | engine hit (5 runs) | req/s |
|---|---|---|
| default (`prefix=3,queue=2`) | 0.93, 0.93, 0.88, 0.78, 0.78 | 4.1-8.4 |
| `preset=cost` (vllm-router kv_aware) | 0.91-0.93 every run | 7.6-8.4 |
| default + `cost=3` | 0.93, 0.92, 0.92, 0.88, 0.88 | 6.2-8.6 |
| default + `cost=1` | 0.88, 0.88, 0.87, 0.72 (1 run failed) | 3.8-6.2 |
| default + `kv=2` / `kv=4` (1 run each, stopped) | 0.87 / 0.79 | 6.3 / 5.0 |

Bad runs split 57/39 or 72/24: three of four sessions settle on one
engine, its cache cannot hold three growing contexts, and hit rate and
throughput both drop. The cause was a race, not the weights: the four
first turns arrive within ~10 us, all tie, and each read "never picked"
for both engines before any recorded its pick, so they split 3:1 (pick
logs: `sim-0 sim-0 sim-1 sim-0`). Debug logging slowed picks enough to
hide it (6/6 good with it, 0/6 without). Identical hit rates across
different weights (0.877 / 6.21 req/s for cost=1 and cost=3) were the
same first-turn split. Cost-only avoided it because its scores never tie
on load.

Fix: the tie-break read and record run under one lock (`pipeline` max
picker and `prefix_affinity` no-hit LRU); a barrier test reproduces the
3:1 split without it. After the fix, default, 6 runs: hit **0.932 every
run**, 8.41-8.66 req/s, p95 869-1026 ms (before: 0.72-0.93, 4.0-8.4).
Many-prefix unchanged (0.874-0.892). The default stays; `preset=cost`
needs no special case.

## Router-side hold under overload: tried, rejected (2026-12-05)

llm-d v1.0 queues in the EPP once engines saturate. Tried here: learn
each engine's batch size from scrapes (`running` while `waiting > 0`,
probing up when full with no queue), cap router inflight at it, hold the
rest in the flow gate ordered by earliest virtual deadline (arrival +
~0.1 ms per uncached token). kind, 4 sims with 4 slots each, cam-router only:

| overload cell | no hold | hold at batch | hold at batch + 4 |
|---|---|---|---|
| skewed (p50 / p95 / req/s) | 247 / 287-370 / 248 | 248-268 / 368-432 / 220 | 255 / 377 / 224 |
| mixed sizes | 251 / 291 / 241 | 276 / 435 / 204 | 258 / 333 / 224 |

Every variant lost 7-18 % throughput and p95. A held request reaches a
freed slot only after a router round trip, while an engine queue refills it
at the next step; reordering never paid that back here. Code not kept.
Worth retrying only with real mixed-length traffic on GPUs, where one long
prefill can block many short ones.

## Real vLLM rerun: in-process tokens, 2026-12-05 (pm)

Same box as the morning run (2x A6000, Qwen3-8B, one engine per GPU), now
with the chat template rendered in-process (`6213dbd`) and the tie-break
fix (`ed5ea0c`). cam-router vs llm-d only, pressure + normal cells, 2 repeats,
streaming medians per run (`gpu-results/20261205T142145Z-gpu`).

| cell | TTFT p50 cam-router / llm-d | TPOT p50 | req/s | hit |
|---|---|---|---|---|
| many-prefix | **129 / 127-128** (am: 158 / 140) | 29.7 / 30.8 | 6.75 / 6.81 | 0.876 / 0.877 |
| multiturn | **166-169 / 164-165** (am: 212 / 188) | 32.8 / 32.9 | 6.28 / 6.53 | 0.893 / 0.893 |
| partial | **96-102 / 122-129** | 23.7 / 25.6 | **7.27 / 6.85** | 0.745 / 0.749 |
| mixed | **101-106 / 111-113** | 24.3 / 24.9 | 9.48 / 9.42 | 0 / 0 |
| skewed | 101-104 / 104-105 | 23.7 / 24.4 | 9.67 / 9.61 | 0.647 / 0.646 |

The TTFT gap to llm-d is gone: within 1-4 ms under cache pressure (was
18-24 ms), 3-30 ms ahead on the normal cells, TPOT 1-7 % lower. Where
llm-d still leads: the pressure tail (p95 many-prefix 4431 vs 4023 ms,
multiturn 3719 vs 3260 ms) and multiturn throughput (-4 %), at equal hit
rate. Cost: ~74 min of instance time incl. setup, ~$2.70.

## Kind rerun after the stream-load fix, 2026-12-07

Same kind sim fleet (4 llm-d-inference-sim pods, all local, no GPU),
cam-router `3800b86` (streams count as load until they end) against llm-d,
streaming, medians of 3 repeats. Raw: `bench-results/h2h-streamload`.
Reproduce: `KIND_CLUSTER=llmben BUILD=0 PULL=0 ROUTERS="cam-router llm-d"
PHASES="normal overload pressure" ./scripts/h2h.sh bench`.

| cell | cam-router p50/p95/p99 | llm-d p50/p95/p99 | hit ben / d | req/s ben / d |
|---|---|---|---|---|
| mixed | 61 / 89 / 91 | 80 / 152 / 186 | 0.352 / 0.352 | **237** / 177 |
| partial | 58 / 87 / 134 | 74 / 140 / 204 | 0.911 / 0.916 | **176** / 143 |
| skewed | 63 / 91 / 101 | 71 / 111 / 131 | 0.562 / 0.562 | **233** / 209 |
| overload | 247 / **289 / 306** | 244 / 327 / 437 | 0.565 / 0.565 | 245 / 246 |
| many-prefix | 92 / 462 / 496 | 89 / 462 / 497 | 0.894 / **0.905** | 127 / **133** |
| multiturn | **136 / 715 / 869** | 184 / 889 / 1207 | **0.593** / 0.539 | **65** / 51 |

Against the 2026-12-04 run (`8ffd009`) cam-router's own numbers barely
move: the sims answer in tens of ms, so a stream's decode phase is short
and the fix has little to see. Its effect shows where decode is long and
engines differ (mock A/B in `docs/system.md`, effective load). The
overload tail now beats llm-d (p95 289 vs 327). llm-d still edges
many-prefix (hit +0.011, req/s +5 %).

## Many-prefix gap: the load bound, 2026-12-07

The kind many-prefix hit fell from 0.914-0.916 (12-03, `h2h-refactor-p`)
to 0.897-0.900 by 12-04 (`h2h-vllm-router-pressure`), before the
stream-load fix, which left it at 0.894. `pipeline:qfloor=16` on kind did
not move it (0.893). A native A/B on 4 local mocks (`MOCK_CACHE=chain`,
many-prefix, 1200 requests, concurrency 16) reproduces it: builds up to
`c6c5b69` score mock hit 0.948-0.950 and 142 req/s; HEAD 0.932-0.943 and
137-141 req/s, 3/3 interleaved pairs. Bisect points: `f810bdf` (bounded
load, the first commit after `c6c5b69`) already scores 0.924-0.937; HEAD
with the bound off scores 0.948-0.949.

At 2x the mean on 4 backends, ordinary bursts (an owner at 9 of 16 in
flight) crossed the bound and seeded a cold second replica for 20-35 % of
prefixes. Bound factor on 4 mocks capped at 4 running, 2 runs each:

| bound | many-prefix hit / req/s | agent req/s |
|---|---|---|
| 2x (HEAD) | 0.938-0.943 / 137-140 | 148-151 |
| 3x | 0.948 / 141 | 144-148 |
| 4x | 0.948-0.949 / 142 | 139-142 |
| off | 0.947-0.948 / 141-142 | 99-136 |

Kept: 3x on 4+ backends, 2x on 2-3 (where 3x could never spill, since an
owner with all the load sits at exactly k x mean). Confirm run, fix vs
HEAD: many-prefix 0.950 / 142 vs 0.940 / 137-139 req/s, 1.00 vs 1.20
replicas per prefix; agent 146-149 vs 149 req/s.

Kind, same day, many-prefix, 3 repeats each (`h2h-bound3` old image,
`h2h-bound3-fix` fixed; image built offline from the host crate cache):

| build | hit cam / llm-d | req/s cam / llm-d | p50 cam / llm-d |
|---|---|---|---|
| old (2x) | 0.897 / **0.909** | 131 / **138** | 93 / 86 |
| fixed (3x) | **0.908** / 0.906 | 124 / **135** | 94 / 89 |

The hit gap closed. Req/s did not: cam-router runs spread 122-140, llm-d
131-137.

cam-router's req/s is bimodal on kind: 122-129 or 136-143, about half
the runs each, and the low mode tracks prefixes the sims evict. When every
block of a reused prefix is gone, the next request lands cold on another
sim (match 0.00) and that sim's own set starts evicting: low runs move 5-9
prefixes this way, high runs 0-3. Tried and not kept:

- Send a fully evicted prefix back to its last engine (`h2h-home`, 6
  runs): median 132 req/s, two runs still moved 6-9 prefixes. No gain.
- `queue=3`: hit 0.61, 72 req/s; `kv=2`: hit 0.61, 41 req/s
  (`h2h-kvar6-*`). Load weight equal to the prefix weight scatters
  prefixes across the 1024-block sim caches.
- `qfloor=1`, 8 runs interleaved with the default (`h2h-kab`): 130.9 vs
  130.4 req/s mean, hit 0.911 both.

Over all runs of the fixed image, cam-router averages 130 req/s at hit
0.911 and llm-d 134 req/s (9 runs, 129-137) at 0.906. The earlier
configmap variants (`h2h-kvar-*`, and `qfloor=16` above) never took
effect: the kind manifest also set `POLICY=pipeline`, and env overrides
the file. The manifest no longer sets it.

The cause was the index, not eviction: a trace's match ratio is the
picked engine's, so "0.00 on another engine" was a spill past the load
bound, not a lost entry. Each block had one owner and the spill overwrote
it, so the Zipf-hot prefix (23 % of requests) migrated wholesale instead
of gaining a copy, and flipped 6 times in a slow run. Blocks now keep the
previous owner too; both match, a third owner drops the oldest.

Kind many-prefix, 8 repeats (`h2h-twoowner`):

| router | req/s mean (range) | hit | p50 / p95 ms |
|---|---|---|---|
| cam-router | **138.7** (136-143) | **0.915** | 89.5 / **456.5** |
| llm-d | 136.0 (121-144) | 0.906 | **87.1** / 461.3 |

8 of 8 runs in the high mode (before: 9 of 20). Full suite, 3 repeats
(`h2h-twoowner-all`), req/s cam / llm-d: mixed **237** / 180, partial
**181** / 141, skewed **223** / 206, overload **248** / 241, many-prefix
**140** / 138, multiturn **65** / 49. Against the 12-07 run above:
many-prefix 127 -> 140, others within noise. Mocks (4 capped at 4):
many-prefix unchanged (0.948-0.950, 141-142), agent 143-151 -> 152-156.

Metal (2 capped vllm-metal engines, many-prefix, engines restarted per
run, `metal-twoowner*`, `metal-spillowner`): one owner 0.360 hit / 2.46
req/s (9 runs, 0.341-0.388), two owners 0.351 / 2.44 (6 runs,
0.335-0.376): within run-to-run spread. Keeping the second owner only on
load-bound spills (which never trip on 2 engines) gave 0.354, and on kind
only 134.4 req/s (8 runs, 130-140) vs 138.7 for always: not kept.

## Kind with KV events on, 2026-12-07

The sims publish their KV events to cam-router (`--zmq-endpoint` at
cam-router's `ZMQ_KV_BIND` port, default `kv@<ip>:<port>@<model>` topic
mapped by Pod IP) and cam-router routes on the sim's own token ids
(`TOKENIZE_REMOTE=1`). Many-prefix, 1200 requests at 16, 8 repeats
(`h2h-kvev*`):

| build | cam-router req/s | hit | llm-d req/s | hit |
|---|---:|---:|---:|---:|
| events off (two-owner run above) | 138.7 | 0.915 | 136.0 | 0.906 |
| events on | 138 | 0.914 | 138 | 0.908 |
| events on, `removed` drops one owner | 137 | 0.914 | 137 | 0.906 |

Events flow (every sim reported `stored`, most also `removed`), but they
change nothing here: with 1024-block caches and a bounded load the
router's own record already matches what the engines hold. A `removed`
event used to drop the block for both owners; it now drops only the
reporting engine (`PrefixStore::remove_foreign`), with no visible effect
on this cell. The `/tokenize` round trip per request cost no throughput.
Found on the way: `cam_router_kv_events_total` kept a series for every
departed Pod (the scrape re-published a static count map); the telemetry
loop now forgets departed backends there too.

## Fleet churn with the two-owner index, 2026-12-08

The two-owner index changes what happens when an engine leaves
(`expire_backend` promotes the second owner instead of dropping the
block), so the churn checks were rerun on kind at HEAD.

Scale events (`scripts/h2h-scale.sh`, one run each, `h2h-scale-twoowner`):

| router | window | engine hit | p95 ms | errors | completed | recovery |
|---|---|---:|---:|---:|---:|---|
| cam-router | 4 pods | 0.960 | 153 | 0 | 8715 | |
| | 6 pods | 0.957 | 113 | 0 | 12038 | 12 s |
| | 3 pods | 0.902 | 464 | 0 | 7011 | 11 s |
| llm-d | 4 pods | 0.935 | 153 | 0 | 8190 | |
| | 6 pods | 0.933 | 153 | 0 | 9919 | 12 s |
| | 3 pods | 0.825 | 527 | 0 | 5313 | not recovered |

Same picture as the single-owner run above (0.917 after scale-down then,
0.902 now, one run each), with more completed after scale-up (12038 vs
9743).

Engine rolling restart (`rollout restart deploy/sim` 30 s into a 90 s
many-prefix run at 16, `h2h-engine-roll`): both routers 0 errors, 0
retries; throughput dips at 30-33 s for both, cam-router back to full rate
by 35 s and llm-d by 37 s; 166 vs 153 req/s over the run.

## Two cam-router replicas, 2026-12-08

Kind, same sims and suite as the 2026-12-07 rerun, cam-router at 2
replicas behind its Service with the peer mesh (`PEERS` = a headless
Service, `PEER_TOKEN`; no Redis). The bench Pod's connections spread over
both replicas. Three repeats, req/s (multiturn per run):

| cell | 1 replica | 2 replicas, before | 2 replicas, fleet tie-break | 1 replica, fleet tie-break |
|---|---:|---:|---:|---:|
| mixed | 238 | 224 | 237 | 237 |
| partial | 180 | 173 | 179 | 181 |
| skewed | 229 | 219 | 223 | 229 |
| overload skewed | 248 | 241 | 247 | 248 |
| many-prefix | 140 | 141 | 137 | 137 |
| multiturn | 62 (65 65 55) | 58 (54 65 55) | 65 (64 64 66) | 60 (65 56 57) |

Hit rates were the same in every column (mixed 0.352, partial 0.911,
skewed 0.562, many-prefix 0.91, multiturn 0.59). llm-d, one EPP: 180, 145,
207, 243, 142, 52.

What split the replicas: cold scores tie under the queue floor, and the tie
went to the backend this replica picked least recently. One replica
rotates perfectly (multiturn sessions 16/16/16/16 per engine); two rotated
on their own and collided (13/16/17/18, 15/15/17/17). Each pressure engine
fits 16 sessions, so a 17th thrashes it: those runs were the 55 req/s ones.
Recency cannot repair a collision once made, so ties now go to the backend
with the fewest recent picks fleet-wide (decayed count, 10 s half-life;
own picks plus peers' prefix deltas, one per chain), then least recently
picked here. Multiturn on 2 replicas then ran 6 of 6 at 65 req/s, every run
16/16/16/16 with no session moving engines, p95 716 ms (was 908).

One replica still dropped to ~56 in some runs. Logging every pick showed
why: one chat's turn 1 (5 of 8 blocks matched, ratio 0.625) arrived while
its owner held 6 requests and a peer held 1. Pure ratio scored the owner
3 x 0.625 / 5 = 0.375 against the idle peer's 0.400, so the chat moved and
that engine held 17 sessions. Turns 2+ match >= 0.67 and always held; the
"first scrape" timing was a coincidence of when turn 1 arrives.

The prefix score now has the absolute-length term on by default (`pabs=0.3`,
`pscale=256`): a long partial match keeps its chat through a moderate queue
gap, while short shared prefixes gain little and pile-ups still spill (the
load bound zeroes credit past 2-3x the mean). Widening the queue floor
instead (`qscale=1.5`) also held multiturn at 65 but raised overload p95 to
333-370 ms. Kind, one replica, req/s (p95 ms), 3 runs each:

| cell | before | `qscale=1.5` | `pabs=0.3,pscale=256` (default) |
|---|---|---|---|
| mixed | 237 | 238 | 237 (89) |
| partial | 181 | 180 | 179 (87) |
| skewed | 231 | 232 | 231 (94) |
| overload | 249 (285-312) | 249 (333-370) | 249 (288-298) |
| many-prefix | 138 | 137 | 134-139 |
| multiturn | 57 (55-65) | 65 | 65 (709-716) |

Multiturn ran at 65 in 9 of 9 runs with the absolute term (two override
runs plus the default), p95 ~715 ms vs 880. Hit rates unchanged. One of six
override runs had overload p95 ~350 ms; the default run did not. Results in
`bench-results/h2h-{qscale15,pabs03,pabs03-b,pabs-default}`.

## Metal at HEAD vs vllm-router; multiturn that fits, 2026-12-08

Same two capped vllm-metal engines and harness as above, cam-router at
HEAD (two-owner index, per-engine `removed`), 3 runs each, interleaved,
engines restarted per router (`metal-head-vr`, `metal-warmstay`).
Multiturn is now sized to fit the caches: 6 chats x 6 turns, about 3k
tokens per chat at the last turn, three per engine against ~9.3k cached
tokens each.

| router | many-prefix hit | req/s | multiturn hit (runs) | req/s |
|---|---:|---:|---|---:|
| vllm-router cache_aware | 0.370 | 2.47 | 0.916, 0.916, 0.917 | 7.40 |
| cam-router before | 0.365 | 2.49 | 0.713, 0.895, 0.917 | 4.35-7.44 |
| cam-router `pabs=0.5` (before) | 0.357 | 2.47 | 0.652-0.708 | 3.9-4.3 |
| cam-router, warm picks stay | 0.365 | 2.49 | 0.917, 0.916, 0.915 | 7.39 |

The multiturn spread was the KV-pressure reroute. With the caches this
close to full each engine reports KV usage at or over 0.9, and a pick
there moved to the other engine even when it held the chat (a traced run:
requests the pipeline scored 1.0 on m2 vs 0.06 on m1 landed on m1). The
moved chat re-prefilled its whole history and left a second copy, which
pushed both caches into eviction, and the next turns moved again. The
build before the two-owner index did the same (0.46-0.71), and so did
KV events off (0.71-0.87), `gate=0.5` (0.72-0.79) and prefix-only
scoring (0.74-0.85). Now a normal request whose pick matches at least
half its prompt stays and queues in the engine, as llm-d and vllm-router
do (`server::kv_moves`); cold and sheddable picks still move to headroom.
Hit and throughput match vllm-router on every run.

`pabs=0.5` (dual-term prefix score) gave no gain on many-prefix (0.357 vs
0.365); its multiturn runs predate the fix, so they show the reroute
churn, not the score. The default stays `pabs=0`.

Kind full suite with the change (`h2h-warmstay`, 3 runs, req/s cam-router /
llm-d): mixed 238/180, partial 180/145, skewed 231/207, overload 249/243,
many-prefix 140/142 (hit 0.915/0.912; within the 8-run spread above),
multiturn 65/52. No change from the run before.

The bench trace now has a `req` column (request index), so multiturn
sessions (`req % sessions`) can be followed turn by turn.

## Partial cell: the 0.911 vs 0.916 hit gap, 2026-12-07

Not a routing loss. The sims' token counters (`h2h-twoowner-all`,
identical in all 3 runs of each router) give 16,512 queried tokens for
both routers. cam-router missed 1,472 and llm-d 1,392. The 80-token
difference is one cold request: every prompt shares an 80-token head,
cam-router spreads the four groups over all four engines (about 3,760
hits each), so each engine pays the head once, and llm-d left one of the
four engines idle (0 queries), so it paid it three times. The fourth warm
engine is why cam-router serves 181 req/s against llm-d's 137 on the same
cell. Nothing to change.

## vllm-router on real vLLM, Mac Metal, 2026-12-07

First comparison with vllm-project/router on real engines. Two vllm-metal
engines (Qwen3-0.6B, capped: `--gpu-memory-utilization 0.2
--num-gpu-blocks-override 584 --max-model-len 4096`, about 9k cached
tokens each), restarted before every router so each starts cold. Same
engine flags for every router: `--prefix-caching-hash-algo sha256_cbor`,
`VLLM_KV_EVENTS_USE_INT_BLOCK_HASHES=0`, per-engine live and replay event
ports, `--enable-scale-out` (vllm-router's render endpoint). vllm-router
is the `vllm/vllm-router:nightly` image in Docker, cam-router the release
binary on the host (`TOKENIZE_REMOTE=1`, per-backend `kv_events`); the
Docker hop costs ~1 ms against seconds of engine time. Bench: chat,
streaming, 200 requests at concurrency 8, `--max-tokens 32`. Hit rate is
the engines' own `vllm:prefix_cache_hits/queries` over the cell.
Raw: `bench-results/metal-vs-vllm-router*`, `metal-cam-*`.

many-prefix (60 Zipf(1) prefixes of ~520 tokens; the fleet caches about
a third of them):

| router | runs | hit (range) | req/s | p50 / p95 ms |
|---|---:|---|---:|---|
| cam-router | 8 | 0.359 (0.319-0.383) | 2.47 | 3080 / 5224 |
| vllm-router cache_aware | 4 | 0.377 (0.362-0.396) | 2.51 | 3080 / 5311 |
| vllm-router kv_aware | 4 | 0.239 (0.218-0.277) | 2.16 | 3651 / 5376 |

cam-router and cache_aware are within run-to-run noise; both beat
kv_aware by 12-14 points of hit rate and 14-16 % throughput. kv_aware
did score from engine events (388 of 400 decisions `prefix_cost`, both
sources in `exact` recovery state); its cost, (uncached + in-flight
tokens) x (load + 1), moves prefixes for small load gaps and thrashes
caches this small.

Tried on cam-router, no gain: `gate=0.5` (0.361/0.365, same), turning
KV events off (0.343/0.380, same: the router then keeps each prefix on one
engine, 2 of 49 on both instead of 21, but a clean split does not help
when each engine holds ~11 prefixes), `queue=1` (0.206/0.226, worse:
hot prefixes pile onto one engine and thrash it).

multiturn (16 chats of growing history) overflows these caches for every
router (hit 0.00-0.04), so it measures queueing: all three serve 200/200
at 1.85-1.87 req/s, p95 7.9-8.8 s, once cam-router stopped shedding
normal requests on KV pressure. Before that fix cam-router answered 123
of 200 with 429 `saturated` (every engine's KV usage at or over 0.9)
where vllm-router queued them in the engine; see `docs/system.md`,
KV-pressure reroute.
