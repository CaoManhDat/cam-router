# Roadmap: beating llm-d (on axes we choose and can prove)

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

"Better than llm-d" is not a feeling. llm-d is a broad ecosystem (Envoy +
EPP + Gateway API + LWS + NIXL + Wide-EP + a dozen scorers). We will not
out-scope it. We beat it where a single-binary router has a structural
edge, and we reach parity on the scheduling core so the comparison is fair.

## Definition of done ("better than llm-d")

All five must hold, measured on the same backends and workloads:

1. **Quality parity or better.** On a shared harness (both routers in
   front of the same simulated vLLM fleet — `llm-d-inference-sim` and our
   mock — and later real vLLM), cam-router's p50/p99 TTFT and prefix-hit rate
   are ≤/≥ llm-d's default `prefix-cache + queue + kv-utilization` profile
   on `skewed`, `partial`, `mixed`, and overload workloads.
2. **Lower overhead.** Router-added latency (p50/p99, req/s per core)
   measurably below Envoy + ext-proc EPP. One process, no gRPC hop.
3. **Simpler to run.** One binary + one optional Redis; `kubectl apply` of
   ≤5 manifests vs llm-d's Gateway + EPP + CRDs + Helm. Counted, not claimed.
4. **Scheduling-core parity.** Composable Filter → Score → Pick with
   weighted 0–1 scorers and per-profile weights; priority/fairness flow
   control; P/D decider that skips prefill on cache hit.
5. **Real-hardware numbers.** One paid GPU run grounds the curves
   (`gpu-runbook.md`) and reruns the head-to-head on real vLLM.

## Phases (in order)

### P1 — Scheduling core parity (no GPU)

Status: scorer pipeline landed (`src/policy/pipeline.rs`, 15 unit tests),
including presets for the existing policies. Benched on the mock fleet
(`scripts/bench-policies.sh`, 3 repeats, medians in
`bench-results/pipeline*/summary.md`): first run lost on skewed (hit
0.906 vs prefix_affinity 0.969) because min-max queue normalization
outvoted partial matches; with cap-relative queue (v2) it matches
`prefix_affinity` (skewed 0.969 vs 0.965, p95 34 vs 34ms) and wins the
overload size-skewed p95 (340 vs 415ms). The normal/size-skewed KV sheds
(medians 3 vs gate 0, really runs of 3/3/21 vs 32/0/0) were a router bug:
the selection filter excluded backends only at kv >= 1.0 while the server
shed at 0.9, so a hot owner in between was picked and then shed. A
would-be KV shed now reroutes to any backend with headroom first (cold
and sheddable picks only since 2026-12-08: a warm pick stays and queues).
Flow control (including per-band TTL), the skip-prefill decider, and the
dual-term prefix score are implemented. Flow control benched
(`bench-results/p1-batch`): high-priority p95 313 → 155ms, quiet-flow p50
120 → 59ms with the gate on. P/D decider and dual-term curve are
unit-tested only (no P/D fleet in the bench script).

- **Scorer pipeline (done).** The `pipeline` policy has ordered filters
  (health, role, saturation, affinity gate) → weighted scorers each
  normalized to 0–1 (prefix, queue, kv-utilization, token-load, tier) →
  picker (argmax / lottery / top-k random). It is configured per profile in
  YAML/CR; existing policies are available as pipeline presets
  (`preset=affinity|strict|load|tokens|lottery|cache`).
- **llm-d-shaped prefix score (done).** Dual-term normalized curve
  `(1-w)·blocks + w·min(1, tokens/scale)²`.
- **Priority + fairness (done).** `x-cam-router-priority` / `x-cam-router-flow`
  headers → priority bands, per-flow round-robin within a band, and per-band
  TTL via `FLOW_TTL_MS`, building on the broadcast late-binding wait.
- **P/D prefix decider (done).** Skips remote prefill when the decode pod
  already holds ≥ threshold of the prefix.

### P1.5 — Feature parity (done)

- Flow-gate metrics: per-priority queue depth, dispatched total, and sheddable shed reason.
- Per-priority queue TTL via `FLOW_TTL_MS`.
- Session affinity via `x-cam-router-session`, `SESSION_TTL_SECS`/`SESSION_MAX`, and Redis cross-replica sync (`REDIS_URL`).
- Prompt extraction for `/v1/completions` and Anthropic `/v1/messages`.
- Pipeline presets: `preset=affinity|strict|load|tokens|lottery|cache`.
- Multi-model routing: backend `/v1/models` discovery and fail-open model filtering.
- Context-length filter: `max_model_len` from `/v1/models`; requests skip backends too small for prompt + max output.
- Burst guard via `BURST_MAX`/`BURST_WINDOW_MS`.
- Redis-persisted batch jobs via `REDIS_URL` and `BATCH_TTL_SECS`.
- Model aliases and weighted traffic splits via `MODEL_ALIASES`, with `x-cam-router-model` on resolved responses.
- Router overhead micro-bench in `docs/overhead.md`.
- End-to-end feature smoke in `scripts/smoke-features.sh`.

### P1.6 — Large-fleet readiness (done, mock/kind only)

What changes at frontier-lab scale (thousands of TPU/GPU replicas, 1M
contexts, agent traffic), each with a test and a mock or kind number in
`system.md` / `benchmark-log.md`:

- Best-fit context pools: short requests prefer the smallest `max_model_len`
  that fits and spill when saturated, so long-context replicas stay free.
- Multi-host replicas: LeaderWorkerSet workers are skipped, only leaders serve.
- Slow-replica ejection: ITL above `SLOW_EJECT_FACTOR` x the role median.
- Whole-prompt prefix chain with log-spaced checkpoints (1M chars in ~2 ms);
  index capacity 100k (`PREFIX_CAPACITY`).
- Bounded load: hot shared prompts replicate (agent h2h: +39 % req/s, p99
  -35 % vs llm-d).
- Mixed hardware: load weighed by scraped KV capacity (+15 % req/s on an
  8/8/2/2 mock fleet).
- Telemetry scraped 64 backends at a time; auth/trace/request-id forwarded;
  predictive KEDA trigger for slow cold starts; client disconnect cancels the
  upstream request (stream and non-stream, mock-proven).

### P2 — Head-to-head harness (no GPU, kind)

- `k8s/h2h/`: same `llm-d-inference-sim` fleet behind (a) llm-d EPP +
  Envoy, (b) cam-router. `scripts/h2h.sh` drives `bench` against both, all
  workloads, N repeats, writes `bench-results/h2h/`.
- Overhead micro-bench: cam-router alone is measured against a direct-to-mock
  baseline (`docs/overhead.md`: ~0.2 ms p99 added, ~0.11 ms CPU/request on a
  shared laptop). The llm-d side is still to do: null backend, router-added
  p50/p99 and req/s/core for both.
- Published `docs/notes/benchmark-log.md` with raw JSON in `bench-results/h2h/` (3 repeats).
  cam-router wins all three normal cells (−10–25% p50, −14–38% p95, +8–26%
  req/s) and the overload tail (−18% p99); overload p50 is a tie. The
  harness found three router issues (TCP_NODELAY, queue scorer shape,
  queue floor), all fixed.
- Overhead vs llm-d on the same cluster (`docs/notes/benchmark-log.md`): cam-router adds
  +0.80 ms p50 vs +3.34 ms, ~3x req/s, ~5.6x less CPU per request.
  Deployment size counted: 6 objects / 1 container vs 7 / 2 (standalone).
- Live checks done on kind: 2 replicas + Redis (sessions, batches, prefix
  sync; `scripts/kind-redis-check.sh`), ZMQ KV events from 4 sim pods into
  one bind socket (`ZMQ_KV_BIND`).
- P3 is scripted and rehearsed: `scripts/gpu-bootstrap.sh` +
  `scripts/gpu-run.sh` (see `gpu-runbook.md`). Open for P3: re-sweep
  `qfloor` on real vLLM batch sizes (part of the run).

### P3 — Paid GPU run

Existing `gpu-runbook.md`, extended with the h2h rerun on real vLLM.
Tag `v1.0`.

### P4 — Post-v1.0 differentiators (only if P1–P3 land)

- Hierarchical regional→local routing: DONE as a hub cam-router over child
  routers with rendezvous session owners (`scripts/smoke-hub.sh`).
- SLO-headroom filter: DONE on measured TTFT/ITL (`x-slo-ttft-ms`).

## Non-goals (unchanged)

Wide-EP, LoRA residency, full non-vLLM parity (SGLang and trtllm-serve
load/KV metrics are parsed; their KV events and cache counters are not), auth/tenancy at the edge,
real RDMA transfer. Listed in `gaps.md` as OUT; not counted against us.
