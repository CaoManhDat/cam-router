# cam-router ↔ llm-d gap register

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

Source of truth for "what's missing". Researched against llm-d
(`llm-d/llm-d-inference-scheduler`, re-checked on GitHub main 2026-12-03, and
the `llm-d/llm-d` guides: EPP in `pkg/epp`, scheduling
plugins in `pkg/epp/framework/plugins/scheduling/{filter,scorer,picker}`,
disagg handler in `profilehandler/disagg/`, KV index in `pkg/kvcache`,
events in `pkg/kvevents`, flow control in `pkg/epp/flowcontrol`, drop-reason
contract in `pkg/common/error/error.go`, role label in
`.../filter/bylabel/roles.go`).
Status: DONE · PARTIAL · BLOCKED (needs paid hardware) · OUT (by decision). Every PARTIAL row is BLOCKED in its Next column. Details of finished items live in `system.md`.

## Router — scheduling

llm-d runs Filter → Score → Pick per request, multiple weighted scorers
(Σ weight_i × score_i, each 0–1, per-profile weights), pluggable pickers.
Ours is one hardwired scorer per policy + lottery/argmax pick.

| llm-d capability | cam-router status | Gap | Next |
|---|---|---|---|
| Filter stage (health, label-selector, SLO-headroom, prefill/decode roles) | DONE — health (passive outlier ejection + slow-replica ITL ejection + panic-mode fail-open), model filter, context-length filter with best-fit pools (`CONTEXT_POOLS=strict` = no spill), role filter for P/D, prefix-affinity gate, utilization caps, LWS leader-only, SLO-headroom on measured TTFT/ITL (`x-slo-ttft-ms` / `x-slo-tpot-ms`), cluster/topology preference (`x-cam-router-cluster`, `LOCAL_CLUSTER`), per-pod session cap | — | — |
| prefix-cache-scorer (longest *consecutive* prefix, normalized 0–1) | PARTIAL ≈85% — rolling chain hash implies consecutiveness, matched/total ratio, 16-token blocks via real tokenizer when `TOKENIZER_PATH` set (char fallback otherwise). Dual-term curve in `pipeline` via `pabs`/`pscale`, default 0.3/256 (kind multiturn: turn-1 owners stop moving; Metal many-prefix at pabs=0.5: no change); standalone `prefix_affinity` remains unnormalized | S | BLOCKED: curve grounding needs a paid GPU run |
| queue-scorer / running-requests / load-aware / active-request scorers | DONE — `effective_load = max(local,running) + waiting` ≈ load-aware + running composite; `inflight`/`inflight_tokens` gauges are the tracked active counts; `load_norm` normalizes by cap (not min-max across set). No idleThreshold curve | S | OUT: idleThreshold curve only if herding is observed |
| token-load-scorer (inflight + uncached tokens vs threshold) | PARTIAL — `token_load` policy (fewest estimated inflight tokens, chars/4 at pick, tracked on Guard, `cam_router_inflight_tokens` gauge); unit + pressure-smoke proven (1 vs 7 sheds, p50 854 vs 2416ms). No threshold curve, no backend-reported uncached counts | S | BLOCKED: backend-reported uncached tokens need a paid GPU run |
| kv-cache-utilization-scorer (avoid fragmentation) | DONE — fresh `kv_perc` penalty in score + shed at threshold. No `1-kv` normalized curve, no multicluster twin | S | BLOCKED: curve grounding only (paid GPU run) |
| latency-scorer (predicted headroom) + latency-observation-scorer (measured load curves) | DONE (measured, not trained) — engine TTFT and ITL per scrape interval gate requests that carry an SLO; the unwired mock-model predictor was removed. No xgboost model: llm-d's assumes a homogeneous pool | — | — |
| Weighted scorers (score×weight summed, per-profile) | DONE — `pipeline:<spec>` policy composes 5 normalized 0–1 scorers (prefix, queue, tokens, kv, tier) as a weighted mean + affinity-gate filter + max/random picker, per profile via the policy string (unit-tested, not yet benched). Other policies remain single-scorer, weights file-configurable; `score_snapshot` is already a Σ blend for affinity/weighted_random. Named `profiles:` bundles (policy + weights + limits, `profile:<name>` in file/env/CR, hot-reloadable) live, smoke-verified. per-request profile via `x-cam-router-profile` | S | — (per-request profile via `x-cam-router-profile`) |
| ProfileHandler (single vs disagg two-profile: decode primary + prefill in header) | PARTIAL — `pd_aware` mirrors the shape (decode-side decision with prefill-holder source + `transfer pair`) + prefix-based skip-prefill decider (streamed decode match >= `SKIP_PREFILL_RATIO` = 0.8, no transfer/prefiller header; unit-tested, not benched). Decode-first since 2026-12-10: split on uncached tokens (`PD_MIN_UNCACHED`), P in D's cluster, no split when it misses `x-slo-ttft-ms`. Missing: encode (E/PD) stage for multimodal; left out because vLLM's encoder proxy rewrites each media item into `ec_transfer_params`, behavior we would copy and track, and it needs a GPU | M | BLOCKED: real transfer needs GPUs |
| Session affinity | DONE — `x-cam-router-session`, else Claude Code / OpenCode / Codex session headers; sticky table, Redis cross-replica sync, `SESSION_CAP` per-pod admission, `SESSION_RENDEZVOUS` cross-cluster owner; sticky backend honoured only inside the request's candidate set | — | — |
| LoRA affinity/residency, MM embeddings cache | DONE (router side) — LoRA: `vllm:lora_requests_info` parsed per backend; prefer pods where the adapter is GPU-resident, else (adapter loaded on demand) pods with a free slot. MM: image/audio/file blocks hashed into the prefix chain, so a cache hit needs the same media. Dynamic adapter loading (`LORA_ADAPTERS`, `/v1/load_lora_adapter` on the picked engine) built, fake-engine tested. Not done: per-block media hashes matching vLLM KV events | — | BLOCKED: live check needs a LoRA/vision engine |
| context-length-aware | DONE, ahead — limits learned from vLLM `max_model_len` (no pod labels to keep in sync), best-fit pools, strict mode | — | — |
| Topology-affinity, endpoint-attribute, attribute-weight, header-label-affinity, header-selected profile | DONE — `x-cam-router-cluster` / `LOCAL_CLUSTER` prefers a cluster tag and spills when full (the attributes we track are cluster, role and model, all filterable); `x-cam-router-profile` picks a named profile per request; KV-capacity weighting covers mixed hardware | — | — |

## Router — flow control

llm-d shifts queuing to the EPP: priority bands × fairness flows, TTL, saturation-gated dispatch.
Ours: one global flow gate per router (priority band, then flow round-robin,
then FIFO) with late binding; not shared across router replicas.

| llm-d capability | cam-router status | Gap | Next |
|---|---|---|---|
| Centralized queue + TTL + late binding (avoid scheduling regret) | DONE (per router) — one global flow gate per router orders every waiter across all backends (priority band, then flow round-robin, then FIFO); only the head may take a slot and new arrivals queue behind equal-or-higher waiters; late binding re-selects the backend at dispatch (A/B p95 5984→3015ms); per-priority TTL via `FLOW_TTL_MS`. Not shared across router replicas (each replica has its own gate) | — | — |
| Priority bands + FairnessID/FlowKey + InferenceObjective | DONE — `x-cam-router-priority` bands + `x-cam-router-flow` round-robin within a band (unit-tested, not benched). No InferenceObjective CRD; per-band queue TTL via `FLOW_TTL_MS` | M | OUT: no InferenceObjective CRD; headers + `FLOW_TTL_MS` cover it |
| Saturation detectors (utilization composite vs concurrency burst-guard vs combined max) | DONE — `saturation_of` composite `max(inflight/cap, kv, waiting/cap)` observed per pick (`cam_router_saturation`), KV term gates queue admission (shed-fast, never wait), burst guard (`BURST_MAX` dispatches per `BURST_WINDOW_MS`) excludes recently-bursting backends with panic-mode fail-open (`cam_router_burst_rate`). No normalized curves | S | BLOCKED: curve grounding only (paid GPU run) |
| FailOpen/FailClose (EPP down → Envoy bypasses or fails) | N/A by architecture — no separate scoring service to go down; monolith serves or 503s on its own | — | — |
| Flow metrics (queue depth/duration, saturation gauge, revocations) | DONE — router `queue_depth` / `queue_wait_seconds` / `saturation` live (smoke-verified); burst guard (`BURST_MAX`) now gates selection. Revocations N/A by architecture (no central queue holding requests to revoke) | S | — |

## Router — proxy + handling + data

| llm-d capability | cam-router status | Gap | Next |
|---|---|---|---|
| EPP response post-processing (streaming mode) | Out by architecture — insertion is chained Envoy → cam-router upstream, never a scoring interface; SSE relayed raw, no post-processing hook | — | — |
| Request parsers (OpenAI + Anthropic + SGLang/vLLM HTTP + vLLM gRPC + VertexAI) | DONE — OpenAI chat + completions + Responses + embeddings + Anthropic Messages JSON (`GET /v1/models` lists backend models + aliases), lenient-parse-then-proxy (unknown shapes pass through, routed without content signal); no SGLang, VertexAI, or vLLM gRPC parsers | S | OUT: SGLang/VertexAI/gRPC parsers only if that API surface is needed |
| Data layer: Kube API watch (InferencePool + Pods) | DONE — Pod watch ✓ (+30s resync against LIST/watch gaps), own InferencePool CRD + hot-reload ✓ (kind-verified), cross-replica prefix sync ✓ (Redis pub/sub + boot seed, kind-verified 2-replica: n=16 1.0 vs 0.375). Model-aware filtering via `/v1/models` discovery is live (fail-open for unknown ids); model aliases with weighted target selection, top-level model rewrite, target filtering, deterministic session assignment, response target header, and config-bounded counter are live (`model_aliases` / `MODEL_ALIASES`, pool-CR hot-reload); missing vs llm-d: peer discovery. Compat notes: own CRD is a `cam-router.ai` superset of membership; upstream `inference.networking.k8s.io/v1` InferencePool readable via `POOL_API` (membership only, all targetPorts = one backend per port, kind-verified); role read from `cam-router.ai/role`, else llm-d's `llm-d.ai/role` (`both`/unknown = coupled) | S | OUT: peer discovery not needed (Redis bus) |
| Data layer: backend telemetry extractors | PARTIAL — scraper + event ingest live, source shape verified, router-estimated inflight tokens tracked (`cam_router_inflight_tokens`); live confirm is the paid run. Missing backend-reported extractors: inflight tokens, LoRA active/waiting, DCGM GPU attributes | S | BLOCKED: live confirm on paid GPU; DCGM out |
| EPP config (`EndpointPickerConfig`, restart-required) | DONE — YAML file (boot) + InferencePool CR hot-reload (no restart), including the scrape interval; named `profiles:` bundles (policy + weights + limits) in file/env/CR. Missing: parser list (fixed three-shape set by decision), histogram buckets (defaults fit ms-scale). Flow-control knobs (`max_inflight`, `queue_wait_ms`, `kv_shed_perc`) exist flat by design, not EPP-shaped | S | — |
| Session/fairness/SLO stamps (session-token, fairness-id, ttft/tpot-ms headers) | DONE — `x-cam-router-ttft-ms` (stream) + `x-cam-router-e2e-ms` stamped per response (smoke-verified both paths); session (`x-cam-router-session`) and fairness/tenant (`x-cam-router-flow`) keys live, per-tenant inflight caps via `FLOW_LIMITS` (429 over cap, stream slot held to last chunk; unit + local smoke) | S | — (SLO budgets via `x-slo-ttft-ms` / `x-slo-tpot-ms`) |

## KV cache management

| llm-d capability | cam-router status | Gap | Next |
|---|---|---|---|
| approx producer (64-token blocks, rolling chain, LRU, match-ratio score) | DONE — 16-token blocks (tokenizer) / 256-char fallback, rolling blake3, ratio score, cross-replica sync live. Deltas: global 100k-cap store (`PREFIX_CAPACITY`; oldest-first, speculative entries evicted before confirmed), whole prompt chained with log-spaced checkpoint depths with `confirmed` flag, two owners per block (latest and previous, so a spilled hot prefix stays warm on both), not a per-server LRU; no local TTL | S | BLOCKED: grounding only (paid GPU run) |
| precise: TokenProducer (exact IDs via render endpoint) | DONE — `TOKENIZE_REMOTE=1`: model chat template rendered in-process (token-identical to vLLM 0.34 incl. tools), engine `/tokenize` as fallback | M | — |
| precise: KVEvents (BlockStored/BlockRemoved/AllBlocksCleared) | DONE — `POST /kv-events` and native ZMQ gateway; observed live on real vLLM (CPU and Metal), decoded and mapped to the right backend with the Qwen3 tokenizer (`docs/notes/benchmark-log.md`) | — | — |
| precise: Index backends (in-mem 2-level LRU, ristretto, redis) | DONE — DashMap + `confirmed` flag + event-driven expire + per-server eviction quota (flood backend donates victims); not yet 2-level LRU / ristretto / redis-index | M | OUT: DashMap + Redis sync replace ristretto/redis-index |
| precise: speculative indexing with TTL (confirm or expire) | DONE — speculative record + event confirm/expire live over HTTP ingest and native ZMQ. unconfirmed entries expire after `SPECULATIVE_TTL_MS` (off by default: without events nothing is ever confirmed) | S | — (`SPECULATIVE_TTL_MS` expires unconfirmed entries) |
| precise: tier-weighted scoring (gpu=1.0, cpu=0.8, storage=0.6, shared=0.4, object=0.2) | DONE (per backend) — `prompt_tokens_cached_by_source` weighted by the same curve (device/host/disk/p2p/other). Per-block tiers wait on KV events that carry a medium | — | — |
| Offloading (CPU/SSD tier) / P2P sharing | PARTIAL — design recorded (`docs/notes/offloading.md`): tier field + 5-tier curve + eviction order + knowledge-vs-byte P2P split. No code (needs backend tier signals + NIXL) | M/L | BLOCKED: needs a tiered backend + NIXL (paid GPU) |

## Model servers / Disaggregation / Orchestration / Autoscaling / Batch

| llm-d capability | cam-router status | Gap | Next |
|---|---|---|---|
| vLLM as white box | PARTIAL+ — live on real vLLM: Metal (0.34, Qwen3-0.6B) and 2x A6000 (Qwen3-8B); `/metrics` parsed (now incl. TTFT), ZMQ KV events + tokenizer hash mapping live (`docs/notes/benchmark-log.md`). Not yet: calibrated mock constants | S | BLOCKED: paid GPU run |
| vLLM-Neuron plugin (Trainium/Inferentia, Beta) | BLOCKED — same OpenAI API + `/metrics` + prefix-cache + P/D surface in principle (`vllm-project/vllm-neuron`); parser tuned to GPU vLLM V1 names, Neuron parity unverified, no Neuron hardware here | M | BLOCKED: needs Trainium hardware |
| SGLang / TRT-LLM | PARTIAL — load and KV metric names parsed (protocol names, unit-tested, no live engine), `METRICS_PATH` for trtllm-serve; prefix counters, ITL ejection, KV events vLLM-only | S | BLOCKED: needs a live engine |
| P/D split + transfer-cost routing | PARTIAL — mock P/D: role-labeled pools, `pd_aware` (holder + cheapest executor, transfer-vs-recompute), `transfer_seconds{pair}`, mock sleeps the estimate. Real NIXL grounding: nixl-first / mooncake-fallback allowlist | M | BLOCKED: paid GPU run |
| Real RDMA transfer (NIXL/Mooncake) | PARTIAL — NIXL handoff ran on 2x A6000 (2026-12-05): D skipped its prefill, replies correct; transfer host-staged at ~35 MB/s (UCX not on CUDA IPC). `pd_aware` stops pulling once pulls are measured slower than prefill | L | BLOCKED: UCX transport tuning on a GPU box |
| Per-accelerator transfer cost (NIXL vs Neuron interconnect) | BLOCKED — single `TRANSFER_MS_PER_KB` for all backends; Neuron P/D moves KV over Neuron interconnect, not NIXL, so one constant can't cover a heterogeneous fleet; needs per-accelerator (or per-pair) cost table grounded per hardware | M | BLOCKED: needs real hardware per accelerator to ground |
| Wide EP (MoE) | OUT | L | out of scope |
| LWS / DisaggregatedSet | PARTIAL — discovery routes only to LWS group leaders (`worker-index` 0, unit-tested); no LWS manifests applied on kind | S | BLOCKED: needs a real multi-host run |
| KEDA + EPP metrics / SLO-aware autoscaling | VERIFIED on kind (Ryzen, cluster B): overload bench on the P/D decode pool drove `decode` 1→4 via the ScaledObject (`queue_depth` + shed-rate triggers), then back to 1 on cooldown — full loop closed (`scripts/kind-keda-verify.sh` reproduces it). Scale to zero: engine fleet 0 <-> 4 on arrivals + `queue_depth` (`k8s/autoscale/scale-to-zero`, `scripts/kind-s2z-verify.sh`), kind-verified: with the hold (`COLD_START_WAIT_MS`) the first request is served after 10 s, 0 rejected, back to 0 on idle. Base image kind-verified earlier (rollout clean, router 200, skewed 112/128 @ 0.93 hit = historical baseline, new series live, pool CR hot-reload observed) | M | BLOCKED: grounding needs a paid GPU run |
| Batch gateway / async processor | DONE — in-router async skeleton: submit/poll/cancel, `serve_one` per item (identical routing+metrics), 32-item cap, parallel dispatch (width 4). Redis-persisted status snapshots survive router restarts and support cross-replica reads; stale remote running jobs are claimed (`SET NX`) by the first replica that reads them and resumed there: unfinished items rerun under the same id (request bodies stored at submit). Local e2e: router killed at 4/8, another router resumed to 8/8 after the 60 s staleness window. A 30 s Redis sweep per replica also resumes jobs nobody polls (e2e: first read 100 s after the kill already 8/8) | S | — |

## Newer llm-d features (re-checked 2026-12-03), ranked for a frontier-lab fleet

"Anthropic fit" weighs public facts: Claude Code-scale agent traffic, a
0.1x price on cached input (prompt caching, 5 min / 1 h TTL), mixed
Trainium/GPU/TPU fleets, multi-region serving on several clouds, and the
Sep 2025 postmortem (context-pool misroute, platform-specific bugs).

| llm-d capability | cam-router status | Anthropic fit | Why |
|---|---|---|---|
| Agent-session admission (`thunderagent`, `agent-identity`: session ids from Claude Code / Codex / OpenCode headers, cap resident sessions per pod so KV is not thrashed) + `turn-priority` fairness | DONE — harness session headers read and forwarded, `SESSION_CAP` per pod (fail open when all full); turn priority via `x-cam-router-priority` bands | **High** | agent sessions resend whole histories; an evicted session turns every turn into a full prefill, which the cached-input price makes the costliest miss |
| Tiered prefix cache (GPU/CPU/storage tier scoring, LMCache) + `selectivekv` per-request load/offload policy | DONE router side — 5-tier weighted cache score. Per-request offload is an engine connector setting (LMCache): BLOCKED on a real tiered backend (paid run) | **High** | 1 h cache TTL implies blocks outlive HBM; routing must know which tier holds them |
| Multi-cluster hub routing + `rendezvous` (session pinned to one cluster, failover) | DONE — hub cam-router over child routers (child load from `cam_router_inflight` / `queue_depth`, session headers forwarded), `SESSION_RENDEZVOUS=1` HRW owner; `scripts/smoke-hub.sh` verifies on mocks | **High** | multi-region, multi-cloud serving; capacity moves between clusters |
| Real P/D disaggregation (NIXL, no sidecar) | PARTIAL — `PD_CONNECTOR=nixl` verified end to end on 2x A6000; fast transfer pending UCX tuning; the policy falls back to recompute while pulls are slow | **High** (engine + router) | at frontier scale prefill/decode split is standard |
| Real-hardware E2E per accelerator (GPU, TPU, AMD, Intel CI) | BLOCKED — needs paid hardware per platform; mocks, kind and 2x A6000 so far | **High** | postmortem: each platform fails differently; validate per platform |
| Predicted-latency routing (online xgboost TTFT/TPOT, per-request SLO) | DONE (measured) — per-request `x-slo-ttft-ms` / `x-slo-tpot-ms` on engine-measured latency | Medium | useful for long decode, but llm-d says it assumes a homogeneous pool, which a mixed fleet is not |
| Topology affinity | DONE — cluster preference with spill | Medium | matters for KV transfer locality (TPU slices, racks) once P/D is real |
| DCGM GPU telemetry source | OUT — NVIDIA-only; engine metrics already give load and KV | Low | NVIDIA-only; TPU/Trainium need their own sources |
| Header-selected profile, endpoint-attribute, header-label affinity, no-hit LRU, eviction | DONE — `x-cam-router-profile`, cluster/role/model filters, no-hit LRU in `prefix_affinity`, eviction of sheddable requests in prefill | Low | convenience; covered by policy strings and aliases |
| LoRA residency, multimodal embedding cache | DONE router side — adapter affinity + free-slot preference; media hashed into the prefix | Low | no public sign of per-customer adapters; images are a small share of tokens |
| Outside the router: workload-variant autoscaler, fast model actuation (vLLM sleep/wake), rollouts, stateful Responses API, P2P weight loading | OUT by architecture — router side covered: KEDA autoscaling (+ predictive trigger), scale to zero, canary mirroring, weighted splits | Medium | deployment tooling; Anthropic would run its own |

## vllm-project/router gaps (2026-12-05)

| vllm-router feature | cam-router status |
|---|---|
| `kv_aware` cost: (uncached + active prefill tokens) x (running + 1) | DONE — pipeline `cost` scorer, `preset=cost`; active tokens = uncached tokens still prefilling (dispatch to first byte). Opt-in: on the kind sim it loses hit rate to the default under cache pressure, wins the overload p95 (`docs/notes/benchmark-log.md`) |
| Exact vLLM block hashes (render endpoint / `/tokenize`, ZMQ events with parents) | DONE — `TOKENIZE_REMOTE=1` routes on engine token IDs; continuation `BlockStored` events chain on `parent_block_hash` (before: re-hashed from the root and never matched) |
| RequestPool admission by KV-token capacity | DONE — `KV_ADMIT=1` |
| P/D with NIXL `kv_transfer_params`, no sidecar | DONE — `PD_CONNECTOR=nixl`; handoff verified on 2x A6000 (2026-12-05), transfer host-staged at ~35 MB/s pending UCX tuning |
| Progress-TTL program scheduling, calibrated prefill/decode cost models | OUT for now — needs agent-program ids (AgentInfer) and per-model calibration |

## Cross-cutting (out by architecture, not deferred work)

Edge concerns — TLS termination, auth, rate-limit, multi-tenancy/QoS —
belong at the cloud edge / front door (LB, API gateway), never in the
inference router. Internal routing operates on already-authenticated
plaintext inside the VPC, so these are permanent non-goals, not gaps.
GPU-measured numbers: the 2026-12-02 and 2026-12-05 runs on real vLLM are
in `docs/notes/benchmark-log.md`; everything else is simulator data.
