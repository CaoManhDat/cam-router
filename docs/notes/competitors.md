# Competitors converge on token-fair, replica-synced admission

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

**Status, 2026-12-06.** Since this survey, items 1-7 and 11-14 of the
ranked list below are built (see `docs/notes/status.md`, phases 1 and 3), and the
table's cam-router column is updated. Item 8 is partial: streamed requests
now count as router load until they finish (they used to stop counting
when headers arrived), so `queue`, `tokens` and `cost` see decode-phase
load live; output-length growth is not modeled. Item 15 is skipped on
purpose. The summary paragraph below describes the gaps as they stood
when the survey was written.

As of December 2026, cam-router already matches or beats the open-source field on prefix-aware routing, P/D-aware selection, session affinity, flow control within one replica and autoscaling hooks. Its real gaps sit in four areas. **First, admission state is not shared across router replicas**: llm-d router v1.1 now syncs priority bands and concurrency saturation between EPP replicas, so cam-router's per-replica gate and `FLOW_LIMITS` caps multiply with replica count. **Second, fairness is counted in requests, not tokens**: Dynamo measures deficit-round-robin credit in uncached tokens, and llm-d 1.1 and AIBrix ship token-weighted fair share. **Third, cam-router keeps no record of token usage**: it never reads the response `usage` block, so it cannot report or limit tokens per tenant. LiteLLM, SMG, AIBrix and Agent Router all settle limits against provider-reported usage. **Fourth, there is no cache-isolation key**: Dynamo, TRT-LLM, Mooncake, vllm-project/router and sgl-router scope the prefix index by `cache_salt`, tenant or LoRA, and cam-router's index is global. Each of the top six fixes is size S or M and can be verified on mocks or kind without a GPU. The GPU-bound gaps (decode-load modeling, DP-rank routing, peer KV fetch, encode disaggregation, gRPC engine transport) are worth less per unit of effort and wait on paid hardware anyway. cam-router has deliberately excluded client auth and token rate limiting from scope. Most of the field agrees, since the KV-aware routers (Dynamo, TRT-LLM, llm-d, Ray, vllm-project/router) leave both to a gateway. One distinction does matter: usage *accounting* is router-side data that only the router sees per backend, and it is not the same thing as rate-limit enforcement.

## The field splits into schedulers, control planes and gateways

The fourteen projects fall into three groups, and the comparison only makes sense within the right one. **KV-aware schedulers** decide which engine serves each token: Dynamo, the TRT-LLM disaggregated orchestrator, sgl-router, vllm-project/router and the llm-d router. **Control planes** wrap a router in CRDs, autoscalers and KV stores: AIBrix, Ray Serve LLM, production-stack and Mooncake. **API gateways** handle identity, money and providers but delegate scheduling: LiteLLM, Agent Router (formerly Envoy AI Gateway), kgateway and SMG at its outer layer. cam-router is a scheduler with a few control-plane hooks, so its peers are Dynamo, llm-d, sgl-router and vllm-project/router.

Three 2026 reorganizations change what the names mean. **GIE v1.6.0 moved the full EPP, body-based routing and the latency predictor to llm-d**, leaving GIE as CRDs, spec and conformance only ([GIE v1.6.0](https://github.com/kubernetes-sigs/gateway-api-inference-extension/releases/tag/v1.6.0)). **kgateway removed GIE support in February 2026** and now points AI users to agentgateway ([PR #13514](https://github.com/kgateway-dev/kgateway/pull/13514)). **SGLang v1.0.0 (2026-12-04) made the slim sgl-router its only router**: it serves one model, and the full gateway features moved to Shepherd Model Gateway (SMG) ([SGLang v1.0.0](https://github.com/sgl-project/sglang/releases/tag/v1.0.0); [SMG README](https://github.com/smg-project/smg)). Dynamo also deleted KVBM from `main` on 2026-11-20 and handed offload to engine connectors and a new KV Cache Runner ([PR #18651](https://github.com/ai-dynamo/dynamo/pull/18651)).

The scoring formulas have converged on one shape: uncached prefill work plus decode load, with tiered cache credit. Dynamo's cost is `prefill_load_scale × max(0, active_prefill + uncached − overlap_credit) + potential_decode_blocks`, with host hits credited at 0.75 and disk hits at 0.25 ([Dynamo routing concepts](https://github.com/ai-dynamo/dynamo/blob/main/docs/fern/pages/developer-guide/knowledge-base/modular-components/router/routing-concepts.md)). vllm-project/router uses tier penalties of 0.8, 0.6 and 0.3 ([kv_aware.md](https://github.com/vllm-project/router/blob/main/docs/load_balancing/kv_aware.md)). cam-router's `cost` preset and its 5-tier curve already sit in this family. The one term it lacks is decode load.

## Feature matrix across fourteen routers and gateways

Legend: **Y** = shipped; **P** = partial, experimental or narrow; **N** = not found in the sources read; **D** = delegated to another component. SMG and sgl-router share a column because SMG continues the old sgl-model-gateway; each cell names which one has the feature. GIE and kgateway are omitted: both are now spec or plain-Envoy projects with no inference data plane.

| Feature | Dynamo | TRT-LLM disagg | Mooncake | sgl-router / SMG | Ray Serve LLM | AIBrix | vllm router / prod-stack | llm-d router 1.1 | Agent Router | LiteLLM | **cam-router** |
|---|---|---|---|---|---|---|---|---|---|---|---|
| KV-event prefix index | Y radix | Y ZMQ | Y indexer only | Y both | P (via Dynamo) | Y | Y / P (LMCache) | Y | D | N | **Y** |
| Tier-weighted cache credit | Y per tier | N | Y (returns tiers) | P (indexer exp.) | P (CPU only) | N | Y / N | Y | D | N | **P** per backend |
| Uncached-token cost scorer | Y | N (requests) | paper only | Y (sgl-router) | Y (alpha) | P | Y / N | Y | D | N | **Y** `cost` |
| Decode-load term / OSL hint | Y | P (OSL priority) | paper only | P (decode vector) | Y | N | Y | P | D | N | **P** live stream load |
| Weighted multi-scorer composition | P (policy YAML) | N | N | N / P | P (custom class) | Y | N | Y | D | N | **Y** `pipeline` |
| Softmax/temperature pick | Y | N | N | N | N | P (top-k) | Y | Y | D | N | **P** lottery |
| Cold-burst hold (pending prefix / predict-on-route) | Y | N | N | Y (sgl-router) | N | N | N | Y speculative | D | N | **Y** speculative + tie-break |
| Session affinity, cross-replica | Y | Y | N | Y | Y | Y Redis | Y | Y | D | Y Redis | **Y** Redis |
| Agent program / session admission | Y thunderagent | N | N | N | N | N | Y Program sched. | Y | D | N | **Y** `SESSION_CAP` |
| LoRA residency routing | P (hash scope) | N | Y (scope) | P | Y | Y | Y / Y | Y | D | N | **Y** |
| Dynamic LoRA load/unload | N | N | N | N | Y | Y | N / Y | N | D | N | **P** load on demand |
| Cache isolation key (`cache_salt`/tenant) | Y | Y | Y | Y (sgl-router) | N | N | Y / N | P | D | N | **Y** per-salt index |
| Priority bands | Y strict tiers | Y (OSL-derived) | N | Y (SMG) | N | P (engine priority) | N / P | Y | D | P beta | **Y** + `ENGINE_PRIORITY` |
| Token-weighted fairness | Y DRR | N | N | N | N | Y vtc | N | Y weighted-fair-share | D | P dynamic limiter | **Y** uncached-token fair queue |
| Deadline/EDF ordering | Y EDF + drop | N | paper only | N | N | N | N | Y Beta | D | N | **Y** EDF + shed |
| Preempt lower-priority in prefill | N | P proto | N | Y (SMG) | N | N | N | Y | D | N | **Y** eviction |
| Cross-replica admission sync | P best-effort | Y coordinator | N | P (SMG mesh) | N | Y Redis | N | Y (new in 1.1) | D | Y Redis | **Y** HTTP gossip |
| Retry + circuit breaker | Y migration | N | N | Y both | P controller | Y | Y / P | Y health filter | Y fallback | Y | **Y** 503/429 retry + ejection + migration |
| Mid-stream request migration | Y | N | N | N | N | N | N | N | N | Y continuation | **Y** continuation |
| P/D with NIXL, no sidecar | Y | Y | Y transport | Y | Y | Y | Y / Y | Y | D | N | **P** verified, slow UCX |
| Conditional/skip-prefill decider | Y | N | N | N | N | N | N | Y | D | N | **Y** |
| Late decode pick / pair constraints | Y islands | N | Y paper | Y version groups | N | N | Y late pick | Y | D | N | **N** |
| E/P/D encode disaggregation | Y | N | N | Y (SMG) | N | N | Y | Y | D | N | **N** |
| DP-rank routing | N | N | N | Y | Y | Y | Y | Y | D | N | **P** port-level |
| Peer KV fetch credit | Y kvcr | N | paper only | N | N | N | N | Y p2p-cost | D | N | **N** |
| Autoscaling signal / KEDA | Y planner | P etcd scale | N | N | Y built-in | Y KPA/APA | N / Y KEDA | Y | D | N | **Y** KEDA + S2Z |
| SLA perf-model planner / GPU-mix optimizer | Y | N | N | N | N | Y exp. | N | P WVA | D | N | **N** |
| Multi-cluster / multi-DC routing | Y pool relay | N | N | N | N | N | N | Y rendezvous | Y fallback | P region | **Y** hub + HRW |
| Per-tenant token usage accounting | N | N | N | P (SMG settle) | N | Y TPM | N | N | Y | Y Postgres | **N** |
| Token rate limits (TPM/RPM) | N | N | N | Y (SMG, per instance) | N | Y Redis | N | N | Y | Y | **OUT** |
| Client auth | Y mTLS | P etcd auth | N | Y (SMG OIDC) | N | P | P key URL | P mTLS | Y | Y | **OUT** |
| OTel tracing / GenAI metrics | P | N | N | Y (SMG) | P | Y | N / Y | Y | Y | Y | **P** forwards `traceparent` |
| Router-side tokenize / template | Y | Y | N | Y | Y | P remote | Y | Y | N | N | **Y** in-process |
| gRPC engine transport | P KServe | Y | N | Y | N | N | Y | Y | N | N | **N** |
| OpenAI chat/completions/Responses/embeddings | Y | Y | N | Y | P | Y | Y | Y | Y | Y | **Y** (Responses stateless) |
| Anthropic `/v1/messages` (+ `count_tokens`) | Y + count | P | N | Y + count | P | Y | N / Y | Y | Y | Y | **P** no `count_tokens` |
| OpenAI Batch/Files API | Y | P | N | N | N | Y preview | N / Y | Y separate | P files | Y | **P** inline JSON batches |
| Stored Responses / MCP | N | P | N | Y (SMG) | N | N | P | P | Y MCP | Y | **OUT** |

Sources for the matrix cells are cited in the sections around it. The cam-router column comes from `docs/notes/gaps.md`, `docs/system.md` and `src/server.rs`.

## cam-router leads on agent sessions and verified P/D, lags on shared state

Several features that competitors list as headline items are already done in cam-router, and a few go further. **Cold-burst handling**: sgl-router's pending-prefix stake keeps a cold burst on one worker until KV events arrive ([sgl-router README](https://github.com/sgl-project/sglang/blob/main/sgl-router/README.md)), and Dynamo's predict-on-route side index closes the same race ([Dynamo config](https://github.com/ai-dynamo/dynamo/blob/main/docs/fern/pages/developer-guide/knowledge-base/modular-components/router/configuration-and-tuning.md)). cam-router's speculative index plus serialized tie-break covers both. **Bounded load**: SMG spills off the prefix holder past `balance_rel_threshold × mean` ([SMG load balancing](https://lightseek.org/smg/concepts/routing/load-balancing)). cam-router's bounded load (`max(qfloor, 2 × mean)`) is the same idea, and cam-router has benched it at 80 → 127 req/s on an agent workload. **Engine priority passthrough**: AIBrix rewrites a tier header into the body `priority` for vLLM's priority scheduler, but only to lower it ([AIBrix gateway plugins](https://github.com/vllm-project/aibrix/blob/main/docs/source/features/gateway-routing/gateway-plugins.rst)). cam-router's new `ENGINE_PRIORITY` copies the full signed band, so it is a superset. **Preemption**: SMG's TTFT-aware preemption cancels one lower-class request that has not yet sent a byte ([SMG priority scheduling](https://lightseek.org/smg/concepts/reliability/priority-scheduling)). cam-router's sheddable eviction already does this.

cam-router is also unusual in two ways. It is one of the few routers whose P/D handoff has been run end to end on real GPUs with a recompute fallback. And its scale-to-zero hold has been verified on kind. Ray Serve offers scale-to-zero ([Ray autoscaling](https://docs.ray.io/en/latest/serve/advanced-guides/advanced-autoscaling.html)), but none of the scheduler-class routers do.

The weakness is shared state. llm-d 1.1 added **cross-replica priority-band sync, peer-aware concurrency saturation, `Retry-After` on queue rejections and per-flow queue bounds by count and bytes** ([llm-d router v1.1.0](https://github.com/llm-d/llm-d-router/releases/tag/v1.1.0)). AIBrix syncs running-request and prefix state through Redis ([AIBrix v0.7.0](https://github.com/vllm-project/aibrix/releases/tag/v0.7.0)), and LiteLLM's limit counters are atomic Redis Lua scripts ([LiteLLM rate limits](https://docs.litellm.ai/docs/proxy/rate_limits.md)). cam-router syncs prefixes, sessions and batches through Redis, but its flow gate and `FLOW_LIMITS` are per replica. With three router replicas, a tenant capped at 8 really gets 24. Fairness has the same blind spot: Dynamo charges each class `max(1, isl − cached)` tokens of DRR credit ([Dynamo DRR](https://github.com/ai-dynamo/dynamo/blob/main/docs/fern/pages/developer-guide/knowledge-base/modular-components/router/deficit-round-robin.md)), while cam-router's round-robin across flows treats a 100k-token agent turn like a 200-token chat.

## Usage accounting is the gateway table stake cam-router can own

The gateways agree on what production needs: per-tenant token limits that **reserve an estimate at admission and settle against provider-reported usage**. LiteLLM reserves input plus `max_tokens` (default estimate 4096) and settles after the call ([LiteLLM rate limits](https://docs.litellm.ai/docs/proxy/rate_limits.md)). SMG does the same but per instance only, with "no distributed backend" ([SMG tenant rate limiting](https://lightseek.org/smg/concepts/reliability/tenant-rate-limiting)). Agent Router 1.3 charges zero at admission and real tokens at stream end, using CEL cost expressions that can weight cached input at 0.1 ([Agent Router QuotaPolicy](https://theagentrouter.ai/docs/capabilities/traffic/quota-policy)). AIBrix uses a fixed-window Redis TPM counter incremented after the response, which lets in-flight requests overshoot ([gateway_ratelimit.go](https://github.com/vllm-project/aibrix/blob/main/pkg/plugins/gateway/gateway_ratelimit.go)).

None of the KV-aware schedulers (Dynamo, TRT-LLM, llm-d, Ray, vllm-project/router) ship token rate limits. That supports cam-router's decision to leave enforcement to the edge. But every enforcing gateway needs usage data, and in-cluster only the router sees it per backend, per flow and per cached-versus-uncached split. Parsing the `usage` block (and the final SSE usage chunk) into a `cam_router_tokens_total{flow,model,type}` counter keeps cam-router out of the auth business. It still gives an edge gateway, a KEDA trigger or a billing pipeline the cached-input share that a 0.1× cached-token price turns into money. The same data feeds token-weighted fairness.

Cache isolation is the related security gap. Dynamo scopes cache identity with `x-tenant-id` and `nvext.cache_salt` ([Dynamo frontend config](https://github.com/ai-dynamo/dynamo/blob/main/docs/fern/pages/reference/components/frontend-configuration.mdx)). The Mooncake conductor keys its index by `(tenant_id, model, lora, block_size)` ([Mooncake conductor design](https://github.com/kvcache-ai/Mooncake/blob/main/docs/source/design/conductor/conductor-architecture-design.md)). vllm-project/router routes requests with an unknown salt with no cache credit ([kv_aware.md](https://github.com/vllm-project/router/blob/main/docs/load_balancing/kv_aware.md)). cam-router scopes its chain hash by `cache_salt` (and LoRA) on both sides: request chains and the engine's salted root events. A salted request only gets cache credit from blocks stored under the same salt (verified on vllm-metal, 2026-12-06).

## Ranked missing features by production value

The ranking weighs blast radius at production scale first (correctness and security across replicas and tenants), then measured or claimed latency and throughput wins, then effort. "GPU?" means whether a credible verification needs real accelerators; mocks and kind suffice where it says no.

| # | Missing feature | Why it matters | Effort | GPU? | Who has it |
|---|---|---|---|---|---|
| 1 | **Cross-replica flow-control sync** (shared band holds, per-flow caps and saturation via the existing Redis bus) | Per-replica caps multiply with replica count; a high band queued on replica A does not hold low bands on B | M | No (kind, 2+ replicas) | llm-d 1.1, AIBrix, LiteLLM, SMG mesh, Dynamo (best-effort) |
| 2 | **Per-tenant usage accounting** (parse `usage` incl. cached tokens and the final SSE chunk; counters by flow, model and type) | Basis for billing, token limits at the edge, cache-hit economics and fairness; only the router sees it per backend | S | No (mock emits `usage`) | LiteLLM, Agent Router, AIBrix, SMG |
| 3 | **Cache isolation key** (`cache_salt` / tenant / LoRA in the chain hash) | Prevents misrouting salted requests and a cross-tenant timing channel | S | No for routing; engine honoring the salt is already vLLM's job | Dynamo, TRT-LLM, Mooncake, vllm router, sgl-router |
| 4 | **Token-weighted fairness** (DRR charged in uncached tokens per flow) | Round-robin by request lets long agent turns starve chat tenants | S–M | No (mock skew bench) | Dynamo DRR, llm-d weighted-fair-share, AIBrix vtc |
| 5 | **Deadline ordering** (EDF on `x-slo-ttft-ms`, drop on expired deadline) | Turns existing SLO headers into queue order rather than only a filter | S | No | Dynamo EDF, llm-d EDF/SLO-deadline |
| 6 | **Broader retry policy** (retry 503/429 responses before first byte with jittered backoff; half-open probe after ejection) | Today: one retry, on transport errors only; engine 503s during rollouts reach clients | S | No | sgl-router, vllm router, SMG, LiteLLM |
| 7 | **OTel spans + GenAI metric conventions** (router span with pick reason, queue wait, TTFT) | Dashboards and traces that plug into standard collectors; cam-router only forwards `traceparent` | S–M | No | llm-d 1.1, Agent Router, SMG, AIBrix |
| 8 | **Decode-load term** (active decode blocks, optional OSL hint decaying to completion) | Long-decode agents pile KV on cache-hot pods; `cost` counts prefill only | M | Yes, to ground weights | Dynamo, vllm router, sgl-router, Ray KVAware |
| 9 | **Starvation promotion + per-flow queue bounds** | Strict bands can starve band 0 indefinitely; one flow can fill the queue | S | No | SMG, llm-d 1.1 |
| 10 | **P/D pairing constraints + late decode pick** (version/transport/topology match; pick D at prefill completion) | Mismatched pairs fail transfers; early D pick goes stale under burst | M | Yes | vllm router 0.1.18, sgl-router, SMG, Dynamo islands |
| 11 | **Mid-stream request migration** (replay prompt + emitted tokens to another engine) | Engine crash during a long agent decode loses the turn | M | No for logic (mock kill); GPU for cost | Dynamo, LiteLLM continuation |
| 12 | **DP-rank routing behind one port** | Wide-DP MoE engines expose ranks behind one port; port-level routing can't balance them | M | Yes (multi-GPU DP) | llm-d 1.1, sgl-router, vllm router, Ray, AIBrix |
| 13 | **Anthropic `count_tokens` + OpenAI file-based Batch API** | Claude Code calls `count_tokens`; standard batch clients expect `/v1/files` JSONL | S / M | No | Dynamo, sgl-router, SMG (count); Dynamo, AIBrix, LiteLLM (batch) |
| 14 | **Dynamic LoRA load/unload** (`/v1/load_lora_adapter` on miss) | Adapter not resident anywhere today falls back to load only | M | Yes (LoRA engine) | Ray, AIBrix, production-stack |
| 15 | **Output-length-predicted priority** (online ridge, shortest-first) | Shortest-job-first cuts mean latency for mixed traffic | M | No for logic; GPU to ground gain | TRT-LLM disagg |
| 16 | **SLA perf-model planner / GPU-mix optimizer** | Capacity sized to TTFT/ITL targets rather than queue depth; cheaper heterogeneous fleets | L | Yes | Dynamo planner, AIBrix GPU optimizer, llm-d WVA |
| 17 | **Peer KV fetch credit** (credit blocks fetchable from a neighbor) | Avoids recompute when a peer holds the prefix | L | Yes (NIXL fast path) | Dynamo kvcr, llm-d p2p-cost |
| 18 | **E/P/D encode disaggregation** | Vision prompts offload encoding to separate pods | L | Yes | Dynamo, SMG, vllm router, llm-d |
| 19 | **gRPC engine transport** (token-ID gRPC to engines) | Claimed ~8% throughput at concurrency 256 and up to 3.5× in one long-input case, vendor-reported | L | Yes | SMG, vllm router, sgl-router, TRT-LLM |
| 20 | **Compact multi-DC KV summaries** (Cuckoo-filter projection per pool) | Hub routes on cache without shipping every event across the WAN | M | No | Dynamo (experimental) |

Two features stay out by decision and should stay out: client auth plus token rate-limit enforcement, and stored Responses history plus MCP. Item 2 gives the edge everything it needs to enforce limits without pulling identity into the router. The gRPC throughput figures come from the SMG authors' own benchmark with no independent reproduction ([PyTorch blog](https://pytorch.org/blog/lightseek-smg/)), and the best case is a single FP8 70B long-input point. That is why item 19 ranks low despite the headline number.

## Conclusion

The competitive frontier has moved from *how to score a backend* to *how to keep admission correct when there are many routers and many tenants*. Every scheduler now has prefix scoring, KV events and session affinity. The 2026 releases of llm-d, Dynamo and AIBrix spent their effort on syncing state between replicas, token-denominated fairness and tenant scoping. cam-router's single-replica flow gate is well tuned, with benched wins in p95 and priority latency, but its guarantees only hold for one replica. So the highest-value next step is not a new scorer. It is making the existing gate, caps and fairness hold fleet-wide and denominating them in tokens.

The top five items share a convenient property: they need no paid GPU time, only mocks and the kind cluster that already runs KEDA and two-replica Redis tests. GPU budget can stay on decode-load grounding, P/D pairing and the UCX transfer fix, where real hardware is the only judge. One open question remains: whether router-side usage counters will be trusted for billing. Engines report usage, but streams cut off by clients can lose the final usage chunk. LiteLLM's tokenizer fallback for missing usage shows the edge case is real.
