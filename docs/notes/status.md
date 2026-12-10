# Where it ended

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

The project stopped on 2026-12-10 as a learning project (see the
README). The goal was to beat llm-d and vllm-project/router on hit rate,
scaling, operations and deployment, with numbers. Results are in
`benchmark-log.md`, what's missing in `gaps.md`. The plans below are kept as they
stood; nothing in them is in progress.

**Measured so far** (`benchmark-log.md`):

- Hit rate / throughput: ahead on sims and on real vLLM (Metal). Metal
  with the current defaults (scaled queue floor, kv off): multiturn
  +32 % req/s, +10 hit points; many-prefix equal hit, p95 -11 %, no
  collapsed run. 2x A6000 rerun (2026-12-05): ties llm-d (TTFT p50
  158/212 ms vs 140/188, TPOT 34.0/38.3 vs 35.2/39.1 ms), vllm-router
  TTFT 3x worse. The TTFT gap was the remote `/tokenize` hop, now
  rendered in-process (Metal: 0 engine `/tokenize` calls, same picks).
- vllm-router (Metal, 2026-12-08): ties `cache_aware` on many-prefix
  and fitting multiturn (0.916, 7.4 req/s) once warm picks stopped moving
  on KV pressure; ahead of `kv_aware` by 12-14 hit points.
- Two router replicas (kind, peer mesh, 2026-12-08): same hit rates and
  req/s as one replica once tied cold picks went to the fleet's least-picked
  engine; multiturn 65 req/s in 6 of 6 runs. One replica too, since
  long partial matches keep their owner (`pabs=0.3,pscale=256`): 9 of 9.
- Front end in the router: built (render, parse and detokenize over vLLM's
  generate route, identical to vLLM 0.34 on Qwen, Llama, TinyLlama and
  Mistral), then removed 2026-12-10.
  It copies vLLM behavior that changes about weekly, vLLM ships its own
  Rust front end (`VLLM_USE_RUST_FRONTEND=1`), and llm-d and
  vllm-project/router reuse vLLM's code instead. The router stays a
  router. Kept from that work: `TOKENIZE_REMOTE` routing tokens now match
  vLLM for SentencePiece Llama tokenizers, named chat templates (Mistral)
  and `strftime_now` (Llama 3).
- P/D (2026-12-10): decode first, as llm-d: split only when the decode
  engine would prefill 512 or more uncached tokens, prefill in its
  cluster, no split when it misses `x-slo-ttft-ms`. Mock fleet only.
- Scaling: scale-down recovers hit rate in ~11 s (llm-d stays 9 points
  lower); 0 lost requests both ways; KEDA 1->4->1 verified on kind.
  Scale to zero verified on kind (503 + retry path: first 200 after 10 s,
  burst 13320/0, back to 0); with the hold (`COLD_START_WAIT_MS`) the
  first request is served after 10 s with 0 rejected.
- Operations: rolling restart 0 failed (llm-d 56/158); a config typo keeps
  the old Pod serving.
- Deployment: one image, one process, 1.9 s to first 200 (llm-d 3.0 s,
  two images). Drop-in for an llm-d install: `kubectl apply -k
  k8s/llm-d-dropin` reads the upstream InferencePool (all targetPorts) and
  `llm-d.ai/role`; kind e2e 6/6 requests 200.
- Client surface: chat, completions, Responses, embeddings, Anthropic
  Messages, `GET /v1/models`.

**Left open:**

1. Done: GPU confirmation runs (2026-12-05). In-process tokenization
   closed the TTFT gap (pressure cells within 1-4 ms of llm-d, normal
   cells ahead). Open: the pressure-cell p95 tail (+10-14 % vs llm-d)
   and multiturn req/s (-4 %); then tag `v1.0-mvp`.
2. Done: the many-prefix collapse (1 in 5 Metal runs) was prefix
   flapping, fixed by turning the kv scorer off by default (13 of 13
   runs good). The GPU run should confirm it at 8B scale.
3. Deferred on purpose (needs GPUs): real P/D transfer (NIXL) and per-
   accelerator E2E. The latency predictor became a measured SLO filter.
4. Done since: per-tenant inflight caps (`FLOW_LIMITS`), batch resume
   across router restarts (on read + 30 s sweep), Helm chart,
   `scripts/check.sh`, scale to zero with no 503s. The central queue with
   per-priority TTL already existed (the global flow gate).

## Plan from the competitor survey (2026-12-05)

Source: `competitors.md` (14 routers and gateways, primary sources). Every
scheduler now has prefix scoring, KV events and session affinity; the 2026
releases (llm-d 1.1, Dynamo 1.7, AIBrix 0.8) went into admission that holds
across router replicas and tenants, counted in tokens. Ours holds per replica.

**Phase 0: close v1.0 (in flight)**

- Tried, not kept: bounding the prefix owner against its peers' mean
  (with 2 engines `2 x mean` can never trip; GPU multiturn sat 16:0 for
  17 % of the run). On 2-engine kind it cost many-prefix 9 % req/s and
  5 hit points (55 -> 50, 0.81 -> 0.75), still 8 % with the floor as an
  extra margin; multiturn p95 within noise. Whether the GPU 16:0 phases
  cause the p95 tail stays open for the GPU rerun.
- One GPU rerun (~$3): confirm the pressure-cell p95 tail and multiturn
  req/s against llm-d (first run since streams count as load until they
  end, 2026-12-06: every earlier GPU cell streamed with that load unseen), and `ENGINE_PRIORITY` live on vLLM with
  `--scheduling-policy priority`. Then tag `v1.0-mvp`.

**Phase 1: fleet-correct admission and tenancy (local, no GPU), in order**

1. Done: usage accounting (S). Parse `usage` (JSON and the final SSE chunk,
   cached tokens included) into `cam_router_tokens_total{flow,model,type}`;
   add `stream_options.include_usage` when the client set none. Flows
   outside `FLOW_LIMITS` label as `other` to bound cardinality. Verified
   on kind: stream and JSON counted, an undeclared flow lands in `other`.
2. Done: per-flow token budgets (S, on top of 1): `FLOW_TOKENS="a=60000"` per
   minute, reserve prompt + `max_tokens` at admission, settle to real usage,
   429 + `Retry-After`. Not auth: the flow header stays the identity, so it
   needs an edge that sets it.
3. Done for `cache_salt` (S): each salt keys its own chains on both the
   request and the event side, so a tenant gets affinity on its own blocks
   and never matches another's (checked on two vllm-metal engines). LoRA blocks are
   keyed apart from base-model blocks: chains seeded with the adapter name
   on both sides (not yet run against a live LoRA engine).
4. Done: retry policy (S). Engine 503/429 get the one retry on another
   backend, like transport errors (no backoff needed: different backend).
5. Done: cross-replica flow control (M). `FLOW_LIMITS` counts and
   `FLOW_TOKENS` spend gossip between replicas over HTTP (`PEERS`,
   `PEER_TOKEN`), no Redis and no Raft: admission needs fresh-enough sums,
   not a replicated log. A burst split over replicas no longer runs replicas x cap (each takes its share of the free slots between reports). Open: band holds stay per replica; owner-routed
   flows (consistent hashing) if ~1 s staleness overshoots caps. Prefix
   and session deltas also ride the mesh when `REDIS_URL` is unset, so a
   fleet needs Redis only for batch job state and the prefix boot seed. In
   ZMQ pull mode not even that: engines' events reach every router, a new
   router seeds from the engines' replay buffers, so Redis is only for
   batch job state.
6. Done: token-weighted fairness (S-M). Fewest uncached tokens served
   goes next (virtual-time fair queueing), newcomers start at the backlog's
   floor. Fixed on the way: a queued re-pick read its own recorded chain as
   a 100% match, so `KV_ADMIT` treated it as fully cached. Skipped:
   starvation promotion (band TTLs already bound a wait; promotion would
   break strict priority) and per-flow queue bounds (`FLOW_LIMITS` counts
   queued requests too).
7. Done: deadline order (S). Earliest `x-slo-ttft-ms` deadline first
   inside a band, shed at the deadline (`reason="deadline"`).
8. Done: Anthropic `count_tokens` (S), answered in-router from the local
   tokenizer and chat template; bytes / 4 without one or for non-text blocks.
9. OTel spans (S-M). Done without new crates: `traceparent` started when
   missing and forwarded, `x-cam-router-trace-id` returned, one
   `cam_router::access` log line per request. Router spans export over
   OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.

**Phase 2: one batched GPU run**

Decode-load term in `cost` (active decode blocks; streams now count as
load until they end, so only output growth is unmodeled), P/D pairing constraints
plus late decode pick, NIXL/UCX transfer speed.

**Phase 3: later, by demand**

Done (fake engines; not yet on real vLLM): mid-stream migration on
engine crash, dynamic LoRA load (`LORA_ADAPTERS`), file-based Batch API
(`/v1/files`, OpenAI client checked), DP-rank routing (`dp_size`,
fake two-rank engine and real vLLM publishers). Later: SLA planner,
peer KV fetch credit, encode disaggregation, gRPC engine transport,
multi-DC KV summaries.

**Not built, on purpose: output-length-predicted priority.** The queue
already orders by band, then deadline, then the flow with the fewest
uncached tokens served, so the only free slot for shortest-first is
inside one flow, where it starves that flow's long requests unless it
ages them. The gain cannot be measured here (the mocks have fixed output
lengths), and a predictor fit to prompt features is a guess until real
traffic grounds it. Revisit with a GPU trace of mixed output lengths.

**Out by decision:** client auth, stored Responses history, MCP gateway.
