# cam-router reference

Every feature, policy, setting and metric of cam-router, a learning
project (see the [top-level README](../README.md)).

Accepts OpenAI-compatible requests (`POST /v1/chat/completions`,
`/v1/completions`, stream and non-stream) and Anthropic Messages requests
(`/v1/messages`), picks one backend per request, proxies the original body
(except for configured model-alias rewrites), and records per-backend metrics.
`POST /v1/messages/count_tokens` is answered in the router, never proxied:
with `TOKENIZER_PATH` and plain-text content it renders the chat template
(`system` first, tools in function shape) and counts exactly; otherwise
body bytes / 4.
Built to study routing tradeoffs (load balance vs
prefix locality vs tail latency), not to replace a production gateway. How
it's built: [`design.md`](design.md). What it measured: [`results.md`](results.md).

Routing extracts prompt text from OpenAI chat `messages`, OpenAI completions
`prompt` (a string or the first string in an array), and Anthropic `system`
plus message text blocks. Unknown or unparseable bodies are still proxied
unchanged, but routed with the `unparsed` sentinel and no content signal.

## Multi-model routing

The telemetry scrape loop also GETs each backend's `/v1/models` and records the
OpenAI `data[].id` list. Transport errors, non-200 responses, and malformed JSON
keep the previous list. An empty list means model support is unknown, not that
the backend serves nothing, so that backend remains eligible for every request.
Mocks advertise `MOCK_MODELS` (comma-separated, default `mock`).

The request `model` is extracted from OpenAI chat/completions and Anthropic
Messages bodies. A request-scoped filter then keeps backends that advertise the
id or have an unknown model list. This filter applies to every selectable
snapshot, including queued late-binding re-selects and failover. If filtering
would leave zero backends, it fails open to the unfiltered set: the request goes
upstream unchanged so the server can return its real unknown-model 404.

`cam_router_model_requests_total{model}` counts requests by routed model (after
alias resolution). To bound label cardinality, that id is used only when a
backend currently advertises it; an absent model is `none`, and any other id is
`unknown`.

### Context-length filter

The same scrape records vLLM's `data[].max_model_len` (largest across the list;
absent = unknown). Each request's need is estimated as body chars/4 plus
`max_completion_tokens` or `max_tokens`, the same reservation the engine checks.
After the model filter, backends whose known limit is below that need are
skipped, so a mixed fleet (for example 32k and 128k pools) sends long requests
only where they fit. Unknown limits fit everything. If nothing fits it fails
open: the request goes upstream and the engine returns its real 400, counted in
`cam_router_context_unfit_total{model}`. A new backend's limit is unknown until its
first scrape (`telemetry_interval_secs`). Mocks advertise and enforce
`MAX_MODEL_LEN`.

Among unsaturated backends the router then keeps only the smallest pool that
fits (plus backends with unknown limits): short requests stay off scarce
long-context replicas and spill to the next pool only once theirs saturates
(the same saturation rule as the utilization cap). A fleet with one limit is
unaffected. Trade-off: a short follow-up whose prefix is cached on a larger
pool still goes to the smaller one.

`CONTEXT_POOLS=strict` removes the spill: a request never leaves the
smallest pool that fits, even when that pool is saturated or ejected (it
queues or sheds there). Use it when long-context replicas are configured
differently and may serve short prompts worse; Anthropic's Sep 2025
postmortem traces a 16 % worst-hour misroute to exactly that spill, made
worse by sticky routing. Session stickiness here cannot pin a request to
the wrong pool: a sticky backend is honoured only if it is in the request's
current candidate set (mock e2e: long, short x3, long on one session ->
big, small, small, small, big).

### Traffic mirroring (canary quality checks)

`MIRROR_URL` copies `MIRROR_PERCENT` (default 1) of requests, after alias
rewrite, to a canary endpoint and drops the replies: a new build, model or
accelerator sees real production traffic, and quality evals run on its
outputs, before it serves any user (Anthropic's Sep 2025 postmortem: evals
on synthetic traffic missed three production bugs). Copies are
fire-and-forget with the same forwarded headers and upstream auth; past
`MIRROR_MAX_INFLIGHT` (default 64) a copy is skipped, so a slow or dead
canary never delays a user or grows router memory. Mock e2e, canary at 3 s
TTFT, 50 %: 40 sequential calls 6.66 s vs 6.71 s without mirroring; 16
sampled, 11 sent, 5 skipped by a cap of 8. Metric
`cam_router_mirror_total{outcome=ok|error|skipped}`.

### Model aliases and traffic split

`model_aliases` maps a requested model to one or more concrete targets. Targets
are `target[:weight]` entries separated by `|`; weights are positive relative
integers and default to 1. For example, this sends 90% of `chat` requests to
`llama-8b` and 10% to `llama-8b-v2`, while `code` always resolves to
`qwen-coder`:

```yaml
model_aliases:
  chat: llama-8b:90|llama-8b-v2:10
  code: qwen-coder
```

The equivalent env override uses `alias=targets` entries separated by `;`
(quote it so the shell does not interpret the separators):

```bash
MODEL_ALIASES='chat=llama-8b:90|llama-8b-v2:10;code=qwen-coder'
```

An alias is resolved once, before backend selection, by weighted random choice.
If `x-cam-router-session: <id>` is present, a stable hash of the normalized session
id selects the weight bucket instead, keeping that session on one target. Only
one lookup is performed; targets are not recursively resolved as aliases.

For a resolved alias, the router rewrites only the top-level JSON `model` field
to the target and passes the target to model filtering and all re-selections.
Without an alias, the original body remains byte-identical. Resolved responses
carry `x-cam-router-model: <target>`, including routing/upstream error responses,
and `cam_router_model_alias_total{alias,target}` counts each resolution. Both
labels come only from validated config.

Malformed env config warns and is ignored, preserving valid file aliases;
malformed YAML follows the existing bad-file fallback. The InferencePool CR's
optional `modelAliases` mapping uses the same YAML shape and hot-reloads the
whole table (an empty map clears it; an omitted field keeps the current table).

## Run (local, no K8s)

```bash
# 3 mocks
PORT=8001 MOCK_ID=a cargo run -q --bin mock &
PORT=8002 MOCK_ID=b cargo run -q --bin mock &
PORT=8003 MOCK_ID=c cargo run -q --bin mock &

# router (reads cam-router.yaml; POLICY env overrides)
cargo run -q --bin cam-router
POLICY=least_inflight cargo run -q --bin cam-router
POLICY=prefix_affinity cargo run -q --bin cam-router
```

## Try

```bash
curl localhost:8000/healthz
curl localhost:8000/v1/models   # union of backend models + aliases
curl localhost:8000/v1/chat/completions -H 'content-type: application/json' \
  -d '{"model":"mock","messages":[{"role":"user","content":"hi"}],"stream":false}'
curl -N localhost:8000/v1/chat/completions -H 'content-type: application/json' \
  -d '{"model":"mock","messages":[{"role":"user","content":"hi"}],"stream":true}'
curl -s localhost:8000/metrics | grep -E "^cam_router_" | head -n 30
# mock's vLLM-style backend metrics:
curl -s localhost:8001/metrics | grep -v "^#" | head -n 12
```

## Bench (Rust, no Python)

```bash
cargo build
./target/debug/bench --base-url http://localhost:8000 --n 128 --concurrency 16 --workload skewed
./target/debug/bench --base-url http://localhost:8000 --n 96 --concurrency 12 --workload partial
# Outcome columns: ok_2xx / shed_429 / bad_502 / retried
```

Workloads: `random` (no reuse, affinity can't help), `shared-prefix`,
`mixed` (alternates), `skewed` (8 preamble groups; affinity proof),
`partial` (shared 300-char head, diverges after; block-level proof —
single-hash scores zero here). Repeatable matrix + charts:

```bash
POLICY=round_robin OUTDIR=bench-results/baseline ./scripts/bench-matrix.sh
# restart router with POLICY=prefix_affinity, then:
POLICY=prefix_affinity OUTDIR=bench-results/baseline ./scripts/bench-matrix.sh
python3 scripts/chart.py bench-results/baseline --out bench-results/final
```

`bench --out file.json` also writes its JSON result to a file. Stream
latencies are true end-to-end (timer stops after the body drains, not at
first chunk — TTFT alone lives in `cam_router_ttft_seconds`). `bench-matrix.sh`
also snapshots router `/metrics` before/after each row; `chart.py` then
prints bench per-request hit vs backend per-token hit + `hit_compare.png`
(different units by design — validates the telemetry chain).

`bench --high-every K --flows N` sends priority/flow headers and reports
`by_class` p50/p95/shed. `scripts/bench-policies.sh` runs a `flow` phase
with `FLOW_CONTROL` on and off (`PHASES=normal|overload|flow` filters).

## Routing policies (`POLICY` / `policy:`)

Named bundles live in `profiles:` (file top level): `policy:
"profile:<name>"` selects policy + scorer weights + limits in one
handle (missing fields inherit the top level; unknown names warn and
fall back). The pool CR accepts `profile:<name>` too (hot-reloadable,
no CRD change — it's just a string). `scripts/` benches take `POLICY`
the same way.

- `round_robin` — cyclic baseline.
- `least_inflight` — fewest `effective_load` (local inflight +
  scraped backend queue, fails open to local-only when telemetry is stale).
- `token_load` — fewest estimated prompt tokens in flight (body bytes/4
  at pick, tracked on the Guard, `cam_router_inflight_tokens`). Count-based
  load sees 1 huge + 1 tiny request as equal; token-load routes around
  the backend chewing the huge prefill. Pressure smoke (cap 2, 3s queue,
  all-miss 800ms, size-skewed 48x12): 1 shed / p50 854ms vs
  least_inflight 7 sheds / p50 2416ms.
- `prefix_affinity` — block-level: rolling blake3 chain over 256-char
  blocks of the whole prompt (up to 1M chars; 16-token blocks with a
  tokenizer). Routing indexes checkpoint depths only: blocks 1-8, then four
  per doubling (10, 12, 14, 16, 20, ...), so a match is exact to within 25%
  and a 256k-token prompt costs ~44 entries (~2 ms to hash). Agent sessions
  sharing a system prompt longer than any fixed head still route by their
  own history. Score = `weights.prefix * match_ratio - weights.load * load_norm
  - weights.kv * kv_perc + weights.tier * tier_score` (defaults
  1.0/0.5/0.5/0.2 in `cam-router.yaml`; KV/tier apply on fresh scrape only).
  `tier_score` weights vLLM's `prompt_tokens_cached_by_source` with llm-d's
  tier curve: device 1.0, host 0.8, disk 0.6, p2p 0.4, other 0.2.
  Records the winning chain speculatively; partial matches count
  (`affinity_hit = ratio > 0`). Cold requests (no backend owns any prefix)
  spread least-recently-used instead of piling onto the earliest backend.
- `weighted_random` — same blend as `prefix_affinity`, winner drawn by
  A-Res lottery (`key = -ln(U)/weight`, min wins) instead of argmax.
  Near-tie backends split proportionally; all-zero weights fall back to
  uniform. Costs ~1.5pp hit-rate on skewed vs argmax, spreads load.
- `strict_affinity` — gate, not blend: keep only backends with
  `match_ratio >= 0.8` (llm-d threshold), pick deepest match (ties →
  earliest); no sticky set → fail open to load routing (never 503s on
  cold input). Holds the owner under load where the blend would route
  around (unit-proven). No exploration skip, no TTFT load gate (needs
  observed TTFT curves — GPU traces).
- `pipeline[:spec]` — composable Filter → Score → Pick (llm-d scheduler
  shape), configured in the policy string so it works in file/env/profile/
  CR with no extra plumbing: `pipeline:prefix=3,queue=2,gate=0.8,pick=max`.
  Scorers (`prefix`, `queue`, `tokens`, `kv`, `tier`) are each normalized
  0–1 over the filtered candidates (`1 - load/cap` for queue, min-max
  for tokens, `1-kv` for memory) and combined as a weighted mean; giving any scorer replaces the
  default set (`prefix=3,queue=2`; kv off, see `notes/benchmark-log.md` Real GPUs). `gate` adds the affinity filter
  (fail-open). `pabs` (0..1, default 0.3) and `pscale` (tokens, default
  256) configure the prefix score:
  `prefix = (1-pabs)*ratio + pabs*min(1, matched_tokens/pscale)^2`;
  `matched_tokens = matched blocks * tokens per block` (KV block size with
  tokenizer, else 64). `pick=max` breaks exact ties by the fewest recent
  picks on any replica (count with a 10 s half-life; peers' picks arrive
  with their prefix deltas), then least-recently-picked here, so router
  replicas spread cold sessions as one and a collision evens out;
  `pick=random` is the A-Res lottery. Health + utilization caps always
  filter first. Bounded load: a candidate whose load is above
  `max(qfloor, f x mean)` gets no prefix credit, so a prompt every session
  shares (an agent system prompt) spills and replicates instead of queueing
  on its first owner (mock agent workload, 4 backends capped at 4 running:
  80 -> 127 req/s, TTFT p50 137 -> 59 ms, engine cached share 0.94 -> 0.91).
  `f` is 3 on 4+ backends and 2 on 2-3 (an owner holding all load sits at
  exactly k x mean, so a smaller fleet needs the lower factor to spill at
  all). At 2x on 4 backends, many-prefix bursts spilled a quarter of the
  prefixes to a cold second replica (`docs/notes/benchmark-log.md`, load bound).
  Mixed hardware: queue load is divided by each backend's KV size
  (`num_gpu_blocks x block_size` from `vllm:cache_config_info`) relative
  to the median, so a slice with twice the cache takes twice the traffic;
  unknown size counts as the median. Mock fleet 8/8/2/2 slots, multiturn:
  split 390/385/100/85 (ideal 384/384/96/96), 104-114 -> 119-131 req/s,
  TTFT p50 -10 %, p95 and hit rate flat. Dual-term prefix scoring is unit-tested, not yet benched.
  Presets (`preset=<name>` must be the first key; later keys override
  individual fields):

  | preset | base spec | mirrors |
  | --- | --- | --- |
  | `affinity` | default (prefix=3, queue=2) | `prefix_affinity` |
  | `strict` | default + gate=0.8 | `strict_affinity` |
  | `load` | queue=1 | `least_inflight` |
  | `tokens` | tokens=1 | `token_load` |
  | `lottery` | default + pick=random | `weighted_random` |
  | `cache` | prefix=1, pabs=0.5 | pure cache chaser |

- `pd_aware` — disaggregated P/D, decode first as llm-d does: D is the
  decode engine holding >= `SKIP_PREFILL_RATIO` (0.8) of the prefix, else
  the least loaded one. D hands prefill to P only when it would prefill
  `PD_MIN_UNCACHED` (512) or more uncached prompt tokens itself (llm-d's
  `nonCachedTokens`; engine token count with `TOKENIZE_REMOTE`, else
  chars/4), whether or not the reply streams. P is a `prefill`-role engine
  in D's cluster when one is (deepest prefix, then least load), so KV moves
  locally. A request with `x-slo-ttft-ms` does not split when P's measured
  TTFT plus the transfer misses it. When pulls cost more than recompute
  (measured, or the constants), the request runs on P. Mock fleet checked
  live: short prompts stay on D, long ones split from the same-cluster P.
  Decision carries `transfer_ms` + `pair`, observed in
  `cam_router_transfer_seconds{pair}`. Simulated transfer — the decode mock
  sleeps the same estimate, so router and backend agree by construction.

Response headers per request: `x-cam-router-backend` (chosen id),
`x-cam-router-model` (resolved alias target only),
`x-mock-hit: 1/0` (backend's true cache hit), `x-prefix-hit: 1/0`
(routing-table hit), `x-cam-router-prefix-ratio` (0.00-1.00, share of the
prompt's blocks the chosen engine holds; absent on failover),
`x-cam-router-retried: 1` (failover rescued it),
`x-cam-router-ttft-ms` (stream only, send→first-chunk),
`x-cam-router-e2e-ms` (router-observed latency: true E2E non-stream,
time-to-first-byte for streams — full drain is client-measured),
`x-llm-d-prefiller-host-port` (disaggregated only: KV holder host:port,
llm-d contract name for compat).
The gap between `mock_hit`
(true backend cache hit) and `prefix_hit` (routing-table hit) is warmup:
routed-to-owner before the owner had cached it.

## Flow control (priority + fairness)

Active only when `queue_wait_ms > 0`. `FLOW_CONTROL=0` disables the gate (A/B).
Bench (`bench-results/p1-batch`, pipeline, 3 mocks capped at 6 running,
router cap 8/backend, 64 concurrent skewed, 1/4 priority 10, 1/4 of the
rest flow `quiet`, median of 3), off → on: high p50 122 → 55ms, p95
313 → 155ms; quiet p50 120 → 59ms; noisy p50 97 → 188ms (pays for the
others, by design); overall p99 435 → 340ms at equal throughput.

- `x-cam-router-priority`: integer, higher first, default 0; negative = sheddable
  (never queued, shed fast).
- `x-slo-ttft-ms`: a deadline (arrival + budget). Queued requests with one
  go first in their band, earliest deadline first; the rest keep flow
  round-robin. A request still queued at its deadline is shed (429,
  `shed_total{reason="deadline"}`), since it can no longer make its TTFT.
  Checked locally (cap 1, 3 s engine): a later arrival with 8 s budget beat
  an earlier one without; a 1 s budget was shed at 1.0 s.
- `x-cam-router-flow`: fairness key, default `default`, truncated to 128 chars.
- Queued dispatch: strict priority band, then earliest deadline, then the
  flow with the fewest tokens dispatched since the queue last emptied, then
  FIFO within a flow. Each dispatch charges its flow the uncached tokens
  (prompt + `max_tokens`, minus the pick's prefix match), so a flow of long
  cold prompts gets fewer turns than one of short or cached prompts; equal
  sizes reduce to round-robin. A flow joining the backlog starts level with
  the least-served waiting flow. New arrivals queue behind waiters at their
  priority or above (no line-jumping). Checked locally (cap 1, 3 s engine,
  flow A ~6k-token prompts, flow B tiny): A1 A2 B1 B2 B3 A3, where
  round-robin gave A1 A2 B1 A3 B2 B3.
- Tickets remove themselves on drop (client disconnect / deadline), so a dead
  head never blocks the queue. Gated waiters re-check at least every 50ms.
- Batch items run as flow `batch`, priority 0.
- `cam_router_flow_queue_depth{priority}` reports requests waiting in the gate;
  `cam_router_flow_dispatched_total{priority}` counts queued requests admitted
  through it. Sheddable fast-sheds use `cam_router_shed_total{reason="sheddable"}`.
- Eviction (llm-d flow-control `eviction`): a normal request that would wait
  for a slot first cancels one sheddable request holding a slot on its pick,
  lowest priority first, newest first within a band (least KV invested). A
  router slot lasts until response headers, so victims are still in prefill;
  the victim gets 429 `evicted` and the dropped upstream call aborts it in the
  engine. Counted as `cam_router_shed_total{reason="evicted"}`.

`FLOW_TTL_MS` overrides the queue wait per priority band, e.g.
`FLOW_TTL_MS=10=5000,0=2000`. Exact priority wins; otherwise the greatest band
at or below the request priority applies (bands apply downward: priority 5
gets 2000, priority 20 gets 5000); no band below means `queue_wait_ms`.
Overrides only reshape an already-enabled queue — global `queue_wait_ms=0`
still sheds fast.

`FLOW_LIMITS` caps each listed flow's inflight requests, e.g.
`FLOW_LIMITS=tenant-a=8,tenant-b=2`. A request whose flow is at its cap gets
429 + `retry-after: 1` (`x-llm-d-request-dropped-reason: flow-limit`,
`cam_router_shed_total{backend="none",reason="flow_limit"}`), so one tenant cannot
fill the fleet. Unlisted flows are unlimited. Works with or without the queue;
batch items are not capped. A streamed request holds its slot until the last chunk.
The router trusts `x-cam-router-flow` and `x-cam-router-priority` as sent: a client
that sets its own flow escapes its cap. In front of untrusted clients, have
the gateway overwrite both from the authenticated identity. Checked locally: cap 1, two concurrent requests
from the capped flow -> one 200, one 429; another flow unaffected.

`FLOW_TOKENS` gives listed flows a token bucket in tokens per minute, e.g.
`FLOW_TOKENS=tenant-a=60000` (refills continuously, holds at most one
minute's worth). Admission charges an estimate (body bytes / 4 +
`max_tokens`); when the reply ends the bucket gets back the estimate minus
the engine's reported prompt + completion tokens, all of it if the reply
carried no usage (error, disconnect before the usage chunk). A non-empty
bucket admits any size, so one request bigger than the budget still runs and
leaves the bucket negative. Empty: 429 with `retry-after` = seconds to refill
(`reason: token-budget`, `cam_router_shed_total{reason="token_budget"}`).

Across router replicas (no Redis): set `PEERS` (comma-separated `host:port`;
a headless-Service name resolves to every pod, the replica's own address is
fine) and a shared `PEER_TOKEN`. Once a second each replica POSTs its
per-flow in-flight counts and token spend to every peer at
`/internal/flows` (401 without the token; the route does not exist when
`PEER_TOKEN` is unset). Peers add counts fresh within 3 s to the
`FLOW_LIMITS` check and debit the spend from their own buckets, so every
replica's bucket tracks the fleet's. Counts are up to a second old, so
between reports each replica takes only its share of the slots free at its
last report (`ceil(free / live replicas)`): a burst spread over replicas
stays within the cap (plus at most one per replica from rounding) instead of
running replicas x cap. The price is a ramp: a burst that lands on one
replica of two gets half the cap at first and all of it about two reports
later. A dead or slow peer only makes limits looser (fail-open). Checked
locally, cap 4, 20 requests at once: split over two routers the engine
peaked at 8 before and 4 after; all on one router, 2 at first. `FLOW_TOKENS` works the same way: between reports a replica
spends at most its share of what the bucket held at the last one
(budget 600, ~200-token requests, burst over two routers: 6 ran before, 4 after). Unset: per replica. Checked locally,
two routers: cap 2 held on A -> B's request 429; budget 600 with 200-token
replies -> two on A, then B admits one and sheds the next.

`cam_router_tokens_total{flow,type}` (type prompt, completion, cached) counts
the engine's own `usage` from JSON replies and SSE events (OpenAI, vLLM
continuous stats, Anthropic), recorded once at body end. Streams that set no
`stream_options` get `include_usage: true`, so the client also receives the
final usage chunk (`choices: []`). Flows not named in `FLOW_LIMITS` or
`FLOW_TOKENS` are labeled `other`. Checked on kind: budget 600, ~110-token
requests alternating stream and JSON -> six 200, then 429 `retry-after: 5`.

## Session affinity

Send `x-cam-router-session: <id>` to reuse the backend that last served that
session. Agent harnesses need no change: without it, the session id is read
from `x-claude-code-session-id` (Claude Code), `x-session-affinity`
(OpenCode), `session-id` / `session_id` (Codex), the headers llm-d's
agent-identity plugin reads. Ids are trimmed, must be non-empty, and are
truncated to 128 chars.
An admitted request refreshes the mapping; `SESSION_TTL_SECS` (default `600`)
expires idle entries and `SESSION_MAX` (default `100000`) bounds the table,
dropping expired entries and then the oldest when full.

A sticky backend is used only while it is selectable and not saturated;
otherwise the configured policy chooses as usual.
`cam_router_session_total{result="hit"|"miss"}` counts these outcomes.

`SESSION_CAP=<n>` (ThunderAgent-style admission, default off): a new session
skips backends that already hold `n` live sessions, so resident agents keep
their KV instead of being thrashed by newcomers. When every backend is at the
cap the request goes anywhere (fail open).

With `REDIS_URL` configured for prefix sync, replicas also share session
mappings over Redis pub/sub on `cam-router:sessions`. Sync is best-effort and
last-writer-wins; each replica still applies its own TTL. Without Redis but
with the peer mesh (`PEERS` + `PEER_TOKEN`, see flow control), the same
deltas go to peers over HTTP (`/internal/sessions`); with neither, session
affinity stays local. Checked locally, two routers, no Redis: six sessions
pinned on A, then sent to B in reverse order with unrelated prompts -> B
matched A on all six; without the mesh B sent all six to one backend.

## Multi-cluster hub, cluster preference, per-request profile and SLO

A hub cam-router fronts one child cam-router per cluster (region, cloud, TPU pod):
list the children as static backends with their `cluster` tag. The hub reads
each child's `cam_router_inflight` and `cam_router_queue_depth` as cluster load and
forwards the session headers, so the child keeps the session sticky inside
its cluster. With `SESSION_RENDEZVOUS=1` a session with no live mapping goes
to its rendezvous (highest-random-weight) owner among selectable clusters:
hub replicas agree with no shared state, and losing a cluster moves only that
cluster's sessions. `scripts/smoke-hub.sh` runs the whole topology on mocks.

Per-request headers (all optional; unknown or garbled values are ignored):

- `x-cam-router-cluster: <tag>` (else `LOCAL_CLUSTER`): prefer that cluster's
  unsaturated backends; spill to others when it is full (topology affinity).
- `x-cam-router-profile: <name>`: route with that named profile's policy and
  limits. Each profile's policy is built once at boot and keeps its own
  prefix memory.
- `x-slo-ttft-ms` / `x-slo-tpot-ms`: keep backends whose engine TTFT and
  inter-token latency over the last scrape interval fit the budget. This is
  llm-d's SLO-headroom filter on measured latency rather than a trained
  predictor; unmeasured backends fit, and when none fit all stay.

## LoRA adapters and multimodal prompts

LoRA: the scraper reads vLLM's `vllm:lora_requests_info` (adapters with
running or waiting requests, and `max_lora`). For a request whose model is
an adapter active on some unsaturated backend, only those backends stay;
for an adapter no backend lists in `/v1/models` (loaded on demand), backends
with a free adapter slot are preferred. Base-model requests are untouched,
and everything fails open. A saturated pod holding the adapter spills.

Dynamic load (`src/lora_load.rs`, `LORA_ADAPTERS="sql=/models/sql,chat=org/chat-lora"`):
a request for a listed adapter that the picked engine does not list in
`/v1/models` loads it there first with `POST /v1/load_lora_adapter
{"lora_name", "lora_path"}` (vLLM with
`VLLM_ALLOW_RUNTIME_LORA_UPDATING=True`), then goes on. Such an adapter is
not pinned to the engines that list it: they are preferred while
unsaturated, and when all are full the request spills to an engine with a
free adapter slot, which loads it. Loads run one at a time per router;
a failed load only logs, so the engine's 404 reaches the client.
Unloading is left to the engine's LRU (`--max-cpu-loras`). An engine with
no model list yet is not loaded (unknown). Local check with fake engines
that 404 an unloaded adapter: unset, 4 of 4 requests 404; set, one load on
e1 and 4 of 4 requests 200 on e1. Not run: the spill under load, and a
real vLLM engine.

The prefix index keeps adapters apart, as the engine's KV cache does: a
`BlockStored` root with `lora_name` chains from a per-adapter root, and so
does a request whose model `/v1/models` lists with a `parent` (vLLM's mark
for an adapter). The same prompt sent to the base model and to an adapter
no longer counts as a hit for each other. Token chains only (tokenizer or
`TOKENIZE_REMOTE`); the char fallback never meets engine events. Checked end to
end on real vLLM `BlockStored` bytes (Metal venv encoder, `lora_name`
set, Qwen3 tokenizer in-process) and fake engines listing the adapter:
completions for the adapter went to the publishing engine at prefix ratio
1.00, the same prompt for the base model matched 0.00. Not yet run
against a real engine serving an adapter.

Multimodal: non-text content blocks (images, audio, files, and chat tool
calls) enter the routing prefix as a short hash of the block, in order. The
same text with a different image is a different prefix, so it never counts
as a cache hit. Chat requests whose content is parts or `null` (assistant
tool-call turns) now parse; before, they were routed as unparsed, without
prefix affinity or the model filter.

## Data-parallel ranks behind one port

A vLLM engine started with `--data-parallel-size N` (internal load
balancer, one API port) runs N engines with their own KV caches. Declared
with `dp_size: N` on a static backend or the Pod label
`cam-router.ai/dp-size: "N"`, it becomes N backends `<id>-dp<rank>` on the
same URL, each routed, scored and ejected on its own:

- requests carry `X-data-parallel-rank: <rank>` (vLLM pins them to that
  rank);
- each rank reads its own series from the shared `/metrics` (vLLM labels
  them `engine="<rank>"`; lines without the label count for every rank);
- in ZMQ pull mode rank r subscribes to `ZMQ_KV_PORT + r` and seeds from
  `ZMQ_KV_REPLAY_PORT + r`, the ports vLLM offsets per rank.

Without the setting nothing changes. Local check against a fake engine
with two ranks on one port (rank 0 queue 40, rank 1 idle): 6 of 6
requests went to `v-dp1` with `X-data-parallel-rank: 1`, and
`cam_router_backend_waiting` read 40 and 0. With vLLM's own
`ZmqEventPublisher` for ranks 0 and 1: `v-dp0` subscribed to 15557 and
seeded its 1 buffered batch from 15567, `v-dp1` to 15558 and 2 batches
from 15568, and live events landed on each rank. Not run on a real DP
engine (needs GPUs): whether rank pinning holds under the engine's own
balancing, and the per-rank metric names of a real DP deployment.
shortcut: each rank scrapes the shared `/metrics` once per pass (N
fetches of the same page); fetch once per URL if N gets large.

## Shared prefix view (route-to-any)

Each replica scores from its own in-memory `PrefixStore`. Without sharing,
an upstream spraying across N replicas costs N cold misses per prefix.
Without Redis, the peer mesh (`PEERS` + `PEER_TOKEN`) carries the same
prefix deltas over HTTP (`/internal/prefix`), batching whatever queued
while the last POST was in flight (up to 1024 per POST; a backlog beyond
that is dropped, so a hung peer cannot grow memory). No boot seed: a new replica starts
cold. Checked locally, two routers and two engines: five fresh prompts
through A, then through B -> B saw prefix ratio 1.00 each time. Cost under
load (two routers, two Rust mock engines, `ab` 6000 requests at 16
concurrent per router, every request a prefix delta): 4074-4095 req/s with
the mesh vs 4184-4194 without (-2.5 %), p50/p99 4/5 ms both, router CPU
1.32 s vs 1.06 s per 6000 requests (~45 us more per request), RSS +1 MB. In
pull mode (no prefix deltas, flow counts only) the same load ran
4123-4132 req/s vs 4104 without the mesh, CPU 1.10-1.12 s vs 1.06-1.07 s:
within noise.

With `REDIS_URL` set (bundled Redis in `k8s/base/redis.yaml`, `redis:7-alpine`,
no persistence — prefix loss means cold misses and batch loss means forgotten
jobs), replicas converge:

- `record_chain` publishes the chain batch to channel `camrouter:prefsync` and
  SETEXes each `camrouter:pref:<hash>` (300s Redis TTL; locally entries leave only by capacity eviction or KV events).
  Publish is a channel send — never blocks the hot path, never fails requests.
- A background subscriber applies remote deltas with the same overwrite
  semantics as a local record; a boot SCAN+MGET seed warms fresh replicas.
- Fail-open everywhere: Redis down (or unset) = local-only stores, warn and
  keep serving. Telemetry needs no sync — every replica scrapes the same
  backends, so views converge independently.
- Single-policy-fleet assumption: all replicas run the same policy from the
  shared CR, so one channel is one sync domain.

Verified: local 2-router A/B (warm A, cold B n=16 → `prefix_hit` 1.0 sync
vs 0.5 without; fresh C boots, seed applies 144, scores 1.0 with zero live
traffic). kind 2-replica service: n=128 sync 0.9375 (= single-replica
theory-exact) vs 0.875 without; n=16 sync 1.0 vs 0.375 without. Residual
n=128 race misses (0.90625 one run) are first-wave-vs-propagation races in a
sub-second bench; slower backends widen the window and converge fully.

## Backend telemetry + KV events (real-time vLLM data)

The router scrapes each backend's `/metrics` in the background and takes
backend KV feedback on `POST /kv-events`, routing on what it learns.
No vLLM changes yet (HTTP ingest today; native ZMQ gateway next).

- Mock side: `/metrics` emits `vllm:num_requests_running`,
  `vllm:num_requests_waiting`, `vllm:kv_cache_usage_perc`,
  `vllm:prefix_cache_queries_total/_hits_total`,
  `vllm:prompt_tokens_total`, `vllm:generation_tokens_total`,
  `vllm:request_success_total{finished_reason}`, `vllm:cache_config_info`
  (with `enable_prefix_caching="True"`) +
  `vllm:prompt_tokens_cached_by_source_total{source=device|host|disk|p2p|…}`
  (all mock hits are device-resident). Admission semaphore
  (`MOCK_MAX_RUNNING`, default 1000 = never queues) makes `waiting` real
  under saturation; `KV_PERC_PER_REQ` (default 0.08) scales KV pressure.
- Router side (`TELEMETRY_INTERVAL`, default 5s, 0 pauses): tolerant
  parser (strips `_total`, ignores unknown lines), atomics on each
  backend, scrapes older than 15s read as stale → scorers fail open.
  Mirrored as `cam_router_backend_waiting/kv_perc/prefix_queries/prefix_hits`
  gauges + `cam_router_telemetry_scrape_total{backend,result}`.
- Effective load = `max(local_inflight, backend_running) +
  backend_waiting` (no double-count of our own requests; `waiting` is the
  queue local counters can't see). Used by `least_inflight`,
  `prefix_affinity` load term, and failover target choice. A streamed
  request holds its slot (and `cam_router_inflight`, `inflight_tokens`)
  until its body ends or the client leaves; before 2026-12-06 the slot
  freed when headers arrived, so local load missed every decoding stream
  and routing leaned on the 1 s scrape. Mocks, one engine 4x slower at
  decode, 24 concurrent streams: split 600/600 → ~910/290, 17.1 → 23.6-24.4
  req/s, p50 2103 → 635 ms; two equal engines unchanged (hit rate, p95,
  req/s within noise).
- KV-pressure reroute: a cold pick (prefix match under 0.5) or a
  sheddable one landing on a backend with fresh
  `kv_cache_usage_perc >= KV_SHED_PERC` (default 0.9) moves to a backend
  with headroom. A warm normal pick stays and queues in its engine:
  moving it re-prefilled the chat elsewhere and copied it into a second
  cache (Metal multiturn 0.51-0.87 hit, 0.92 once it stays). When every backend is over, a sheddable request
  (priority < 0) sheds fast with
  `429 + retry-after: 1 + x-llm-d-request-dropped-reason: saturated`
  (`shed_total{reason="kv_pressure"}`); a normal one keeps its pick and
  queues in the engine, as llm-d does. Shedding normal requests too
  (before 2026-12-07) failed 123 of 200 multiturn requests on two capped
  vllm-metal engines that vllm-router served in full.
- Saturation composite: `cam_router_saturation{backend}` =
  `max(inflight/cap, kv_perc, backend_waiting/cap)` (0..1+, fresh
  scrape only for the latter two, else concurrency alone). Observed per
  pick, including picks that shed — the autoscaler's single signal
  instead of three scattered ones. Smoke (KV 0.4/req, cap 4, 3s queue):
  72/72 sheds `kv_pressure` (before normal requests stopped shedding on KV), 0 queue timeouts, gauge 0.99.
  Empty pool / winner-vanished races answer `503 + retry-after: 1 +
  x-llm-d-request-dropped-reason: rejected-no-endpoints`, body = the
  reason (`scheduler_failures_total{reason}`).
- Burst guard (`BURST_MAX`, default 0 = disabled; `BURST_WINDOW_MS`,
  default 1000): backend telemetry lags a scrape interval, so a sudden
  burst can herd many requests onto one backend before its inflight/KV
  signal moves. Each backend counts admitted dispatches in a lock-free
  two-bucket sliding window (`recent_dispatches`). With `BURST_MAX > 0`,
  `selectable_snapshot_capped` treats `recent_dispatches >= BURST_MAX` as
  saturated and reroutes while another backend has room. The same
  panic-mode fail-open applies: when every backend is bursting, selection
  falls back to the ejection-filtered set (never zero endpoints).
  `cam_router_burst_rate{backend}` exposes the window value at scrape time.

Simulate a saturated backend: `MOCK_MAX_RUNNING=1 MISS_TTFT_MS=2000 ...
./target/debug/mock`, load it directly (bypassing the router), watch the
router's `least_inflight` avoid it despite local inflight ≈ 0.

Cache isolation: a request's `cache_salt` keys its chains
(`chain::scope_root`, after the LoRA adapter if any), and a ZMQ
`BlockStored` root whose first `extra_keys` entry holds a salt (a string
other than `lora_name`) is keyed the same way; children follow their
parent. So each tenant gets prefix affinity on its own blocks, and no
tenant ever matches another's or the unsalted index (vLLM would refuse to
share them, and a match would let one tenant time another's prompts).
Without token chains (char fallback) salted traffic is routed by load only.
Checked on two vllm-metal 0.34 engines (`TOKENIZE_REMOTE`, ZMQ bind mode):
a tenant's repeats predicted 1.0 and served 944 cached tokens; another
tenant and an unsalted request with the same prompt predicted 0 and got 0;
a tenant warmed directly on one engine (router never saw it) was routed
there from the event alone. LoRA blocks are keyed per adapter (see LoRA
adapters above).

Backend events (`POST /kv-events`, single object or list; `{touched:n}`).
Off unless `KV_EVENTS_HTTP=1`: it is unauthenticated on the client port, so
enable it only for the mock, never in front of clients (vLLM uses ZMQ):
`stored` confirms hashes for a backend (speculative → confirmed, missing
hashes inserted confirmed), `removed` drops that backend's ownership (a second owner keeps the block), `expired`/`cleared`
drops everything owned by that backend. Unknown ids are no-ops. Verified
$0 without Redis (stored→3, expired→3, proxy still 200). Mocks emit
`stored` per request when `KV_SINK` is set (same chain hashes the router
scores — shared `chain` module + optional `TOKENIZER_PATH`, so token and
char modes agree on both sides); closed-loop bench 128/128, 0 bad events.
With several router replicas, use pull mode (`ZMQ_KV_PORT=5557`): each
replica subscribes to every backend's own publisher, re-checking the
registry every 2 s, so every replica sees every engine's events first-hand.
Engines that share a host cannot share one port: give each static backend
its own publisher with `kv_events: tcp://127.0.0.1:5577` (and
`kv_replay: tcp://127.0.0.1:5578`), the same per-engine setting
vllm-router's `--kv-event-source` takes.
`ZMQ_KV_ENDPOINT` follows one engine, and in bind mode each engine's single
publish endpoint reaches only one replica. Cost: routers x engines sockets,
each event sent once per router (5 x 100 = 500 sockets); past that, a relay
that fans in and out (routers + engines) is the upgrade. Engine events are
the truth for what is cached; the peer mesh still carries flow counts and
sessions, which only routers know. vLLM numbers each publisher's batches
from 0, so a sequence number at or below the last one means the engine
restarted with an empty cache: the router clears that backend's entries
(counted as `kv_events_total{type="cleared"}`); a gap alone clears nothing. A
backend that reappears at a new address (same name, new pod IP) is
re-subscribed there and cleared the same way (tested on a running pull
loop with a real PUB socket: old entries cleared within one 2 s pass, the
new subscription's events applied; the test fails with the clear removed).
Checked locally: restarting the publisher cleared its entry. Two routers pulling
from one publisher of real vLLM 0.32 encoder bytes each applied all 22
batches as backend e1.

In pull mode routers do not share prefix updates (neither over Redis nor
the mesh): every router already gets each engine's own record, so the
routers' guesses add nothing, and Redis is left to batch job state alone. Checked
with a logging peer: without pull mode one chat request sent one
`/internal/prefix`; with `ZMQ_KV_PORT` three sent none, flow counts still
went out.
A router that starts or reconnects warms up from each engine's replay
buffer instead (`ZMQ_KV_REPLAY_PORT`, vLLM
`--kv-events-config '{..., "replay_endpoint": "tcp://*:5558"}'`, which
keeps the last `buffer_steps` batches, 10k by default). It subscribes
first, asks for everything past the last batch it saw (all of it on a
first connect), applies the replay, then skips queued live batches the
replay covered. Checked against vLLM's own `ZmqEventPublisher`: a router
started after 21 batches seeded all 21 (sequences 0-20), then applied live
ones with no duplicates and no false restart. A replay that fails or takes
over 10 s is logged and live events apply as before.
shortcut: an engine that restarts while the replay's skip window is open
(before the first live batch past the replayed range) is caught only once
its sequence passes that range; rare, since the window is one batch long
in steady state.

The native wire is `src/zmq_gateway.rs`: ZMQ SUB on the vLLM publisher
endpoint (default `tcp://*:5557`, topic + seq + msgspec-msgpack frames),
tolerant decode (skips undecodable, fail-open), same apply path.
E2E proven $0 with an in-process PUB/SUB pair; decoder proven against real
0.32.0 encoder bytes (fixture, incl. `token_ids` + `block_size`).
Metrics names + labels re-verified against installed 0.32.0
(`num_requests_*`, `kv_cache_usage_perc`, `prefix_cache_*`,
`cache_config_info` incl. `enable_prefix_caching`,
`prompt_tokens_cached_by_source`, `nixl_xfer_time_seconds`). Hash mapping:
vLLM hashes `sha256(pickle((parent, ids, extra)))` (default algo, 16-token
blocks) — unreproducible in Rust, and unnecessary. `BlockStored` carries
`token_ids` alongside the hashes, so the router hashes the same IDs its
own way and learns backend→router aliases positionally
(`confirm_foreign`), proven against real 0.32.0 hash vectors (H0/H1 test).
Routing blocks are 16 token IDs (`VLLM_BLOCK_IDS`) to align positionally
with vLLM's blocks. Eviction prefers unconfirmed entries (confirmed
= backend-proven).

## Resilience

- Overload: pick landing at/above `MAX_INFLIGHT` sheds fast
  (`429 + retry-after: 1`, `shed_total{reason="overload"}`) when
  `QUEUE_WAIT_MS=0`, or waits up to that budget for a freed slot first
  (`queue_total{result="admitted"|"timeout"}`, `queue_wait_seconds`,
  `queue_depth`). Smoke: 48x12 at cap 2 → ~40 shed shed-fast, 48/48
  admitted with 2000ms budget. The filter stage excludes saturated
  backends from selection first (`selectable_snapshot_capped`), so a
  lone saturated backend reroutes instead of shedding: slow-A + RR,
  cap 1 → A gets only the filler, 16/16 200s, 0 sheds (pre-filter
  binary: 11 ok + 5 sheds on A).
  Late binding: waiters park on a registry-wide dispatch broadcast
  (fired by every `Guard` drop) and RE-SELECT on wake — the decision
  is made at dispatch, not locked at pick. A/B vs lock-at-pick
  (slow-a 3s + fast-b 30ms, cap 1, 8s budget): p95 5984→3015ms,
  same p50, 0 sheds both.
- Failover: one retry to the least-loaded *other* backend on a transport
  error or an engine that refuses with 503 (draining, restarting) or 429
  (full). Streams too: both happen before any byte reaches the client. A
  503 counts toward ejection, a 429 does not (load, not ill health);
  refusals show as `cam_router_requests_total{status="refused"}`. Chaos: kill
  mock-b mid-bench → 300/300 2xx, 52 rescued, 0 502. Local check: an
  always-503 and an always-429 engine next to a mock, stream and JSON,
  every refusal rescued on the mock.
- Mid-stream migration (`src/migrate.rs`): an engine that dies during a
  streamed chat or completion (body error before `finish_reason` or
  `[DONE]`) hands the reply to the least-loaded other backend, once. Chat
  resends the messages plus the sent text as a final assistant message
  with `continue_final_message: true, add_generation_prompt: false`;
  completions append the sent text to a string prompt. `max_tokens` /
  `max_completion_tokens` drop by the chunks sent (one chunk = one token
  on vLLM). Only whole SSE events reach the client, so a cut never leaves
  half an event. The continuation's events carry the first engine's `id`,
  and its `usage` moves the sent tokens from prompt to completion, so the
  client sees one reply with the right counts. Not resumed (the client sees the cut as before): `n > 1`,
  tool calls, reasoning content, `echo`, token-id prompts, an unknown
  chunk shape, or a client already gone. Counted as
  `cam_router_retry_total{result="migrated"}`; the access log keeps the
  first backend. Local check with fake engines that die after two chunks:
  chat and completions both finish on the other engine with the right
  continuation body, and a client that hung up causes no second call.
  On two vllm-metal 0.34 engines (Qwen3-0.6B, `ignore_eos`, 3000 tokens),
  killing the serving engine after ~300 chunks: the reply finished on the
  other engine, text continuous at the seam, one `id`, usage 3000
  completion tokens. Retokenizing the sent text can still split a word
  differently than the dead engine did.
- Passive outlier ejection: `OUTLIER_ERRORS` (default 3) consecutive
  failures ejects for `EJECTION_SECS` (default 30); all policies select
  from the filtered view; panic-mode fail-open routes anyway when all are
  ejected. `cam_router_ejections_total`. K8s readiness owns liveness (`/healthz`
  probes + watcher prune), router owns quality — no active prober.
- Slow-replica ejection: each scrape turns vLLM's inter-token latency
  histogram (`vllm:inter_token_latency_seconds`, or the older
  `time_per_output_token_seconds`) into a per-interval mean. A backend above
  `SLOW_EJECT_FACTOR` (default 3, 0 = off) × its role group's median (3+
  measured backends) is ejected for `EJECTION_SECS`; successes do not readmit
  it early. It rejoins when the window ends and is judged again on fresh
  tokens. Mock check: 3 normal + 1 at 10× TPOT, the slow one got 0/40 after
  one scrape and came back after the window.
- Graceful drain: PID1 SIGTERM handling in router + mock. On SIGTERM the
  router keeps accepting for `SHUTDOWN_DELAY_SECS` (3), then waits for every
  in-flight request, streams included (measured: an 8 s stream and a request
  sent 1 s after SIGTERM both completed; exit at 10 s). Set the Pod's
  `terminationGracePeriodSeconds` above that delay + the longest generation
  (chart default 120).
- K8s discovery: watches Pods by label (`cam-router.ai/backend=vllm`),
  `http://<podIP>:<port>`, prunes NotReady/gone (scale mock-c=0 → pruned,
  96/96 ok with 0 retries needed). Multi-host replicas (LeaderWorkerSet):
  workers (`leaderworkerset.sigs.k8s.io/worker-index` > 0) are skipped, so each
  group is one backend at its leader; a group restart drops it via readiness.

Run chaos (compose): `scripts/chaos.sh` (asserts 2xx + rescues).
kind: `kind create cluster --config k8s/kind/cluster-a.yaml`,
`kubectl apply -k k8s/base`, bench skewed 128x16 → 0.9375 hit, 0 errors.

## Disaggregation (mock P/D split — simulated transfer)

`ROLE=prefill` mock: TTFT grows with prompt length (`PREFILL_MS_PER_TOKEN`
per token), fast TPOT. `ROLE=decode` mock: small TTFT + simulated NIXL pull
(`TRANSFER_MS_PER_KB` × prompt KB) + TPOT degrading with inflight
(`DECODE_MS_PER_TOKEN`). `CHUNKS` sets reply length (decode-heavy uses 50).

```bash
PORT=8601 MOCK_ID=pre ROLE=prefill ./target/debug/mock &
PORT=8602 MOCK_ID=dec ROLE=decode CHUNKS=50 ./target/debug/mock &
CONFIG=/tmp/pd.yaml ./target/debug/cam-router &  # policy: pd_aware, roles pre/dec
./target/debug/bench --base-url http://localhost:8600 --n 16 --concurrency 4 --workload prefill-heavy
./target/debug/bench --base-url http://localhost:8600 --n 16 --concurrency 4 --workload decode-heavy --stream
```

Verified local (`bench-results/pd/`, n=16 c=4): prefill-heavy non-stream
→ `pre` 16/16, no transfer (p50 178ms = miss-dominated median of an
8-miss/8-hit split, honest mock math); decode-heavy stream → `dec` 16/16
(`transfer pre->dec` observed, `cam_router_transfer_seconds_count{pair}=16`);
decode-heavy vs coupled baseline 1755ms → 712ms p50 (mock numbers,
transfer simulated — magnitude needs real P/D). kind: `kubectl apply -f
k8s/pd/pd.yaml` (namespace `llm-pd`, roles ride the `cam-router.ai/role` label).

NIXL note: Anthropic's internal stack is not public — no claim about what
they run. NIXL is NVIDIA's open standard for P/D KV transfer over
NVLink/RDMA; vLLM ships a NixConnector with `vllm:nixl_xfer_time_seconds`
+ `vllm:nixl_bytes_transferred`. Our `TRANSFER_MS_PER_KB` is
the shape of that histogram, not its values — grounded in the paid step.

## InferencePool (CRD-driven config, no restart)

`k8s/p6/inferencepool.yaml` defines `InferencePool` (`cam-router.ai/v1alpha1`):
pod label selector + port (membership) and EPP config (policy, weights,
limits, scrape interval). With `POOL_NAME=default POOL_NAMESPACE=llm`, the
router polls the CR every 5s and hot-applies changes — `kubectl apply`
re-targets the fleet and edits policy/weights/limits/interval with no
restart. `modelAliases` hot-reloads weighted model aliases using the same
mapping as YAML. A policy *switch* rebuilds the scorer (affinity memory resets);
weight/limit edits preserve it.

Drop-in for an llm-d / Gateway API install: `POOL_API=inference.networking.k8s.io/v1`
reads the upstream `InferencePool` instead (`spec.selector.matchLabels` +
every `spec.targetPorts[].number`; a multi-port Pod, e.g. data-parallel
ranks, becomes one backend per port, id `<pod>:<port>`). That CR carries membership only, so
routing config stays in the YAML file / env. Verified on kind: router booted
on `app=nothing`, read an upstream pool selecting `app=sim:8000`, re-targeted
to 2 backends. RBAC: `k8s/base/rbac.yaml` grants both API groups.

`k8s/llm-d-dropin/` packages this as `kubectl apply -k` (router, Service,
SA/Role for pods + upstream pools; set namespace + `POOL_NAME`). An omitted
`discovery.namespace` / `POOL_NAMESPACE` means the router's own namespace. Verified
on kind end to end: 4 sim Pods behind an upstream pool -> 4 backends,
6/6 chat requests 200 through Service `cam-router`. Rerun: `scripts/dropin-e2e.sh`
(pins the upstream CRD at v1.1.0, cleans up its namespace).

Verified in kind (`kind-cam-router-a`): CR apply → `pool CR changed,
hot-reloading` in the log, policy switch `prefix_affinity` →
`least_inflight` with no restart (bench distribution flips pinned →
even, metric label follows), switch back clean. Fail-safe boot with no
cluster (serves file config, keeps polling).

## Autoscaling (KEDA on router queue pressure)

`k8s/autoscale/scaledobject.yaml` scales the `decode` Deployment
(`llm-pd`, 1–6 replicas) on `sum(cam_router_queue_depth{role="decode"}) > 4`
or any overload shed-rate — the signals queues added. Decode is the
scale target (throughput-bound; prefill paces the fleet, 1 replica).
Cluster provides KEDA + Prometheus (serverAddress in-file).
Kind-verified on Ryzen cluster B (`scripts/kind-keda-verify.sh`):
overload (300×16 streamed decode-heavy, cap 1, 8s queue budget) drove
`decode` 1→4, then back to 1 on cooldown (HPA targets 0/4, 0/500m).
Trigger attribution: the shed-rate leg fired (295 overload sheds);
`queue_depth` never registered on 10s samples (bursts drained between
scrapes — instantaneous gauge vs 15s KEDA polling).

**Scale to zero** (`k8s/autoscale/scale-to-zero`, proof
`scripts/kind-s2z-verify.sh`): KEDA scales the engine fleet 0 <-> 4 on
request arrivals + `queue_depth`. Kind-verified with the 503 path
(no hold): fleet at 0, first request served after 10 s (10 rejected with
`retry-after: 1` while a sim Pod started), 60 s 4-worker burst 13320 ok /
0 bad at 4 replicas, back to 0 after idle. `COLD_START_WAIT_MS` holds
requests at zero instead of 503 (held ones count in
`queue_depth{backend="none",role="cold_start"}` so KEDA wakes). Local
smoke with no backends and a 5 s hold: gauge 1 during the hold, 503 at
5.06 s, gauge back to 0. Kind end-to-end with the hold
(`COLD_START_WAIT_MS=120000`): fleet at 0, first request held and served
after 10 s with 0 rejected, burst 13764 ok / 0 bad at 4 replicas, back to
0 after 86 s idle.
`scripts/check-autoscale.sh` asserts the shape + that every queried
series exists in `src/metrics.rs` (runs $0, no cluster).

## Batch (async, in-router skeleton)

`POST /v1/batches {"requests": [...]}` → `202 {id}`; `GET /v1/batches/:id`
→ `{status, completed, total, results}`; `POST /v1/batches/:id/cancel`
(cooperative, idempotent). Every item runs through `serve_one` — same
routing, shedding, failover, per-request metrics as live traffic; only the
transport differs (job store vs HTTP response). Limits: parallel dispatch
(width 4, cancel-checked between dispatches), 32 items max, non-stream only
(`400` otherwise). Smoke: 8-item batch → `completed 8/8`, all 200,
spread over 3 mocks, `cam_router_batch_total{result="completed"} 1`.

The OpenAI file form runs on the same jobs (`src/files.rs`): `POST
/v1/files` (multipart `file`, `purpose=batch`) → a file object; `POST
/v1/batches {"input_file_id", "endpoint": "/v1/chat/completions"}` → an
OpenAI batch object (`in_progress` → `completed` / `cancelled`, `failed`
for an interrupted job; `request_counts` counts 2xx as completed);
`GET /v1/files/{batch_id}-output/content` → one JSONL line per finished
request (`custom_id`, `response.status_code`, `response.body`). Only the
chat endpoint, unique `custom_id`s and the same 32-item cap; non-2xx
replies go in the output file, `error_file_id` stays null. Uploads stay
in the receiving router's memory for `BATCH_TTL_SECS`, so the batch must
be created on that replica; the output is read from Redis like status.
Checked with the official `openai` Python client (3.62) against the
mock: upload, create, poll, download, 3/3 answered with their
`custom_id`s; an unknown file id gives 404; the old form is unchanged.

With `REDIS_URL`, the full GET status JSON is mirrored to
`cam-router:batch:<id>` on submit, every item completion, every 20s while
running (heartbeat, so slow items never look dead), cancel, and finish.
Writes expire after `BATCH_TTL_SECS` (default `86400`) and are best-effort:
a background task drains and coalesces a non-blocking channel, so Redis
latency or failure never blocks submission or workers. Without Redis the
store remains local-only.

A GET that misses local memory reads the Redis record, marks the response
`"source":"redis"`, and can therefore answer after a router restart or on
another replica. Records include `owner` and `updated_at_ms`; a queued or
running record owned by another process and not updated for over 60s is
interrupted. The reading replica (or its 30s background sweep) claims it
(`SET NX` on `cam-router:batch-claim:<id>`), reloads the request bodies stored
at submit, and re-runs only unfinished items; if it cannot, the response
says `"status":"interrupted"`. Finished jobs leave local memory after
`BATCH_TTL_SECS`, the same lifetime as their Redis record.
Cancelling an id absent locally returns `409` when Redis has the record (its
worker belongs to another process), or `404` when no record exists.

No scoring interface by design: insertion topology is chained Envoy →
cam-router upstream cluster, replicas converging via shared state
(route-to-any). Not claimed, not stubbed, never planned.

## Tracing

The router forwards the client's W3C `traceparent` / `tracestate` to the
engine and starts one when the client sent none or a malformed one (W3C
format check; the malformed one's `tracestate` is dropped), so vLLM's own spans
(`--otlp-traces-endpoint`) always carry a trace id. The id comes back as
`x-cam-router-trace-id`, and with `RUST_LOG=info` (or
`cam_router::access=info`) each request logs one line under target
`cam_router::access`: trace id, flow, status, backend, prefix ratio, TTFT,
e2e and shed reason, early sheds (`flow-limit`, `token-budget`) included.
A stream's line is written when its last chunk is sent or the client
leaves, with e2e measured by the router and `complete=false` when the
body never reached its end (checked: full 5-chunk stream 1287 ms
complete; client gone at 0.4 s -> 402 ms, `complete=false`; engine
closing the connection after two chunks -> `complete=false`, and the
client sees a cut transfer, not a clean end; JSON replies
log at once and keep their `content-length`).
Checked locally: a generated and a client-sent
`traceparent` both reached the engine, the response header and the log
with the same id.

With `OTEL_EXPORTER_OTLP_ENDPOINT` (e.g. `http://otel-collector:4318`;
OTLP over HTTP/protobuf, plain http only) each request also exports one
`chat` span (`src/otel.rs`, service `cam-router`): child of the client's
or the generated `traceparent`, with flow, backend and status, and the
engine gets the router span as its parent in the forwarded `traceparent`.
The span ends with the body (a stream's span covers the whole stream, or
until the client left), and the access line is its last event. Checked locally with a fake collector:
the export reached `/v1/traces` carrying the client's trace id, and the
engine's `traceparent` had that trace id with the router's span id. Off
(no endpoint): nothing changes, `traceparent` is forwarded as before.

## Metrics (`/metrics`)

Dashboard and alerts ship in `k8s/monitoring/` (alert unit tests: `scripts/check-alerts.sh`): `grafana-dashboard.json`
(10 panels: req/s, e2e p50/p95, engine prefix hit rate, TTFT, in-flight,
engine queue, KV usage, router queue, sheds, ready endpoints/ejections;
import into Grafana) and 5 promtool-checked rules in `prometheus.yaml`
(no ready endpoints, error rate > 5 %, sustained shedding, scheduler
failures, ejections). Every panel query was evaluated against a live
Prometheus scraping router + mock: all return series (sheds/ejections
stay empty until the first event).

| Series | Labels | Meaning |
|---|---|---|
| `cam_router_requests_total` | backend, status | ok / error / refused per backend |
| `cam_router_model_requests_total` | model | requests by advertised model (`none` / `unknown` sentinels) |
| `cam_router_mirror_total` | outcome | canary copies sent to `MIRROR_URL`: ok, error, skipped (over `MIRROR_MAX_INFLIGHT`) |
| `cam_router_context_unfit_total` | model | requests larger than every serving backend's `max_model_len` (routed anyway, upstream rejects) |
| `cam_router_model_alias_total` | alias, target | weighted alias resolutions (config-bounded labels) |
| `cam_router_inflight` | backend | live gauge, inc on pick / dec on finish |
| `cam_router_inflight_tokens` | backend | estimated prompt tokens live (chars/4 at pick, released with the slot) |
| `cam_router_duration_seconds` | backend | E2E histogram (p50/p95/p99) |
| `cam_router_ttft_seconds` | backend | TTFT histogram, stream path only |
| `cam_router_scheduling_seconds` | policy | routing-decision latency |
| `cam_router_scheduler_attempts_total` | policy | select calls |
| `cam_router_scheduler_failures_total` | policy, reason | `no_backends` / `bad_backend` |
| `cam_router_selected_total` | backend, policy | decisions per policy |
| `cam_router_prefix_hits/misses_total` | backend | affinity-table hit/miss |
| `cam_router_shed_total` | backend, reason | `overload` / `kv_pressure` / `deadline` / `sheddable` / `evicted` / `token_budget` |
| `cam_router_saturation` | backend | max(concurrency, kv, queue) composite 0..1+ |
| `cam_router_burst_rate` | backend | dispatches in the sliding burst window (set at scrape) |
| `cam_router_queue_total` | backend, role, result | slot-wait `admitted` / `timeout` |
| `cam_router_queue_wait_seconds` | backend, role | time waiting for a slot |
| `cam_router_queue_depth` | backend, role | requests parked waiting (scaler signal) |
| `cam_router_retry_total` | backend, result | failover `ok` / `error`, mid-stream `migrated` |
| `cam_router_ejections_total` | backend | passive-HC ejections (errors or slow inter-token latency) |
| `cam_router_ready_endpoints` | – | selectable backends (refreshed per scrape) |
| `cam_router_policy_info` | policy, spec | 1 on the live policy; `spec` is the full pipeline spec in `pipeline:` syntax (refreshed per scrape, so pool CR reloads show without traffic) |
| `cam_router_backend_waiting` | backend | scraped vLLM queue depth |
| `cam_router_backend_kv_perc` | backend | scraped KV-cache pressure |
| `cam_router_backend_prefix_queries/hits` | backend | scraped prefix-cache counters |
| `cam_router_telemetry_scrape_total` | backend, result | scrape `ok` / `error` |
| `cam_router_transfer_seconds` | pair | estimated KV-transfer cost (`prefill->decode`) |
| `cam_router_batch_total` | result | finished batches `completed` / `cancelled` |

## Verified behavior (3 backends, block-level affinity)

`skewed` = 8 groups x 16 (exact reuse). `partial` = shared 300-char head,
diverge after (single-hash scores zero here — block-level proof).

| workload | policy | mock_hit | prefix_hit | dist |
|---|---|---|---|---|
| skewed 128x16 | round_robin | 0.8125 (13/16=(R-B)/R theory) | 0.0 | 43/43/42 |
| skewed 128x16 | prefix_affinity | **0.9375** (15/16 theory exact) | 0.9297 | 48/48/32 pinned |
| skewed 128x16 | weighted_random | 0.9219 | 0.9141 | 49/17/62 spread |
| partial 96x12 | round_robin | 0.9688 | 0.0 | 32/32/32 spray |
| partial 96x12 | prefix_affinity | 0.9792 | 0.9792 | 33/0/63 converged |
| partial 96x12 | weighted_random | 0.9792 | 0.9583 | 32/0/64 converged |

## Config

File-first: `cam-router.yaml` (static list) or K8s mode:

```yaml
discovery:
  mode: k8s
  namespace: llm
  selector: cam-router.ai/backend=vllm
  port: 8001
```

Env overrides file for local dev only (K8s mode ignores `BACKENDS`):

| Env | Default | Meaning |
|---|---|---|
| `LISTEN` | `0.0.0.0:8000` | router bind addr |
| `POLICY` | `round_robin` | `round_robin` / `least_inflight` / `token_load` / `prefix_affinity` / `weighted_random` / `strict_affinity` / `pd_aware` + `profile:<name>` |
| `BACKENDS` | – | `a:http://h:8001,b:http://h:8002` (dev only) |
| `MODEL_ALIASES` | – | `chat=old:90|new:10;code=qwen-coder`; omitted weight = 1 |
| `CONFIG` | `cam-router.yaml` | config file path; missing = defaults, unreadable or unparsable = exit 2 |
| `MAX_INFLIGHT` | `100` | per-backend cap; shed above it (or wait first — see next row) |
| `QUEUE_WAIT_MS` | `0` | bounded slot-wait ms before shedding (`0` = shed-fast, no queueing) |
| `KV_ADMIT` | unset | `1` (with `QUEUE_WAIT_MS` > 0): a request waits until its uncached tokens fit the pick's free KV (`kv_tokens` x (1 - KV use)); idle engines, unknown KV sizes and oversize prompts pass |
| `TOKENIZE_REMOTE` | unset | `1`: route on the engine's exact token IDs, so routing chains match `BlockStored` chains. In-process when the model's chat template is available (`tokenizer_config.json` beside `TOKENIZER_PATH`, or `CHAT_TEMPLATE_PATH`): ~1 ms per 5.5k-token chat, token-identical to vLLM 0.34 on chat, system, multi-turn, content parts, tools and tool calls. Otherwise, and for per-request templates or non-text content, one vLLM `/tokenize` call (3.7 ms idle, 38 ms at 16 in flight on Metal), fail-open |
| `CHAT_TEMPLATE_PATH` | `tokenizer_config.json` beside `TOKENIZER_PATH` | file holding the model's `chat_template` for in-process tokenizing |
| `PD_MIN_UNCACHED` | `512` | `pd_aware`: uncached prompt tokens at or above which decode hands prefill to a prefill engine |
| `PD_CONNECTOR` | unset (llm-d sidecar header) | `nixl`: on a disaggregated pick the router prefills on P (1 token, `kv_transfer_params.do_remote_decode`) and sends D the request plus P's returned `kv_transfer_params`; no sidecar |
| `LORA_ADAPTERS` | unset | `name=path,...`: adapters the router loads on the picked engine on demand |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | OTLP/HTTP collector for router spans (standard OTel env vars apply) |
| `ENABLE_RETRY` | `1` | one failover retry (`0`/`false` disables) |
| `OUTLIER_ERRORS` | `3` | consecutive failures before ejection |
| `EJECTION_SECS` | `30` | ejection window |
| `CONTEXT_POOLS` | unset | `strict`: never spill to a larger context pool when the smallest fitting one is saturated |
| `MIRROR_URL` / `MIRROR_PERCENT` / `MIRROR_MAX_INFLIGHT` | unset / `1` / `64` | copy a share of requests to a canary and drop replies |
| `SPECULATIVE_TTL_MS` | `0` | with KV events on: drop unconfirmed prefix entries idle this long (0 = keep) |
| `SESSION_CAP` | `0` | live sessions per backend before new sessions go elsewhere (0 = off) |
| `SESSION_RENDEZVOUS` | unset | `1`: new sessions go to their rendezvous owner (multi-cluster hub) |
| `LOCAL_CLUSTER` | unset | preferred cluster tag when the request sends no `x-cam-router-cluster` |
| `METRICS_PATH` | `/metrics` | backend scrape path (`/prometheus/metrics` for trtllm-serve); vLLM, SGLang and trtllm-serve load/KV names are all parsed |
| `SLOW_EJECT_FACTOR` | `3` | eject a backend whose inter-token latency exceeds this × its role's median (0 = off) |
| `BURST_WINDOW_MS` | `1000` | burst-guard sliding window length |
| `BURST_MAX` | `0` | dispatches per window before a backend is treated as saturated (`0` = disabled) |
| `TELEMETRY_INTERVAL` | `5` | backend `/metrics` poll secs (`0` pauses) |
| `POOL_NAME` / `POOL_NAMESPACE` | – / router's own namespace | InferencePool CR name to hot-reload (`POOL_NAME` empty = disabled) |
| `POOL_API` | – | `inference.networking.k8s.io/v1` = read the upstream InferencePool (membership only) instead of `cam-router.ai/v1alpha1` |
| `KV_SHED_PERC` | `0.9` | KV-pressure shed threshold (0–1) |
| `PREFIX_CAPACITY` | `100000` | prefix-index block entries before oldest-first eviction (~250 B each; up to 8 per prompt head) |
| `UPSTREAM_API_KEY` | – | engines' `--api-key`, sent as `Authorization` instead of the client's (batch items need it). Client `authorization`, `traceparent`, `tracestate` and `x-request-id` are forwarded; other client headers are not |
| `REDIS_URL` | – (local-only) | shared prefix/session/batch state (`redis://redis:6379` in k8s); unset = per-replica stores |
| `PEERS` | – | peer routers (`host:port`, comma-separated; a headless Service name works): flow limits always, prefix and session deltas when `REDIS_URL` is unset; needs `PEER_TOKEN` |
| `PEER_TOKEN` | – | shared secret for `/internal/*`; unset = no peer routes, per-replica state |
| `BATCH_TTL_SECS` | `86400` | Redis expiry for persisted batch status records |
| `TRANSFER_MS_PER_KB` / `RECOMPUTE_MS` | `2.0` / `150.0` | P/D cost model (shared with mock) |
| `TOKENIZER_PATH` | – (char fallback) | HF tokenizer JSON for 16-token blocks; router + mock load the same file, hashes stay identical |
| `ZMQ_KV_ENDPOINT` / `ZMQ_KV_TOPIC` / `ZMQ_BACKEND_ID` | – (disabled) | native vLLM event wire (`tcp://vllm:5557`, empty topic, backend id for the mapping); unset = HTTP ingest only |
| `ZMQ_KV_PORT` | – (disabled) | pull mode: every router subscribes to every discovered backend at `tcp://<backend host>:<port>` (vLLM default 5557); takes precedence over `ZMQ_KV_ENDPOINT`, yields to `ZMQ_KV_BIND` |
| `ZMQ_KV_REPLAY_PORT` | – (none) | pull mode: the engines' vLLM `replay_endpoint` port; each new subscription first replays what the engine still buffers. With pull mode on, prefix updates are not shared between routers |
| `ZMQ_KV_REPLAY_ENDPOINT` | – (none) | the same for `ZMQ_KV_ENDPOINT` (one engine) |
| `ZMQ_KV_BIND` | – (disabled) | bind a fleet-wide SUB socket (for example `tcp://*:5557`; `*` binds all interfaces) and resolve `kv@<pod-ip>[:<port>]@<model>` topics to registry backends; takes precedence over `ZMQ_KV_ENDPOINT` |
| `PORT` / `MOCK_ID` | `8001` | mock port / id |
| `MOCK_MODELS` | `mock` | comma-separated model ids served at mock `GET /v1/models` |
| `MAX_MODEL_LEN` | `0` | mock context limit: advertised in `/v1/models`, prompt chars/4 + max_tokens above it gets 400 (0 = none) |
| `ROLE` | `coupled` | mock P/D role: `prefill` / `decode` / `coupled` |
| `CHUNKS` | `5` | mock reply length (decode-heavy uses 50) |
| `PREFILL_MS_PER_TOKEN` / `DECODE_MS_PER_TOKEN` / `TRANSFER_MS_PER_KB` | `0.05` / `10.0` / `2.0` | mock P/D cost model |
| `HIT_TTFT_MS` / `MISS_TTFT_MS` | `30` / `150` | mock prefill cost (uncalibrated defaults) |
| `mock_stream_chunks_total` | metric | mock SSE chunks sent; proves a client disconnect cancels the upstream stream (4 streams of 100 chunks cut at 1 s: 64 sent, not 400) |
| `mock_finished_total` | metric | mock responses run to the end; non-stream requests cut at 1 s during a 3 s prefill never finish (1 of 5, the uncut control) |
| `MOCK_CACHE` | unset | mock `chain`: cached share = leading run of already-seen 256-char blocks, TTFT scales from miss to hit with it |
| `HIT_TPOT_MS` / `MISS_TPOT_MS` | `10` / `30` | mock per-chunk decode time, exported as `vllm:inter_token_latency_seconds` |
| `MOCK_MAX_RUNNING` | `1000` | mock admission cap (low = simulate saturation) |
| `KV_PERC_PER_REQ` | `0.08` | mock KV pressure per running request |
| `KV_EVENTS_HTTP` | off | `1` = router accepts `POST /kv-events` (unauthenticated; mock/dev only) |
| `KV_SINK` | – (silent) | mock event sink (router `/kv-events` URL); set = mock POSTs (router needs `KV_EVENTS_HTTP=1`) `stored` per request |
| `VLLM_BLOCK_IDS` | `16` | routing-side token block width (aligns with vLLM KV block size; events carry the real size, which wins on apply) |
| `FORCE_HIT` / `FORCE_MISS` | – | `=1` forces mock hit/miss (deterministic tests) |

K8s mode watches Pods (`Ready` + PodIP) and upserts `http://<podIP>:8000` —
no restarts. `cluster` label prefers zone label, fallback `k8s`.

## Known limits

- Mock TTFT/TPOT are uncalibrated guesses (calibration is the paid step).
- Prefix index is speculative + event-confirmed (`confirmed` flag);
  native vLLM ZMQ wire and tokenizer blocks are live, backend→router hash
  aliases learned from event `token_ids` (proven vs real 0.32.0 vectors) —
  the bench-vs-backend gap is tracked in `hit_compare.png`, different
  units by design.
- vLLM 0.32.0 CPU inference is broken upstream (no-triton fallback calls a
  stale impl signature: `Boolean value of Tensor` in `compute_slot_mapping`;
  the PyPI `triton` wheel ships no CPU backend and `triton-cpu` doesn't
  exist). CPU grounding is blocked on their fix; GPU runbook covers live
  traffic instead.
- Priority bands and per-flow fairness/inflight caps, but no token-rate
  limits or client auth (the gateway's job; cam-router only forwards
  `authorization`). SGLang and trtllm-serve are routed on load and KV
  usage only (protocol metric names, unit-tested, not run against a live
  engine); prefix-cache counters, ITL ejection and ZMQ KV events stay
  vLLM-only.
