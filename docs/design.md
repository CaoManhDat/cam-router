# cam-router design

## Purpose

`cam-router` is a learning project: a Rust router that receives
OpenAI-compatible requests, selects a vLLM instance, and sends the request
directly to it. vLLM is the only backend
type in scope; deployments may have one or more vLLM instances (plus
test-only mock backends that mirror the vLLM API and `/metrics` shape).

## Architecture

```mermaid
graph LR
    Client --> Router["cam-router router"]
    Router -->|"HTTP request / streamed response"| VLLM["vLLM backend pool"]
```

The vLLM box is the backend pool as one logical backend type. cam-router talks
directly to the selected instance; there is no separate proxy service. An
optional InferencePool CR drives config without restarts (see below).

## Inside the router

```mermaid
flowchart LR
    Client["Client request"] --> HTTP
    subgraph Router["cam-router router"]
        direction LR
        HTTP["HTTP server"] --> Normalize["Extract routing inputs"]
        Normalize --> Select["Select instance"]
        Config["File + InferencePool live config"] --> Select
        State["Registry: inflight, telemetry, prefix hints"] --> Select
        Select --> Shed{"Over cap / KV pressure?"}
        Shed -->|yes| Drop["429 + drop-reason"]
        Shed -->|no| Forward["Send request, relay response"]
        Forward -->|transport error| Retry["One retry, other backend"]
    end
    Forward --> VLLM["Selected instance"]
    VLLM -->|"response or SSE stream"| Forward
    Forward --> HTTP
    HTTP --> Client
```

The HTTP server, selection, and forwarding all live in one process, sharing
an in-memory registry. A background task scrapes each backend's `/metrics`
(never on the hot path); backend KV events (`POST /kv-events`) confirm or
expire the speculative prefix index; a K8s watcher keeps membership current;
an optional pool watcher hot-reloads policy/weights/limits from the
InferencePool CR.

## Components

### HTTP server

- Accept OpenAI-compatible chat/completions requests (stream flag parsed,
  body otherwise proxied untouched).
- Parse the fields routing needs (prompt head, stream flag); join message
  contents, hash the first 512 chars for the prefix key.
- Relay SSE chunk-by-chunk without buffering; record TTFT at first chunk.

### Instance registry

- Holds backend URLs from static config or the K8s Pod watcher.
- Tracks per-backend inflight counts, error streaks (passive ejection),
  and scraped telemetry (queue depth, KV pressure, prefix counters, tier
  split) with 15s staleness fail-open.
- Serves an ejection-filtered snapshot to every policy; fail-open to the
  full set when everything is ejected.

### Routing policies (one `select` interface, five implementations)

- **Round robin:** cyclic baseline.
- **Least inflight:** fewest effective load (local + scraped queue).
- **Prefix affinity:** block-level chain match blended with load, KV
  pressure, and tier bonus; cold spread is least-recently-used
  (`pipeline`: fewest recent picks across replicas).
- **Weighted random:** same blend, A-Res lottery pick instead of argmax.
- **P/D aware:** prefill-holder + cheapest decode executor with a
  transfer-vs-recompute decision; carries the transfer estimate.

### Telemetry scraper + KV events

- Polls backend `/metrics` on a live-retunable interval; tolerant parser
  (strips `_total`, ignores unknown series); mirrors into router gauges.
- Staleness is a first-class signal: no fresh data means local-only
  decisions, never sheds or penalties.
- `POST /kv-events` applies backend feedback (`stored` confirms,
  `removed`/`expired`/`cleared` drops) to the registered prefix store.
  Transport is plain HTTP ingest today; a ZMQ gateway speaking vLLM's native
  event schema is the planned wire, same apply path.

### InferencePool watcher

- Polls the named CR every 5s; hot-applies selector/port (re-targets the
  Pod watcher), policy/weights/limits/scrape-interval into live config.
- File/env config is the boot default the CR overrides field-by-field.

## Request flow

1. Receive an OpenAI-compatible request.
2. Extract routing inputs (prompt head, stream flag).
3. Snapshot live config; select a backend with the configured policy.
4. Shed fast (429 + drop reason) when the pick is over cap or KV-pressured.
5. Forward to the backend with `reqwest`; relay the response (SSE streamed).
6. On transport error (non-stream only): one retry against the
   least-loaded *other* backend.
7. Release the inflight slot; record outcome metrics.

## Failure behavior

- No eligible instance (or winner vanished): 503 with drop reason.
- Upstream 5xx passes through (counted toward ejection, never retried).
- Ejection is consecutive-error based with panic-mode fail-open.
- SIGTERM drains: the process exits cleanly so K8s endpoints move.
- Prompt content stays out of logs by default.

## Deliberately out

One process; no queues (shed-or-send); no auth/TLS/rate-limiting (edge
concerns, permanent non-goals); no autoscaling; no multi-tenancy; no Envoy
scoring interface, ever. Insertion topology is chained Envoy → cam-router
upstream cluster — the axum proxy is the data plane, `/kv-events` is the
backend-feedback ingest, and replicas share state so route-to-any holds.
