# cam-router

A learning project asking one question: **how much does the router in
front of a fleet of vLLM engines matter, and when?** To answer it I built
a cache-aware router in Rust and measured it against
[llm-d](https://github.com/llm-d/llm-d) and
[vllm-project/router](https://github.com/vllm-project/router) on a
Kubernetes simulator, a Mac, and two rented GPUs.

**This is not maintained software.** For production, use vllm-project/router
or llm-d. They are maintained by the teams that build the engines and
cover far more.

## What I found

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/cache-pressure-hit-dark.svg">
  <img alt="Engine cache hit rate under cache pressure for cam-router, llm-d and vllm-router" src="docs/img/cache-pressure-hit-light.svg">
</picture>

- **Without cache pressure, the router barely matters.** When every
  engine has room for the working set, all three routers tie on hit rate,
  latency and throughput.
- **Under cache pressure, the rule for leaving a busy engine decides the
  result.** Leaving the engine that holds a prompt's prefix means
  prefilling it again and storing a second copy, which evicts other
  prefixes. Rebalancing too eagerly likely cost vllm-router about half its
  hit rate here; two of my own rules did the same until I fixed them. The
  mechanism, with traces: [`docs/findings.md`](docs/findings.md).
- **The evidence is small.** Simulators, small models, one GPU session
  with one run per cell, and on the Mac the routers tie. Numbers and
  limits: [`docs/results.md`](docs/results.md).

## How it works

```mermaid
graph LR
    C[Clients] -->|OpenAI / Anthropic API| F
    subgraph R[cam-router]
        F[Filter: model, LoRA, context, health] --> S[Score: prefix match + load] --> P[Pick]
        I[(Prefix index)] -.-> S
        L[(Engine load)] -.-> S
    end
    P -->|request, streamed reply| E[vLLM engines]
    E -.->|KV cache events| I
    E -.->|/metrics| L
```

Each request is filtered to the engines that can serve it, scored on how
much of its prompt each engine already caches and how busy it is, and
sent to the best one. The prefix index is fed by vLLM's KV cache events,
so it tracks what engines actually hold, not only what the router sent.

## What I learned

- **Measure against tuned baselines, with repeats.** Cold caches, single
  runs and default settings each flipped a result here at least once.
- **A router should stay a router.** Rebuilding the engine's own request
  handling (templates, parsing, detokenizing) in the router matched vLLM
  exactly, but vLLM changes that code about weekly, so it was removed.
- **Matching another project's feature list builds a copy of it.** Ideas
  that hold up are worth more as contributions to the projects people use.

## What it does

- Routes OpenAI chat, completions, Responses and embeddings, and Anthropic
  Messages, scoring engines on prefix match and load.
- Tracks engine caches from vLLM's KV events or from its own routing
  history, and follows engines' `/metrics`.
- Handles failover, retries, priorities and per-tenant limits, session
  affinity, LoRA adapters, prefill/decode split, and batch jobs.
- Runs on Kubernetes (Helm chart, InferencePool discovery, KEDA
  autoscaling) or as a single local process.

## Try it locally

```bash
PORT=8001 cargo run -q --bin mock &
cargo run -q --bin cam-router
curl localhost:8000/v1/models
curl localhost:8000/v1/chat/completions -H 'content-type: application/json' \
  -d '{"model":"mock","messages":[{"role":"user","content":"hi"}]}'
```

`mock` is a fake vLLM engine for local runs, and `bench` is the load
generator used for the results. `cargo test` runs the unit tests.

## Deploy (for experiments)

- **Helm:** `helm install cam-router charts/cam-router -n <ns>`; set
  `inferencePool` to read engines from an InferencePool, or leave it empty
  to find engine Pods by label.
- **Next to an existing llm-d install:** `kubectl apply -k k8s/llm-d-dropin`
  (set its namespace and `POOL_NAME`).
- **Plain manifests:** `kubectl apply -k k8s/base`.
- **Monitoring and autoscaling:** `k8s/monitoring/` (Grafana dashboard,
  alerts) and `k8s/autoscale/` (KEDA, scale to zero).

## Docs

Start with [`docs/README.md`](docs/README.md): how it works, the
configuration reference, the results, and the working notes from the
project.

## License

Apache-2.0, see [`LICENSE`](LICENSE).
