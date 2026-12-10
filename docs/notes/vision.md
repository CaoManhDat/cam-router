# cam-router vision

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

## Overview

`cam-router` is a Rust routing + overseer system for multi-replica LLM serving.
It sits behind cloud global routing as the intelligent second hop, accepts
OpenAI-compatible requests, and applies pluggable routing policies to study
tradeoffs between load balancing, cache locality, and tail latency.

The goal is not to replace a production inference gateway. The goal is a
credible, measurable systems project that treats LLM serving as what it is:
a hierarchical routing and scheduling problem for heterogeneous,
multi-region fleets.

## Problem

Serving systems face a four-way tension:

- distributing traffic evenly across replicas
- preserving prefix locality so repeated prompts reuse cache
- protecting interactive latency under mixed workloads
- respecting region / compliance / accelerator heterogeneity

Round-robin ignores load and locality. Cache-aware routing reduces latency
for repeated prefixes but can imbalance. Mixed short-interactive + long
generation-heavy workloads stretch tail latency further.

Generic gateways try to do everything and dilute. Cloud LBs route
cross-region well but know nothing about prefix locality or accelerator
type. Missing is a thin overseer layer with global view that decides
*which cluster / which pod* for cache + load + compliance reasons.

## Goals

- Small router + overseer proxying OpenAI-compatible requests to multiple
  backends (mock first, vLLM-only — no SGLang / TRT-LLM).
- Hierarchical routing: global (cloud) → regional (cluster) → local (pod),
  without duplicating state.
- Multiple routing policies behind one uniform interface.
- Measured latency, streaming behavior, and backend utilization under
  realistic workloads; benchmark results plus a short technical write-up.
- K8s-compatible packaging (Deployment + Service + Prometheus) without
  locking the architecture into Envoy / Gateway API.
- Hands-on inference-serving experience without modifying vLLM internals.

## Non-goals

- A full production control plane.
- CUDA kernels or low-level attention work; vLLM scheduling internals;
  true KV-cache introspection.
- Every OpenAI API feature; auth, billing, quotas, multi-tenant isolation.
- Reimplementing cloud global LB, the Envoy data plane, or the Gateway API.

## Users

- The author, as an experiment platform and portfolio piece for
  inference-serving work.
- Engineers comparing simple routing policies for repeated-prefix workloads.

## Key ideas

### Prefix affinity (heuristic, honest)

Never inspect the vLLM KV cache. Approximate locality: stable prefix key
from the prompt (blake3, first N chars, TTL-bounded), remember which
backend served it, route repeats there for a bounded window. Frame it as
affinity routing, not introspection — the bench-vs-backend gap is measured,
not hidden.

### Overseer is where the money is

Router is a fast proxy. The overseer holds the global view: backend health
(inflight, latency, errors), prefix → backend with TTL, accelerator /
region / cluster labels. Regional keeps summary (top-K + load), local keeps
exact state. Same interface, different snapshots; one binary at small scale.

### Hierarchical routing (no duplication)

- Global (cloud LB): region by compliance + capacity. Not built here.
- Regional (`cam-router`): cluster by accelerator + summary affinity + load.
- Local (`cam-router`): pod by inflight + exact prefix.

## Requirements (abridged)

- OpenAI-style endpoints, streaming preserved, backend status passthrough.
- Policy from config; decision inputs: content/prefix, stream flag,
  inflight, prefix map, backend labels. Decisions visible in logs/metrics.
- Prometheus metrics: TTFT, durations, per-backend outcomes, prefix
  hit/miss, selection distribution.
- File-or-env config; ConfigMap + Deployment + Service on K8s, no operator.
- Router overhead a small fraction of request latency; deterministic
  benches; laptop-friendly local workflow (Compose + kind).

## Risks (still honest)

- **Heuristic cache awareness is weak.** Mitigation: frame as affinity,
  design benches around shared-prefix behavior, measure the gap.
- **Workload realism.** Mitigation: explicit workload classes
  (random / shared / skewed / partial / prefill-heavy / decode-heavy),
  calibrate the mock against one rented-GPU run (see `gpu-runbook.md`).
- **Scope drift into generic infra.** Mitigation: no operator, no second
  API surface, docs stay on routing/latency/serving behavior.
