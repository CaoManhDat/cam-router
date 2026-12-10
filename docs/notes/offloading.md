# Offloading + P2P sharing — design (no code yet)

> **Working note** from the project (Nov-Dec 2026), kept as written. It
> reflects the goals at the time, which included trying to beat llm-d and
> vllm-project/router. For the outcome, see [`../results.md`](../results.md).

Goal: extend the confirmed-flag prefix index with tier awareness
(CPU/SSD spillover, cross-replica sharing) without touching the hot
path's lock-free reads. This doc is the "docs first" half of the
`gaps.md` row; the code half needs a real backend (tier signals only
exist on GPU vLLM: `*_by_source` counters, NIXL transfer).

## What exists today (hooks, not tiers)

- `BlockEntry.confirmed`: backend proved it hosts the prefix.
- Alias table: backend-hash → router-hash (content-derived, global).
- Redis sync: prefix records already replicate cross-replica (a
  primitive form of P2P sharing — knowledge, not bytes).
- `tier_score`: cached tokens weighted by the 5-tier curve (device 1.0, host 0.8, disk 0.6, p2p 0.4, other 0.2), used in scoring.

None of these move KV bytes. They answer "who has it", never "fetch
it here". That split is deliberate: the router scores, backends transfer
(NIXL/Mooncake). The router must never sit in the data path.

## Tier design (when backends report tiers)

1. `BlockEntry` gains `tier: u8` (0 = GPU/HBM, 1 = CPU, 2 = SSD,
   mirroring llm-d's gpu=1.0 / cpu=0.8 / storage=0.6 curve shape).
   Default 0 (today's assumption: confirmed == resident).
2. Score term becomes the 5-tier curve (`1.0, 0.8, 0.6, 0.4, 0.2`)
   instead of the binary device fraction. Normalization stays 0–1.
3. Tier source: backend `*_by_source` telemetry counters (already
   scraped as `tier_weighted/tier_total`; extend to per-tier) + KV-event
   medium fields (`BlockStored.medium`: GPU/CPU — the gateway parses
   the shape already, the field is one line).
4. Eviction preference widens: unconfirmed first, then SSD-tier
   confirmed, then CPU, then GPU — never evict the only GPU copy of a
   hot prefix while cold SSD copies exist. (Today: unconfirmed first
   only.)

## P2P sharing design (knowledge now, bytes later)

- Knowledge P2P (live): Redis pub/sub already fans records + aliases
  out. A fresh replica cold-starts warm on shared prefixes. No change.
- Byte P2P (needs GPUs): when the router picks a holder on replica B
  for a request landing on replica A, the transfer stays backend-side
  (holder → executor over NIXL; router only passes the pair in the
  decision, as `pd_aware` already does with `transfer_pair`). The
  router never proxies KV bytes — same rule as the proxy path
  (headers only, bodies stream end-to-end).

## Explicitly out

- Router-side KV storage (SSD cache in the router): the router holds
  hashes, never bytes. A router-spooled tier would put GBs of KV in
  the routing layer and break the chained Envoy→cam-router topology.
- Prefetch/warming pushes: the router doesn't issue backend writes;
  events are backend-initiated, router-applied. Same direction as
  today.

## Grounding order (paid run)

1. Confirm `*_by_source` labels + `medium` values on live vLLM.
2. Fit the tier curve weights against measured hit/TTFT deltas
   (today's 1.0/0.5/0.5/0.2 are uncalibrated).
3. NIXL transfer numbers decide whether byte-P2P beats recompute at
   each tier (the `transfer_ms_per_kb` vs `recompute_ms` comparison
   already exists for P/D — reuse it per tier).
