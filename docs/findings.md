# How a cache-aware router loses its cache

The most useful thing this project found. All three routers tested send a
request to the engine that holds its prompt prefix, unless that engine
looks too busy. The results below show that the rule for "too busy" sets
the cache hit rate, more than how the prefix is matched.

## Why leaving costs so much

When a request leaves the engine holding its prefix, the new engine must
prefill the whole prompt again, and now two engines hold copies of it.
Under cache pressure, the extra copy evicts other prefixes, which then
miss too. A short queue on the engine that holds the prefix is usually
cheaper than that.

## Three times the rule was wrong

**1. An absolute load gap (vllm-project/router, `cache_aware`).** It
rebalances when the busiest and least busy engines differ by more than a
fixed number of requests. With the default gap, 16 concurrent requests
never reached it, so every request went to one of four engines and latency
rose 3-4x. Set to 2 it spread well and tied on normal workloads,
but under cache pressure its hit rate fell to 0.346 against cam-router's
0.590 on the simulator, and 0.470 against 0.888 on two A6000s. A gap of 2
is crossed by normal bursts, so prefixes keep moving. This is inferred
from the hit rates; I did not trace its decisions request by request.

**2. A tight relative bound (cam-router's own).** cam-router stays with
the prefix owner unless it carries more than k times the mean load. With
k = 2 on four engines, an owner at 9 of 16 requests in flight was already
"too busy", and 20-35 % of prefixes got a cold second copy. Raising k to 3
(kept at 2 for two or three engines, where 3 can never trigger) lifted
the hit rate from 0.940 to 0.950 and cut copies per prefix from 1.20
to 1.00.

**3. Moving away from a full KV cache (cam-router's own, traced).** A
rule moved requests off engines reporting KV usage of 0.9 or more. On two
small Mac engines both caches sat near that level, so a multi-turn chat
was moved away from the engine holding its history: the trace shows
requests scored 1.0 on one engine landing on the other, scored 0.06. The
moved chat re-prefilled its history and left a second copy, which pushed
both caches into eviction, so the next turns moved again. Hit rate varied
from 0.71 to 0.92 between identical runs. The fix: a request whose chosen
engine holds at least half its prompt stays and queues there, as llm-d
and vllm-router already do. After it, every run matched vllm-router at
0.916.

## What this means for a router

- Judge "too busy" relative to the fleet, not by a fixed gap, and set it
  high enough that ordinary bursts do not cross it.
- Count the cost of leaving: the prefill to redo and the copy it creates.
  When the request already has a cache hit, queueing in the engine is the
  default worth beating.
- Test under cache pressure. With room for everything, every rule above
  looks fine.

Details and raw runs: [`notes/benchmark-log.md`](notes/benchmark-log.md),
sections "Three-way", "Many-prefix gap: the load bound" and "Metal at HEAD
vs vllm-router".
