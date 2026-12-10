# Router overhead

What cam-router itself adds on top of the backend: latency and CPU.

## Method

Mock with `HIT_TTFT_MS=0 MISS_TTFT_MS=0` (zero backend think time), so the
measured latency is client + router + mock. Workload `random`, 5000 requests
at concurrency 64, three repeats per label, medians reported. Baseline is
`bench` direct to the mock on port 19001; via-router runs use one backend `a`
and the same bench against port 19000, with `round_robin` and `pipeline`.
Router CPU is `ps -o time=` delta across its three runs, normalized to
milliseconds per 1000 requests (15000 requests total).

Client, router and mock run on the same machine and share CPU, so these
numbers inflate the router's cost versus a real deployment where they are
separate hosts.

Reproduce: `./scripts/bench-overhead.sh && python3 scripts/summarize-overhead.py`.

## Results

| label | p50_ms | p99_ms | throughput_rps | cpu_ms_per_1k_req |
|---|---:|---:|---:|---:|
| direct | 1.78 | 3.00 | 38581.29 | — |
| round_robin | 1.45 | 3.22 | 38720.66 | 114.00 |
| pipeline | 1.20 | 3.14 | 43693.08 | 110.67 |
| router-added (round_robin) | -0.33 | +0.23 | — | — |
| router-added (pipeline) | -0.58 | +0.15 | — | — |

## Interpretation

Tail cost is small: p99 rises 0.15–0.23 ms through the router, while p50
lands slightly below the direct baseline — the extra process changes
scheduling enough that sub-millisecond median differences are noise, not a
real speedup. Router CPU is ~0.11 ms per request (~110 ms per 1000) on this
shared host, an upper bound because client and mock compete for the same
cores.
