# cam-router docs

## Read first

- [`design.md`](design.md): how the router works: components, request
  flow, failure behavior.
- [`findings.md`](findings.md): how a cache-aware router loses its cache,
  the main result.
- [`results.md`](results.md): what the benchmarks showed, in two pages.

## Reference

- [`system.md`](system.md): every feature, policy, setting and metric,
  with how to run and test each.
- [`overhead.md`](overhead.md): latency and CPU the router adds.
- [`gpu-runbook.md`](gpu-runbook.md): how the GPU benchmark session was run.
- [`vllm-metrics-sample.txt`](vllm-metrics-sample.txt): a real vLLM
  `/metrics` page, used as a test fixture.

## Working notes

Written during the project and kept as they were. They show the goals
and reasoning at the time, including the aim to beat llm-d and
vllm-project/router, which `results.md` settles.

- [`notes/benchmark-log.md`](notes/benchmark-log.md): every benchmark run,
  in the order it was done, with setups, losses and fixes.
- [`notes/status.md`](notes/status.md): where the project ended and what
  was left open.
- [`notes/vision.md`](notes/vision.md): why the project started.
- [`notes/roadmap.md`](notes/roadmap.md): the original plan.
- [`notes/gaps.md`](notes/gaps.md): feature-by-feature comparison with llm-d.
- [`notes/competitors.md`](notes/competitors.md): survey of 14 routers and
  gateways.
- [`notes/test-plan.md`](notes/test-plan.md): the test tiers and what each
  could prove.
- [`notes/offloading.md`](notes/offloading.md): a KV offloading design,
  never built.
