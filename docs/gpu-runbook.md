# GPU runbook: one rented GPU VM, one session

## One-shot run

**Machine.** A GPU **VM** with root access (Ubuntu 22.04/24.04 with NVIDIA
drivers, e.g. a Lambda Cloud instance). Not a container pod (RunPod pods,
most "GPU container" offerings): the run uses kind, which needs Docker on
the host, and starts the engines with `docker run --gpus`. Ideally 4 GPUs
with >= 24 GB each (one vLLM engine per GPU). A single large GPU also works
(engines share it, the script warns), but contention makes the router
comparison weaker. >= 100 GB free disk.

**Steps.**

```bash
# 1. Locally, before renting (simulator engines, no GPU, ~5 min):
MODE=rehearse REPEATS=1 QSCALES="1 0.25" CALIB_N=40 ./scripts/gpu-run.sh
# 2. On the VM: install tools, prefetch the vLLM image and model (not timed).
./scripts/gpu-bootstrap.sh
# 3. On the VM: the measured run (hard 120 min wall clock).
MODE=gpu PRICE_PER_HOUR=<hourly price> ./scripts/gpu-run.sh
# 4. Copy gpu-results/<timestamp>-gpu.tar.gz back, then release the VM.
```

The rehearsal passed end to end on 2026-11-30 (engines, metric names,
calibration, h2h, qfloor sweep). It found and fixed four bugs that would
have burned paid time: engines dying silently while the script waited 30
minutes, `calibrate.sh` always exiting 1, calibration values emitted as
floats the mock ignores, and a hit/miss split that needed a mock-only header.

**Main question.** Does cam-router's engine-side cache-hit lead hold on real
vLLM? Before the h2h phase the script measures each engine's KV cache
(`vllm:cache_config_info`) and the real prompt token counts, then sizes the
pressure cells (`scripts/size-pressure.py`, written to
`pressure-sizing.json`) so the working set fits the fleet but not one
engine. Scale, deploy and ops checks are router behaviour and are covered
on kind (`docs/notes/benchmark-log.md`, Scorecard); they are not repeated on GPUs.
Rehearsal with the sizing step passed on 2026-11-30 (6.8 min).

**cam-router runs with its precise prefix path** (`KV_EVENTS=1`, default):
engines publish KV events over ZMQ to a NodePort on the kind node (topic
`kv@sim-<i>@<model>`, resolved by backend name), and cam-router gets the
model's `tokenizer.json` from the Hugging Face cache plus the engine's KV
block size from `vllm:cache_config_info`. This is the configuration
measured on real vLLM on the Mac. `cam-router-kv-config.txt` and
`h2h/cam-router-kv-events.txt` in the results prove it was live; the script
warns if no events arrived. `KV_EVENTS=0` runs cam-router without it.
Rehearsed end to end on 2026-12-02 (7.3 min, events from all 4 engines).

**What the run produces** (`gpu-results/<utc-timestamp>-gpu/`):
raw `/metrics` per engine (checks vLLM metric names), calibration cells and
`calibrate.env` (hit/miss TTFT/TPOT medians as mock env), the full cam-router
vs llm-d head-to-head on real vLLM (3 repeats, normal + overload cells), and
the `qscale` sweep (1/0.5/0.25, normal + overload) on real batch sizes. Every exit, including
failure or the watchdog, writes `run-metadata.json` (GPU list, image digests,
elapsed time, estimated cost), removes the engine containers and tars the
directory. The printed cost is elapsed hours x `PRICE_PER_HOUR`, not the
provider's bill.

**Not covered by this run** (stated so nobody expects them): ZMQ KV events
from real vLLM (verified on kind with the simulator, including both event
encodings; the vLLM 0.32 map format is unit-tested on captured bytes), and
P/D latency with NIXL. The handoff itself ran on 2x A6000 on 2026-12-05
(`PHASES=pd`, `docs/notes/benchmark-log.md`), but the KV transfer was host-staged at
~35 MB/s, so P/D timing waits on UCX transport tuning.

**Kill rules.** The default 120-minute hard wall (`WALL_MIN`) is also the
kill rule: keep the partial tarball rather than renting again. Keep the
**$50 hard cap**; abort if spend reaches it, or if Qwen3-8B still will not
serve after 30 minutes of image/OOM debugging. `WALL_MIN`, `PHASES`,
`ENGINES`, `CALIB_N`, `REPEATS`, `NORMAL_CELLS`, `OVERLOAD_CELLS`, `MODEL`,
`VLLM_IMAGE` and `MAX_TOKENS` scale the run without editing the script. GPU
mode defaults to `MAX_TOKENS=64`.

Goal: measure real vLLM TTFT/TPOT (prefix-cache hit vs cold miss) to replace
the mock's uncalibrated defaults (`HIT_TTFT_MS=30`, `MISS_TTFT_MS=150`), and
rerun the llm-d head-to-head on real engines. The P/D knobs
(`PREFILL_MS_PER_TOKEN`, `DECODE_MS_PER_TOKEN`) and NIXL transfer grounding
need a P/D engine pair and are a later rental (sections below kept as the
procedure for it).

## Provider + cost cap

- A GPU VM (see "Machine" above; RunPod container pods do not work for
  the one-shot run). Prices for reference: Current RunPod community (spot-like, preemptible, per-second billing, Nov 2026): A100 PCIe 40GB from $1.19/hr, A100 SXM 80GB from $1.39/hr; Secure Cloud (on-demand): $2.09 / $2.19/hr.
  A 2h session is ≈ $2.50–$4.50 of compute; budget **$50 hard cap, 2h kill**.
- Kill criteria (abort, keep mocks, no second rental): spend hits $50,
  wall-clock hits 2h, or vLLM won't serve Qwen3-8B (OOM / image pull fail
  after 30 min of debug). The mock numbers stand — calibration is a
  refinement, not a gate.

## Image

- `vllm/vllm-openai:latest` (CUDA 12.x) + model `Qwen/Qwen3-8B`.
- Serve twice: prefix-caching ON (`--enable-prefix-caching`) and OFF.
  Same prompts both ways; the ON–OFF delta is the cache effect.
- Concurrency 1 for TTFT measurement (no queueing noise); n≥200 per cell.

## Prompts (exact)

- Shared-prefix set: one ~1200-token system/preamble block (reuse the
  bench `skewed` preamble shape: 8 groups × fixed 600-char head) + unique
  short question tail. Run each group head TWICE back-to-back: 1st = cold
  miss, 2nd = guaranteed hit (same process, caching ON).
- Cold set: fully random 600-char prompts (never repeat) = miss baseline.
- P/D set: 2KB prompts, `--max-tokens 5` (prefill-heavy) vs 50-token
  prompts, `--max-tokens 200` streamed (decode-heavy), against a
  two-engine P/D pair (`--kv-transfer-config '{"kv_connector":"NixlConnector",
  "kv_role":"kv_producer"}'` / `'kv_consumer'`).

## Measurement method

- TTFT = time from request send to first SSE `data:` chunk (client-measured,
  `curl -N` + timestamps or the bench `--stream` path — E2E-after-drain
  already verified honest). TPOT = (last-chunk − first-chunk)/(chunks − 1).
- n≥200 per cell (hit/miss × caching on/off × prefill/decode-heavy).
  Report median + p95, not mean.
- Scrape `/metrics` once per cell, save raw: confirms
  `vllm:num_requests_waiting`, `vllm:kv_cache_usage_perc`,
  `vllm:prefix_cache_queries_total/_hits_total`,
  `vllm:prompt_tokens_cached_by_source_total{source}`,
  `vllm:cache_config_info{enable_prefix_caching}`,
  `vllm:nixl_xfer_time_seconds` + `vllm:nixl_bytes_transferred`.
  Eyeball names against `docs/vllm-metrics-sample.txt`; parser change
  only if names drifted.

## Bench cells (exact commands)

Bench reports `ttft_*_p50_ms` + `tpot_*_p50_ms` (overall + hit/miss
split via the backend's hit header) — paste the four medians per cell
into `calibrate.sh` input. Concurrency 1 (no queueing noise), n≥200.
`--model` must match the served name (vLLM validates it); `--max-tokens`
bounds outputs per cell (0 = backend default).

```bash
# TTFT hit/miss, caching ON then OFF (same prompts both ways).
./target/debug/bench --base-url http://GPU:8000 --n 200 --concurrency 1 \
  --workload skewed --model Qwen/Qwen3-8B --max-tokens 5 --out cell_ttft.json
# TPOT hit/miss, decode-heavy streamed (long outputs).
./target/debug/bench --base-url http://GPU:8000 --n 200 --concurrency 1 \
  --workload decode-heavy --stream --model Qwen/Qwen3-8B --max-tokens 200 \
  --out cell_tpot.json
# Prefill-heavy (2KB prompts, short outputs) vs the same cells above.
./target/debug/bench --base-url http://GPU:8000 --n 200 --concurrency 1 \
  --workload prefill-heavy --model Qwen/Qwen3-8B --max-tokens 5 \
  --out cell_prefill.json
```

Merge stream + non-stream cells into one JSON
`{hit_ttft_ms, miss_ttft_ms, hit_tpot_ms, miss_tpot_ms}` (nulls allowed —
non-stream has no TPOT signal) and feed `scripts/calibrate.sh`.

## Plug-in

- Feed the medians into `scripts/calibrate.sh` as JSON (see script header
  for schema), paste its `export` output into the bench env, re-run the
  repeatable matrix, replace the `TODO(calibration)` placeholders. Done.
