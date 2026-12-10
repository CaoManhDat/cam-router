//! Mock vLLM: stateful per-backend prefix cache for bench work.
//!
//! Hit rule: each mock remembers the preambles IT has served (first 120
//! chars of prompt text). First sight of a preamble = MISS (TTFT 150ms,
//! full prefill recompute); repeat sight on the SAME mock = HIT (TTFT 30ms,
//! KV-cache reuse). Different mocks don't share: the same preamble sent to
//! mock-a then mock-b misses twice — exactly like real vLLM KV-cache.
//!
//! Why this proves affinity: with N distinct preambles repeated R times,
//! round-robin sprays each preamble across all backends (N*B misses), while
//! prefix-affinity pins each preamble to one backend (N misses). The bench
//! `skewed` workload exploits this: 8 preamble groups x repeats.
//!
//! Delays are uncalibrated defaults (HIT 30ms / MISS 150ms); the paid GPU run
//! (docs/gpu-runbook.md) replaces them with measured values.
//! Two modes: non-stream JSON, or SSE stream (5 chunks x TPOT).
//! Streaming uses `futures::stream::unfold` (no async-stream macro, avoids
//! the rust-analyzer "desugared expr" diagnostic spam).

use axum::{
    body::Body,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use dashmap::DashSet;
#[path = "../../src/chain.rs"]
mod chain;
#[allow(dead_code)] // shared with the router; mock uses a subset
#[path = "../../src/tokenize.rs"]
mod tokenize;use futures::stream::StreamExt;
use serde_json::{json, Value};
use std::{
    convert::Infallible,
    env,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

/// Preamble length that defines a cache key. 120 chars covers
/// `shared-prefix group-07 xxx...` while excluding the unique `q123` suffix
/// the bench appends after padding — same group = same key, different
/// question = still a hit (like a shared system prompt with varying user turn).
const PREAMBLE_LEN: usize = 120;

/// P/D role of this mock process: `coupled` (default, binary hit/miss
/// prefill cost), `prefill` (TTFT grows with prompt length, fast TPOT),
/// or `decode` (small TTFT + simulated NIXL pull
/// `TRANSFER_MS_PER_KB × prompt KB`, TPOT degrades with inflight).
/// Latency model only — the OpenAI API, `/healthz`, and `/metrics`
/// shapes are identical across roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Coupled,
    Prefill,
    Decode,
}

impl Role {
    fn from_env() -> Self {
        match env::var("ROLE").as_deref() {
            Ok("prefill") => Self::Prefill,
            Ok("decode") => Self::Decode,
            _ => Self::Coupled,
        }
    }
}

/// Per-process mock tuning, all via env (one mock per port in compose).
#[derive(Clone)]
struct Cfg {
    /// Label in response body + logs (`a`/`b`/`c`).
    id: String,
    /// Model ids advertised by `GET /v1/models`.
    models: Vec<String>,
    /// `MAX_MODEL_LEN`: advertised like vLLM and enforced on prompt
    /// (chars/4) + max_tokens; 0 = no limit, not advertised.
    max_model_len: u64,
    /// P/D role.
    role: Role,
    /// TTFT for prefix HIT (KV-cache reuse).
    hit_ttft_ms: u64,
    /// TTFT for prefix MISS (full prefill recompute).
    miss_ttft_ms: u64,
    /// Per-token delay on HIT (fast decode, cache-warm).
    hit_tpot_ms: u64,
    /// Per-token delay on MISS.
    miss_tpot_ms: u64,
    /// Tokens per streamed reply (`CHUNKS`, default 5; decode-heavy
    /// benches set 50). Fixed per process: enough for TTFT vs E2E split.
    chunks: usize,
    /// P/D knobs: prefill cost per prompt token, decode cost per output
    /// token, simulated transfer cost per prompt KB. Router shares the
    /// transfer assumption (`transfer_ms_per_kb`) for its estimates.
    prefill_ms_per_token: f64,
    decode_ms_per_token: f64,
    transfer_ms_per_kb: f64,
    /// Prompts this mock has already served (its private KV-cache).
    /// DashSet: concurrent insert/contains, unbounded for bench scale.
    seen: Arc<DashSet<String>>,
    /// `MOCK_CACHE=chain`: block-level prefix cache instead of preamble key.
    chain_cache: bool,
    /// White-box event sink: router `/kv-events` URL (env `KV_SINK`).
    /// When set, each served request POSTs a `stored` event with the same
    /// chain hashes the router scores, so the confirm path is exercised
    /// end-to-end in benches. Unset = silent mock (previous behavior).
    kv_sink: Option<String>,
    /// vLLM-fidelity simulation state (admission + counters).
    sim: Arc<Sim>,
}

/// Admission + counters backing the vLLM-style `/metrics` endpoint.
///
/// Shape mirrors real vLLM V1 exposition (`docs/design/metrics.md` in the
/// vLLM tree): gauges without suffix, counters with `_total`, `model_name`
/// label. Values are simulated but load-responsive: `waiting`/`running`
/// come from a real admission semaphore, `kv_cache_usage_perc` grows with
/// running requests, prefix counters follow the same hit/miss rule as the
/// chat handler. Anything the router's scraper accepts from this mock it
/// will accept from real vLLM.
struct Sim {
    /// Requests executing (post-admission). Drives running + kv_perc.
    running: AtomicUsize,
    /// Requests queued for admission. >0 only when inflight exceeds
    /// `max_running` (continuous-batching saturation, like vLLM).
    waiting: AtomicUsize,
    /// KV pressure per running request. kv_perc = min(0.99, running * this).
    kv_per_req: f64,
    /// Admission semaphore: requests beyond the cap queue in `waiting`,
    /// like vLLM continuous batching under saturation. Cap comes from
    /// `MOCK_MAX_RUNNING` (default huge = never queues;
    /// set low, e.g. 2, to simulate a saturated backend).
    admit: Arc<tokio::sync::Semaphore>,
    /// Prefix-cache counters, in prompt-token proxy units (chars/4).
    /// Queries/hits mirror the chat handler's hit rule exactly.
    prefix_queries: AtomicU64,
    prefix_hits: AtomicU64,
    /// Token counters.
    prompt_tokens: AtomicU64,
    generation_tokens: AtomicU64,
    /// Finished requests (all `stop` — the mock never truncates).
    requests_ok: AtomicU64,
    /// Inter-token latency histogram sum (µs) + count, one per chunk.
    itl_sum_us: AtomicU64,
    itl_count: AtomicU64,
    /// Advertised KV size, proportional to `MOCK_MAX_RUNNING` (64 blocks
    /// per slot) so a mixed fleet reports mixed capacity like real vLLM.
    num_gpu_blocks: usize,
    /// SSE chunks actually sent: stops growing when the router cancels a
    /// stream whose client went away (`mock_stream_chunks_total`).
    stream_chunks: AtomicU64,
    /// Responses that ran to the end (non-stream body built, or `[DONE]`
    /// sent); a cancelled request never gets here (`mock_finished_total`).
    finished: AtomicU64,
}

impl Sim {
    fn from_env() -> Self {
        let max_running = env::var("MOCK_MAX_RUNNING")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1000);
        let kv_per_req = env::var("KV_PERC_PER_REQ")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.08);
        Self {
            running: AtomicUsize::new(0),
            waiting: AtomicUsize::new(0),
            admit: Arc::new(tokio::sync::Semaphore::new(max_running.max(1))),
            num_gpu_blocks: max_running.max(1) * 64,
            stream_chunks: AtomicU64::new(0),
            finished: AtomicU64::new(0),
            kv_per_req,
            prefix_queries: AtomicU64::new(0),
            prefix_hits: AtomicU64::new(0),
            prompt_tokens: AtomicU64::new(0),
            generation_tokens: AtomicU64::new(0),
            requests_ok: AtomicU64::new(0),
            itl_sum_us: AtomicU64::new(0),
            itl_count: AtomicU64::new(0),
        }
    }

    /// Render Prometheus text in real vLLM V1 shape (gauges bare, counters
    /// `_total`, `model_name` label). Called on `GET /metrics`.
    fn render(&self, model: &str) -> String {
        let running = self.running.load(Ordering::Relaxed);
        let waiting = self.waiting.load(Ordering::Relaxed);
        let kv = (running as f64 * self.kv_per_req).min(0.99);
        let mut s = String::with_capacity(1024);
        let g = |s: &mut String, name: &str, help: &str, v: String| {
            use std::fmt::Write;
            let _ = writeln!(
                s,
                "# HELP {name} {help}.\n# TYPE {name} gauge\n{name}{{model_name=\"{model}\"}} {v}"
            );
        };
        let c = |s: &mut String, name: &str, help: &str, v: u64| {
            use std::fmt::Write;
            let _ = writeln!(
                s,
                "# HELP {name}_total {help}.\n# TYPE {name}_total counter\n{name}_total{{model_name=\"{model}\"}} {v}"
            );
        };
        g(&mut s, "vllm:num_requests_running",
            "Number of requests in model execution batches", running.to_string());
        g(&mut s, "vllm:num_requests_waiting",
            "Number of requests waiting to be processed", waiting.to_string());
        g(&mut s, "vllm:kv_cache_usage_perc",
            "Fraction of used KV cache blocks (0-1)", format!("{kv:.4}"));
        c(&mut s, "vllm:prefix_cache_queries",
            "Number of prefix cache queries", self.prefix_queries.load(Ordering::Relaxed));
        c(&mut s, "vllm:prefix_cache_hits",
            "Number of prefix cache hits", self.prefix_hits.load(Ordering::Relaxed));
        c(&mut s, "vllm:prompt_tokens",
            "Total number of prompt tokens processed", self.prompt_tokens.load(Ordering::Relaxed));
        // Histogram sum/count only (no buckets): all the router reads.
        let _ = std::fmt::Write::write_fmt(&mut s, format_args!(
            "vllm:inter_token_latency_seconds_sum {}\nvllm:inter_token_latency_seconds_count {}\n",
            self.itl_sum_us.load(Ordering::Relaxed) as f64 / 1e6,
            self.itl_count.load(Ordering::Relaxed)));
        c(&mut s, "vllm:generation_tokens",
            "Total number of generated tokens", self.generation_tokens.load(Ordering::Relaxed));
        // Labeled success + cache-config info (router reads the labels).
        // Tier breakdown of cached tokens: all mock hits are
        // device-resident (no offload/p2p in the mock); zeros keep the
        // family shape identical to real vLLM so the scraper parses both.
        use std::fmt::Write;
        let ok = self.requests_ok.load(Ordering::Relaxed);
        let hits = self.prefix_hits.load(Ordering::Relaxed);
        let _ = writeln!(
            s,
            "# TYPE vllm:request_success_total counter\nvllm:request_success_total{{finished_reason=\"stop\",model_name=\"{model}\"}} {ok}"
        );
        let _ = writeln!(
            s,
            "# HELP vllm:prompt_tokens_cached_by_source_total Prefix-cache hit tokens by tier.\n# TYPE vllm:prompt_tokens_cached_by_source_total counter"
        );
        for src in ["device", "host", "disk", "p2p", "external_unspecified"] {
            let v = if src == "device" { hits } else { 0 };
            let _ = writeln!(
                s,
                "vllm:prompt_tokens_cached_by_source_total{{source=\"{src}\",model_name=\"{model}\"}} {v}"
            );
        }
        let _ = writeln!(
            s,
            "# HELP vllm:cache_config_info Information of the LLMEngine CacheConfig\n# TYPE vllm:cache_config_info gauge\nvllm:cache_config_info{{block_size=\"16\",enable_prefix_caching=\"True\",model_name=\"{model}\",num_gpu_blocks=\"{}\"}} 1.0",
            self.num_gpu_blocks
        );
        let _ = writeln!(s, "mock_stream_chunks_total {}", self.stream_chunks.load(Ordering::Relaxed));
        let _ = writeln!(s, "mock_finished_total {}", self.finished.load(Ordering::Relaxed));
        s
    }
}

#[tokio::main]
async fn main() {
    tokenize::init_from_env();
    let port = env::var("PORT").unwrap_or_else(|_| "8001".to_string());
    let cfg = Cfg {
        id: env::var("MOCK_ID").unwrap_or_else(|_| port.clone()),
        models: env::var("MOCK_MODELS")
            .unwrap_or_else(|_| "mock".to_string())
            .split(',')
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_string)
            .collect(),
        max_model_len: env::var("MAX_MODEL_LEN").ok().and_then(|v| v.parse().ok()).unwrap_or(0),
        role: Role::from_env(),
        hit_ttft_ms: env::var("HIT_TTFT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30),
        miss_ttft_ms: env::var("MISS_TTFT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(150),
        hit_tpot_ms: env::var("HIT_TPOT_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10),
        miss_tpot_ms: env::var("MISS_TPOT_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(30),
        chunks: env::var("CHUNKS").ok().and_then(|v| v.parse().ok()).unwrap_or(5),
        prefill_ms_per_token: env::var("PREFILL_MS_PER_TOKEN")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.05),
        decode_ms_per_token: env::var("DECODE_MS_PER_TOKEN")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10.0),
        transfer_ms_per_kb: env::var("TRANSFER_MS_PER_KB")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2.0),
        seen: Arc::new(DashSet::new()),
        chain_cache: env::var("MOCK_CACHE").as_deref() == Ok("chain"),
        kv_sink: env::var("KV_SINK").ok().filter(|s| !s.is_empty()),
        sim: Arc::new(Sim::from_env()),
    };
    let app = Router::new()
        .route(
            "/v1/models",
            get(|State(cfg): State<Cfg>| async move {
                let data: Vec<_> = cfg
                    .models
                    .iter()
                    .map(|id| match cfg.max_model_len {
                        0 => json!({"id": id, "object": "model"}),
                        len => json!({"id": id, "object": "model", "max_model_len": len}),
                    })
                    .collect();
                Json(json!({"object": "list", "data": data}))
            }),
        )
        .route("/v1/chat/completions", post(chat))
        .route("/v1/completions", post(chat))
        // Instant, cache-independent: K8s readiness/liveness probe target.
        // Liveness (K8s) owns dead-Pod detection; the router owns quality
        // (passive ejection) — see registry.rs. No TTFT sleep here on purpose.
        .route("/healthz", get(|| async { "ok" }))
        // vLLM-fidelity `/metrics`: same shape as real vLLM
        // exposition so the router scraper can't tell mock from real.
        .route(
            "/metrics",
            get(|State(cfg): State<Cfg>| async move {
                (
                    [("content-type", "text/plain; version=0.0.4")],
                    cfg.sim.render("mock"),
                )
            }),
        )
        .with_state(cfg);
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}"))
        .await
        .unwrap();
    println!("mock on {port}");
    // Same PID-1 SIGTERM discipline as the router: exit promptly on
    // scale-down so endpoints update and chaos tests bite.
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap();
}

/// Ctrl-C locally, SIGTERM in K8s. Mock drains fast (delays are ms-scale).
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("ctrl-c handler failed");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler failed")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

/// Full prompt text (message contents joined) — the same head the router
/// chain-hashes. Kept in sync with the router's `normalize` by construction:
/// both join contents; the chain function truncates to its own window.
fn prompt_text(v: &Value) -> String {
    v.get("messages")
        .and_then(|m| m.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|m| m.get("content").and_then(|c| c.as_str()))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_else(|| v.to_string())
}

/// Best-effort white-box emission: POST a `stored` event to the router.
/// Fire-and-forget (never delays or fails the mock response).
fn emit_stored(sink: &str, backend_id: &str, prompt: &str) {
    let hashes = tokenize::chain_hashes_routed(prompt);
    if hashes.is_empty() {
        return;
    }
    let sink = sink.to_string();
    let bid = backend_id.to_string();
    tokio::spawn(async move {
        let _ = reqwest::Client::new()
            .post(&sink)
            .json(&serde_json::json!({
                "type": "stored",
                "backend_id": bid,
                "hashes": hashes,
                "index": 0,
            }))
            .timeout(std::time::Duration::from_secs(2))
            .send()
            .await;
    });
}

/// Extract the cache key: concat of message contents, first 120 chars.
/// Matches the bench `skewed` construction (group tag up front, unique suffix
/// after padding) and the router's prefix notion (head matters, tail varies).
fn preamble_key(v: &Value) -> String {
    let text = v
        .get("messages")
        .and_then(|m| m.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|m| m.get("content").and_then(|c| c.as_str()))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_else(|| v.to_string());
    text.chars().take(PREAMBLE_LEN).collect()
}

/// RAII accounting: releases the running slot and flushes telemetry
/// counters when the request completes on any path (both branches, errors).
struct AcctGuard {
    sim: Arc<Sim>,
    prompt_n: u64,
    hit_n: u64,
    gen_n: u64,
}

impl Drop for AcctGuard {
    fn drop(&mut self) {
        self.sim.running.fetch_sub(1, Ordering::Relaxed);
        self.sim.prompt_tokens.fetch_add(self.prompt_n, Ordering::Relaxed);
        self.sim.prefix_queries.fetch_add(self.prompt_n, Ordering::Relaxed);
        self.sim.prefix_hits.fetch_add(self.hit_n, Ordering::Relaxed);
        self.sim.generation_tokens.fetch_add(self.gen_n, Ordering::Relaxed);
        self.sim.requests_ok.fetch_add(1, Ordering::Relaxed);
    }
}

/// Single handler for both stream and non-stream (branched by `stream` flag).
async fn chat(State(cfg): State<Cfg>, body: String) -> Response {
    // Parse leniently: garbage still gets a mock answer (router tests
    // malformed bodies too); `stream` defaults to false like OpenAI.
    let v: Value = serde_json::from_str(&body).unwrap_or(json!({}));
    let stream = v.get("stream").and_then(|s| s.as_bool()).unwrap_or(false);
    let need = (body.len() / 4) as u64 + ["max_completion_tokens", "max_tokens"]
            .iter()
            .find_map(|k| v.get(k).and_then(Value::as_u64))
            .unwrap_or(0);
    if cfg.max_model_len > 0 && need > cfg.max_model_len {
        // vLLM's shape: 400 with the limit in the message.
        let msg = format!("maximum context length is {} tokens, requested {need}", cfg.max_model_len);
        return (StatusCode::BAD_REQUEST, Json(json!({"error": {"message": msg}}))).into_response();
    }
    // Stateful hit: seen this preamble on THIS mock before?
    // `insert` returns false when already present -> HIT.
    // `MOCK_CACHE=chain`: vLLM-like prefix cache, the cached share of the
    // prompt is its leading run of already-seen 256-char blocks; prefill
    // cost scales with the uncached rest. Default: whole-preamble hit/miss.
    let mut cached = if cfg.chain_cache {
        let hashes = chain::chain_hashes_chars(&prompt_text(&v));
        let matched = hashes.iter().take_while(|h| cfg.seen.contains(*h)).count();
        let total = hashes.len().max(1);
        for h in hashes {
            cfg.seen.insert(h);
        }
        matched as f64 / total as f64
    } else if cfg.seen.insert(preamble_key(&v)) {
        0.0
    } else {
        1.0
    };
    // Escape hatches for deterministic tests: FORCE_HIT=1 always hits,
    // FORCE_MISS=1 always misses (the bench uses neither; prod path).
    if env::var("FORCE_HIT").as_deref() == Ok("1") {
        cached = 1.0;
    }
    if env::var("FORCE_MISS").as_deref() == Ok("1") {
        cached = 0.0;
    }
    let hit = cached >= 0.5;
    // White-box: tell the router what this backend now hosts. Same hashes
    // the router scores (shared chain module). Fail-open, never blocks.
    if let Some(sink) = cfg.kv_sink.clone() {
        emit_stored(&sink, &cfg.id, &prompt_text(&v));
    }
    // Telemetry: admission (waiting -> running) + token-proxy counters.
    // Prompt tokens ≈ chars/4; generation = fixed chunks. The RAII guard
    // flushes counters on every return path (both branches below).
    let prompt_n = (body.len() / 4).max(1) as u64;
    cfg.sim.waiting.fetch_add(1, Ordering::Relaxed);
    let _permit = cfg.sim.admit.acquire().await.unwrap();
    cfg.sim.waiting.fetch_sub(1, Ordering::Relaxed);
    cfg.sim.running.fetch_add(1, Ordering::Relaxed);
    let _acct = AcctGuard {
        sim: cfg.sim.clone(),
        prompt_n,
        hit_n: (cached * prompt_n as f64) as u64,
        gen_n: cfg.chunks as u64,
    };
    let (ttft, tpot) = match cfg.role {
        // Coupled: prefill cost falls with the cached share.
        Role::Coupled => {
            let ttft = cfg.miss_ttft_ms as f64 - (cfg.miss_ttft_ms - cfg.hit_ttft_ms.min(cfg.miss_ttft_ms)) as f64 * cached;
            (ttft as u64, if hit { cfg.hit_tpot_ms } else { cfg.miss_tpot_ms })
        }
        // Prefill worker: TTFT grows with prompt length (full recompute),
        // decode trivially fast — long prompts are expensive here.
        Role::Prefill => {
            let base = if hit { cfg.hit_ttft_ms } else { cfg.miss_ttft_ms };
            let ttft = base as f64 + cfg.prefill_ms_per_token * prompt_n as f64;
            (ttft as u64, 5)
        }
        // Decode worker: one-time KV pull (`TRANSFER_MS_PER_KB × KB`,
        // the simulated NIXL fetch from the prefill side), then TPOT that
        // degrades with concurrent decodes sharing the worker.
        Role::Decode => {
            let kb = body.len() as f64 / 1024.0;
            let conc = cfg.sim.running.load(Ordering::Relaxed);
            // Prefix already cached here: blocks are local, no pull
            // (what the router's skip-prefill decider bets on).
            let pull = if hit { 0.0 } else { cfg.transfer_ms_per_kb * kb };
            let ttft = 10.0 + pull;
            let tpot = cfg.decode_ms_per_token * (1.0 + conc as f64 / 4.0);
            (ttft as u64, tpot as u64)
        }
    };
    // Engine-side ITL as vLLM would report it: one sample per generated chunk.
    cfg.sim.itl_sum_us.fetch_add(tpot * 1000 * cfg.chunks as u64, Ordering::Relaxed);
    cfg.sim.itl_count.fetch_add(cfg.chunks as u64, Ordering::Relaxed);
    // TTFT: time to first token = prefill cost. Sleep once before any byte.
    tokio::time::sleep(Duration::from_millis(ttft)).await;

    if !stream {
        cfg.sim.finished.fetch_add(1, Ordering::Relaxed);
        let resp = json!({
            "id": format!("chatcmpl-{}-{}", cfg.id, if hit {"hit"} else {"miss"}),
            "object": "chat.completion",
            "created": 0,
            "model": v.get("model").cloned().unwrap_or(json!("mock")),
            "choices": [{"index": 0, "message": {"role": "assistant", "content": format!("mock-{} {}", cfg.id, if hit {"HIT"} else {"MISS"})}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        });
        let mut r = (StatusCode::OK, Json(resp)).into_response();
        // Bench contract: router propagates this as `x-mock-hit`.
        r.headers_mut().insert(
            "x-mock-hit",
            if hit { "1" } else { "0" }.parse().unwrap(),
        );
        return r;
    }

    // Stream path: unfold carries chunk_index; each step sleeps TPOT then
    // emits one `data: {...}` SSE frame. No buffering: axum flushes per item.
    let tpot_d = Duration::from_millis(tpot);
    let chunks = cfg.chunks;
    let sim = cfg.sim.clone();
    let s = futures::stream::unfold(0usize, move |i| {
        let tpot_d = tpot_d;
        let sim = sim.clone();
        async move {
            if i < chunks {
                tokio::time::sleep(tpot_d).await;
                sim.stream_chunks.fetch_add(1, Ordering::Relaxed);
                let chunk = json!({"id":"chatcmpl-stream","object":"chat.completion.chunk","created":0,
                    "model":"mock","choices":[{"index":0,"delta":{"content":format!("tok{i} ")},"finish_reason":null}]});
                let frame = format!("data: {}\n\n", chunk);
                let bytes = bytes::Bytes::from(frame);
                Some((Ok::<_, Infallible>(bytes), i + 1))
            } else if i == chunks {
                sim.finished.fetch_add(1, Ordering::Relaxed);
                // Terminal frame per SSE/OpenAI convention.
                Some((Ok(bytes::Bytes::from_static(b"data: [DONE]\n\n")), i + 1))
            } else {
                None
            }
        }
    });
    // Box as axum Body: backpressure propagates (slow client pauses token gen).
    let body = Body::from_stream(s.map(|r| r.map_err(|_| "stream")));
    let mut resp = body.into_response();
    resp.headers_mut().insert(
        "content-type",
        "text/event-stream".parse().unwrap(),
    );
    resp.headers_mut().insert(
        "x-mock-hit",
        if hit { "1" } else { "0" }.parse().unwrap(),
    );
    resp
}
