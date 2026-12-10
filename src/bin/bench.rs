//! Bench client: Rust load-gen, no Python needed.
//!
//! Workloads:
//! - `random`: unique prompt per request (no prefix reuse; affinity can't help).
//! - `shared-prefix`: every prompt starts with `shared-prefix` but each has a
//!   unique question id up front (shows mock HIT without routing win).
//! - `mixed`: alternate shared/random (sanity: RR must split evenly).
//! - `skewed`: 8 preamble groups, `i % 8` picks the group. Same
//!   group shares the first 120 chars (bench pads before the unique `q{i}`
//!   suffix), so the mock treats repeats as cache hits — but ONLY on the
//!   mock that served that preamble before. RR sprays each group across all
//!   backends (8 groups x 3 backends = 24 cold misses); prefix_affinity pins
//!   each group to one backend (8 misses). Expected: affinity hit_rate ~75%+
//!   vs RR ~25% on 8x16=128 requests, plus lower p50 (30ms vs 150ms TTFT).
//! - `many-prefix`: Zipf-distributed prefixes made from distinct words, sized
//!   to fit the fleet but not one engine pod, exposing prefix-cache routing.
//! - `multiturn`: sessions whose prompts grow by one deterministic turn at a
//!   time, exposing prefix reuse across successive requests in a chat.
//!
//! Hit accounting: reads `x-mock-hit` (true backend cache hit, propagated by
//! router from upstream) and `x-prefix-hit` (router affinity-table hit).
//! The gap = warmup (routed-to-owner before owner cached — first sight).

use clap::Parser;
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, default_value = "http://localhost:8000")]
    base_url: String,
    #[arg(long, default_value_t = 200)]
    n: usize,
    #[arg(long, default_value_t = 20)]
    concurrency: usize,
    /// Workload: random | shared-prefix | mixed | skewed | partial |
    /// prefill-heavy | decode-heavy | size-skewed | many-prefix | multiturn |
    /// agent. many-prefix reuses Zipf-selected distinct-word prefixes;
    /// multiturn extends each session's previous prompt like a growing chat
    /// history; agent is multiturn behind one long system prompt shared by
    /// every session (`--prefix-words` words), like a coding agent.
    #[arg(long, default_value = "mixed")]
    workload: String,
    /// Number of independent many-prefix system prefixes.
    #[arg(long, default_value_t = 60)]
    prefixes: usize,
    /// Distinct words in each many-prefix system prefix.
    #[arg(long, default_value_t = 400)]
    prefix_words: usize,
    /// Zipf exponent for many-prefix selection (0 = uniform).
    #[arg(long, default_value_t = 1.0)]
    zipf: f64,
    /// Seed for deterministic many-prefix selection.
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// Number of multiturn chat sessions.
    #[arg(long, default_value_t = 64)]
    sessions: usize,
    /// Number of turns cycled through by each multiturn session.
    #[arg(long, default_value_t = 8)]
    turns: usize,
    /// Send x-cam-router-session: s<id> for multiturn requests.
    #[arg(long, default_value_t = false)]
    session_header: bool,
    /// Write per-second completion/latency buckets to this CSV file.
    #[arg(long)]
    timeseries: Option<String>,
    /// Write one CSV row per answered request: start ms, many-prefix id,
    /// backend, router prefix ratio, status, e2e ms (routing post-mortems).
    #[arg(long)]
    trace: Option<String>,
    /// Keep issuing requests for N seconds instead of stopping at --n (0 = off).
    #[arg(long, default_value_t = 0)]
    duration_s: u64,
    #[arg(long, default_value_t = false)]
    stream: bool,
    /// Model name sent in the body. Mocks ignore it; real vLLM validates
    /// it against the served model (paid run passes the served name).
    #[arg(long, default_value = "mock")]
    model: String,
    /// Max completion tokens (0 = omit, backend default). Paid TPOT cells
    /// bound this (short for prefill-heavy, 200 for decode-heavy).
    #[arg(long, default_value_t = 0)]
    max_tokens: u32,
    /// Write result JSON to this file (in addition to stdout). Used by
    /// scripts/bench-matrix.sh for repeatable runs.
    #[arg(long)]
    out: Option<String>,
    /// Flow-control probe: every K-th request carries
    /// `x-cam-router-priority: 10` (class "high"). 0 = off.
    #[arg(long, default_value_t = 0)]
    high_every: usize,
    /// Fairness probe: request i % N == 1 is flow "quiet", the rest flow
    /// "noisy" (sent as `x-cam-router-flow`). 0 = no flow header.
    #[arg(long, default_value_t = 0)]
    flows: usize,
}

/// Per-request class for the flow-control probe (None when probes off).
fn class_for(i: usize, high_every: usize, flows: usize) -> (Option<i32>, Option<&'static str>, String) {
    let prio = (high_every > 0 && i.is_multiple_of(high_every)).then_some(10);
    // i % N == 1 (not 0): must not coincide with the high-priority probe.
    let flow = (flows > 0).then(|| if i % flows == 1 { "quiet" } else { "noisy" });
    let class = match (prio, flow) {
        (Some(_), _) => "high".to_string(),
        (None, Some(f)) => f.to_string(),
        (None, None) => "all".to_string(),
    };
    (prio, flow, class)
}

#[derive(Clone)]
struct PromptConfig {
    workload: String,
    prefix_words: usize,
    sessions: usize,
    turns: usize,
}

impl From<&Args> for PromptConfig {
    fn from(a: &Args) -> Self {
        Self {
            workload: a.workload.clone(),
            prefix_words: a.prefix_words,
            sessions: a.sessions,
            turns: a.turns,
        }
    }
}

/// SplitMix64: tiny, reproducible, and independent of RNG crate versions.
struct SeededPrng(u64);

impl SeededPrng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn next_f64(&mut self) -> f64 {
        // Use the high 53 bits to produce a deterministic value in [0, 1).
        (self.next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
    }
}

struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    fn new(n: usize, exponent: f64) -> Self {
        let total: f64 = (0..n)
            .map(|rank| {
                if exponent == 0.0 {
                    1.0
                } else {
                    ((rank + 1) as f64).powf(-exponent)
                }
            })
            .sum();
        if total == 0.0 || !total.is_finite() {
            return Self { cdf: vec![] };
        }
        let mut sum = 0.0;
        let cdf = (0..n)
            .map(|rank| {
                let weight = if exponent == 0.0 {
                    1.0
                } else {
                    ((rank + 1) as f64).powf(-exponent)
                };
                sum += weight;
                sum / total
            })
            .collect();
        Self { cdf }
    }

    fn sample(&self, rng: &mut SeededPrng) -> usize {
        let draw = rng.next_f64();
        self.cdf
            .iter()
            .position(|&cumulative| draw < cumulative)
            .unwrap_or(self.cdf.len() - 1)
    }
}

fn many_prefix_prompt(prefix: usize, prefix_words: usize, i: usize) -> String {
    let system = (0..prefix_words)
        .map(|word| format!("p{prefix}w{word}"))
        .collect::<Vec<_>>()
        .join(" ");
    // Ten unique-per-request tail words; no repeated-character token tricks.
    format!("{system}\nquestion request {i} for prefix {prefix} give a short answer")
}

fn multiturn_prompt(session: usize, turn: usize) -> String {
    let system = (0..150)
        .map(|word| format!("s{session}w{word}"))
        .collect::<Vec<_>>()
        .join(" ");
    let turns = (0..=turn)
        .flat_map(|t| {
            (0..60)
                .map(move |word| format!("s{session}t{t}w{word}"))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>()
        .join(" ");
    format!("{system}\n{turns}")
}

/// Build one prompt for request `i`. Skewed keeps the group tag inside the
/// first 120 chars (mock preamble key) and pushes uniqueness past it.
fn prompt_for(config: &PromptConfig, i: usize, many_prefix: usize) -> String {
    match config.workload.as_str() {
        "many-prefix" => many_prefix_prompt(many_prefix, config.prefix_words, i),
        "multiturn" => {
            let session = i % config.sessions;
            let turn = (i / config.sessions) % config.turns;
            multiturn_prompt(session, turn)
        }
        "agent" => {
            let session = i % config.sessions;
            let turn = (i / config.sessions) % config.turns;
            let system = (0..config.prefix_words).map(|w| format!("sys{w}")).collect::<Vec<_>>().join(" ");
            // Drop the per-session system line: sessions differ only after the shared one.
            let history = multiturn_prompt(session, turn);
            format!("{system}\n{}", history.split_once('\n').map_or("", |(_, t)| t))
        }
        "shared-prefix" => format!("shared-prefix question {i} repeat the preamble"),
        "random" => format!("random prompt {i} {}", "x".repeat(50 + (i % 100))),
        "skewed" => {
            // 8 hot preambles, Zipf-ish: group = i % 8 gives even rotation;
            // real skew comes from routing (affinity pins, RR sprays).
            // Padding (600 x's) pushes the unique `q{i}` past BOTH the mock's
            // 120-char preamble key AND the router's 512-char prefix hash, so
            // same group = same key on both sides, different question still hits.
            let g = i % 8;
            format!("shared-prefix group-{g:02} {} | q{i}", "x".repeat(600))
        }
        "partial" => {
            // Partial-reuse proof (single-hash scores ZERO here, block wins):
            // ALL requests share the first 300 chars, then diverge per group.
            // Block0 (0-256) always matches, so block-level converges traffic
            // while single-hash would spray. Mock (120-char key) hits for all
            // after warmup — the win shows in per_backend concentration.
            let g = i % 4;
            format!(
                "{}group-{g:02} {} | q{i}",
                "shared-head ".repeat(25),
                "y".repeat(400)
            )
        }
        "prefill-heavy" => {
            // Long prompts (~2KB), short outputs. Prefill cost dominates;
            // decode pool pays transfer without enough decode to amortize it.
            let g = i % 8;
            format!("prefill-heavy group-{g:02} {} | q{i}", "x".repeat(1900))
        }
        "decode-heavy" => {
            // Short prompts, long outputs (run with --stream + mock
            // CHUNKS=50). Transfer is trivial; decode throughput dominates.
            let g = i % 8;
            format!("decode-heavy group-{g:02} short | q{i}")
        }
        "size-skewed" => {
            // Token-load proof shape: same 8 preamble groups (first 120
            // chars identical per group, so the mock key matches), but
            // alternating tiny (~100 chars, ~25 tok) and huge (~6KB,
            // ~1500 tok) bodies. Count-based load sees uniform "1 req";
            // token-load sees the 60x weight difference. Even i = tiny.
            let g = (i / 2) % 8;
            if i.is_multiple_of(2) {
                format!("size-skewed group-{g:02} {} | q{i}", "x".repeat(60))
            } else {
                format!("size-skewed group-{g:02} {} | q{i}", "x".repeat(6000))
            }
        }
        _ => {
            if i.is_multiple_of(2) {
                format!("shared-prefix question {i} repeat the preamble")
            } else {
                format!("random prompt {i} {}", "y".repeat(60))
            }
        }
    }
}

#[derive(Default)]
struct TimeBucket {
    completed: u64,
    errors: u64,
    // HTTP response latencies, including error responses. Transport errors
    // have no response latency and contribute only to completed/errors.
    latencies: Vec<f64>,
}

type Timeseries = Arc<tokio::sync::Mutex<BTreeMap<u64, TimeBucket>>>;

async fn record_completion(
    timeseries: &Option<Timeseries>,
    sec: u64,
    error: bool,
    latency_ms: Option<f64>,
) {
    let Some(timeseries) = timeseries else {
        return;
    };
    let mut buckets = timeseries.lock().await;
    let bucket = buckets.entry(sec).or_default();
    bucket.completed += 1;
    bucket.errors += u64::from(error);
    if let Some(latency_ms) = latency_ms {
        bucket.latencies.push(latency_ms);
    }
}

fn write_timeseries(path: &str, buckets: &BTreeMap<u64, TimeBucket>, final_sec: u64) {
    let last_sec = buckets.keys().next_back().copied().unwrap_or(0).max(final_sec);
    let mut csv = String::from("sec,completed,errors,p50_ms,p95_ms\n");
    // Include empty buckets so the CSV remains a true per-second time series.
    for sec in 0..=last_sec {
        let (completed, errors, mut latencies) = match buckets.get(&sec) {
            Some(bucket) => (bucket.completed, bucket.errors, bucket.latencies.clone()),
            None => (0, 0, vec![]),
        };
        latencies.sort_by(|x, y| x.partial_cmp(y).unwrap());
        let pct = |p: f64| {
            if latencies.is_empty() {
                0.0
            } else {
                latencies[((p * latencies.len() as f64) as usize).min(latencies.len() - 1)]
            }
        };
        csv.push_str(&format!(
            "{sec},{completed},{errors},{:.3},{:.3}\n",
            pct(0.5),
            pct(0.95)
        ));
    }
    std::fs::write(path, csv).unwrap();
}

#[tokio::main]
async fn main() {
    let a = Args::parse();
    if a.workload == "many-prefix" {
        assert!(a.prefixes > 0, "--prefixes must be greater than 0");
        assert!(a.prefix_words > 0, "--prefix-words must be greater than 0");
        assert!(
            a.zipf.is_finite() && a.zipf >= 0.0,
            "--zipf must be finite and non-negative"
        );
    }
    if a.workload == "multiturn" || a.workload == "agent" {
        assert!(a.sessions > 0, "--sessions must be greater than 0");
        assert!(a.turns > 0, "--turns must be greater than 0");
    }
    let prompt_config = PromptConfig::from(&a);
    let mut prefix_rng = SeededPrng::new(a.seed);
    let prefix_distribution = Zipf::new(a.prefixes, a.zipf);
    let timeseries: Option<Timeseries> = a
        .timeseries
        .as_ref()
        .map(|_| Arc::new(tokio::sync::Mutex::new(BTreeMap::new())));
    let client = reqwest::Client::new();
    let sem = Arc::new(Semaphore::new(a.concurrency));
    let mut handles = vec![];
    // Shared collectors (Mutex: contention irrelevant at our RPS).
    let lat = Arc::new(tokio::sync::Mutex::new(vec![]));
    // (TTFT ms, backend-hit?) per 2xx. Stream: send→first-chunk;
    // non-stream: TTFT == E2E (single response carries everything).
    let ttfts: Arc<tokio::sync::Mutex<Vec<(f64, bool)>>> =
        Arc::new(tokio::sync::Mutex::new(vec![]));
    // (TPOT ms, backend-hit?) per 2xx stream ((last−first)/(chunks−1)).
    // Empty for non-stream runs (no inter-token signal there).
    let tpots: Arc<tokio::sync::Mutex<Vec<(f64, bool)>>> =
        Arc::new(tokio::sync::Mutex::new(vec![]));
    let per_backend: Arc<tokio::sync::Mutex<HashMap<String, usize>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    // Atomic hit counters (no lock on hot path).
    let mock_hits = Arc::new(AtomicU64::new(0));
    let prefix_hits = Arc::new(AtomicU64::new(0));
    // Outcome buckets — 2xx ok, 429 shed, 502 dead-backend, other error.
    // Failover rescues still return 2xx (marked x-cam-router-retried), so `ok`
    // includes rescued requests; `retried` says how many needed rescue.
    let ok2xx = Arc::new(AtomicU64::new(0));
    let shed429 = Arc::new(AtomicU64::new(0));
    let bad502 = Arc::new(AtomicU64::new(0));
    // 4xx other than 429: the request itself was rejected (e.g. prompt longer
    // than the engine's max-model-len). Not a router or backend failure.
    let bad4xx = Arc::new(AtomicU64::new(0));
    let retried = Arc::new(AtomicU64::new(0));
    // class -> (e2e latencies of 2xx, 429 count)
    let classes: Arc<tokio::sync::Mutex<HashMap<String, (Vec<f64>, u64)>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let trace = Arc::new(tokio::sync::Mutex::new(String::from(
        "start_ms,prefix,backend,prefix_ratio,status,e2e_ms,req\n",
    )));
    let t0 = Instant::now();

    let mut i = 0usize;
    loop {
        let duration = Duration::from_secs(a.duration_s);
        if (a.duration_s == 0 && i >= a.n) || (a.duration_s > 0 && t0.elapsed() >= duration) {
            break;
        }
        // Acquiring before spawning also bounds queued tasks in duration mode.
        let permit = sem.clone().acquire_owned().await.unwrap();
        // A permit can become available after the deadline; do not issue then.
        if a.duration_s > 0 && t0.elapsed() >= duration {
            break;
        }
        let many_prefix = if a.workload == "many-prefix" {
            prefix_distribution.sample(&mut prefix_rng)
        } else {
            0
        };
        let c = client.clone();
        let lat = lat.clone();
        let ttf = ttfts.clone();
        let tpo = tpots.clone();
        let pb = per_backend.clone();
        let mh = mock_hits.clone();
        let ph = prefix_hits.clone();
        let ok2 = ok2xx.clone();
        let s429 = shed429.clone();
        let b502 = bad502.clone();
        let b4xx = bad4xx.clone();
        let rt = retried.clone();
        let base = a.base_url.clone();
        let prompt_config = prompt_config.clone();
        let stream = a.stream;
        let model = a.model.clone();
        let max_tokens = a.max_tokens;
        let cls = classes.clone();
        let ts = timeseries.clone();
        let tr = trace.clone();
        let session_header = a.session_header && (a.workload == "multiturn" || a.workload == "agent");
        let sessions = a.sessions;
        let (prio, flow, class) = class_for(i, a.high_every, a.flows);
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let prompt = prompt_for(&prompt_config, i, many_prefix);
            let t1 = Instant::now();
            let mut body = json!({"model": model, "messages":[{"role":"user","content":prompt}],"stream":stream});
            if max_tokens > 0 {
                body["max_tokens"] = json!(max_tokens);
            }
            let mut req = c.post(format!("{base}/v1/chat/completions"));
            if let Some(p) = prio {
                req = req.header("x-cam-router-priority", p.to_string());
            }
            if let Some(f) = flow {
                req = req.header("x-cam-router-flow", f);
            }
            if session_header {
                req = req.header("x-cam-router-session", format!("s{}", i % sessions));
            }
            let resp = req
                .json(&body)
                .timeout(Duration::from_secs(30))
                .send()
                .await;
            if let Ok(r) = resp {
                let status = r.status().as_u16();
                match status {
                    200..=299 => {
                        ok2.fetch_add(1, Ordering::Relaxed);
                    }
                    429 => {
                        s429.fetch_add(1, Ordering::Relaxed);
                        cls.lock().await.entry(class.clone()).or_default().1 += 1;
                    }
                    400..=499 => {
                        b4xx.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        b502.fetch_add(1, Ordering::Relaxed);
                    }
                }
                let h = r.headers();
                let be = h
                    .get("x-cam-router-backend")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("?")
                    .to_string();
                let ratio = h
                    .get("x-cam-router-prefix-ratio")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                // Contract headers (router always sets both on proxied 200s).
                let hit = h.get("x-mock-hit").and_then(|v| v.to_str().ok()) == Some("1");
                if hit {
                    mh.fetch_add(1, Ordering::Relaxed);
                }
                if h.get("x-prefix-hit").and_then(|v| v.to_str().ok()) == Some("1") {
                    ph.fetch_add(1, Ordering::Relaxed);
                }
                if h.get("x-cam-router-retried").and_then(|v| v.to_str().ok()) == Some("1") {
                    rt.fetch_add(1, Ordering::Relaxed);
                }
                // Timing: stream mode splits send→first-chunk (TTFT) from
                // the inter-chunk rate (TPOT); non-stream drains fully and
                // reports E2E as TTFT (no TPOT signal — null below).
                // Drain body BEFORE stopping the timer: for streams the
                // response headers arrive at first token (TTFT), but E2E
                // must include the full decode. (This was a real bug: the
                // timer used to stop at headers, reporting TTFT as E2E.)
                let (ttft_ms, tpot_ms) = if stream {
                    use futures::StreamExt;
                    let mut s = r.bytes_stream();
                    let mut first: Option<Instant> = None;
                    let mut last = t1;
                    let mut chunks = 0usize;
                    while let Some(_chunk) = s.next().await {
                        let now = Instant::now();
                        if first.is_none() {
                            first = Some(now);
                        }
                        last = now;
                        chunks += 1;
                    }
                    let ttft = first.map(|f| (f - t1).as_secs_f64() * 1000.0).unwrap_or(0.0);
                    let tpot = if chunks >= 2 {
                        (last - first.unwrap()).as_secs_f64() * 1000.0 / (chunks - 1) as f64
                    } else {
                        0.0
                    };
                    ttf.lock().await.push((ttft, hit));
                    tpo.lock().await.push((tpot, hit));
                    (ttft, tpot)
                } else {
                    let _ = r.bytes().await;
                    let elapsed = t1.elapsed().as_secs_f64() * 1000.0;
                    ttf.lock().await.push((elapsed, hit));
                    (elapsed, 0.0)
                };
                // E2E (unchanged series): stream = full drain, non-stream = TTFT.
                let e2e = if stream { t1.elapsed().as_secs_f64() * 1000.0 } else { ttft_ms };
                let completion_sec = t0.elapsed().as_secs();
                let _ = tpot_ms;
                lat.lock().await.push(e2e);
                let start_ms = (t1 - t0).as_secs_f64() * 1000.0;
                tr.lock().await.push_str(&format!(
                    "{start_ms:.0},{many_prefix},{be},{ratio},{status},{e2e:.0},{i}\n"
                ));
                if (200..300).contains(&status) {
                    cls.lock().await.entry(class.clone()).or_default().0.push(e2e);
                }
                *pb.lock().await.entry(be).or_insert(0) += 1;
                record_completion(
                    &ts,
                    completion_sec,
                    !(200..300).contains(&status),
                    Some(e2e),
                )
                .await;
            } else {
                record_completion(&ts, t0.elapsed().as_secs(), true, None).await;
            }
        }));
        i += 1;
    }
    let issued = i;
    for h in handles {
        let _ = h.await;
    }
    let total = t0.elapsed().as_secs_f64();
    let mut lats = lat.lock().await.clone();
    lats.sort_by(|x, y| x.partial_cmp(y).unwrap());
    let pct = |p: f64| {
        if lats.is_empty() {
            0.0
        } else {
            lats[((p * lats.len() as f64) as usize).min(lats.len() - 1)]
        }
    };
    let ok = lats.len();
    let thr = ok as f64 / total;
    let dist = per_backend.lock().await.clone();
    let mh = mock_hits.load(Ordering::Relaxed);
    let ph = prefix_hits.load(Ordering::Relaxed);
    // TTFT/TPOT percentiles, overall + backend-hit/miss split. The split
    // medians feed scripts/calibrate.sh directly (hit_ttft_ms etc.).
    // Non-stream runs have no TPOT signal: tpot_* report null.
    let median = |mut v: Vec<f64>| -> Option<f64> {
        if v.is_empty() {
            return None;
        }
        v.sort_by(|x, y| x.partial_cmp(y).unwrap());
        Some(v[(0.5 * v.len() as f64) as usize].min(v[v.len() - 1]))
    };
    let split = |rows: &[(f64, bool)], want_hit: bool| -> Vec<f64> {
        rows.iter().filter(|(_, h)| *h == want_hit).map(|(v, _)| *v).collect()
    };
    let ttf = ttfts.lock().await.clone();
    let tpo = tpots.lock().await.clone();
    let all_ttft: Vec<f64> = ttf.iter().map(|(v, _)| *v).collect();
    // Per-class latency (flow-control probe): p50/p95 of 2xx + sheds.
    let mut by_class = serde_json::Map::new();
    for (k, (mut v, shed)) in classes.lock().await.clone() {
        v.sort_by(|x, y| x.partial_cmp(y).unwrap());
        let q = |p: f64| if v.is_empty() { 0.0 } else { v[((p * v.len() as f64) as usize).min(v.len() - 1)] };
        by_class.insert(k, json!({"ok": v.len(), "shed_429": shed, "p50_ms": q(0.5), "p95_ms": q(0.95)}));
    }
    let out = json!({
        "n": issued, "ok": ok, "errors": issued.saturating_sub(ok),
        "concurrency": a.concurrency, "workload": a.workload, "stream": a.stream,
        "p50_ms": pct(0.5), "p95_ms": pct(0.95), "p99_ms": pct(0.99),
        "max_ms": lats.last().copied().unwrap_or(0.0),
        "throughput_rps": thr, "per_backend": dist,
        // The two hit-rates that prove prefix routing works.
        "mock_hit_rate": if ok > 0 { mh as f64 / ok as f64 } else { 0.0 },
        "prefix_hit_rate": if ok > 0 { ph as f64 / ok as f64 } else { 0.0 },
        "mock_hits": mh, "prefix_hits": ph,
        // Outcome split + rescues. ok_2xx includes retried rescues.
        "ok_2xx": ok2xx.load(Ordering::Relaxed),
        "shed_429": shed429.load(Ordering::Relaxed),
        "bad_502": bad502.load(Ordering::Relaxed),
        "bad_4xx": bad4xx.load(Ordering::Relaxed),
        "retried": retried.load(Ordering::Relaxed),
        // Calibration cells (runbook): send→first-token + inter-token rate.
        "ttft_p50_ms": median(all_ttft.clone()),
        "ttft_hit_p50_ms": median(split(&ttf, true)),
        "ttft_miss_p50_ms": median(split(&ttf, false)),
        "tpot_p50_ms": if a.stream { median(tpo.iter().map(|(v, _)| *v).collect()) } else { None },
        "tpot_hit_p50_ms": if a.stream { median(split(&tpo, true)) } else { None },
        "tpot_miss_p50_ms": if a.stream { median(split(&tpo, false)) } else { None },
        "by_class": by_class,
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
    if let Some(path) = &a.out {
        std::fs::write(path, serde_json::to_string_pretty(&out).unwrap()).unwrap();
    }
    if let Some(path) = &a.trace {
        std::fs::write(path, trace.lock().await.as_str()).unwrap();
    }
    if let Some(path) = &a.timeseries {
        let buckets = timeseries.as_ref().unwrap().lock().await;
        write_timeseries(path, &buckets, total as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::{many_prefix_prompt, multiturn_prompt};

    #[test]
    fn new_workloads_share_and_extend_prefixes_and_print_samples() {
        let first = many_prefix_prompt(3, 400, 11);
        let second = many_prefix_prompt(3, 400, 12);
        let first_words: Vec<_> = first.split_whitespace().collect();
        let second_words: Vec<_> = second.split_whitespace().collect();
        assert_eq!(first_words[..400], second_words[..400]);
        assert_eq!(first_words[400..].len(), 10);
        assert_ne!(first_words[400..], second_words[400..]);
        println!("many-prefix sample:\n{first}");

        let turn = multiturn_prompt(2, 3);
        let next_turn = multiturn_prompt(2, 4);
        assert!(next_turn.starts_with(&turn));
        println!("multiturn sample:\n{next_turn}");
    }
}
