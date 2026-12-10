//! Live backend set: what the router can send to *right now*.
//!
//! Why dynamic instead of `Vec`:
//! - On K8s the set changes without router restarts (vLLM Pod up/down,
//!   scale, rolling update). A static `Vec` built once at boot would serve
//!   dead PodIPs within minutes.
//! - So the registry is a `DashMap` (concurrent upsert/remove from the
//!   watcher task) plus an ordered id list (stable round-robin rotation).
//! - Hot path (`select` per request) takes a cheap snapshot: clone of a few
//!   `Arc`s, no lock held across await.

use dashmap::DashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

tokio::task_local! {
    /// What the current request needs from a backend; unset outside proxy scopes.
    pub static REQUEST_FILTER: RequestFilter;
}

/// Per-request Filter inputs: requested model and estimated context need
/// (prompt + max output tokens, 0 = unknown), plus a preferred cluster.
#[derive(Clone, Debug, Default)]
pub struct RequestFilter {
    pub model: Option<String>,
    pub context_tokens: u64,
    /// Prompt tokens: the engine's count when known, else chars/4.
    pub prompt_tokens: u64,
    /// Backends at their resident-session cap; set only for a new session.
    pub session_full: Vec<String>,
    /// Topology affinity: prefer this cluster tag, spill when it is full.
    pub cluster: Option<String>,
    /// Latency SLOs in ms (0 = none): prefer backends whose measured TTFT
    /// and inter-token latency fit.
    pub slo_ttft_ms: f64,
    pub slo_tpot_ms: f64,
    /// The engine's own token IDs for the prompt (`TOKENIZE_REMOTE`), so
    /// routing hashes exactly what the engine caches; `None` = estimate.
    pub tokens: Option<Arc<Vec<u32>>>,
    /// The body's `cache_salt`: the engine keeps its KV apart, so its chains
    /// start from `chain::scope_root` with the salt, as its events do.
    pub salt: Option<String>,
    /// The requested model is a LoRA adapter: its chains start from
    /// `chain::scope_root`, as the engine's events for it do.
    pub lora: Option<String>,
}

// ---------------------------------------------------------------------------
// Per-backend live counters. All atomics: updated on every request without
// a global lock, scraped by /metrics and read by least_inflight policy.
// ---------------------------------------------------------------------------

/// A backend's GPU-resident LoRA adapters (`active`, those with running or
/// waiting requests) and how many fit at once (`max`, 0 = LoRA off).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Lora {
    pub active: Vec<String>,
    pub max: usize,
}

/// Mean of an engine latency histogram over the last scrape interval, from
/// its cumulative (sum secs, count): 0 ms = no samples since.
#[derive(Debug, Default)]
pub struct IntervalMean {
    sum_bits: AtomicU64,
    count: AtomicU64,
    ms_bits: AtomicU64,
}

impl IntervalMean {
    /// A counter drop (engine restart) restarts from the new totals.
    pub fn record(&self, sum_secs: f64, count: u64) {
        let prev_sum = f64::from_bits(self.sum_bits.swap(sum_secs.to_bits(), Ordering::SeqCst));
        let prev_count = self.count.swap(count, Ordering::SeqCst);
        let (d_sum, d_count) = if count < prev_count || sum_secs < prev_sum {
            (sum_secs, count)
        } else {
            (sum_secs - prev_sum, count - prev_count)
        };
        let ms = if d_count == 0 { 0.0 } else { d_sum * 1000.0 / d_count as f64 };
        self.ms_bits.store(ms.to_bits(), Ordering::SeqCst);
    }

    pub fn ms(&self) -> f64 {
        f64::from_bits(self.ms_bits.load(Ordering::SeqCst))
    }
}

/// Mutable health/load of one upstream vLLM.
#[derive(Debug)]
pub struct BackendState {
    /// Stable id: Pod name in K8s mode (`vllm-0`), letter in static mode.
    pub id: String,
    /// Base URL (`http://<podIP>:8000` in K8s, `http://localhost:800x` locally).
    pub url: String,
    /// The data-parallel rank this backend addresses behind a shared URL
    /// (`X-data-parallel-rank`, per-rank metrics and KV-event port).
    pub dp_rank: std::sync::OnceLock<u32>,
    /// Cluster/region tag for hierarchical routing.
    pub cluster: String,
    /// P/D role: `prefill`, `decode`, or `coupled`. The `pd_aware`
    /// policy filters pools by this; static config sets it, K8s discovery
    /// reads the `cam-router.ai/role` (or `llm-d.ai/role`) Pod label (default `coupled`).
    /// Lock (not atomic): written rarely (relabel), read per P/D decision.
    pub role: RwLock<String>,
    /// Model ids discovered from `/v1/models`; empty means unknown, so the
    /// backend remains eligible for every model. Written by the scrape loop.
    pub models: RwLock<Vec<String>>,
    /// The LoRA adapters among `models` (vLLM lists them with a `parent`).
    pub adapters: RwLock<Vec<String>>,
    /// LoRA adapters with running or waiting requests and the slot count,
    /// from `vllm:lora_requests_info`. Written by the scrape loop.
    pub lora: RwLock<Lora>,
    /// Largest `max_model_len` from `/v1/models` (0 = unknown, fits all).
    /// Written by the scrape loop, read by the context Filter.
    pub max_context: AtomicU64,
    /// KV-cache size in tokens (`num_gpu_blocks x block_size`) from the
    /// scraped `cache_config_info`; 0 = unknown. Weighs load on mixed fleets.
    pub kv_tokens: AtomicU64,
    /// Requests currently executing against this backend.
    pub inflight: AtomicUsize,
    /// Estimated prompt tokens currently executing (chars/4 per request,
    /// summed). Count-based load sees 1 huge + 3 tiny requests as "4";
    /// token-load sees the true weight. Written on Guard take/drop only.
    pub inflight_tokens: AtomicU64,
    /// Uncached prompt tokens of requests still prefilling (dispatched, no
    /// first byte yet): vllm-router's active prefill load. `PrefillHold`.
    pub prefill_tokens: AtomicU64,
    /// Lifetime routed requests (for share / distribution charts).
    pub total: AtomicUsize,
    /// Lifetime failures (5xx / timeout / connect error).
    pub errors: AtomicUsize,
    /// Consecutive failures. Reset on any success. Reaching the registry's
    /// `outlier_errors` threshold ejects the backend (passive health check /
    /// outlier detection, Envoy-style). K8s readiness owns *liveness* (dead
    /// Pod -> NotReady -> watcher removes); this owns *quality* (Ready Pod
    /// returning 5xx or refusing connections stays in endpoints for 10-30s,
    /// we stop sending it traffic after ~3 failed requests).
    pub consecutive_errors: AtomicUsize,
    /// Epoch millis until which this backend is ejected (0 = not ejected).
    /// Lock-free so the hot path never blocks; races resolve benignly (a
    /// backend ejected twice just gets a later timestamp).
    pub ejected_until_ms: AtomicU64,
    // --- Burst guard (llm-d saturation parity). Backend telemetry lags a
    // scrape interval, so a sudden burst can herd many requests onto one
    // backend before its inflight/KV signal moves. A two-bucket sliding
    // window of local dispatches is the fast, lag-free signal. Atomics:
    // bumped on the hot path, read by the snapshot and /metrics.
    /// Current window start in monotonic millis (`u64::MAX` = unused).
    pub burst_window_start_ms: AtomicU64,
    /// Dispatches in the current window.
    pub burst_cur: AtomicU64,
    /// Dispatches in the previous window (decayed into the estimate).
    pub burst_prev: AtomicU64,
    // --- Backend telemetry (scraped from backend `/metrics`, never on the
    // hot path). Written by the telemetry task, read by the scorers. All
    // atomics: the scraper never blocks routing decisions.
    /// Last-scraped vLLM `num_requests_waiting`.
    pub tel_waiting: AtomicU64,
    /// Last-scraped vLLM `num_requests_running`.
    pub tel_running: AtomicU64,
    /// Last-scraped `kv_cache_usage_perc` as u64 bits (f64::to_bits).
    pub tel_kv_bits: AtomicU64,
    /// Last-scraped prefix-cache query/hit counters (token units).
    pub tel_prefix_q: AtomicU64,
    /// Last-scraped prefix-cache hit counter.
    pub tel_prefix_h: AtomicU64,
    /// Last-scraped tier-weighted cached tokens + all-tier total (tier
    /// bonus: prefer backends whose hits are HBM-resident).
    pub tel_tier_weighted: AtomicU64,
    pub tel_tier_total: AtomicU64,
    /// Engine inter-token latency per scrape interval. Feeds slow-replica
    /// ejection and the TPOT SLO filter.
    pub itl: IntervalMean,
    /// Engine time to first token per scrape interval (TTFT SLO filter).
    pub ttft: IntervalMean,
    /// Mean engine prefill and NIXL pull time per request, last interval:
    /// `pd_aware` weighs a KV pull against recomputing with these.
    pub prefill_time: IntervalMean,
    pub nixl_xfer: IntervalMean,
    /// Epoch millis until which slow-replica ejection holds (0 = none).
    /// Separate from `ejected_until_ms`: a slow backend still succeeds, so
    /// `record_success` must not readmit it.
    pub slow_until_ms: AtomicU64,
    /// Epoch millis of the last successful scrape (0 = never).
    pub tel_updated_ms: AtomicU64,
    /// Our own inflight on this backend when the scrape landed. Lets
    /// scorers split the scraped running+waiting into "ours" (already known
    /// exactly and live via `inflight`) and "foreign" (other replicas /
    /// clients), so a 1s-old scrape never overrides the live local count.
    pub tel_local_at_scrape: AtomicU64,
    /// Backend advertises prefix caching (`cache_config_info` label).
    /// True unless explicitly scraped as False; affinity is harmless anyway.
    pub tel_prefix_caching: AtomicBool,
    /// Registry-wide slot-freed broadcast (cloned `Arc`, shared by all
    /// backends). Fired on every `Guard` drop alongside `slot_freed`;
    /// queued waiters park on this so a slot freed on ANY backend wakes
    /// them to re-run selection (late binding).
    pub dispatch: Arc<tokio::sync::Notify>,
}

/// Copy-out view of scraped telemetry. `None` (stale/never) means scorers
/// must fail open to local-only signals — never shed on missing data.
/// Built by the scorers from atomics; the telemetry task only writes them.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct Telemetry {
    pub waiting: u64,
    pub running: u64,
    pub kv_perc: f64,
    pub prefix_queries: u64,
    pub prefix_hits: u64,
    pub prefix_caching: bool,
    pub tier_weighted: u64,
    pub tier_total: u64,
    /// Router-local inflight at scrape time (see `tel_local_at_scrape`).
    pub local_at_scrape: u64,
}

impl Telemetry {
    /// Backend load not issued by this router: scraped running+waiting
    /// minus our own inflight at that moment. ~0 when this router is the
    /// backend's only client; the other replicas' share otherwise.
    pub fn foreign_load(&self) -> u64 {
        (self.running + self.waiting).saturating_sub(self.local_at_scrape)
    }

    /// Tier-weighted share of cached tokens (1.0 = all HBM). 0 when unknown —
    /// fail open (no bonus, no penalty).
    pub fn tier_score(&self) -> f64 {
        if self.tier_total == 0 {
            0.0
        } else {
            self.tier_weighted as f64 / self.tier_total as f64
        }
    }
}

/// Scrape older than this is stale: fail open, don't route on it.
pub const TELEMETRY_STALE_MS: u64 = 15_000;

/// Wall-clock millis. Ejection is wall-clock (not monotonic): a stale
/// timestamp only delays readmission by clock skew, never correctness.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Monotonic millis since process start. Burst windows must not jump when
/// the wall clock is stepped (NTP, VM suspend): a backwards jump would keep
/// a dead burst alive, a forwards one would erase a live burst.
pub(crate) fn mono_ms() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    START.get_or_init(std::time::Instant::now).elapsed().as_millis() as u64
}

/// Default burst window (env `BURST_WINDOW_MS`).
pub(crate) const DEFAULT_BURST_WINDOW_MS: u64 = 1_000;

/// Boot burst window, parsed once. Shared by the hot-path dispatch counter
/// (queue.rs) and the registry snapshot so counting and gating agree.
pub(crate) fn burst_window_ms() -> u64 {
    static W: OnceLock<u64> = OnceLock::new();
    *W.get_or_init(|| {
        std::env::var("BURST_WINDOW_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_BURST_WINDOW_MS)
            .max(1)
    })
}

/// Boot burst cap (env `BURST_MAX`, 0 = disabled), parsed once.
pub(crate) fn burst_max_from_env() -> u64 {
    static M: OnceLock<u64> = OnceLock::new();
    *M.get_or_init(|| {
        std::env::var("BURST_MAX")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    })
}

pub type SharedRegistry = Arc<Registry>;

/// Model, then context length, are Filter stages on every selectable
/// snapshot, including queued late-binding re-selects and failover. Each
/// fails open: if nothing passes, keep the previous set so the upstream
/// (like vLLM) returns the real 404 / context-length 400.
fn filter_request(snap: Vec<Arc<BackendState>>) -> Vec<Arc<BackendState>> {
    let Ok(f) = REQUEST_FILTER.try_with(|f| f.clone()) else {
        return snap;
    };
    let snap = match &f.model {
        Some(model) if !crate::lora_load::is_loadable(model) => fail_open(snap, |b| serves(b, model)),
        _ => snap,
    };
    let snap = fail_open(snap, |b| !f.session_full.contains(&b.id));
    fail_open(snap, |b| fits(b, f.context_tokens))
}

/// Best-fit across context pools: among unsaturated backends keep the
/// smallest known `max_model_len` that holds the request (plus unknowns), so
/// short traffic stays off scarce long-context replicas and spills up only
/// when the small pool saturates. One pool (or no limits) is a no-op.
fn smallest_fitting_pool(snap: Vec<Arc<BackendState>>) -> Vec<Arc<BackendState>> {
    let need = REQUEST_FILTER.try_with(|f| f.context_tokens).unwrap_or(0);
    let limit = |b: &BackendState| b.max_context.load(Ordering::Relaxed);
    let Some(pool) = snap.iter().map(|b| limit(b)).filter(|&m| m > 0 && m >= need).min() else {
        return snap;
    };
    snap.into_iter().filter(|b| limit(b) == 0 || limit(b) == pool).collect()
}

/// SLO-headroom filter on measured latency (llm-d predicted-latency, but
/// observed over the last scrape interval instead of a trained model):
/// keep backends whose TTFT and ITL fit the request's budget. Unmeasured
/// (0) fits, and when none fit every backend stays.
fn meets_slo(snap: Vec<Arc<BackendState>>) -> Vec<Arc<BackendState>> {
    let Ok((ttft, tpot)) = REQUEST_FILTER.try_with(|f| (f.slo_ttft_ms, f.slo_tpot_ms)) else {
        return snap;
    };
    let fits = |budget: f64, ms: f64| budget <= 0.0 || ms <= budget;
    fail_open(snap, |b| fits(ttft, b.ttft.ms()) && fits(tpot, b.itl.ms()))
}

/// Unsaturated backends in the request's preferred cluster, else all of
/// them: traffic stays local (zone, rack, TPU slice) until local is full.
fn preferred_cluster(snap: Vec<Arc<BackendState>>) -> Vec<Arc<BackendState>> {
    match REQUEST_FILTER.try_with(|f| f.cluster.clone()).ok().flatten() {
        Some(c) => fail_open(snap, |b| b.cluster == c),
        None => snap,
    }
}

fn fail_open(
    snap: Vec<Arc<BackendState>>,
    keep: impl Fn(&BackendState) -> bool,
) -> Vec<Arc<BackendState>> {
    let kept: Vec<_> = snap.iter().filter(|b| keep(b)).cloned().collect();
    if kept.is_empty() { snap } else { kept }
}

/// An empty model list is unknown, so the backend stays eligible.
pub fn serves(b: &BackendState, model: &str) -> bool {
    let models = b.models.read().unwrap();
    models.is_empty() || models.iter().any(|m| m == model)
}

/// Unknown limit (0) fits everything: only a reported `max_model_len` excludes.
pub fn fits(b: &BackendState, context_tokens: u64) -> bool {
    let max = b.max_context.load(Ordering::Relaxed);
    max == 0 || context_tokens <= max
}

/// True while the backend's ejection window is still in the future.
/// An expired window lazily clears itself here (first reader readmits),
/// so a recovered backend with no traffic yet still rejoins selection.
fn is_ejected(b: &BackendState) -> bool {
    if now_ms() < b.slow_until_ms.load(Ordering::SeqCst) {
        return true;
    }
    let until = b.ejected_until_ms.load(Ordering::SeqCst);
    if until == 0 {
        return false;
    }
    if now_ms() >= until {
        b.ejected_until_ms.store(0, Ordering::SeqCst);
        b.consecutive_errors.store(0, Ordering::SeqCst);
        return false;
    }
    true
}

/// True when the backend is at/above saturation on any signal: full
/// concurrency cap, full KV (`kv_perc >= 1.0`), or a backend-side queue at
/// least as deep as the cap. Mirrors `policy::saturation_of() >= 1.0`
/// without depending on the policy layer (registry stays below policy —
/// keep the two in sync; the gauge observes, this gates).
/// Stale/never scraped KV/queue terms read as 0 (fail open to the
/// concurrency term); missing data must never look saturated.
fn is_saturated(b: &BackendState, cap: usize) -> bool {
    let cap = cap.max(1) as f64;
    if b.inflight.load(Ordering::SeqCst) as f64 / cap >= 1.0 {
        return true;
    }
    match b.telemetry() {
        Some(t) => t.kv_perc >= 1.0 || t.waiting as f64 / cap >= 1.0,
        None => false,
    }
}

// ---------------------------------------------------------------------------
// Registry: concurrent map + stable order. Writers = discovery watchers,
// readers = request hot path + /metrics.
// ---------------------------------------------------------------------------

/// Thread-safe set of backends. Clone is cheap (`Arc` inside).
#[derive(Debug)]
pub struct Registry {
    /// id -> state. DashMap gives lock-free reads on the hot path.
    backends: DashMap<String, Arc<BackendState>>,
    /// Insertion order for deterministic round-robin. `RwLock` is fine:
    /// written rarely (Pod churn), read per decision (clone of small Vec).
    order: RwLock<Vec<String>>,
    /// Passive-HC knobs (set once at boot from config, read per error).
    /// Consecutive failures before ejection (Envoy `consecutive_5xx`).
    outlier_errors: usize,
    /// How long an ejected backend stays out before readmission is tried.
    ejection_secs: u64,
    /// Burst guard: sliding window length + max dispatches per window.
    /// `burst_max == 0` disables the guard; window floors at 1ms.
    burst_window_ms: u64,
    burst_max: u64,
    /// Slow-replica ejection: inter-token latency above this × the role
    /// group's median ejects for `ejection_secs`. Env `SLOW_EJECT_FACTOR`,
    /// default 3, 0 disables.
    slow_factor: f64,
    /// `CONTEXT_POOLS=strict`: a request never leaves the smallest pool that
    /// fits, even when that pool is saturated or ejected (it queues or sheds
    /// there). Use when long-context replicas are configured differently and
    /// must not serve short prompts.
    strict_pools: bool,
    /// Global slot-freed broadcast: every `Guard` drop fires it, so queued
    /// waiters parked on a full backend wake when ANY backend frees a slot
    /// and re-run selection (late binding). Shared by all `BackendState`s.
    dispatch: Arc<tokio::sync::Notify>,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            backends: DashMap::new(),
            order: RwLock::new(vec![]),
            outlier_errors: 3,
            ejection_secs: 30,
            burst_window_ms: burst_window_ms(),
            burst_max: burst_max_from_env(),
            slow_factor: std::env::var("SLOW_EJECT_FACTOR")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3.0),
            strict_pools: std::env::var("CONTEXT_POOLS").as_deref() == Ok("strict"),
            dispatch: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

impl Registry {
    /// Bootstrap from static config (file / env). K8s watcher upserts after.
    pub fn from_static(ids_urls_clusters_roles: Vec<(String, String, String, String)>) -> Self {
        let r = Self::default();
        for (id, url, cluster, role) in ids_urls_clusters_roles {
            r.upsert(id, url, cluster, role);
        }
        r
    }

    /// Passive-HC tuning. Call once at boot (before serving); changing it
    /// mid-flight is safe (atomics read per error) but not a supported op.
    pub fn set_outlier(&mut self, consecutive_errors: usize, ejection_secs: u64) {
        self.outlier_errors = consecutive_errors.max(1);
        self.ejection_secs = ejection_secs.max(1);
    }

    /// Burst-guard tuning. Defaults come from `BURST_WINDOW_MS` /
    /// `BURST_MAX` at construction; tests inject directly so they never
    /// depend on process env. `max = 0` disables the guard.
    #[cfg(test)]
    pub fn set_burst(&mut self, window_ms: u64, max: u64) {
        self.burst_window_ms = window_ms.max(1);
        self.burst_max = max;
    }

    /// Window used by the hot-path dispatch counter (`queue::acquire_slot`).
    pub fn burst_window_ms(&self) -> u64 {
        self.burst_window_ms
    }

    /// Insert or update a backend (idempotent: same Pod re-listed = update URL).
    /// Called by: boot, file watcher, K8s Pod watcher.
    /// Same-URL re-list preserves health state (ejection survives watcher
    /// resyncs); a changed URL is a new endpoint and starts clean.
    /// Insert or update a backend (idempotent). Called by: boot, file
    /// watcher, K8s Pod watcher. Same-URL re-list preserves health state
    /// (ejection survives watcher resyncs) and only refreshes the role
    /// label; a changed URL is a new endpoint and starts clean.
    pub fn upsert(&self, id: String, url: String, cluster: String, role: String) {
        // Fast path: known id with same URL — refresh role, keep counters.
        if let Some(existing) = self.backends.get(&id) {
            if existing.url == url {
                *existing.role.write().unwrap() = role;
                return;
            }
        }
        let state = Arc::new(BackendState {
            id: id.clone(),
            url,
            cluster,
            role: RwLock::new(role),
            dp_rank: Default::default(),
            models: RwLock::new(vec![]),
            adapters: RwLock::new(vec![]),
            lora: RwLock::default(),
            max_context: AtomicU64::new(0),
            kv_tokens: AtomicU64::new(0),
            inflight: AtomicUsize::new(0),
            inflight_tokens: AtomicU64::new(0),
            prefill_tokens: AtomicU64::new(0),
            total: AtomicUsize::new(0),
            errors: AtomicUsize::new(0),
            consecutive_errors: AtomicUsize::new(0),
            ejected_until_ms: AtomicU64::new(0),
            burst_window_start_ms: AtomicU64::new(u64::MAX),
            burst_cur: AtomicU64::new(0),
            burst_prev: AtomicU64::new(0),
            tel_waiting: AtomicU64::new(0),
            tel_running: AtomicU64::new(0),
            tel_kv_bits: AtomicU64::new(0),
            tel_prefix_q: AtomicU64::new(0),
            tel_prefix_h: AtomicU64::new(0),
            tel_tier_weighted: AtomicU64::new(0),
            tel_tier_total: AtomicU64::new(0),
            itl: IntervalMean::default(),
            ttft: IntervalMean::default(),
            prefill_time: IntervalMean::default(),
            nixl_xfer: IntervalMean::default(),
            slow_until_ms: AtomicU64::new(0),
            tel_updated_ms: AtomicU64::new(0),
            tel_local_at_scrape: AtomicU64::new(0),
            tel_prefix_caching: AtomicBool::new(true),
            dispatch: self.dispatch.clone(),
        });
        self.backends.insert(id.clone(), state);
        // Keep order list in sync (dedupe: push only first time).
        let mut order = self.order.write().unwrap();
        if !order.contains(&id) {
            order.push(id);
        }
    }

    /// Remove a dead backend (Pod deleted / NotReady). In-flight requests
    /// already assigned keep their `Arc` and finish; new picks skip it.
    /// `upsert`, or with `dp_size > 1` one backend per rank (`<id>-dp<r>`,
    /// same URL). Returns the ids it registered.
    pub fn upsert_ranks(&self, id: String, url: String, cluster: String, role: String, dp_size: u32) -> Vec<String> {
        if dp_size <= 1 {
            self.upsert(id.clone(), url, cluster, role);
            return vec![id];
        }
        (0..dp_size)
            .map(|rank| {
                let rank_id = format!("{id}-dp{rank}");
                self.upsert(rank_id.clone(), url.clone(), cluster.clone(), role.clone());
                if let Some(b) = self.get_by_id(&rank_id) {
                    let _ = b.dp_rank.set(rank);
                }
                rank_id
            })
            .collect()
    }

    /// `remove` for `id` and its rank backends.
    pub fn remove_with_ranks(&self, id: &str) {
        let prefix = format!("{id}-dp");
        let ranks = self.snapshot().into_iter().filter(|b| b.id.strip_prefix(&prefix).is_some_and(|r| r.parse::<u32>().is_ok()));
        for b in ranks {
            self.remove(&b.id);
        }
        self.remove(id);
    }

    pub fn remove(&self, id: &str) {
        self.backends.remove(id);
        let mut order = self.order.write().unwrap();
        order.retain(|x| x != id);
    }

    /// Ordered snapshot for one routing decision. Cheap: N `Arc` clones.
    pub fn snapshot(&self) -> Vec<Arc<BackendState>> {
        let order = self.order.read().unwrap();
        order
            .iter()
            .filter_map(|id| self.backends.get(id).map(|v| v.clone()))
            .collect()
    }

    /// Lookup by stable backend id. Server resolves `Decision.backend_id`
    /// through this (not `get`): the selectable snapshot may differ from
    /// the full snapshot by ejected backends, so an index would mis-resolve.
    pub fn get_by_id(&self, id: &str) -> Option<Arc<BackendState>> {
        self.backends.get(id).map(|v| v.clone())
    }

    /// Global slot-freed broadcast (late-binding dispatch): fired on every
    /// `Guard` drop. Queued waiters park on this; any freed slot anywhere
    /// wakes them to re-run selection instead of deciding once at pick.
    pub fn dispatch_signal(&self) -> Arc<tokio::sync::Notify> {
        self.dispatch.clone()
    }

    /// Filter stage (llm-d Filter-Score-Pick: the Filter). Backends currently
    /// ejected by passive health checking are skipped. Panic mode: when
    /// ejection would leave ZERO backends, return the full set instead —
    /// a possibly-bad backend beats a certain 503 (Envoy panic-mode parity).
    /// Policies must select from this, never from `snapshot()`.
    pub fn selectable_snapshot(&self) -> Vec<Arc<BackendState>> {
        let snap = self.request_candidates();
        let healthy: Vec<_> = snap
            .iter()
            .filter(|b| !is_ejected(b))
            .cloned()
            .collect();
        if healthy.is_empty() {
            snap
        } else {
            healthy
        }
    }

    /// Backends the current request may use at all: model and context fit,
    /// and with strict pools only the smallest pool that fits.
    fn request_candidates(&self) -> Vec<Arc<BackendState>> {
        let snap = filter_request(self.snapshot());
        if self.strict_pools { smallest_fitting_pool(snap) } else { snap }
    }

    /// Filter stage + utilization caps (llm-d Filter-Score-Pick: the Filter
    /// with utilization gating). Same as `selectable_snapshot`, then drops
    /// backends at/above saturation (`saturation_of >= 1`: full concurrency
    /// cap, full KV, or backend queue past cap). Saturated picks would shed
    /// or queue in vain — excluding them up front turns would-be 429s into
    /// reroutes while a healthy backend still has room.
    /// Burst guard (`BURST_MAX > 0`): also drops backends whose local
    /// dispatch count in the sliding window is at/above the cap. Backend
    /// telemetry lags a scrape interval; this catches a herd of picks that
    /// inflight/KV would only reveal a tick later.
    /// Double panic-mode: all-ejected falls back to the full set (as above);
    /// all-saturated/all-bursting falls back to the ejection-filtered set
    /// (shed path stays honest: under total saturation every pick still
    /// sheds 429 instead of 503ing). Policies must select from this, never
    /// from `snapshot()`; pass the live `max_inflight` cap (hot-reload safe,
    /// read per request like everything else in `serve_one`).
    pub fn selectable_snapshot_capped(&self, cap: usize) -> Vec<Arc<BackendState>> {
        let snap = self.request_candidates();
        let healthy: Vec<_> = snap
            .iter()
            .filter(|b| !is_ejected(b))
            .cloned()
            .collect();
        if healthy.is_empty() {
            return snap;
        }
        // One clock read for the whole snapshot so every backend is judged
        // on the same window; 0 = guard disabled.
        let now = mono_ms();
        let window = self.burst_window_ms;
        let burst_max = self.burst_max as f64;
        let unsaturated: Vec<_> = healthy
            .iter()
            .filter(|b| {
                !is_saturated(b, cap)
                    && (burst_max == 0.0 || b.recent_dispatches(now, window) < burst_max)
            })
            .cloned()
            .collect();
        if unsaturated.is_empty() {
            healthy
        } else {
            preferred_cluster(self.lora_affinity(meets_slo(smallest_fitting_pool(unsaturated))))
        }
    }

    /// LoRA affinity (llm-d lora-affinity): among unsaturated backends,
    /// prefer those where the requested adapter is already GPU-resident;
    /// for an adapter no backend lists (loaded on demand), prefer those
    /// with a free adapter slot. A `LORA_ADAPTERS` adapter prefers the
    /// unsaturated engines that list it, else spills to a free slot (and
    /// is loaded there). Base-model requests pass through.
    /// shortcut: an idle adapter loaded at startup (listed, not active) gets
    /// no slot preference; parse `/v1/models` `parent` if that matters.
    fn lora_affinity(&self, snap: Vec<Arc<BackendState>>) -> Vec<Arc<BackendState>> {
        let Some(model) = REQUEST_FILTER.try_with(|f| f.model.clone()).ok().flatten() else {
            return snap;
        };
        let hot = |b: &BackendState| b.lora.read().unwrap().active.contains(&model);
        if snap.iter().any(|b| hot(b)) {
            return snap.into_iter().filter(|b| hot(b)).collect();
        }
        let lists = |b: &BackendState| b.models.read().unwrap().contains(&model);
        if crate::lora_load::is_loadable(&model) {
            let listed: Vec<_> = snap.iter().filter(|b| lists(b)).cloned().collect();
            if !listed.is_empty() {
                return listed;
            }
        } else if self.snapshot().iter().any(|b| lists(b)) {
            return snap;
        }
        fail_open(snap, |b| {
            let l = b.lora.read().unwrap();
            l.max > 0 && l.active.len() < l.max
        })
    }

    /// Slow-replica ejection (outlier detection on latency, not errors):
    /// after each scrape pass, a backend whose inter-token latency exceeds
    /// `slow_factor` × the median of its role group is ejected for
    /// `ejection_secs`. Roles are compared apart (prefill decodes fast by
    /// design); groups under 3 measured backends have no meaningful median.
    /// An ejected backend gets no tokens, so no new sample: it rejoins when
    /// the window ends and is re-judged on fresh traffic. Returns the
    /// newly ejected ids.
    /// shortcut: one median per role; split by hardware class once a fleet
    /// mixes accelerators with different normal ITL.
    pub fn eject_slow(&self) -> Vec<String> {
        if self.slow_factor <= 0.0 {
            return vec![];
        }
        let mut groups: std::collections::HashMap<String, Vec<(Arc<BackendState>, f64)>> =
            Default::default();
        for b in self.snapshot() {
            let itl = b.itl.ms();
            if itl > 0.0 {
                let role = b.role.read().unwrap().clone();
                groups.entry(role).or_default().push((b, itl));
            }
        }
        let now = now_ms();
        let mut ejected = vec![];
        for group in groups.values() {
            if group.len() < 3 {
                continue;
            }
            let mut itls: Vec<f64> = group.iter().map(|(_, itl)| *itl).collect();
            itls.sort_by(f64::total_cmp);
            let median = itls[itls.len() / 2];
            for (b, itl) in group {
                if *itl > self.slow_factor * median && b.slow_until_ms.load(Ordering::SeqCst) <= now {
                    let until = now.saturating_add(self.ejection_secs * 1000);
                    b.slow_until_ms.store(until, Ordering::SeqCst);
                    tracing::warn!(backend = %b.id, itl_ms = itl, median_ms = median, "ejecting slow backend");
                    ejected.push(b.id.clone());
                }
            }
        }
        ejected
    }

    /// Any upstream success (2xx/4xx) clears the consecutive-error streak
    /// and lifts ejection early — a recovered backend rejoins on its first
    /// good response instead of waiting out the full ejection window.
    /// Called on every proxied success; 4xx counts as success (client's
    /// fault, backend is alive — same rule as Envoy outlier detection).
    pub fn record_success(&self, id: &str) {
        if let Some(b) = self.backends.get(id) {
            b.consecutive_errors.store(0, Ordering::SeqCst);
            b.ejected_until_ms.store(0, Ordering::SeqCst);
        }
    }

    /// Upstream failure (transport error or 5xx status). Returns true when
    /// this error crossed the threshold and ejected the backend (server
    /// increments `ejections_total` on true). Threshold + window come from
    /// boot config (`OUTLIER_ERRORS` / `EJECTION_SECS`).
    pub fn record_error(&self, id: &str) -> bool {
        let Some(b) = self.backends.get(id) else {
            return false;
        };
        b.errors.fetch_add(1, Ordering::SeqCst);
        let n = b.consecutive_errors.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= self.outlier_errors && !is_ejected(&b) {
            let until = now_ms().saturating_add(self.ejection_secs * 1000);
            b.ejected_until_ms.store(until, Ordering::SeqCst);
            tracing::warn!(backend = %id, consecutive = n, ejection_secs = self.ejection_secs, "ejecting backend (passive health check)");
            return true;
        }
        false
    }
}

impl BackendState {
    /// Count one admitted dispatch. Two-bucket sliding window: once the
    /// current window elapses, `cur -> prev`; after two idle windows both
    /// reset, so a stale burst cannot linger past its decay.
    pub fn note_dispatch(&self, now_ms: u64, window_ms: u64) {
        self.roll_burst(now_ms, window_ms);
        self.burst_cur.fetch_add(1, Ordering::SeqCst);
    }

    /// Approximate dispatches in the last `window_ms`: linear decay of the
    /// previous bucket plus the current one. Read-only apart from rollover.
    pub fn recent_dispatches(&self, now_ms: u64, window_ms: u64) -> f64 {
        self.roll_burst(now_ms, window_ms);
        let window = window_ms.max(1) as f64;
        let start = self.burst_window_start_ms.load(Ordering::SeqCst);
        let elapsed = now_ms.saturating_sub(start) as f64;
        let frac = (elapsed / window).clamp(0.0, 1.0);
        let prev = self.burst_prev.load(Ordering::SeqCst) as f64;
        let cur = self.burst_cur.load(Ordering::SeqCst) as f64;
        prev * (1.0 - frac) + cur
    }

    /// Advance buckets exactly once per elapsed window. CAS on the start
    /// stamp serializes racers without a lock; a dispatch landing between
    /// the CAS and the `cur` swap can be counted in `prev` instead (one
    /// count, benign — this is an approximation by design).
    fn roll_burst(&self, now_ms: u64, window_ms: u64) {
        let window = window_ms.max(1);
        loop {
            let start = self.burst_window_start_ms.load(Ordering::SeqCst);
            let elapsed = now_ms.saturating_sub(start);
            if start != u64::MAX && elapsed < window {
                return;
            }
            let (next, reset) =
                if start == u64::MAX || elapsed >= window.saturating_mul(2) {
                    (now_ms, true)
                } else {
                    (start.saturating_add(window), false)
                };
            if self
                .burst_window_start_ms
                .compare_exchange(start, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                continue;
            }
            if reset {
                self.burst_prev.store(0, Ordering::SeqCst);
                self.burst_cur.store(0, Ordering::SeqCst);
            } else {
                let cur = self.burst_cur.swap(0, Ordering::SeqCst);
                self.burst_prev.store(cur, Ordering::SeqCst);
            }
            return;
        }
    }

    /// Store one successful scrape (telemetry task). Timestamped so
    /// readers can distinguish fresh from stale — stale reads fail open.
    pub fn record_telemetry(
        &self,
        waiting: u64,
        running: u64,
        kv_perc: f64,
        prefix_q: u64,
        prefix_h: u64,
        prefix_caching: bool,
        tier_weighted: u64,
        tier_total: u64,
    ) {
        self.tel_waiting.store(waiting, Ordering::SeqCst);
        self.tel_running.store(running, Ordering::SeqCst);
        self.tel_kv_bits
            .store(kv_perc.clamp(0.0, 1.0).to_bits(), Ordering::SeqCst);
        self.tel_prefix_q.store(prefix_q, Ordering::SeqCst);
        self.tel_prefix_h.store(prefix_h, Ordering::SeqCst);
        self.tel_prefix_caching.store(prefix_caching, Ordering::SeqCst);
        self.tel_tier_weighted.store(tier_weighted, Ordering::SeqCst);
        self.tel_tier_total.store(tier_total, Ordering::SeqCst);
        self.tel_local_at_scrape
            .store(self.inflight.load(Ordering::SeqCst) as u64, Ordering::SeqCst);
        self.tel_updated_ms.store(now_ms(), Ordering::SeqCst);
    }

    /// Fresh scraped view, or `None` when never scraped / older than
    /// `TELEMETRY_STALE_MS`. Scorers must treat `None` as "no signal"
    /// (fail open to local inflight), never as "backend is dead".
    pub fn telemetry(&self) -> Option<Telemetry> {
        let updated = self.tel_updated_ms.load(Ordering::SeqCst);
        if updated == 0 || now_ms().saturating_sub(updated) > TELEMETRY_STALE_MS {
            return None;
        }
        Some(Telemetry {
            waiting: self.tel_waiting.load(Ordering::SeqCst),
            running: self.tel_running.load(Ordering::SeqCst),
            kv_perc: f64::from_bits(self.tel_kv_bits.load(Ordering::SeqCst)),
            prefix_queries: self.tel_prefix_q.load(Ordering::SeqCst),
            prefix_hits: self.tel_prefix_h.load(Ordering::SeqCst),
            prefix_caching: self.tel_prefix_caching.load(Ordering::SeqCst),
            tier_weighted: self.tel_tier_weighted.load(Ordering::SeqCst),
            tier_total: self.tel_tier_total.load(Ordering::SeqCst),
            local_at_scrape: self.tel_local_at_scrape.load(Ordering::SeqCst),
        })
    }
}

impl Registry {
    pub fn len(&self) -> usize {
        self.backends.len()
    }
}

// ---------------------------------------------------------------------------
// Guard: RAII inflight accounting. Hold across the proxied request; drop
// decrements even on early return / panic unwind, so least_inflight never
// leaks a slot and /metrics stays honest.
// ---------------------------------------------------------------------------

/// Holds one inflight slot until dropped at end of request scope.
pub struct Guard {
    /// The backend this request was assigned to (for error attribution).
    pub backend: Arc<BackendState>,
    /// Estimated prompt tokens held (released on drop alongside the slot).
    tokens: u64,
}

impl Guard {
    pub fn new(backend: Arc<BackendState>, est_tokens: u64) -> Self {
        // SeqCst: policy reads must see the increment promptly or two
        // concurrent picks could both choose the same "least" backend.
        backend.inflight.fetch_add(1, Ordering::SeqCst);
        backend.total.fetch_add(1, Ordering::SeqCst);
        backend
            .inflight_tokens
            .fetch_add(est_tokens, Ordering::SeqCst);
        Self { backend, tokens: est_tokens }
    }

}

impl Drop for Guard {
    fn drop(&mut self) {
        self.backend.inflight.fetch_sub(1, Ordering::SeqCst);
        self.backend
            .inflight_tokens
            .fetch_sub(self.tokens, Ordering::SeqCst);
        // Wake the dispatch broadcast: a slot freed anywhere re-runs
        // selection for centrally queued waiters (late binding).
        self.backend.dispatch.notify_waiters();
    }
}

/// Holds uncached prompt tokens on `prefill_tokens` until dropped.
pub struct PrefillHold {
    backend: Arc<BackendState>,
    tokens: u64,
}

impl PrefillHold {
    pub fn new(backend: Arc<BackendState>, tokens: u64) -> Self {
        backend.prefill_tokens.fetch_add(tokens, Ordering::SeqCst);
        Self { backend, tokens }
    }
}

impl Drop for PrefillHold {
    fn drop(&mut self) {
        self.backend.prefill_tokens.fetch_sub(self.tokens, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn three_backends() -> Registry {
        Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "local".into(), "coupled".into()),
        ])
    }

    fn ids(snap: &[Arc<BackendState>]) -> Vec<&str> {
        snap.iter().map(|b| b.id.as_str()).collect()
    }

    #[test]
    fn slow_backend_is_ejected_and_success_does_not_readmit() {
        let mut r = three_backends();
        r.upsert("d".into(), "http://localhost:4".into(), "local".into(), "coupled".into());
        r.slow_factor = 3.0;
        for (id, ms) in [("a", 20.0), ("b", 22.0), ("c", 25.0), ("d", 90.0)] {
            let b = r.get_by_id(id).unwrap();
            b.itl.record(0.0, 0);
            b.itl.record(ms / 1000.0 * 100.0, 100);
        }
        assert_eq!(r.eject_slow(), vec!["d".to_string()]);
        assert_eq!(r.eject_slow(), Vec::<String>::new(), "already ejected: not re-counted");
        r.record_success("d");
        assert_eq!(ids(&r.selectable_snapshot()), vec!["a", "b", "c"]);
    }

    #[test]
    fn itl_mean_is_per_interval_and_survives_restart() {
        let r = three_backends();
        let b = r.get_by_id("a").unwrap();
        let ms = || b.itl.ms();
        b.itl.record(1.0, 100);
        b.itl.record(3.0, 200); // 2s over 100 tokens
        assert!((ms() - 20.0).abs() < 1e-9);
        b.itl.record(3.0, 200);
        assert_eq!(ms(), 0.0, "idle interval has no sample");
        b.itl.record(0.5, 10); // counters reset
        assert!((ms() - 50.0).abs() < 1e-9);
    }

    fn model(m: &str) -> RequestFilter {
        RequestFilter { model: Some(m.into()), ..Default::default() }
    }

    #[tokio::test]
    async fn preferred_cluster_keeps_traffic_local_until_full() {
        let r = Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "east".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "west".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "west".into(), "coupled".into()),
        ]);
        let east = RequestFilter { cluster: Some("east".into()), ..Default::default() };
        REQUEST_FILTER
            .scope(east, async {
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a"]);
                r.get_by_id("a").unwrap().inflight.store(4, Ordering::SeqCst);
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"], "spill");
            })
            .await;
    }

    #[tokio::test]
    async fn slo_keeps_backends_whose_measured_latency_fits() {
        let r = three_backends();
        r.get_by_id("a").unwrap().ttft.record(0.5, 1); // 500 ms
        r.get_by_id("b").unwrap().ttft.record(0.1, 1); // 100 ms
        r.get_by_id("b").unwrap().itl.record(0.08, 1); // 80 ms
        let slo = |slo_ttft_ms, slo_tpot_ms| RequestFilter { slo_ttft_ms, slo_tpot_ms, ..Default::default() };
        REQUEST_FILTER
            .scope(slo(200.0, 0.0), async { assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"]) })
            .await;
        REQUEST_FILTER
            .scope(slo(200.0, 50.0), async { assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["c"]) })
            .await;
        REQUEST_FILTER
            .scope(slo(1.0, 0.0), async { assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["c"]) })
            .await;
    }

    #[test]
    fn data_parallel_ranks_are_backends_of_one_url() {
        let r = Registry::from_static(vec![]);
        let ids = r.upsert_ranks("v".into(), "http://h:8000".into(), "local".into(), "coupled".into(), 2);
        assert_eq!(ids, ["v-dp0", "v-dp1"]);
        let one = r.get_by_id("v-dp1").unwrap();
        assert_eq!((one.url.as_str(), one.dp_rank.get()), ("http://h:8000", Some(&1)));
        assert_eq!(r.upsert_ranks("w".into(), "http://h:9000".into(), "local".into(), "coupled".into(), 1), ["w"]);
        assert!(r.get_by_id("w").unwrap().dp_rank.get().is_none());

        r.upsert("v-dpx".into(), "http://other".into(), "local".into(), "coupled".into());
        r.remove_with_ranks("v");
        assert_eq!(ids_of(&r), ["w", "v-dpx"], "only v's numbered ranks go");
    }

    fn ids_of(r: &Registry) -> Vec<String> {
        r.snapshot().iter().map(|b| b.id.clone()).collect()
    }

    #[tokio::test]
    async fn lora_prefers_resident_adapter_then_free_slots() {
        let r = three_backends();
        let set = |id: &str, active: &[&str], max| {
            *r.get_by_id(id).unwrap().lora.write().unwrap() =
                Lora { active: active.iter().map(|a| a.to_string()).collect(), max };
        };
        set("a", &["x", "y"], 2); // full
        set("b", &["sql"], 2);
        set("c", &[], 2);
        let want = |m: &str| RequestFilter { model: Some(m.into()), ..Default::default() };
        let pick = |m: &'static str| {
            let r = &r;
            REQUEST_FILTER.scope(want(m), async move { ids(&r.selectable_snapshot_capped(4)).join(",") })
        };
        assert_eq!(pick("sql").await, "b", "resident adapter");
        assert_eq!(pick("new").await, "b,c", "on-demand adapter avoids full slots");
        r.get_by_id("a").unwrap().models.write().unwrap().push("base".into());
        // b and c list no models (unknown = eligible); a's full slots don't matter.
        assert_eq!(pick("base").await, "a,b,c", "base model: no LoRA filtering");
    }

    #[tokio::test]
    async fn new_sessions_skip_backends_at_session_cap_unless_all_full() {
        let r = three_backends();
        let full = |ids: &[&str]| RequestFilter {
            session_full: ids.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        };
        REQUEST_FILTER
            .scope(full(&["a"]), async { assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"]) })
            .await;
        REQUEST_FILTER
            .scope(full(&["a", "b", "c"]), async { assert_eq!(ids(&r.selectable_snapshot_capped(4)).len(), 3) })
            .await;
    }

    #[tokio::test]
    async fn short_requests_prefer_the_smallest_pool_and_spill_when_full() {
        let r = three_backends();
        r.get_by_id("a").unwrap().max_context.store(32_768, Ordering::Relaxed);
        r.get_by_id("b").unwrap().max_context.store(1_000_000, Ordering::Relaxed);
        r.get_by_id("c").unwrap().max_context.store(1_000_000, Ordering::Relaxed);
        let need = |context_tokens| RequestFilter { context_tokens, ..Default::default() };
        REQUEST_FILTER
            .scope(need(1_000), async {
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a"]);
                r.get_by_id("a").unwrap().inflight.store(4, Ordering::SeqCst);
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"], "spill");
            })
            .await;
        REQUEST_FILTER
            .scope(need(200_000), async {
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"]);
            })
            .await;
    }

    #[tokio::test]
    async fn strict_pools_never_spill_short_requests_to_long_context() {
        let mut r = three_backends();
        r.strict_pools = true;
        r.get_by_id("a").unwrap().max_context.store(32_768, Ordering::Relaxed);
        r.get_by_id("b").unwrap().max_context.store(1_000_000, Ordering::Relaxed);
        r.get_by_id("c").unwrap().max_context.store(1_000_000, Ordering::Relaxed);
        let need = |context_tokens| RequestFilter { context_tokens, ..Default::default() };
        REQUEST_FILTER
            .scope(need(1_000), async {
                r.get_by_id("a").unwrap().inflight.store(4, Ordering::SeqCst);
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a"], "saturated: stay");
                r.get_by_id("a").unwrap().slow_until_ms.store(u64::MAX, Ordering::SeqCst);
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a"], "ejected: stay");
            })
            .await;
        REQUEST_FILTER
            .scope(need(200_000), async {
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"]);
            })
            .await;
    }

    #[tokio::test]
    async fn context_filter_skips_backends_too_small() {
        let r = three_backends();
        r.get_by_id("a").unwrap().max_context.store(8_192, Ordering::Relaxed);
        r.get_by_id("b").unwrap().max_context.store(131_072, Ordering::Relaxed);
        let need = |context_tokens| RequestFilter { context_tokens, ..Default::default() };
        REQUEST_FILTER
            .scope(need(8_192), async {
                // Exactly at the limit still fits; `c` reports none, so fits all.
                assert_eq!(ids(&r.selectable_snapshot()), vec!["a", "b", "c"]);
            })
            .await;
        REQUEST_FILTER
            .scope(need(100_000), async {
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["b", "c"]);
            })
            .await;
        r.get_by_id("c").unwrap().max_context.store(4_096, Ordering::Relaxed);
        REQUEST_FILTER
            .scope(need(1_000_000), async {
                // Nothing fits: fail open so the upstream returns its real 400.
                assert_eq!(ids(&r.selectable_snapshot()), vec!["a", "b", "c"]);
            })
            .await;
    }

    #[tokio::test]
    async fn model_filter_scopes_both_selectable_snapshots() {
        let r = three_backends();
        *r.get_by_id("a").unwrap().models.write().unwrap() = vec!["m1".into()];
        *r.get_by_id("b").unwrap().models.write().unwrap() = vec!["m2".into()];
        // No task-local scope preserves the original unfiltered behavior.
        assert_eq!(ids(&r.selectable_snapshot()), vec!["a", "b", "c"]);
        assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a", "b", "c"]);

        REQUEST_FILTER
            .scope(model("m1"), async {
                // `c` has an empty (unknown) list, so it is always eligible.
                assert_eq!(ids(&r.selectable_snapshot()), vec!["a", "c"]);
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a", "c"]);
            })
            .await;
        REQUEST_FILTER
            .scope(model("m2"), async {
                assert_eq!(ids(&r.selectable_snapshot()), vec!["b", "c"]);
            })
            .await;
        *r.get_by_id("c").unwrap().models.write().unwrap() = vec!["m3".into()];
        REQUEST_FILTER
            .scope(model("missing"), async {
                // No advertised match: fail open so upstream reports the 404.
                assert_eq!(ids(&r.selectable_snapshot()), vec!["a", "b", "c"]);
                assert_eq!(ids(&r.selectable_snapshot_capped(4)), vec!["a", "b", "c"]);
            })
            .await;
    }

    #[test]
    fn capped_snapshot_filters_saturated_backend() {
        let r = three_backends();
        // `a` at cap (concurrency term >= 1): excluded, order preserved.
        r.get_by_id("a").unwrap().inflight.store(4, Ordering::SeqCst);
        let snap = r.selectable_snapshot_capped(4);
        assert_eq!(ids(&snap), vec!["b", "c"]);
        // Below cap: everybody stays.
        r.get_by_id("a").unwrap().inflight.store(3, Ordering::SeqCst);
        let snap = r.selectable_snapshot_capped(4);
        assert_eq!(ids(&snap), vec!["a", "b", "c"]);
    }

    #[test]
    fn capped_snapshot_covers_kv_and_queue_terms() {
        let r = three_backends();
        // Full KV on `b` saturates despite an empty inflight count.
        r.get_by_id("b")
            .unwrap()
            .record_telemetry(0, 0, 1.0, 0, 0, true, 0, 0);
        // Deep backend-side queue on `c` saturates at waiting >= cap.
        r.get_by_id("c")
            .unwrap()
            .record_telemetry(8, 0, 0.0, 0, 0, true, 0, 0);
        let snap = r.selectable_snapshot_capped(4);
        assert_eq!(ids(&snap), vec!["a"]);
    }

    #[test]
    fn capped_snapshot_fails_open_on_stale_telemetry() {
        let r = three_backends();
        // Fresh scrape claiming saturation, then forced stale: the terms
        // drop to zero and the backend is selectable again.
        let b = r.get_by_id("b").unwrap();
        b.record_telemetry(0, 0, 1.0, 0, 0, true, 0, 0);
        assert!(r.selectable_snapshot_capped(4).iter().all(|x| x.id != "b"));
        b.tel_updated_ms.store(1, Ordering::SeqCst);
        assert!(r.selectable_snapshot_capped(4).iter().any(|x| x.id == "b"));
    }

    #[test]
    fn capped_snapshot_panics_open_when_all_saturated() {
        let r = three_backends();
        // Everybody at cap: filter yields nothing, so fall back to the
        // ejection-filtered set — picks still happen, sheds stay 429s.
        for id in ["a", "b", "c"] {
            r.get_by_id(id).unwrap().inflight.store(4, Ordering::SeqCst);
        }
        let snap = r.selectable_snapshot_capped(4);
        assert_eq!(snap.len(), 3);
    }

    #[test]
    fn zero_cap_never_divides() {
        let r = three_backends();
        // Degenerate cap floors to 1: idle backends stay selectable.
        assert_eq!(r.selectable_snapshot_capped(0).len(), 3);
    }

    #[test]
    fn burst_counter_within_window() {
        let r = three_backends();
        let b = r.get_by_id("a").unwrap();
        b.note_dispatch(1_000, 1_000);
        b.note_dispatch(1_500, 1_000);
        // Same bucket, no decay: both dispatches count in full.
        assert_eq!(b.recent_dispatches(1_900, 1_000), 2.0);
    }

    #[test]
    fn burst_counter_rolls_one_window() {
        let r = three_backends();
        let b = r.get_by_id("a").unwrap();
        b.note_dispatch(1_000, 1_000);
        b.note_dispatch(1_400, 1_000);
        // Second window starts at 2000; halfway through it the old bucket
        // decays to 2 * (1 - 0.5) = 1.
        assert!((b.recent_dispatches(2_500, 1_000) - 1.0).abs() < 1e-9);
        b.note_dispatch(2_500, 1_000);
        assert!((b.recent_dispatches(2_500, 1_000) - 2.0).abs() < 1e-9);
    }

    #[test]
    fn burst_counter_resets_after_long_idle() {
        let r = three_backends();
        let b = r.get_by_id("a").unwrap();
        b.note_dispatch(1_000, 1_000);
        b.note_dispatch(1_100, 1_000);
        // More than two windows idle: no ghost burst survives the gap.
        assert_eq!(b.recent_dispatches(4_500, 1_000), 0.0);
        b.note_dispatch(4_500, 1_000);
        assert_eq!(b.recent_dispatches(4_500, 1_000), 1.0);
    }

    #[test]
    fn capped_snapshot_excludes_bursting_backend() {
        let mut r = three_backends();
        r.set_burst(1_000, 3);
        let now = mono_ms();
        for _ in 0..3 {
            r.get_by_id("a").unwrap().note_dispatch(now, 1_000);
        }
        // `a` is idle by inflight/KV but just took the burst cap: reroute.
        let snap = r.selectable_snapshot_capped(100);
        assert_eq!(ids(&snap), vec!["b", "c"]);
    }

    #[test]
    fn capped_snapshot_burst_guard_fails_open() {
        let mut r = three_backends();
        r.set_burst(1_000, 1);
        let now = mono_ms();
        for id in ["a", "b", "c"] {
            r.get_by_id(id).unwrap().note_dispatch(now, 1_000);
        }
        // Every backend is bursting: fall back to the healthy set, never
        // return zero endpoints (same panic-mode rule as saturation).
        assert_eq!(r.selectable_snapshot_capped(100).len(), 3);
    }

    #[test]
    fn burst_guard_disabled_at_zero() {
        let mut r = three_backends();
        r.set_burst(1_000, 0);
        let now = mono_ms();
        for _ in 0..100 {
            r.get_by_id("a").unwrap().note_dispatch(now, 1_000);
        }
        assert_eq!(r.selectable_snapshot_capped(100).len(), 3);
    }
}
