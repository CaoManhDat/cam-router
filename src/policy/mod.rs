//! Routing policies: pick one backend per request.
//!
//! All policies share the same input (registry snapshot + prefix key) and
//! output (a `Decision`). Adding a policy = new file + one match arm in
//! `AnyPolicy::from_name`. No changes to server/proxy/metrics.
//!
//! Policies: `round_robin` (baseline) + `least_inflight` (load-aware) +
//! `token_load` (size-aware) + `prefix_affinity` (block-hash routing with
//! the prefix store) + `weighted_random` (lottery over the same blend) +
//! `pd_aware` (P/D split) + `pipeline` (composable filter/score/pick,
//! configured from the policy string).

use crate::prefix_store::PrefixStore;
use crate::state::BackendState;
use crate::state::Registry;
use std::sync::Arc;

pub mod least_inflight;
pub mod pd_affinity;
pub mod pipeline;
pub mod prefix_affinity;
pub mod round_robin;
pub mod strict_affinity;
pub mod token_load;
pub mod weighted_random;

// ---------------------------------------------------------------------------
// Decision: the single answer every policy must produce. Kept minimal
// (index + id) so metrics/logging don't need a registry lookup to label.
// ---------------------------------------------------------------------------

/// Which backend this request goes to.
#[derive(Debug, Clone)]
pub struct Decision {
    /// Backend id (used for metrics labels + `x-cam-router-backend` header).
    pub backend_id: String,
    /// True when a live affinity entry owned some prefix of this prompt.
    /// RR / least_inflight always report false; prefix_affinity reports true
    /// when the winner's block-match depth > 0 (partial counts — that IS the
    /// point of block-level over single-hash).
    pub affinity_hit: bool,
    /// Winner's matched/total block ratio (0.0 for non-affinity policies).
    /// Exposed as the `x-cam-router-prefix-ratio` response header.
    pub match_ratio: f32,
    /// Estimated KV-transfer cost in ms (`pd_aware` only, else 0.0):
    /// paid by the executor to pull KV from the prefix holder. Observed in
    /// `cam_router_transfer_seconds{pair}`; the decode mock sleeps the same
    /// amount, so router estimate and backend reality agree by construction.
    pub transfer_ms: f64,
    /// `prefill_backend -> decode_backend` pair id for the transfer metric
    /// (`Some` only when `transfer_ms > 0`).
    pub transfer_pair: Option<String>,
}

/// Implement for a new routing strategy. Must be cheap (<100µs typical) and
/// total: return `None` only when the registry is empty, never panic.
/// Input is the routing text of the whole prompt; each policy extracts what
/// it needs (affinity hashes blocks, load policies ignore it).
pub trait Policy: Send + Sync {
    fn select(
        &self,
        registry: &Registry,
        prompt_head: &str,
        is_stream: bool,
        cap: usize,
    ) -> Option<Decision>;
}

/// Runtime-selected policy (from `POLICY` env or `policy:` in YAML).
/// Box-free enum dispatch: no `Arc<dyn>` overhead on the hot path.
pub enum AnyPolicy {
    RoundRobin(round_robin::RoundRobin),
    LeastInflight(least_inflight::LeastInflight),
    TokenLoad(token_load::TokenLoad),
    StrictAffinity(strict_affinity::StrictAffinity),
    PrefixAffinity(prefix_affinity::PrefixAffinity),
    WeightedRandom(weighted_random::WeightedRandom),
    PdAware(pd_affinity::PdAware),
    Pipeline(pipeline::Pipeline),
}

/// Policy names `from_name` understands (besides `pipeline:<spec>`).
pub const POLICY_NAMES: &[&str] = &[
    "round_robin",
    "least_inflight",
    "token_load",
    "strict_affinity",
    "prefix_affinity",
    "weighted_random",
    "pd_aware",
    "pipeline",
];

/// Startup check: an unknown policy or a bad pipeline spec is a config
/// error the operator must see, so the router refuses to start (a rolling
/// update then keeps the old Pods serving). Runtime reconfiguration (pool
/// CRs) still falls back via `from_name` rather than dropping traffic.
pub fn validate_name(name: &str) -> Result<(), String> {
    if let Some(raw) = name.strip_prefix("pipeline:") {
        return pipeline::PipelineSpec::parse(raw)
            .map(|_| ())
            .map_err(|e| format!("bad pipeline spec {raw:?}: {e}"));
    }
    if POLICY_NAMES.contains(&name) {
        Ok(())
    } else {
        Err(format!(
            "unknown policy {name:?}; expected one of {} or pipeline:<spec>",
            POLICY_NAMES.join(", ")
        ))
    }
}

impl AnyPolicy {
    /// `round_robin` is the default: unknown names fall back to it so a
    /// typo in config degrades to fair sharing, not to 503s.
    pub fn from_name(name: &str, cfg: &PolicyCfg) -> Self {
        match name {
            "least_inflight" => Self::LeastInflight(least_inflight::LeastInflight),
            "token_load" => Self::TokenLoad(token_load::TokenLoad),
            "strict_affinity" => Self::StrictAffinity(strict_affinity::StrictAffinity::new()),
            "prefix_affinity" => {
                Self::PrefixAffinity(prefix_affinity::PrefixAffinity::with_weights(cfg.weights))
            }
            "weighted_random" => {
                Self::WeightedRandom(weighted_random::WeightedRandom::with_weights(cfg.weights))
            }
            "pd_aware" => Self::PdAware(pd_affinity::PdAware::new(
                cfg.transfer_per_kb,
                cfg.recompute_ms,
            )),
            // `pipeline` or `pipeline:<spec>` (see `pipeline.rs`). A bad
            // spec warns and falls back to the default pipeline, not RR:
            // the operator asked for scoring, keep scoring.
            n if n == "pipeline" || n.starts_with("pipeline:") => {
                let raw = n.strip_prefix("pipeline").unwrap_or("").trim_start_matches(':');
                let spec = pipeline::PipelineSpec::parse(raw).unwrap_or_else(|e| {
                    tracing::warn!(spec = %raw, error = %e, "bad pipeline spec, using defaults");
                    pipeline::PipelineSpec::default()
                });
                Self::Pipeline(pipeline::Pipeline::new(spec))
            }
            other => {
                if other != "round_robin" {
                    tracing::warn!(policy = %other, "unknown policy, using round_robin");
                }
                Self::RoundRobin(round_robin::RoundRobin::new())
            }
        }
    }

    /// Full pipeline spec (empty for other policies): tells apart variants
    /// that share the `pipeline` name, e.g. the qscale sweep.
    pub fn spec_label(&self) -> String {
        match self {
            Self::Pipeline(p) => p.spec().to_string(),
            _ => String::new(),
        }
    }

    /// Stable name for `cam_router_selected_total{policy=...}` metric label.
    pub fn name(&self) -> &'static str {
        match self {
            Self::RoundRobin(_) => "round_robin",
            Self::LeastInflight(_) => "least_inflight",
            Self::TokenLoad(_) => "token_load",
            Self::StrictAffinity(_) => "strict_affinity",
            Self::PrefixAffinity(_) => "prefix_affinity",
            Self::WeightedRandom(_) => "weighted_random",
            Self::PdAware(_) => "pd_aware",
            Self::Pipeline(_) => "pipeline",
        }
    }
}

impl Policy for AnyPolicy {
    fn select(
        &self,
        registry: &Registry,
        prompt_head: &str,
        is_stream: bool,
        cap: usize,
    ) -> Option<Decision> {
        match self {
            Self::RoundRobin(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::LeastInflight(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::TokenLoad(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::StrictAffinity(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::PrefixAffinity(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::WeightedRandom(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::PdAware(p) => p.select(registry, prompt_head, is_stream, cap),
            Self::Pipeline(p) => p.select(registry, prompt_head, is_stream, cap),
        }
    }
}

// ---------------------------------------------------------------------------
// Shared helpers over a snapshot (not the raw map): snapshot is already
// ordered + Arc-cloned, so helpers stay lock-free.
// ---------------------------------------------------------------------------

/// Index of the backend with fewest effective load. Ties go to the
/// earliest in snapshot order (deterministic, avoids flapping).
/// Scans the saturation-filtered snapshot: saturated backends are routed
/// around up front (would-be sheds become reroutes); ejected backends
/// never win by being idle.
pub fn least_index(registry: &Registry, cap: usize) -> Option<usize> {
    let snap = registry.selectable_snapshot_capped(cap);
    let mut best: Option<(usize, usize)> = None;
    for (i, b) in snap.iter().enumerate() {
        let v = effective_load(b);
        match best {
            None => best = Some((i, v)),
            Some((_, bv)) if v < bv => best = Some((i, v)),
            _ => {}
        }
    }
    best.map(|(i, _)| i)
}

/// Effective load of one backend: local inflight blended with
/// scraped backend telemetry.
///
/// `local_inflight + foreign`, where `foreign = (running + waiting)` scraped
/// minus our own inflight at scrape time:
/// - Local inflight is exact and live, and already includes our requests
///   that sit in the backend's `waiting` queue (we hold their slot).
/// - Foreign load (other router replicas, direct clients) is only visible
///   through the scrape, so that part rides the scrape's lag; ours never does.
/// - Stale/never scraped (`None`) fails open to local inflight — missing
///   data must never look like an idle backend, nor a dead one.
pub fn effective_load(b: &BackendState) -> usize {
    use std::sync::atomic::Ordering as O;
    let local = b.inflight.load(O::SeqCst);
    match b.telemetry() {
        // Live local count + only the scraped load that is not ours. The
        // old `max(local, running) + waiting` let a scrape up to one
        // interval old override the exact local count: on the kind h2h
        // harness (sole router, 1s scrape vs llm-d's 50ms) it piled
        // requests onto backends that had already drained.
        Some(t) => local + t.foreign_load() as usize,
        None => local,
    }
}

/// Load per unit of KV capacity, relative to the median known capacity:
/// on a mixed fleet (v5e next to v6e) a backend with twice the cache counts
/// as half as loaded. Unknown capacity (0) is treated as the median.
pub fn capacity_scaled(loads: &[f64], kv_tokens: &[u64]) -> Vec<f64> {
    let mut known: Vec<u64> = kv_tokens.iter().cloned().filter(|&k| k > 0).collect();
    known.sort_unstable();
    let Some(&median) = known.get(known.len() / 2) else { return loads.to_vec() };
    loads
        .iter()
        .zip(kv_tokens)
        .map(|(&l, &k)| if k == 0 { l } else { l * median as f64 / k as f64 })
        .collect()
}

/// Saturation composite 0..1+: `max(concurrency, kv-pressure, queue)`.
///
/// - concurrency: local inflight / cap (always available).
/// - kv: scraped `kv_cache_usage_perc` (fresh scrape only, else 0).
/// - queue: scraped backend `waiting` / cap (fresh scrape only, else 0).
///
/// `>= 1` means saturated by at least one signal. Stale/never scraped
/// fails open to the concurrency term — missing data must never look
/// saturated (no shed on missing data) nor idle. Observed per request as
/// `cam_router_saturation`; the KV term also gates queue admission (never
/// wait behind memory pressure — shed fast instead).
pub fn saturation_of(b: &BackendState, cap: usize) -> f64 {
    use std::sync::atomic::Ordering as O;
    let cap = cap.max(1) as f64;
    let conc = b.inflight.load(O::SeqCst) as f64 / cap;
    let (kv, queue) = match b.telemetry() {
        Some(t) => (t.kv_perc, t.waiting as f64 / cap),
        None => (0.0, 0.0),
    };
    conc.max(kv).max(queue)
}

/// Least-loaded selectable backend not already tried, whose fresh KV is
/// below the shed threshold. Used to turn a would-be KV shed into reroutes
/// while another backend still has memory headroom.
///
/// Missing/stale telemetry fails open (it must never look pressured), the
/// same convention as `saturation_of`. Returns `None` when every remaining
/// backend is at/over the threshold (or only tried backends are left), which
/// is the honest "all backends genuinely pressured, shed" case.
pub fn kv_headroom_alternate(
    registry: &Registry,
    excluded: &[String],
    cap: usize,
    kv_shed_perc: f64,
) -> Option<Arc<BackendState>> {
    registry
        .selectable_snapshot_capped(cap)
        .into_iter()
        .filter(|b| !excluded.iter().any(|id| id == &b.id))
        .filter(|b| match b.telemetry() {
            Some(t) => t.kv_perc < kv_shed_perc,
            None => true,
        })
        .min_by_key(|b| effective_load(b))
}

/// Score every backend in a selectable snapshot with the prefix-affinity
/// blend (shared by `prefix_affinity` argmax and `weighted_random` lottery
/// so the two policies can never drift apart):
/// `score = w.prefix * match_ratio - w.load * (load/cap)
/// - w.kv * kv_perc + w.tier * tier_score`.
/// `cap = max(8, 2*mean_effective_load+1)` floors an idle cluster so load
/// noise doesn't amplify. KV/tier apply on fresh scrape only (fail open).
/// Returns `(snapshot_idx, score, match_ratio)` in snapshot order.
pub(crate) fn score_snapshot(
    store: &PrefixStore,
    snap: &[Arc<BackendState>],
    hashes: &[String],
    w: Weights,
) -> Vec<(usize, f32, f32)> {
    let mean: usize =
        snap.iter().map(|b| effective_load(b)).sum::<usize>() / snap.len().max(1);
    let cap = (8usize).max(2 * mean + 1);
    snap.iter()
        .enumerate()
        .map(|(idx, be)| {
            let (_, ratio) = store.match_for(hashes, &be.id);
            let load = effective_load(be);
            let norm = load as f32 / cap as f32;
            let tel = be.telemetry();
            let kv = tel.as_ref().map(|t| t.kv_perc as f32).unwrap_or(0.0);
            let tier = tel.as_ref().map(|t| t.tier_score() as f32).unwrap_or(0.0);
            let score = w.prefix * ratio - w.load * norm - w.kv * kv + w.tier * tier;
            tracing::debug!(backend = %be.id, ratio, load, kv, tier, cap, score, "affinity score");
            (idx, score, ratio)
        })
        .collect()
}

/// Scorer weights (from `cam-router.yaml`).
/// Prefix dominates at equal load; load/KV dominate only when the owner is
/// genuinely busier or pressured. Tune with bench.
#[derive(Debug, Clone, Copy)]
pub struct Weights {
    pub prefix: f32,
    pub load: f32,
    pub kv: f32,
    /// Bonus for device-resident (HBM) cached tokens, 0–1 fraction scaled.
    pub tier: f32,
}

impl Default for Weights {
    fn default() -> Self {
        Self { prefix: 1.0, load: 0.5, kv: 0.5, tier: 0.2 }
    }
}

/// Full policy construction config: scorer weights + disaggregation
/// cost model. Built once in `main.rs` from file/env, threaded into
/// `AnyPolicy::from_name` so policies stay free of global config reads.
#[derive(Debug, Clone, Copy)]
pub struct PolicyCfg {
    pub weights: Weights,
    /// Assumed KV-transfer cost, ms per KB of prompt (shared assumption
    /// with the decode mock; grounded against real NIXL measurements
    /// once a GPU run is available).
    pub transfer_per_kb: f64,
    /// Assumed full-prefill recompute cost in ms.
    pub recompute_ms: f64,
}

impl Default for PolicyCfg {
    fn default() -> Self {
        Self { weights: Weights::default(), transfer_per_kb: 2.0, recompute_ms: 150.0 }
    }
}

/// Keep `Arc<Registry>` import live for doc symmetry; real sharing is via
/// `SharedRegistry` alias in `state`.
#[allow(dead_code)]
pub fn _shared(_: Arc<Registry>) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Registry;
    use std::sync::atomic::Ordering as O;

    #[test]
    fn effective_load_uses_live_local_plus_foreign_only() {
        let r = two_backends();
        let a = r.get_by_id("a").unwrap();
        // Scrape lands while we hold 3: backend reports 4 running + 1 waiting,
        // so 2 of those are foreign (another replica).
        a.inflight.store(3, O::SeqCst);
        a.record_telemetry(1, 4, 0.0, 0, 0, true, 0, 0);
        assert_eq!(effective_load(&a), 5);
        // Two of ours finish before the next scrape: the live count drops
        // at once; only the foreign 2 still rides the stale scrape.
        a.inflight.store(1, O::SeqCst);
        assert_eq!(effective_load(&a), 3);
        // Sole router (scrape == ours): no phantom load from the old scrape.
        a.inflight.store(4, O::SeqCst);
        a.record_telemetry(0, 4, 0.0, 0, 0, true, 0, 0);
        a.inflight.store(0, O::SeqCst);
        assert_eq!(effective_load(&a), 0);
    }

    fn two_backends() -> Arc<Registry> {
        Arc::new(Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
        ]))
    }

    #[test]
    fn validate_name_rejects_typos_and_bad_specs() {
        for ok in ["round_robin", "pipeline", "pipeline:qfloor=2", "pd_aware"] {
            assert!(validate_name(ok).is_ok(), "{ok}");
        }
        for bad in ["no-such-policy", "pipline", "pipeline:qfloor=-1"] {
            assert!(validate_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn from_name_builds_pipeline_specs() {
        let cfg = PolicyCfg::default();
        let p = AnyPolicy::from_name("pipeline:prefix=1,gate=0.8", &cfg);
        assert_eq!(p.name(), "pipeline");
        match p {
            AnyPolicy::Pipeline(pl) => {
                assert_eq!(pl.spec().gate, 0.8);
                assert_eq!(pl.spec().queue, 0.0);
            }
            _ => panic!("expected pipeline"),
        }
        // Bare name and bad spec both yield the default pipeline.
        for n in ["pipeline", "pipeline:nonsense"] {
            match AnyPolicy::from_name(n, &cfg) {
                AnyPolicy::Pipeline(pl) => assert_eq!(pl.spec(), pipeline::PipelineSpec::default()),
                _ => panic!("expected pipeline for {n}"),
            }
        }
    }

    #[test]
    fn effective_load_prefers_fresh_telemetry() {
        let r = two_backends();
        let a = r.get_by_id("a").unwrap();
        // Backend `a` looks idle locally but reports a deep remote queue.
        a.record_telemetry(5, 2, 0.1, 0, 0, true, 0, 0);
        assert_eq!(effective_load(&a), 0usize.max(2) + 5);
        let b = r.get_by_id("b").unwrap();
        assert_eq!(effective_load(&b), 0);
        // Least-index routes around the remotely-queued backend.
        assert_eq!(least_index(&r, 10).map(|i| i), Some(1));
    }

    #[test]
    fn effective_load_fails_open_when_stale() {
        let r = two_backends();
        let a = r.get_by_id("a").unwrap();
        a.record_telemetry(99, 99, 0.99, 0, 0, true, 0, 0);
        // Force staleness: last update at epoch (way beyond 15s TTL).
        a.tel_updated_ms.store(1, O::SeqCst);
        assert!(a.telemetry().is_none());
        assert_eq!(effective_load(&a), 0); // local inflight only
        a.inflight.store(3, O::SeqCst);
        assert_eq!(effective_load(&a), 3);
    }

    #[test]
    fn load_is_scaled_by_kv_capacity() {
        // Uniform or unknown capacity leaves load untouched.
        assert_eq!(capacity_scaled(&[4.0, 2.0], &[0, 0]), vec![4.0, 2.0]);
        assert_eq!(capacity_scaled(&[4.0, 2.0], &[100, 100]), vec![4.0, 2.0]);
        // Twice the cache counts half; unknown rides at the median.
        assert_eq!(capacity_scaled(&[4.0, 4.0, 4.0], &[100, 200, 0]), vec![8.0, 4.0, 4.0]);
    }

    #[test]
    fn saturation_takes_max_of_terms() {
        let r = two_backends();
        let a = r.get_by_id("a").unwrap();
        // waiting=6 dominates running/concurrency here (cap 10).
        a.record_telemetry(6, 2, 0.5, 0, 0, true, 0, 0);
        assert!((saturation_of(&a, 10) - 0.6).abs() < 1e-9);
        // KV dominates when highest.
        a.record_telemetry(0, 0, 0.9, 0, 0, true, 0, 0);
        assert!((saturation_of(&a, 10) - 0.9).abs() < 1e-9);
    }

    #[test]
    fn saturation_fails_open_to_concurrency_only() {
        let r = two_backends();
        let a = r.get_by_id("a").unwrap();
        // Fresh scrape reading zero + local inflight 4/10.
        a.record_telemetry(0, 0, 0.0, 0, 0, true, 0, 0);
        a.inflight.store(4, O::SeqCst);
        assert!((saturation_of(&a, 10) - 0.4).abs() < 1e-9);
        // Stale scrape: KV/waiting terms drop to 0, concurrency stays.
        a.tel_updated_ms.store(1, O::SeqCst);
        assert!((saturation_of(&a, 10) - 0.4).abs() < 1e-9);
        // Zero cap never divides by zero (floors to 1).
        assert!(saturation_of(&a, 0) >= 4.0);
    }

    #[test]
    fn kv_headroom_alternate_reroutes_until_all_pressured() {
        let r = Arc::new(Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "local".into(), "coupled".into()),
        ]));
        // The pick (`a`) is over the 0.9 shed threshold, `b` has room, and
        // `c` was never scraped (fail open = headroom, not pressure).
        r.get_by_id("a").unwrap().record_telemetry(0, 0, 0.96, 0, 0, true, 0, 0);
        r.get_by_id("b").unwrap().record_telemetry(0, 0, 0.40, 0, 0, true, 0, 0);
        let tried = vec!["a".to_string()];
        let alt = kv_headroom_alternate(&r, &tried, 100, 0.9).expect("b/c have headroom");
        assert_eq!(alt.id, "b");

        // `b` crosses too; only the never-scraped `c` is left as a reroute.
        r.get_by_id("b").unwrap().record_telemetry(0, 0, 0.95, 0, 0, true, 0, 0);
        let tried = vec!["a".to_string(), "b".to_string()];
        let alt = kv_headroom_alternate(&r, &tried, 100, 0.9).expect("c fails open");
        assert_eq!(alt.id, "c");

        // Every alternative genuinely over the threshold: shed, do not loop.
        r.get_by_id("c").unwrap().record_telemetry(0, 0, 0.99, 0, 0, true, 0, 0);
        let tried = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        assert!(kv_headroom_alternate(&r, &tried, 100, 0.9).is_none());

        // Threshold is honored: at 1.0 the 0.95 backend has headroom again.
        let tried = vec!["a".to_string()];
        assert_eq!(kv_headroom_alternate(&r, &tried, 100, 1.0).unwrap().id, "b");
    }
}
