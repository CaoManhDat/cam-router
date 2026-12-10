//! P/D-aware routing (mock disaggregation): prefill vs decode pools
//! with simulated KV-transfer cost. vLLM-only, no real NIXL transfer.
//!
//! Decision (llm-d's decode-first disagg profile):
//! - D: the decode engine holding >= `SKIP_PREFILL_RATIO` of the prefix
//!   (no remote prefill, no pull), else the least loaded decode engine.
//! - Split only when D would prefill >= `min_uncached` tokens itself
//!   (llm-d `prefix-based-pd-decider`'s `nonCachedTokens`), stream or not.
//! - P: a `prefill`-role engine in D's cluster when one exists (KV moves
//!   locally), deepest prefix match, then least load.
//! - No split when P's measured TTFT + the transfer misses `x-slo-ttft-ms`.
//! - Pulls costlier than recompute: run on P where the KV is.
//!
//! Measured cost: once engines export `vllm:nixl_xfer_time_seconds`, the
//! pull-or-recompute rule uses measured time instead of the constants:
//! pull while D's mean pull < P's mean prefill (same requests, so the
//! ratio needs no token counts). The last measured ratio sticks through
//! idle intervals; every `PROBE_EVERY`th stream pulls anyway so a fixed
//! link is noticed. On 2x A6000 (2026-12-05) pulls took 18 s against 1 s
//! of prefill; the constants kept pulling.
//!
//! NIXL note: Anthropic's internal stack is not public, so no claim is
//! made about what they run. NIXL is NVIDIA's open standard for exactly
//! this (P/D KV transfer over NVLink/RDMA); vLLM ships a NixConnector
//! exposing `vllm:nixl_xfer_time_seconds` + `vllm:nixl_bytes_transferred`
//! (see local vLLM source: kv_transfer/kv_connector/v1/nixl/stats.py).
//! Mooncake is the alternative connector. Our constant is the shape of
//! that histogram, not its values — a GPU run grounds it.

use super::{effective_load, Decision, Policy};

/// Decode-side match ratio at/above which remote prefill is skipped
/// (mirrors llm-d's affinity threshold; ground on GPU traces).
pub const SKIP_PREFILL_RATIO: f32 = 0.8;
/// While pulls are measured slower than prefill, one stream in this many
/// still pulls, to re-measure the link.
pub const PROBE_EVERY: u64 = 32;
/// llm-d's documented `nonCachedTokens` example.
pub const MIN_UNCACHED: u64 = 512;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use crate::{prefix_store::PrefixStore, state::{registry::REQUEST_FILTER, Registry}};

#[derive(Debug, Clone)]
pub struct PdAware {
    store: PrefixStore,
    transfer_per_kb: f64,
    recompute_ms: f64,
    /// Last measured pull/prefill time ratio (f64 bits); 0 = never measured.
    pull_ratio: Arc<AtomicU64>,
    streams: Arc<AtomicU64>,
    /// Uncached prompt tokens at/above which D hands prefill to P
    /// (`PD_MIN_UNCACHED`, llm-d's `nonCachedTokens`).
    min_uncached: u64,
}

impl PdAware {
    pub fn new(transfer_per_kb: f64, recompute_ms: f64) -> Self {
        let s = Self {
            store: PrefixStore::default(),
            transfer_per_kb,
            recompute_ms,
            pull_ratio: Arc::default(),
            streams: Arc::default(),
            min_uncached: std::env::var("PD_MIN_UNCACHED").ok().and_then(|v| v.parse().ok()).unwrap_or(MIN_UNCACHED),
        };
        crate::prefix_sync::maybe_attach(&s.store);
        s
    }

    fn role_of(be: &crate::state::BackendState) -> String {
        be.role.read().unwrap().clone()
    }

    /// Should this stream pull P's KV to D? Measured ratio when the engines
    /// have reported one, else the configured constants.
    fn pull_pays(&self, p: &crate::state::BackendState, d: &crate::state::BackendState, est_ms: f64) -> bool {
        let (prefill, pull) = (p.prefill_time.ms(), d.nixl_xfer.ms());
        if prefill > 0.0 && pull > 0.0 {
            self.pull_ratio.store((pull / prefill).to_bits(), Ordering::Relaxed);
        }
        let ratio = f64::from_bits(self.pull_ratio.load(Ordering::Relaxed));
        if ratio == 0.0 {
            return est_ms <= self.recompute_ms;
        }
        ratio < 1.0 || self.streams.fetch_add(1, Ordering::Relaxed).is_multiple_of(PROBE_EVERY)
    }
}

impl Policy for PdAware {
    fn select(&self, registry: &Registry, prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        let snap = registry.selectable_snapshot_capped(cap);
        if snap.is_empty() {
            return None;
        }
        let filter = |want: &str| -> Vec<&Arc<crate::state::BackendState>> {
            snap.iter().filter(|b| matches!(Self::role_of(b).as_str(), r if r == want || r == "coupled")).collect()
        };
        let hashes = PrefixStore::chain_hashes(prompt_head);
        let ratio = |b: &crate::state::BackendState| self.store.match_for(&hashes, &b.id).1;
        // Deepest prefix match, ties to the lower load.
        fn deepest<'a, B: std::ops::Deref<Target = crate::state::BackendState>>(pool: &[&'a B], ratio: impl Fn(&crate::state::BackendState) -> f32) -> Option<&'a B> {
            pool.iter().copied().max_by(|a, b| ratio(a).total_cmp(&ratio(b)).then(effective_load(b).cmp(&effective_load(a))))
        }

        // D first (llm-d's decode-first profile): a decode engine already
        // holding most of the prefix, else the least loaded one.
        let decode = filter("decode");
        let decode = if decode.is_empty() { snap.iter().collect() } else { decode };
        let d = deepest(&decode, ratio)
            .filter(|b| ratio(b) >= SKIP_PREFILL_RATIO)
            .or_else(|| decode.iter().copied().min_by_key(|b| effective_load(b)))?;

        // Split only when D would prefill many tokens itself (llm-d's
        // `nonCachedTokens`); a short or mostly cached prompt is cheaper
        // to prefill on D than to hand over.
        let tokens = REQUEST_FILTER.try_with(|f| f.prompt_tokens).ok().filter(|&t| t > 0).unwrap_or(prompt_head.len() as u64 / 4);
        let uncached = (tokens as f64 * (1.0 - ratio(d) as f64)) as u64;

        // P: a dedicated prefill engine (a coupled one prefills only its
        // own requests), in D's cluster when one is, so KV moves locally.
        let prefill: Vec<_> = snap.iter().filter(|b| Self::role_of(b) == "prefill").collect();
        let near: Vec<_> = prefill.iter().copied().filter(|b| b.cluster == d.cluster).collect();
        let p = deepest(if near.is_empty() { &prefill } else { &near }, ratio);

        let kb = prompt_head.len() as f64 / 1024.0;
        let transfer_ms = self.transfer_per_kb * kb;
        let (winner, transfer, pair) = match p {
            Some(p) if uncached >= self.min_uncached && fits_ttft(p, transfer_ms) => {
                if self.pull_pays(p, d, transfer_ms) {
                    (d, transfer_ms, Some(format!("{}->{}", p.id, d.id)))
                } else {
                    // Pulling KV costs more than recomputing it: run where it lives.
                    (p, 0.0, None)
                }
            }
            _ => (d, 0.0, None),
        };
        let idx = snap.iter().position(|b| b.id == winner.id)?;
        let ratio = ratio(winner);
        self.store.record_chain(&hashes, &winner.id, idx);
        Some(Decision {
            backend_id: winner.id.clone(),
            affinity_hit: ratio > 0.0,
            match_ratio: ratio,
            transfer_ms: transfer,
            transfer_pair: pair,
        })
    }
}

/// A split's first token comes after P's prefill and the KV pull: skip it
/// when that misses the request's `x-slo-ttft-ms` (unmeasured P fits).
fn fits_ttft(p: &crate::state::BackendState, transfer_ms: f64) -> bool {
    let budget = REQUEST_FILTER.try_with(|f| f.slo_ttft_ms).unwrap_or(0.0);
    budget <= 0.0 || p.ttft.ms() + transfer_ms <= budget
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::registry::RequestFilter;
    use crate::state::Registry;
    use std::sync::Arc;

    fn pd_registry() -> Arc<Registry> {
        Arc::new(Registry::from_static(vec![
            ("pre".into(), "http://localhost:1".into(), "local".into(), "prefill".into()),
            ("dec".into(), "http://localhost:2".into(), "local".into(), "decode".into()),
        ]))
    }

    #[test]
    fn short_prompt_prefills_on_decode() {
        let r = pd_registry();
        let pd = PdAware::new(2.0, 1e9);
        let d = pd.select(&r, &"x".repeat(400), true, 100).expect("must pick");
        assert_eq!((d.backend_id.as_str(), d.transfer_pair), ("dec", None));
    }

    #[test]
    fn engine_token_count_decides_the_split() {
        let r = pd_registry();
        let pd = PdAware::new(2.0, 1e9);
        let filter = RequestFilter { prompt_tokens: 600, ..Default::default() };
        let d = REQUEST_FILTER.sync_scope(filter, || pd.select(&r, "short text", false, 100)).unwrap();
        assert_eq!(d.transfer_pair.as_deref(), Some("pre->dec"));
    }

    #[test]
    fn prefill_engine_is_picked_in_the_decode_cluster() {
        let r = Arc::new(Registry::from_static(vec![
            ("pre-east".into(), "http://localhost:1".into(), "east".into(), "prefill".into()),
            ("pre-west".into(), "http://localhost:2".into(), "west".into(), "prefill".into()),
            ("dec".into(), "http://localhost:3".into(), "west".into(), "decode".into()),
        ]));
        let d = PdAware::new(2.0, 1e9).select(&r, &"x".repeat(2048), true, 100).unwrap();
        assert_eq!(d.transfer_pair.as_deref(), Some("pre-west->dec"));
    }

    #[test]
    fn split_that_misses_the_ttft_target_prefills_on_decode() {
        let r = pd_registry();
        let pd = PdAware::new(2.0, 1e9);
        r.get_by_id("pre").unwrap().ttft.record(0.4, 1); // 400 ms first tokens on P
        let pick = |slo_ttft_ms| {
            let filter = RequestFilter { slo_ttft_ms, ..Default::default() };
            REQUEST_FILTER.sync_scope(filter, || pd.select(&r, &format!("{slo_ttft_ms} {}", "x".repeat(2048)), true, 100)).unwrap()
        };
        assert_eq!(pick(300.0).transfer_pair, None);
        assert_eq!(pick(300.0).backend_id, "dec");
        assert_eq!(pick(1000.0).transfer_pair.as_deref(), Some("pre->dec"));
    }

    #[test]
    fn stream_pays_transfer_to_decode_pool() {
        let r = pd_registry();
        let pd = PdAware::new(2.0, 1e9);
        // Streamed or not: the uncached prompt decides.
        let d = pd.select(&r, &"x".repeat(2048), false, 100).expect("must pick");
        assert_eq!(d.backend_id, "dec");
        assert!(d.transfer_ms > 0.0);
        assert_eq!(d.transfer_pair.as_deref(), Some("pre->dec"));
    }

    #[test]
    fn warm_decode_skips_prefill_and_transfer() {
        let r = pd_registry();
        let pd = PdAware::new(2.0, 1e9);
        let prompt = "decode-heavy group-01 ".repeat(100);
        // First stream: cold, pulls KV pre -> dec (chain recorded on dec).
        let d1 = pd.select(&r, &prompt, true, 100).unwrap();
        assert_eq!(d1.backend_id, "dec");
        assert!(d1.transfer_ms > 0.0);
        // Repeat: dec already holds the whole prefix -> no transfer.
        let d2 = pd.select(&r, &prompt, true, 100).unwrap();
        assert_eq!(d2.backend_id, "dec");
        assert_eq!(d2.transfer_ms, 0.0);
        assert!(d2.transfer_pair.is_none());
        assert!(d2.affinity_hit);
    }

    #[test]
    fn measured_slow_pulls_recompute_except_probes() {
        let r = pd_registry();
        let pd = PdAware::new(2.0, 1e9);
        let (pre, dec) = (r.get_by_id("pre").unwrap(), r.get_by_id("dec").unwrap());
        // The 2x A6000 run: 1.1 s prefill on P, 18 s pull on D.
        pre.prefill_time.record(1.1, 1);
        dec.nixl_xfer.record(18.0, 1);
        let pick = |tag: String| pd.select(&r, &format!("{tag} {}", "y".repeat(2048)), true, 100).unwrap().backend_id;
        let picks: Vec<_> = (0..PROBE_EVERY - 1).map(|i| pick(i.to_string())).collect();
        assert_eq!(picks.iter().filter(|b| *b == "dec").count(), 1, "one probe per window");
        // Idle interval (no new samples) keeps the verdict; a fast link flips it.
        pre.prefill_time.record(1.1, 1);
        dec.nixl_xfer.record(18.0, 1);
        assert_eq!(pick("idle".into()), "pre");
        pre.prefill_time.record(2.2, 2);
        dec.nixl_xfer.record(18.1, 2);
        assert_eq!(pick("fast".into()), "dec");
    }

    #[test]
    fn huge_transfer_recomputes_on_prefill() {
        let r = pd_registry();
        // 0.01ms recompute threshold: any real prompt exceeds it.
        let pd = PdAware::new(2.0, 0.01);
        let d = pd.select(&r, &"x".repeat(2048), true, 100).expect("must pick");
        assert_eq!(d.backend_id, "pre");
        assert_eq!(d.transfer_ms, 0.0);
    }
}
