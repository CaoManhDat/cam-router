//! Prefix-affinity, block-level (llm-d approximate analogue).
//!
//! Pick logic per request (Filter-Score-Pick subset):
//!   1. Hash the prompt head into a block chain (256-char blocks, rolling).
//!   2. Score every live backend:
//!      `score = W_PREFIX * match_ratio - W_LOAD * (inflight / cap)` where match_ratio is the deepest
//!      owned-prefix depth / total depth, cap = max(8, 2*mean_inflight+1).
//!   3. Pick max score (ties -> earliest snapshot order). Record the full
//!      chain to the winner (speculative indexing: assume it will host it).
//!
//! Why blending beats pin-or-shed: pin/shed is binary — a hot prefix
//! slightly over cap flips ownership and the next wave misses again (the -2
//! flap in early benches). Blending degrades smoothly: a 0.9-ratio backend
//! keeps winning until genuinely saturated, and a 0.25 partial still beats
//! an idle zero when the cluster is quiet.
//!
//! Weights live in `Weights` (`cam-router.yaml`, defaults
//! prefix=1.0/load=0.5/kv=0.5/tier=0.2). Prefix dominates at equal load
//! (correct: a 150ms->30ms TTFT save dwarfs queueing noise); load dominates
//! only when the owner is several times busier than the alternative. Tune
//! with bench.
//!
//! Telemetry inputs: `load` is `effective_load` (local inflight + scraped
//! backend queue), a KV-pressure penalty pushes traffic off backends
//! approaching memory saturation, and a tier bonus prefers HBM-resident
//! hits — all fresh-scrape only, fail open otherwise.

use super::{Decision, Policy, Weights};
use crate::{prefix_store::PrefixStore, state::Registry};
use dashmap::DashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering as AO},
    Arc,
};

/// Affinity router backed by a shared block index (survives policy switches,
/// inspectable for bench proof). Clone shares the store.
#[derive(Debug, Clone)]
pub struct PrefixAffinity {
    /// Block chain hash -> owning backend. Shared across threads/handlers.
    store: PrefixStore,
    /// Scorer weights (from config).
    w: Weights,
    /// No-hit LRU state (llm-d `no-hit-lru-scorer` subset): decision sequence
    /// and last-decision seq per backend. Missing = never picked (sorts first).
    /// A monotonic counter (not wall-clock) so rapid cold bursts still order.
    lru: Arc<LruState>,
}

#[derive(Debug)]
struct LruState {
    seq: AtomicU64,
    last: DashMap<String, u64>,
    /// Serializes read-then-record so simultaneous cold arrivals spread.
    pick: std::sync::Mutex<()>,
}

impl Default for LruState {
    fn default() -> Self {
        // Sequence starts at 1 so "never picked" (missing → 0) sorts
        // strictly before any real pick. First cold burst then spreads
        // a,b,c,a,b,c... instead of piling two on the earliest.
        Self { seq: AtomicU64::new(1), last: DashMap::new(), pick: Default::default() }
    }
}

impl PrefixAffinity {
    pub fn new() -> Self {
        Self::with_weights(Weights::default())
    }

    pub fn with_weights(w: Weights) -> Self {
        let s = Self { store: PrefixStore::default(), w, lru: Arc::new(LruState::default()) };
        // Route-to-any: share the prefix view when REDIS_URL is set, else
        // pure local (no-op in tests and single-replica runs).
        crate::prefix_sync::maybe_attach(&s.store);
        s
    }

    /// Record a decision: stamp the winner's LRU slot and speculatively
    /// index the chain (assume the winner will host it).
    fn commit(&self, hashes: &[String], winner_id: &str, winner_idx: usize) {
        let seq = self.lru.seq.fetch_add(1, AO::SeqCst);
        self.lru.last.insert(winner_id.to_string(), seq);
        self.store.record_chain(hashes, winner_id, winner_idx);
    }
}

impl Default for PrefixAffinity {
    fn default() -> Self {
        Self::new()
    }
}

impl Policy for PrefixAffinity {
    fn select(&self, registry: &Registry, prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        // Selectable snapshot: ejected backends are filtered before scoring
        // (a dead owner's stale prefix entries never win), saturated ones
        // too (a pick here would shed immediately) — panic-mode fail-open
        // when everything is out.
        let snap = registry.selectable_snapshot_capped(cap);
        if snap.is_empty() {
            return None;
        }
        // Single-block fast path: empty/short prompt has no chain to score.
        // Fall back to least-loaded so we never 503 on trivial input.
        let hashes = PrefixStore::chain_hashes(prompt_head);
        if hashes.is_empty() {
            let idx = super::least_index(registry, cap)?;
            let be = snap.get(idx)?;
            return Some(Decision {
                backend_id: be.id.clone(),
                affinity_hit: false,
                match_ratio: 0.0,
            transfer_ms: 0.0,
            transfer_pair: None,
            });
        }
        // One shared blend (see `score_snapshot`): prefix benefit minus
        // load and KV penalties, tier bonus. Fresh-scrape only, fail open.
        let scored = super::score_snapshot(&self.store, &snap, &hashes, self.w);
        let max_ratio = scored.iter().map(|(_, _, r)| *r).fold(0.0f32, f32::max);

        // No-hit LRU (llm-d `no-hit-lru-scorer` subset): nobody owns any
        // prefix of this prompt, so affinity has no opinion. Spread the
        // cold load least-recently-used (never-picked first) instead of
        // piling every tie onto the earliest backend (argmax would).
        // Any ratio > 0 takes the normal argmax path below.
        if max_ratio <= 0.0 {
            let _picking = self.lru.pick.lock().unwrap();
            let mut lru_pick: Option<(usize, u64)> = None; // (idx, last_seq)
            for (idx, be) in snap.iter().enumerate() {
                // Missing = never picked = 0, sorts before any real pick
                // (sequence starts at 1).
                let last = self.lru.last.get(&be.id).map(|v| *v).unwrap_or(0);
                match lru_pick {
                    None => lru_pick = Some((idx, last)),
                    Some((_, bl)) if last < bl => lru_pick = Some((idx, last)),
                    _ => {}
                }
            }
            let (idx, _) = lru_pick?;
            let be = snap.get(idx)?;
            self.commit(&hashes, &be.id, idx);
            return Some(Decision {
                backend_id: be.id.clone(),
                affinity_hit: false,
                match_ratio: 0.0,
                transfer_ms: 0.0,
                transfer_pair: None,
            });
        }

        // Argmax, strict greater keeps the earliest on ties (deterministic,
        // avoids flapping between equal backends every request).
        let mut best: Option<(usize, f32)> = None; // (idx, score)
        for (idx, score, _) in &scored {
            match best {
                None => best = Some((*idx, *score)),
                Some((_, bs)) if *score > bs => best = Some((*idx, *score)),
                _ => {}
            }
        }
        let (idx, _) = best?;
        let ratio = scored.iter().find(|(i, _, _)| *i == idx).map(|(_, _, r)| *r)?;
        let be = snap.get(idx)?;
        // Speculative record: assume the winner will host this whole chain.
        // Next identical/overlapping prompt then matches (possibly partial).
        self.commit(&hashes, &be.id, idx);
        Some(Decision {
            backend_id: be.id.clone(),
            // Partial counts: a 0.25 match still routes by prefix signal.
            affinity_hit: ratio > 0.0,
            match_ratio: ratio,
            transfer_ms: 0.0,
            transfer_pair: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Registry;
    use std::sync::Arc;

    fn three_backends() -> Arc<Registry> {
        Arc::new(Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "local".into(), "coupled".into()),
        ]))
    }

    #[test]
    fn cold_burst_spreads_lru() {
        // All-unique prompts: every ratio is 0, so the LRU rule spreads
        // a,b,c,a,b,c instead of piling ties onto the earliest.
        let r = three_backends();
        let p = PrefixAffinity::new();
        let ids: Vec<String> = (0..6)
            .map(|i| {
                p.select(&r, &format!("cold-{i} {}", "q".repeat(600)), false, 100)
                    .unwrap()
                    .backend_id
            })
            .collect();
        assert_eq!(ids, vec!["a", "b", "c", "a", "b", "c"]);
    }

    #[test]
    fn repeat_prompt_sticks_to_owner() {
        // Second identical prompt has ratio > 0 → argmax path, same owner.
        let r = three_backends();
        let p = PrefixAffinity::new();
        let prompt = "sticky-group-07 ".repeat(40);
        let d1 = p.select(&r, &prompt, false, 100).unwrap();
        let d2 = p.select(&r, &prompt, false, 100).unwrap();
        assert_eq!(d1.backend_id, d2.backend_id);
        assert!(d2.affinity_hit);
        assert!(d2.match_ratio > 0.0);
    }
}
