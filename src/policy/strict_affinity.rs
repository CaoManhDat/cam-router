//! Strict affinity gate (llm-d `prefix-cache-affinity-filter` subset).
//!
//! Filter-then-pick instead of the blended argmax: keep only backends
//! whose match_ratio meets the threshold (default 0.8, llm-d's), pick
//! the deepest match among them (ties -> earliest). Rationale: when a
//! backend provably hosts the prefix, a slightly-lower load elsewhere
//! must not steal the request — the TTFT save dwarfs queueing noise,
//! and flapping ownership just re-misses everywhere.
//!
//! llm-d deltas (deliberate, documented):
//! - No exploration skip: deterministic (no sampling in the hot path).
//! - No TTFT load gate: breaking stickiness needs observed per-backend
//!   TTFT curves (the latency-observation gap — mock TTFT is a constant,
//!   so any gate tuned here would be fiction). Revisit on GPU traces.
//! - Fail-open on no-sticky (same as llm-d): cold prompts route by load
//!   (`least_index`), never 503, never pile on a fixed backend.
//!
//! Threshold rides `PolicyCfg::affinity_threshold` (file/env/profile
//! plumbing later; constant default matches llm-d today).

use super::{least_index, Decision, Policy};
use crate::{prefix_store::PrefixStore, state::Registry};

/// llm-d `AffinityThreshold` default: endpoints at/above 0.80 match-ratio
/// are "sticky" (own enough of the prefix to matter).
pub const DEFAULT_THRESHOLD: f32 = 0.8;

/// Gate backed by its own block index (same sharing rules as
/// `prefix_affinity`: `maybe_attach` on construction).
#[derive(Debug, Clone)]
pub struct StrictAffinity {
    store: PrefixStore,
    threshold: f32,
}

impl StrictAffinity {
    pub fn new() -> Self {
        Self::with_threshold(DEFAULT_THRESHOLD)
    }

    pub fn with_threshold(threshold: f32) -> Self {
        let s = Self { store: PrefixStore::default(), threshold: threshold.clamp(0.0, 1.0) };
        crate::prefix_sync::maybe_attach(&s.store);
        s
    }
}

impl Default for StrictAffinity {
    fn default() -> Self {
        Self::new()
    }
}

impl Policy for StrictAffinity {
    fn select(&self, registry: &Registry, prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        let snap = registry.selectable_snapshot_capped(cap);
        if snap.is_empty() {
            return None;
        }
        let hashes = PrefixStore::chain_hashes(prompt_head);
        if hashes.is_empty() {
            // Same fast path as prefix_affinity: no chain, no gate.
            let idx = least_index(registry, cap)?;
            let be = snap.get(idx)?;
            return Some(Decision {
                backend_id: be.id.clone(),
                affinity_hit: false,
                match_ratio: 0.0,
                transfer_ms: 0.0,
                transfer_pair: None,
            });
        }
        // Sticky set: ratio >= threshold. Empty -> fail open to everybody
        // (llm-d no-match rule: a cold prompt must still route somewhere).
        let ratios: Vec<(usize, f32)> = snap
            .iter()
            .enumerate()
            .map(|(i, b)| (i, self.store.match_for(&hashes, &b.id).1))
            .collect();
        let sticky: Vec<(usize, f32)> =
            ratios.iter().filter(|(_, r)| *r >= self.threshold).cloned().collect();
        let pool: Vec<(usize, f32)> =
            if sticky.is_empty() { ratios } else { sticky };
        // Argmax ratio, strict greater keeps the earliest on ties.
        // Fail-open pool (all zeros) -> least-loaded instead of piling
        // onto the earliest: cold traffic spreads by load, hot traffic
        // pins by gate.
        let all_zero = pool.iter().all(|(_, r)| *r <= 0.0);
        let idx = if all_zero {
            // Load fallback over the saturation-filtered snapshot.
            least_index(registry, cap)?
        } else {
            let mut best: Option<(usize, f32)> = None;
            for (i, r) in &pool {
                match best {
                    None => best = Some((*i, *r)),
                    Some((_, br)) if *r > br => best = Some((*i, *r)),
                    _ => {}
                }
            }
            best?.0
        };
        let be = snap.get(idx)?;
        let ratio = pool.iter().find(|(i, _)| *i == idx).map(|(_, r)| *r).unwrap_or(0.0);
        self.store.record_chain(&hashes, &be.id, idx);
        Some(Decision {
            backend_id: be.id.clone(),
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

    /// 600-char prompts: 3 blocks (256-char) under the char fallback,
    /// so a shared first block scores 1/3 — below the 0.8 gate.
    fn three_backends() -> Arc<Registry> {
        Arc::new(Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "local".into(), "coupled".into()),
        ]))
    }

    #[test]
    fn gate_holds_owner_under_moderate_load() {
        let r = three_backends();
        let p = StrictAffinity::new();
        // Seed ownership: first select records, second confirms stickiness.
        let prompt = "sticky-group-07 ".repeat(40);
        let d1 = p.select(&r, &prompt, false, 100).unwrap();
        assert_eq!(d1.backend_id, "a"); // cold: load fallback, earliest tie
        let d2 = p.select(&r, &prompt, false, 100).unwrap();
        assert_eq!(d2.backend_id, "a");
        assert!(d2.affinity_hit);
        // Moderate load (below cap): the gate still pins (a blended scorer
        // might route around). b/c stay idle and excluded.
        r.get_by_id("a").unwrap().inflight.store(50, std::sync::atomic::Ordering::SeqCst);
        let d3 = p.select(&r, &prompt, false, 100).unwrap();
        assert_eq!(d3.backend_id, "a");
        assert_eq!(d3.match_ratio, 1.0);
    }

    #[test]
    fn saturation_filter_overrides_gate() {
        let r = three_backends();
        let p = StrictAffinity::new();
        let prompt = "sticky-group-07 ".repeat(40);
        let _ = p.select(&r, &prompt, false, 100).unwrap();
        let _ = p.select(&r, &prompt, false, 100).unwrap();
        // Owner at cap: the utilization filter excludes it even though the
        // gate matches, and the fail-open load fallback picks the earliest
        // idle backend. A pick here would shed, so rerouting is strictly
        // better than pinning.
        r.get_by_id("a").unwrap().inflight.store(100, std::sync::atomic::Ordering::SeqCst);
        let d = p.select(&r, &prompt, false, 100).unwrap();
        assert_eq!(d.backend_id, "b");
        assert!(!d.affinity_hit);
    }

    #[test]
    fn partial_match_below_threshold_fails_open_to_load() {
        let r = three_backends();
        let p = StrictAffinity::new();
        // Owner for the full prompt exists after two selects...
        let full = "gate-group-03 ".repeat(40);
        p.select(&r, &full, false, 100);
        p.select(&r, &full, false, 100);
        // ...but a prompt sharing only block 0 of 3 scores 1/3 < 0.8:
        // gate opens, load fallback picks the earliest idle backend.
        // Owner `a` is saturated, so the winner must not be `a`.
        r.get_by_id("a").unwrap().inflight.store(100, std::sync::atomic::Ordering::SeqCst);
        let q = format!("{}{}", "gate-group-03 ".repeat(18), "different-tail ".repeat(30));
        let d = p.select(&r, &q, false, 100).unwrap();
        assert!(!d.affinity_hit);
        assert_ne!(d.backend_id, "a");
    }

    #[test]
    fn empty_registry_selects_nothing() {
        let r = Arc::new(Registry::from_static(vec![]));
        assert!(StrictAffinity::new().select(&r, "prompt", false, 100).is_none());
    }
}
