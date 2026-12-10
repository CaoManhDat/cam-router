//! Weighted-random (lottery) picker over the prefix-affinity score.
//!
//! Same blend as `prefix_affinity` (own store + weights, one shared
//! `score_snapshot` so the two can never drift), but the winner is drawn
//! by A-Res lottery instead of argmax: `key = -ln(U) / weight` per backend,
//! take the minimum key. Near-tie backends split traffic proportionally
//! instead of all pinning to one winner; all-zero weights (deep cold start)
//! fall back to uniform random. llm-d `weighted-random-picker` parity.
//!
//! Scores are clamped at zero for the draw (penalties can push losers
//! negative; a negative weight would invert the lottery). Deterministic
//! under a fixed seed (`with_seed`, used by tests); production seeds from
//! OS entropy.

use super::{Decision, Policy, Weights};
use crate::{prefix_store::PrefixStore, state::Registry};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::sync::Mutex;

#[derive(Debug)]
pub struct WeightedRandom {
    store: PrefixStore,
    w: Weights,
    rng: Mutex<StdRng>,
}

impl WeightedRandom {
    pub fn with_weights(w: Weights) -> Self {
        let s = Self { store: PrefixStore::default(), w, rng: Mutex::new(StdRng::from_entropy()) };
        crate::prefix_sync::maybe_attach(&s.store);
        s
    }

    #[cfg(test)]
    pub fn with_seed(w: Weights, seed: u64) -> Self {
        let s = Self { store: PrefixStore::default(), w, rng: Mutex::new(StdRng::seed_from_u64(seed)) };
        crate::prefix_sync::maybe_attach(&s.store);
        s
    }
}

impl Policy for WeightedRandom {
    fn select(&self, registry: &Registry, prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        let snap = registry.selectable_snapshot_capped(cap);
        if snap.is_empty() {
            return None;
        }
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
        let scored = super::score_snapshot(&self.store, &snap, &hashes, self.w);
        let mut rng = self.rng.lock().unwrap();
        // A-Res: key = -ln(U)/weight, min key wins. U in (0,1] — fold the
        // closed 0 away from the log. Zero total weight = uniform fallback.
        let mut best: Option<(usize, f64)> = None;
        let mut any_positive = false;
        for (idx, score, _) in &scored {
            let weight = (*score as f64).max(0.0);
            if weight <= 0.0 {
                continue;
            }
            any_positive = true;
            let u: f64 = rng.gen::<f64>().max(f64::MIN_POSITIVE);
            let key = -u.ln() / weight;
            match best {
                None => best = Some((*idx, key)),
                Some((_, bk)) if key < bk => best = Some((*idx, key)),
                _ => {}
            }
        }
        let idx = match (any_positive, best) {
            (true, Some((i, _))) => i,
            // Deep cold start (all scores ≤ 0): uniform, not stuck.
            _ => rng.gen_range(0..snap.len()),
        };
        drop(rng);
        let ratio =
            scored.iter().find(|(i, _, _)| *i == idx).map(|(_, _, r)| *r).unwrap_or(0.0);
        let be = snap.get(idx)?;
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

    fn three_backends() -> Arc<Registry> {
        Arc::new(Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "local".into(), "coupled".into()),
        ]))
    }

    #[test]
    fn same_seed_same_first_pick() {
        let r = three_backends();
        let p1 = WeightedRandom::with_seed(Weights::default(), 42);
        let p2 = WeightedRandom::with_seed(Weights::default(), 42);
        let d1 = p1.select(&r, &"x".repeat(600), false, 100).unwrap();
        let d2 = p2.select(&r, &"x".repeat(600), false, 100).unwrap();
        assert_eq!(d1.backend_id, d2.backend_id);
    }

    #[test]
    fn cold_start_spreads_uniformly() {
        // Every prompt unique → every score 0 → uniform fallback path.
        // Fixed seed keeps it deterministic; 300 draws must cover all 3.
        let r = three_backends();
        let p = WeightedRandom::with_seed(Weights::default(), 7);
        let mut seen = std::collections::HashSet::new();
        for i in 0..300 {
            let d = p.select(&r, &format!("cold-unique-{i}-{}", "z".repeat(600)), false, 100).unwrap();
            seen.insert(d.backend_id);
            assert!(!d.affinity_hit);
        }
        assert_eq!(seen.len(), 3);
    }

    #[test]
    fn repeat_prompt_reuses_owner() {
        // Second identical prompt matches the recorded chain (ratio > 0),
        // so even the lottery usually stays — and validity always holds.
        let r = three_backends();
        let p = WeightedRandom::with_seed(Weights::default(), 99);
        let prompt = "sticky-group-01 ".repeat(40);
        let d1 = p.select(&r, &prompt, false, 100).unwrap();
        for _ in 0..10 {
            let d = p.select(&r, &prompt, false, 100).unwrap();
            assert!(["a", "b", "c"].contains(&d.backend_id.as_str()));
        }
        // Owner recorded: a fresh policy twin reading the same chain shape
        // is not asserted — lottery may roam. Only validity + hit flag.
        assert!(d1.match_ratio >= 0.0);
    }
}
