//! Token-load: send to whoever holds the fewest estimated prompt tokens.
//!
//! Why it beats least_inflight under size skew: count-based load sees one
//! 8KB prompt and one 100-char prompt as equal ("1 each"); token-load sees
//! ~2000 vs ~25 tokens and routes around the backend chewing the huge
//! prefill. Estimates are chars/4 at pick time (same estimator the mock
//! uses for its counters); the tokenizer-derived truth lives backend-side.
//! Cost: one atomic u64 load per backend per request — trivial.
//! Tie-break: earliest in snapshot order (deterministic, no flapping).

use super::Decision;
use super::Policy;
use crate::state::Registry;
use std::sync::atomic::Ordering as O;

/// No state of its own: load lives in `BackendState.inflight_tokens`.
pub struct TokenLoad;

impl Policy for TokenLoad {
    fn select(&self, registry: &Registry, _prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        let snap = registry.selectable_snapshot_capped(cap);
        let mut best: Option<(usize, u64)> = None;
        for (i, b) in snap.iter().enumerate() {
            let t = b.inflight_tokens.load(O::SeqCst);
            match best {
                None => best = Some((i, t)),
                Some((_, bt)) if t < bt => best = Some((i, t)),
                _ => {}
            }
        }
        let (idx, _) = best?;
        snap.get(idx).map(|b| Decision {
            backend_id: b.id.clone(),
            // Load-only policy: no affinity consult, always miss.
            affinity_hit: false,
            match_ratio: 0.0,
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
    fn picks_fewest_tokens_not_fewest_requests() {
        let r = three_backends();
        // Backend `a`: 1 huge request (2000 tokens). Backend `b`: 3 tiny
        // requests (25 tokens each). Count-based load prefers `a`; token
        // load must prefer `b`.
        let a = r.get_by_id("a").unwrap();
        a.inflight.store(1, O::SeqCst);
        a.inflight_tokens.store(2000, O::SeqCst);
        let b = r.get_by_id("b").unwrap();
        b.inflight.store(3, O::SeqCst);
        b.inflight_tokens.store(75, O::SeqCst);
        let c = r.get_by_id("c").unwrap();
        c.inflight.store(2, O::SeqCst);
        c.inflight_tokens.store(500, O::SeqCst);
        let d = TokenLoad.select(&r, "prompt", false, 100).unwrap();
        assert_eq!(d.backend_id, "b");
        assert!(!d.affinity_hit);
    }

    #[test]
    fn tie_breaks_to_earliest_snapshot_order() {
        let r = three_backends();
        let d = TokenLoad.select(&r, "prompt", false, 100).unwrap();
        assert_eq!(d.backend_id, "a");
    }

    #[test]
    fn empty_registry_selects_nothing() {
        let r = Arc::new(Registry::from_static(vec![]));
        assert!(TokenLoad.select(&r, "prompt", false, 100).is_none());
    }
}
