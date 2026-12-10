//! Least-inflight: send to whoever is least busy *right now*.
//!
//! Why it beats round-robin under skew: RR deals evenly even when one
//! backend is stuck on a long decode; least_inflight routes around the
//! busy one using the live `inflight` gauge (incremented by `Guard`).
//! Cost: one atomic load per backend per request — trivial at N<=dozens.

use super::{least_index, Decision, Policy};
use crate::state::Registry;

/// No state of its own: load lives in `BackendState.inflight`, so multiple
/// router replicas/threads share nothing and can't disagree.
pub struct LeastInflight;

impl Policy for LeastInflight {
    fn select(&self, registry: &Registry, _prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        // `least_index` scans the saturation-filtered snapshot; resolve the same view
        // (an ejected backend must not win between index and lookup).
        let idx = least_index(registry, cap)?;
        registry.selectable_snapshot_capped(cap).get(idx).map(|b| Decision {
            backend_id: b.id.clone(),
            // Load-only policy: no affinity consult, always miss.
            affinity_hit: false,
            match_ratio: 0.0,
            transfer_ms: 0.0,
            transfer_pair: None,
        })
    }
}
