//! Round-robin: rotate evenly, ignore load and prefix.
//!
//! Role: the honest baseline. Every smarter policy (least_inflight,
//! prefix_affinity) must beat this on the same bench workload, otherwise
//! the added complexity is not justified. Keep this policy forever.

use super::{Decision, Policy};
use crate::state::Registry;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Stateless rotation counter. Wraps on overflow via `fetch_add` + modulo,
/// so uptime is unbounded and no reset logic is needed.
pub struct RoundRobin {
    /// Monotonic pick counter; `idx = counter % n`.
    counter: AtomicUsize,
}

impl RoundRobin {
    pub fn new() -> Self {
        Self {
            counter: AtomicUsize::new(0),
        }
    }
}

impl Default for RoundRobin {
    fn default() -> Self {
        Self::new()
    }
}

impl Policy for RoundRobin {
    fn select(&self, registry: &Registry, _prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        // Selectable snapshot: ejected backends are already filtered (the
        // Filter stage), saturated ones too (utilization caps — a pick here
        // would shed immediately), with panic-mode fail-open when all are out.
        let snap = registry.selectable_snapshot_capped(cap);
        if snap.is_empty() {
            return None;
        }
        // Relaxed is enough: slight reorder under concurrency only shifts
        // which backend gets *this* request, never correctness.
        let idx = self.counter.fetch_add(1, Ordering::Relaxed) % snap.len();
        snap.get(idx).map(|b| Decision {
            backend_id: b.id.clone(),
            // RR never consults affinity: always a routing miss by definition.
            affinity_hit: false,
            match_ratio: 0.0,
            transfer_ms: 0.0,
            transfer_pair: None,
        })
    }
}
