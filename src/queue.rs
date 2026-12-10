//! Bounded per-backend slot check: admit when an inflight slot is free,
//! shed immediately when at cap.
//!
//! Waiting itself lives in the server's dispatch loop (parks on the
//! registry-wide broadcast, re-selects on wake — late binding). This
//! module is the fast-path primitive both the loop and the shed-fast
//! path share: one atomic read, no await, never blocks.
//!
//! No reservations: check-then-act stays benign (a few extra requests
//! may slip through under concurrency, never a correctness issue).

use crate::state::registry::{burst_window_ms, mono_ms};
use crate::state::BackendState;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// Outcome of one slot acquisition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Acquire {
    /// Caller may proceed (and must create the `Guard` itself — this only
    /// observed a free slot, it holds nothing).
    Admitted,
    /// Backend at/above cap: shed (or wait-and-retry at the caller's
    /// discretion — the server loop owns the deadline).
    Shed,
}

/// Fast slot check: `Admitted` iff `backend.inflight < cap`.
/// Never awaits, never panics; `cap = 0` always sheds. An admission is the
/// single point every normal dispatch passes through, so the burst guard's
/// window is bumped here (the snapshot reads it to reroute a fresh herd).
pub fn acquire_slot(backend: &Arc<BackendState>, cap: usize) -> Acquire {
    if backend.inflight.load(Ordering::SeqCst) < cap {
        backend.note_dispatch(mono_ms(), burst_window_ms());
        Acquire::Admitted
    } else {
        Acquire::Shed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Registry;

    fn one_backend() -> Arc<BackendState> {
        let r = Registry::from_static(vec![(
            "a".into(),
            "http://localhost:1".into(),
            "local".into(),
            "coupled".into(),
        )]);
        r.get_by_id("a").unwrap()
    }

    #[test]
    fn free_slot_admits() {
        let b = one_backend();
        assert_eq!(acquire_slot(&b, 4), Acquire::Admitted);
    }

    #[test]
    fn full_cap_sheds() {
        let b = one_backend();
        b.inflight.store(4, Ordering::SeqCst);
        assert_eq!(acquire_slot(&b, 4), Acquire::Shed);
        b.inflight.store(0, Ordering::SeqCst);
    }

    #[test]
    fn zero_cap_always_sheds() {
        let b = one_backend();
        assert_eq!(acquire_slot(&b, 0), Acquire::Shed);
    }
}
