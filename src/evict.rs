//! Eviction (llm-d flow-control `eviction`): when a normal request finds its
//! backend's slots full, cancel the lowest-priority sheddable request holding
//! one there, newest first (least KV invested), so the slot goes to the
//! request that matters. A router slot lasts until response headers, so
//! victims are requests still in prefill.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Debug, Default)]
pub struct Evictions {
    next_id: AtomicU64,
    running: Mutex<Vec<Entry>>,
}

#[derive(Debug)]
struct Entry {
    id: u64,
    backend_id: String,
    priority: i32,
    cancel: Arc<Notify>,
}

/// A running sheddable request; leaves the table on drop.
pub struct Evictable {
    id: u64,
    table: Arc<Evictions>,
    pub cancel: Arc<Notify>,
}

impl Evictions {
    pub fn register(self: &Arc<Self>, backend_id: &str, priority: i32) -> Evictable {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let cancel = Arc::new(Notify::new());
        self.running.lock().unwrap().push(Entry {
            id,
            backend_id: backend_id.to_string(),
            priority,
            cancel: cancel.clone(),
        });
        Evictable { id, table: self.clone(), cancel }
    }

    /// Cancel one victim on `backend_id`; false when there is none.
    pub fn evict_one(&self, backend_id: &str) -> bool {
        let mut running = self.running.lock().unwrap();
        let victim = running
            .iter()
            .enumerate()
            .filter(|(_, e)| e.backend_id == backend_id)
            .min_by_key(|(_, e)| (e.priority, std::cmp::Reverse(e.id)))
            .map(|(i, _)| i);
        let Some(i) = victim else { return false };
        // notify_one keeps a permit, so a victim not yet awaiting still sees it.
        running.swap_remove(i).cancel.notify_one();
        true
    }
}

impl Drop for Evictable {
    fn drop(&mut self) {
        self.table.running.lock().unwrap().retain(|e| e.id != self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn evicts_lowest_priority_then_newest_on_that_backend() {
        let t = Arc::new(Evictions::default());
        let old = t.register("a", -1);
        let low = t.register("a", -5);
        let newer = t.register("a", -5);
        let _other = t.register("b", -9);
        assert!(t.evict_one("a"));
        newer.cancel.notified().await; // newest of the lowest band goes first
        assert!(t.evict_one("a"));
        low.cancel.notified().await;
        drop(old);
        assert!(!t.evict_one("a"), "dropped requests leave the table");
    }
}
