//! White-box KV feedback: confirm/expire for the speculative index.
//!
//! llm-d gets this over ZMQ (`BlockStored/BlockRemoved/AllBlocksCleared`).
//! Transport here is deliberately thin: the router accepts the same logical
//! events over `POST /kv-events` (JSON). A ZMQ gateway or the mock posts
//! them; the apply path is identical either way, so the ZMQ wire can land
//! later without touching policy code.
//!
//! Event shape (vLLM concepts, router keys):
//! - `stored`: backend now hosts these chain hashes (confirm them).
//! - `removed`: backend evicted these hashes (drop them).
//! - `expired`: backend went away (drop everything it owned).
//! - `cleared`: backend wiped its cache (drop everything it owned).
//!
//! All ops are fail-open: unknown backend ids and missing hashes are no-ops.
//! Events apply to the process-registered store (see `prefix_sync`), so
//! policy switches keep working — the new store re-registers on the bus.

use crate::prefix_store::PrefixStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum KvEvent {
    Stored {
        backend_id: String,
        hashes: Vec<String>,
        index: usize,
        /// Flat token IDs the backend hashed (vLLM `BlockStored.token_ids`).
        /// Empty on the mock/legacy path (hashes confirmed as-is).
        #[serde(default)]
        token_ids: Vec<u32>,
        /// Tokens per hashed block (vLLM KV block size). 0 = absent.
        #[serde(default)]
        block_size: usize,
        /// Backend hash of the block these continue (vLLM
        /// `BlockStored.parent_block_hash`); `None` = chain starts at root.
        #[serde(default)]
        parent: Option<String>,
        /// LoRA adapter the blocks belong to (vLLM `BlockStored.lora_name`).
        #[serde(default)]
        lora: Option<String>,
        /// `cache_salt` of the chain root (vLLM first-block `extra_keys`).
        #[serde(default)]
        salt: Option<String>,
    },
    Removed { backend_id: String, hashes: Vec<String> },
    Expired { backend_id: String },
    Cleared { backend_id: String },
}

/// Apply one event to `store`. Returns number of entries touched.
pub fn apply_event(store: &PrefixStore, ev: &KvEvent) -> usize {
    match ev {
        KvEvent::Stored { backend_id, hashes, index, token_ids, block_size, parent, lora, salt }
            if !token_ids.is_empty() && *block_size > 0 =>
        {
            let root = crate::chain::scope_root(lora.as_deref(), salt.as_deref());
            store.confirm_foreign(hashes, parent.as_deref(), &root, token_ids, *block_size, backend_id, *index)
        }
        KvEvent::Stored { backend_id, hashes, index, .. } => {
            store.confirm_chain(hashes, backend_id, *index)
        }
        KvEvent::Removed { backend_id, hashes } => store.remove_foreign(hashes, backend_id),
        KvEvent::Expired { backend_id } | KvEvent::Cleared { backend_id } => {
            store.expire_backend(backend_id)
        }
    }
}

/// Apply to the process-registered store (the one policies share via the
/// sync bus). No-op when no policy has registered yet (e.g. round_robin).
/// Events received per (backend, type), for `cam_router_kv_events_total`.
/// Counted on arrival whether or not they touched the store, so a dead
/// hash mapping shows up as events arriving with no prefix-hit change.
static RECEIVED: std::sync::Mutex<Option<std::collections::HashMap<(String, &'static str), u64>>> =
    std::sync::Mutex::new(None);

fn count(ev: &KvEvent) {
    let (id, kind) = match ev {
        KvEvent::Stored { backend_id, .. } => (backend_id, "stored"),
        KvEvent::Removed { backend_id, .. } => (backend_id, "removed"),
        KvEvent::Expired { backend_id } => (backend_id, "expired"),
        KvEvent::Cleared { backend_id } => (backend_id, "cleared"),
    };
    if let Ok(mut g) = RECEIVED.lock() {
        *g.get_or_insert_with(Default::default).entry((id.clone(), kind)).or_insert(0) += 1;
    }
}

/// Departed backends: stop re-publishing their counts on every scrape.
pub fn forget_received(gone: &[&str]) {
    if let Ok(mut g) = RECEIVED.lock() {
        if let Some(m) = g.as_mut() {
            m.retain(|(b, _), _| !gone.contains(&b.as_str()));
        }
    }
}

/// Snapshot of received-event counts: `(backend, type, count)`.
pub fn received_counts() -> Vec<(String, &'static str, u64)> {
    RECEIVED
        .lock()
        .ok()
        .and_then(|g| g.as_ref().map(|m| m.iter().map(|((b, k), n)| (b.clone(), *k, *n)).collect()))
        .unwrap_or_default()
}

pub fn apply_to_registered(ev: &KvEvent) -> usize {
    count(ev);
    match crate::prefix_sync::registered_store() {
        Some(s) => apply_event(&s, ev),
        None => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn three_block() -> Vec<String> {
        PrefixStore::chain_hashes(&"x".repeat(600))
    }

    #[test]
    fn stored_confirms_speculative() {
        let s = PrefixStore::default();
        let h = three_block();
        s.record_chain(&h, "be-1", 0);
        assert_eq!(s.confirmed_count(), 0);
        let n = apply_event(&s, &KvEvent::Stored {
            backend_id: "be-1".into(),
            hashes: h.clone(),
            index: 0,
            token_ids: vec![],
            block_size: 0,
            parent: None,
            lora: None,
            salt: None,
        });
        assert_eq!(n, 3);
        assert_eq!(s.confirmed_count(), 3);
    }

    #[test]
    fn removed_drops_hashes() {
        let s = PrefixStore::default();
        let h = three_block();
        s.record_chain(&h, "be-1", 0);
        let n = apply_event(&s, &KvEvent::Removed {
            backend_id: "be-1".into(),
            hashes: vec![h[0].clone()],
        });
        assert_eq!(n, 1);
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn foreign_hashes_learn_aliases_and_confirm() {
        // Real vectors from vLLM 0.32.0's own hasher (Ryzen CPU venv,
        // sha256 default, block size 16): ids [0..16) with no parent
        // -> H0, ids [16..32) parented on H0 -> H1.
        let h0 = "fe8fa5dda3210d0ca2031e37cbe3b001186773cd1c710beb2d45fcb51d434798";
        let h1 = "8be7aaa33831156d316f1f463ae57e643deb63f42e633e2d631df88815cc4629";
        let s = PrefixStore::default();
        let ids: Vec<u32> = (0..32).collect();
        let n = apply_event(&s, &KvEvent::Stored {
            backend_id: "be-1".into(),
            hashes: vec![h0.into(), h1.into()],
            index: 0,
            token_ids: ids,
            block_size: 16,
            parent: None,
            lora: None,
            salt: None,
        });
        assert_eq!(n, 2);
        assert_eq!(s.confirmed_count(), 2);
        assert_eq!(s.alias_count(), 2);
        // Routing side hashes the same IDs its own way and matches.
        let b0: Vec<u32> = (0..16).collect();
        let b1: Vec<u32> = (16..32).collect();
        let ours = crate::chain::chain_hashes_tokens(&[b0, b1]);
        assert_eq!(s.match_for(&ours, "be-1"), (2, 1.0));
        // Removal of a backend hash drops the aliased router entry.
        let n = apply_event(&s, &KvEvent::Removed {
            backend_id: "be-1".into(),
            hashes: vec![h1.into()],
        });
        assert_eq!(n, 1);
        assert_eq!(s.match_for(&ours, "be-1"), (1, 0.5));
    }

    #[test]
    fn departed_backend_counts_are_forgotten() {
        count(&KvEvent::Expired { backend_id: "gone-pod".into() });
        let has = || received_counts().iter().any(|(b, _, _)| b == "gone-pod");
        assert!(has());
        forget_received(&["gone-pod"]);
        assert!(!has());
    }

    #[test]
    fn removal_drops_only_the_reporting_engine() {
        let s = PrefixStore::default();
        let ids: Vec<u32> = (0..16).collect();
        let stored = |be: &str| KvEvent::Stored {
            backend_id: be.into(),
            hashes: vec!["h0".into()],
            index: 0,
            token_ids: ids.clone(),
            block_size: 16,
            parent: None,
            lora: None,
            salt: None,
        };
        let removed = |be: &str| KvEvent::Removed { backend_id: be.into(), hashes: vec!["h0".into()] };
        apply_event(&s, &stored("be-1"));
        apply_event(&s, &stored("be-2"));
        let ours = crate::chain::chain_hashes_tokens(&[ids.clone()]);
        assert_eq!(apply_event(&s, &removed("be-1")), 0);
        assert_eq!(s.match_for(&ours, "be-1").1, 0.0);
        assert_eq!(s.match_for(&ours, "be-2").1, 1.0);
        assert_eq!(apply_event(&s, &removed("be-2")), 1);
        assert_eq!(s.len(), 0);
    }

    #[test]
    fn continuation_event_chains_on_its_parent() {
        // vLLM stores a prompt's blocks over several events; later ones
        // carry only the new blocks plus the parent's backend hash.
        let s = PrefixStore::default();
        let stored = |hashes: Vec<String>, parent: Option<&str>, ids: std::ops::Range<u32>| KvEvent::Stored {
            backend_id: "be-1".into(),
            hashes,
            index: 0,
            token_ids: ids.collect(),
            block_size: 16,
            parent: parent.map(Into::into),
            lora: None,
            salt: None,
        };
        assert_eq!(apply_event(&s, &stored(vec!["t0".into()], None, 0..16)), 1);
        assert_eq!(apply_event(&s, &stored(vec!["t1".into()], Some("t0"), 16..32)), 1);
        assert_eq!(apply_event(&s, &stored(vec!["t9".into()], Some("unknown"), 32..48)), 0);
        let b: Vec<Vec<u32>> = vec![(0..16).collect(), (16..32).collect()];
        assert_eq!(s.match_for(&crate::chain::chain_hashes_tokens(&b), "be-1"), (2, 1.0));
    }

    #[test]
    fn scoped_blocks_match_only_requests_with_the_same_adapter_and_salt() {
        let ids: Vec<u32> = (0..32).collect();
        let routed = |stored: (Option<&str>, Option<&str>), asked: (Option<&str>, Option<&str>)| {
            let s = PrefixStore::default();
            apply_event(&s, &KvEvent::Stored {
                backend_id: "be-1".into(),
                hashes: vec!["h0".into(), "h1".into()],
                index: 0,
                token_ids: ids.clone(),
                block_size: 16,
                parent: None,
                lora: stored.0.map(Into::into),
                salt: stored.1.map(Into::into),
            });
            let filter = crate::state::registry::RequestFilter {
                tokens: Some(std::sync::Arc::new(ids.clone())),
                lora: asked.0.map(Into::into),
                salt: asked.1.map(Into::into),
                ..Default::default()
            };
            crate::state::registry::REQUEST_FILTER.sync_scope(filter, || s.match_for(&PrefixStore::chain_hashes(""), "be-1").1)
        };
        assert_eq!(routed((Some("sql"), None), (Some("sql"), None)), 1.0);
        assert_eq!(routed((Some("sql"), None), (None, None)), 0.0); // base-model request, same tokens
        assert_eq!(routed((Some("sql"), None), (Some("other"), None)), 0.0);
        assert_eq!(routed((None, Some("t1")), (None, Some("t1"))), 1.0);
        assert_eq!(routed((None, Some("t1")), (None, Some("t2"))), 0.0); // another tenant
        assert_eq!(routed((None, Some("t1")), (None, None)), 0.0);
        assert_eq!(routed((None, None), (None, Some("t1"))), 0.0);
        assert_eq!(routed((Some("sql"), Some("t1")), (Some("sql"), Some("t1"))), 1.0);
    }

    #[test]
    fn expired_drops_owner_only() {
        let s = PrefixStore::default();
        let h = three_block();
        s.record_chain(&h, "be-1", 0);
        s.record_chain(&PrefixStore::chain_hashes(&"y".repeat(600)), "be-2", 1);
        let n = apply_event(&s, &KvEvent::Expired { backend_id: "be-1".into() });
        assert_eq!(n, 3);
        assert!(s.match_for(&h, "be-1") == (0, 0.0));
    }

    #[test]
    fn unknown_ids_are_noop() {
        let s = PrefixStore::default();
        let n = apply_event(&s, &KvEvent::Expired { backend_id: "ghost".into() });
        assert_eq!(n, 0);
    }
}
