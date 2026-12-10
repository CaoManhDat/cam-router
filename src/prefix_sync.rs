//! Cross-replica prefix sync (route-to-any).
//!
//! Each router replica scores from its own in-memory [`PrefixStore`]. Without
//! sharing, an upstream spraying across N replicas costs N cold misses per
//! prefix (affinity dilutes to 1/N). With sharing, any replica sees the same
//! world, so routing to any replica stays correct.
//!
//! Protocol (Redis, best-effort, fail-open):
//! - [`PrefixStore::record_chain`] publishes the chain batch to channel
//!   `camrouter:prefsync` AND SETEXes each `camrouter:pref:<hash>` (TTL = store
//!   TTL). Publish is a lock-free channel send — never blocks the hot path,
//!   never fails the request.
//! - A background subscriber applies remote deltas to the registered store
//!   with the same overwrite semantics as a local record.
//! - Boot seed: SCAN + MGET warms a fresh replica so it starts warm instead
//!   of paying one cold miss per prefix before converging.
//! - `REDIS_URL` unset/empty = local-only (previous behavior, zero change).
//!   Any Redis error = warn + local-only. Deltas dropped on failure are
//!   re-published on the next record of the same prefix (self-healing).
//! - Single-policy-fleet assumption: all replicas run the same policy from
//!   the shared CR, so one channel is one sync domain.
//! - Telemetry needs no sync: every replica scrapes the same backends, so
//!   views converge independently.
//! - Task lifetime: one publisher + one subscriber per process (global bus).
//!   CR policy-switches re-register the new store on the same bus, and the
//!   seed re-warms it — the old "affinity memory resets on switch" caveat
//!   now heals within one seed pass.
//!
//! Must be called within a Tokio runtime when `REDIS_URL` is set (policy
//! constructors run inside the router's async main); no-op otherwise, so
//! sync unit tests stay runtime-free.

use crate::prefix_store::PrefixStore;
use serde::{Deserialize, Serialize};
use std::sync::{OnceLock, RwLock};
use std::time::Duration;
use tokio::sync::mpsc;

const CHANNEL: &str = "camrouter:prefsync";
const KEY_PREFIX: &str = "camrouter:pref:";
const SEED_SCAN_COUNT: usize = 500;
const SEED_MGET_CHUNK: usize = 200;
/// Upper bound on boot-seed applies (mirrors store capacity; Redis EX bounds
/// steady-state size, this just caps a pathological first boot).
const SEED_MAX_APPLIES: usize = 10_000;

pub(crate) fn redis_url() -> Option<String> {
    std::env::var("REDIS_URL").ok().filter(|s| !s.is_empty())
}

/// One chain entry crossing the wire. `ms` is informational (receivers stamp
/// local now for TTL); `i` rides along for debuggability, not decisions.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Delta {
    pub h: String,
    pub b: String,
    pub i: usize,
    pub d: usize,
    pub ms: u64,
}

struct Bus {
    tx: mpsc::UnboundedSender<Vec<Delta>>,
    store: RwLock<Option<PrefixStore>>,
}

static BUS: OnceLock<Bus> = OnceLock::new();

/// Idempotent per-process attach: always registers `store` as the live
/// event target (so `POST /kv-events` works $0 without Redis); when
/// `REDIS_URL` is set, also builds the pub/sub bus and boot-seeds.
pub fn maybe_attach(store: &PrefixStore) {
    // Tests construct policies in sync #[test] fns without a runtime:
    // register locally but never spawn tasks there.
    if tokio::runtime::Handle::try_current().is_err() {
        // Still register for unit-test event paths via a process-local
        // fallback (see registered_store); BUS init needs a runtime.
        return;
    }
    // Pulling every engine's events, each router already sees the engines'
    // own record; sharing routers' guesses on top buys nothing.
    let url = redis_url().filter(|_| crate::zmq_gateway::pull_port().is_none());
    let bus = BUS.get_or_init(|| {
        let (tx, rx) = mpsc::unbounded_channel();
        let bus = Bus { tx, store: RwLock::new(None) };
        if let Some(url) = url.clone() {
            tokio::spawn(run_publisher(url.clone(), rx));
            tokio::spawn(run_subscriber(url));
        } else if crate::peers::mesh() && crate::zmq_gateway::pull_port().is_none() {
            crate::peers::forward(rx, "/internal/prefix");
        } else {
            // No Redis: drop the channel receiver (publish becomes no-op).
            drop(rx);
        }
        bus
    });
    *bus.store.write().unwrap() = Some(store.clone());
    if let Some(url) = url {
        let (seed_store, seed_url) = (store.clone(), url.clone());
        tokio::spawn(async move { seed_from_redis(&seed_url, &seed_store).await });
    }
}

/// Hot-path hook called by [`PrefixStore::record_chain`]. One [`OnceLock`]
/// lookup; no-op when Redis is off. Never blocks, never fails the request.
pub fn try_publish(batch: Vec<Delta>) {
    if batch.is_empty() {
        return;
    }
    if let Some(bus) = BUS.get() {
        // Receiver is process-lifetime; Err only if the publisher died, in
        // which case the subscriber reconnect loop rebuilds the bus side.
        let _ = bus.tx.send(batch);
    }
}

/// The store the live policy registered via [`maybe_attach`].
/// `kv_events` applies backend confirm/expire here so events reach
/// whichever policy is currently live, including across CR switches.
pub fn registered_store() -> Option<PrefixStore> {
    BUS.get().and_then(|b| b.store.read().unwrap().clone())
}

async fn connect_manager(url: &str) -> Result<redis::aio::ConnectionManager, String> {
    let client = redis::Client::open(url.to_string()).map_err(|e| format!("open: {e}"))?;
    client
        .get_connection_manager()
        .await
        .map_err(|e| format!("connect: {e}"))
}

async fn run_publisher(url: String, mut rx: mpsc::UnboundedReceiver<Vec<Delta>>) {
    loop {
        match connect_manager(&url).await {
            Ok(mgr) => {
                // None = every store dropped (process teardown); exit.
                if drive_publisher(mgr, &mut rx).await.is_none() {
                    return;
                }
            }
            Err(e) => tracing::warn!(error = %e, "prefix-sync publisher connect failed, retrying"),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn drive_publisher(
    mut mgr: redis::aio::ConnectionManager,
    rx: &mut mpsc::UnboundedReceiver<Vec<Delta>>,
) -> Option<()> {
    let ttl = crate::prefix_store::store_ttl_secs();
    loop {
        let batch = rx.recv().await?;
        let mut pipe = redis::pipe();
        for d in &batch {
            let key = format!("{KEY_PREFIX}{}", d.h);
            let val = serde_json::to_string(d).unwrap_or_default();
            pipe.set_ex(key, val, ttl).ignore();
        }
        let body = serde_json::to_string(&batch).unwrap_or_default();
        pipe.publish(CHANNEL, body).ignore();
        if let Err(e) = pipe.query_async::<()>(&mut mgr).await {
            tracing::warn!(error = %e, "prefix-sync publish failed, reconnecting (delta self-heals on next record)");
            return Some(());
        }
    }
}

async fn run_subscriber(url: String) {
    loop {
        if let Err(e) = drive_subscriber(&url).await {
            tracing::warn!(error = %e, "prefix-sync subscriber failed, retrying");
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn drive_subscriber(url: &str) -> Result<(), String> {
    use futures::StreamExt;
    let client = redis::Client::open(url.to_string()).map_err(|e| format!("open: {e}"))?;
    let mut pubsub = client
        .get_async_pubsub()
        .await
        .map_err(|e| format!("pubsub: {e}"))?;
    pubsub
        .subscribe(CHANNEL)
        .await
        .map_err(|e| format!("subscribe: {e}"))?;
    tracing::info!("prefix-sync subscriber live");
    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let body: String = match msg.get_payload() {
            Ok(b) => b,
            Err(_) => continue,
        };
        let batch: Vec<Delta> = match serde_json::from_str(&body) {
            Ok(b) => b,
            Err(_) => continue,
        };
        let target = BUS.get().and_then(|b| b.store.read().unwrap().clone());
        if let Some(store) = target {
            for d in batch {
                store.apply_remote(&d.h, &d.b, d.i, d.d);
                if d.d == crate::chain::checkpoint_depth(0) {
                    store.note_pick(&d.b, d.ms); // one per peer pick: its chain's first block
                }
            }
        }
    }
    Err("pubsub stream ended".into())
}

/// One-shot boot seed: every `camrouter:pref:*` key into `store`. Best-effort —
/// failure just means cold-start convergence (one miss per prefix).
async fn seed_from_redis(url: &str, store: &PrefixStore) {
    let mut mgr = match connect_manager(url).await {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(error = %e, "prefix-sync seed connect failed, starting cold");
            return;
        }
    };
    let pattern = format!("{KEY_PREFIX}*");
    let mut cursor = "0".to_string();
    let mut applied = 0usize;
    loop {
        let (next, keys): (String, Vec<String>) = match redis::cmd("SCAN")
            .arg(&cursor)
            .arg("MATCH")
            .arg(&pattern)
            .arg("COUNT")
            .arg(SEED_SCAN_COUNT)
            .query_async(&mut mgr)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "prefix-sync seed SCAN failed, starting cold");
                return;
            }
        };
        for chunk in keys.chunks(SEED_MGET_CHUNK) {
            if chunk.is_empty() {
                continue;
            }
            let vals: Vec<Option<String>> = match redis::cmd("MGET")
                .arg(chunk)
                .query_async(&mut mgr)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(error = %e, "prefix-sync seed MGET failed, keeping partial");
                    return;
                }
            };
            for v in vals.into_iter().flatten() {
                if applied >= SEED_MAX_APPLIES {
                    tracing::warn!("prefix-sync seed capped, keeping partial");
                    return;
                }
                if let Ok(d) = serde_json::from_str::<Delta>(&v) {
                    store.apply_remote(&d.h, &d.b, d.i, d.d);
                    applied += 1;
                }
            }
        }
        if next == "0" {
            break;
        }
        cursor = next;
    }
    tracing::info!(applied, "prefix-sync seed done");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_serde_roundtrip() {
        let d = Delta { h: "abc".into(), b: "mock-a".into(), i: 2, d: 3, ms: 12345 };
        let s = serde_json::to_string(&d).unwrap();
        assert_eq!(serde_json::from_str::<Delta>(&s).unwrap(), d);
        // Batch shape (what actually crosses the channel).
        let batch = vec![d.clone(), d];
        let s = serde_json::to_string(&batch).unwrap();
        assert_eq!(serde_json::from_str::<Vec<Delta>>(&s).unwrap().len(), 2);
    }

    #[test]
    fn remote_apply_overwrites_like_local_record() {
        let a = PrefixStore::default();
        let hashes = PrefixStore::chain_hashes(&"x".repeat(600)); // 3 blocks
        a.record_chain(&hashes, "be-1", 0);
        // Remote delta for the deepest block only: be-2 owns the full chain
        // prefix (deepest match wins), be-1 still owns the shallower ones.
        a.apply_remote(&hashes[2], "be-2", 1, 3);
        assert_eq!(a.match_for(&hashes, "be-2").0, 3);
        // Full flip: be-2 owns every block, be-1 stays the second owner.
        for (d, h) in hashes.iter().enumerate() {
            a.apply_remote(h, "be-2", 1, d + 1);
        }
        assert_eq!(a.match_for(&hashes, "be-2").1, 1.0);
        assert_eq!(a.match_for(&hashes, "be-1").1, 1.0);
        // A third owner drops the oldest.
        for (d, h) in hashes.iter().enumerate() {
            a.apply_remote(h, "be-3", 2, d + 1);
        }
        assert_eq!(a.match_for(&hashes, "be-1"), (0, 0.0));
    }

    #[test]
    fn publish_without_bus_is_noop() {
        // REDIS_URL unset in test env → BUS uninit → must not panic/block.
        if redis_url().is_none() {
            try_publish(vec![Delta { h: "h".into(), b: "b".into(), i: 0, d: 1, ms: 0 }]);
        }
    }

    /// End-to-end through real Redis (needs `redis-server` on 127.0.0.1:6379;
    /// run locally, not in CI): publish on the channel → subscriber applies.
    #[tokio::test]
    async fn subscriber_applies_published_batch() {
        let url = "redis://127.0.0.1:6379";
        let reachable: bool = redis::Client::open(url)
            .ok()
            .map(|c| {
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async { c.get_multiplexed_async_connection().await.is_ok() })
                })
                .join()
                .unwrap_or(false)
            })
            .unwrap_or(false);
        if !reachable {
            eprintln!("no local redis, skipping");
            return;
        }
        std::env::set_var("REDIS_URL", url);
        let store = PrefixStore::default();
        maybe_attach(&store);
        tokio::time::sleep(Duration::from_millis(500)).await; // let subscriber connect
        let client = redis::Client::open(url).unwrap();
        let mut con = client.get_multiplexed_async_connection().await.unwrap();
        let d = Delta { h: "synthash99".into(), b: "be-9".into(), i: 7, d: 2, ms: 1 };
        redis::cmd("PUBLISH")
            .arg(CHANNEL)
            .arg(serde_json::to_string(&vec![d]).unwrap())
            .query_async::<()>(&mut con)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            store.match_for(&["synthash99".to_string()], "be-9"),
            (1, 1.0),
            "subscriber never applied the published delta"
        );
        std::env::remove_var("REDIS_URL");
    }
}
