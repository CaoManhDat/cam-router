//! Peer mesh: router replicas share state over plain HTTP, no Redis.
//! `PEERS` lists peers as comma-separated `host:port` (a headless-Service
//! name resolves to every pod, this one included); `PEER_TOKEN` is the
//! shared secret on every `/internal/*` call, and without it those routes
//! do not exist. Every message carries the sender's replica id, so our own
//! copies are dropped. Best-effort and fail-open: a lost message only makes
//! a replica's view staler.
//!
//! - flows: once a second, per-flow in-flight counts and token spend, so
//!   `FLOW_LIMITS` and `FLOW_TOKENS` hold fleet-wide.
//! - prefix, sessions: the same deltas the Redis bus carries, used when
//!   `REDIS_URL` is unset. No boot seed: a new replica starts cold.
//!
//! Caps are checked against counts up to ~1 s old; between reports each
//! replica takes only its share of what was free (`FlowLimits`).

use crate::flow::{FlowLimits, PeerReport};
use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

pub const TOKEN_HEADER: &str = "x-cam-router-peer-token";
const TICK: Duration = Duration::from_secs(1);
/// Most items per POST; the rest go in the next one.
const MAX_BATCH: usize = 1024;

/// Deltas from one replica.
#[derive(Debug, Serialize, Deserialize)]
pub struct Batch<T> {
    pub r: String,
    pub items: Vec<T>,
}

fn token() -> Option<&'static str> {
    static TOKEN: OnceLock<Option<String>> = OnceLock::new();
    TOKEN.get_or_init(|| std::env::var("PEER_TOKEN").ok().filter(|t| !t.is_empty())).as_deref()
}

fn peers() -> &'static [String] {
    static PEERS: OnceLock<Vec<String>> = OnceLock::new();
    PEERS.get_or_init(|| {
        std::env::var("PEERS").unwrap_or_default().split(',').map(str::trim).filter(|p| !p.is_empty()).map(String::from).collect()
    })
}

pub fn replica() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| format!("{}:{:016x}", std::process::id(), rand::random::<u64>()))
}

/// The `/internal/*` routes exist only when a token is configured.
pub fn enabled() -> bool {
    token().is_some()
}

/// This replica sends to peers: a token and at least one peer.
pub fn mesh() -> bool {
    enabled() && !peers().is_empty()
}

/// Constant-time token check, so the comparison leaks no prefix length.
pub fn authorized(headers: &HeaderMap) -> bool {
    let (Some(want), Some(got)) = (token(), headers.get(TOKEN_HEADER)) else { return false };
    let (want, got) = (want.as_bytes(), got.as_bytes());
    want.len() == got.len() && want.iter().zip(got).fold(0, |acc, (a, b)| acc | (a ^ b)) == 0
}

/// A peer's items, or None for our own copy.
pub fn from_peer<T>(batch: Batch<T>) -> Option<Vec<T>> {
    (batch.r != replica()).then_some(batch.items)
}

pub fn receive_flows(limits: &FlowLimits, report: PeerReport) {
    if report.r != replica() {
        limits.apply_peer(report);
    }
}

/// Peer addresses, re-resolved at most once a second (pods come and go).
async fn addrs() -> Vec<SocketAddr> {
    static CACHE: Mutex<Option<(Instant, Vec<SocketAddr>)>> = Mutex::new(None);
    if let Some((at, addrs)) = &*CACHE.lock().unwrap() {
        if at.elapsed() < TICK {
            return addrs.clone();
        }
    }
    let mut found = Vec::new();
    for peer in peers() {
        match tokio::net::lookup_host(peer.as_str()).await {
            Ok(a) => found.extend(a),
            Err(e) => tracing::debug!("peers: resolve {peer}: {e}"),
        }
    }
    *CACHE.lock().unwrap() = Some((Instant::now(), found.clone()));
    found
}

/// POST `body` to every peer at `path`, waiting at most half a tick.
async fn broadcast(path: &str, body: &impl Serialize) {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    let (Some(token), Ok(body)) = (token(), serde_json::to_vec(body)) else { return };
    let client = CLIENT.get_or_init(reqwest::Client::new);
    let body = bytes::Bytes::from(body);
    let sends = addrs().await.into_iter().map(|addr| {
        client
            .post(format!("http://{addr}{path}"))
            .header(TOKEN_HEADER, token)
            .header("content-type", "application/json")
            .body(body.clone())
            .timeout(TICK / 2)
            .send()
    });
    for res in futures::future::join_all(sends).await {
        if let Err(e) = res.and_then(|r| r.error_for_status()) {
            tracing::debug!("peers: send {path}: {e}");
        }
    }
}

/// Send everything `rx` yields to peers at `path`, batching what queued up
/// while the previous POST was in flight.
pub fn forward<T: Serialize + Send + Sync + 'static>(mut rx: mpsc::UnboundedReceiver<T>, path: &'static str) {
    tokio::spawn(async move {
        while let Some(first) = rx.recv().await {
            let items = next_batch(first, &mut rx);
            broadcast(path, &Batch { r: replica().to_string(), items }).await;
        }
    });
}

/// `first` plus what is queued, up to `MAX_BATCH`. The rest is dropped: a
/// slow or hung peer would otherwise grow the backlog without bound, and a
/// lost delta only makes peers' views staler.
fn next_batch<T>(first: T, rx: &mut mpsc::UnboundedReceiver<T>) -> Vec<T> {
    let mut items = vec![first];
    let mut dropped = 0;
    while let Ok(more) = rx.try_recv() {
        if items.len() < MAX_BATCH { items.push(more) } else { dropped += 1 }
    }
    if dropped > 0 {
        tracing::debug!(dropped, "peers: behind, dropped deltas");
    }
    items
}

/// Share `FLOW_LIMITS` counts and `FLOW_TOKENS` spend once a second.
pub fn share_flows(limits: Arc<FlowLimits>) {
    if !mesh() {
        return;
    }
    tracing::info!(peers = ?peers(), "peers: sharing flow limits");
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(TICK);
        loop {
            tick.tick().await;
            broadcast("/internal/flows", &limits.take_report(replica())).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_messages_are_skipped() {
        let limits = FlowLimits::parse("t=1").unwrap();
        receive_flows(&limits, PeerReport { r: replica().to_string(), inflight: [("t".into(), 1)].into(), ..Default::default() });
        assert!(Arc::new(limits).try_acquire("t").is_some());
        assert!(from_peer(Batch { r: replica().to_string(), items: vec![1] }).is_none());
        assert_eq!(from_peer(Batch { r: "other".into(), items: vec![1] }), Some(vec![1]));
    }

    #[test]
    fn a_backlog_beyond_one_batch_is_dropped() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        (0..MAX_BATCH + 10).for_each(|i| tx.send(i).unwrap());
        assert_eq!(next_batch(usize::MAX, &mut rx).len(), MAX_BATCH);
        assert!(rx.try_recv().is_err(), "nothing left queued");
    }
}
