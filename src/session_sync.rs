//! Cross-replica session affinity sync.
//!
//! Local records publish only mapping changes to `cam-router:sessions`. Remote
//! deltas refresh the receiving table without publishing again; Redis is
//! best-effort and TTLs remain local.

use crate::session::SessionTable;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const CHANNEL: &str = "cam-router:sessions";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Delta {
    /// Sender id drops our own pub/sub copies before applying them.
    r: String,
    s: String,
    b: String,
}

/// Attach the table's non-blocking publish hook and start Redis tasks.
/// Without `REDIS_URL`, use the peer mesh if there is one, else stay local.
pub fn maybe_attach(sessions: &Arc<SessionTable>) {
    let Some(url) = crate::prefix_sync::redis_url() else {
        if crate::peers::mesh() {
            let (tx, rx) = mpsc::unbounded_channel();
            sessions.set_publisher(tx);
            crate::peers::forward(rx, "/internal/sessions");
        }
        return;
    };
    let (tx, rx) = mpsc::unbounded_channel();
    sessions.set_publisher(tx);
    // Process ids repeat across containers, so add random entropy.
    let replica = format!("{}:{:016x}", std::process::id(), rand::random::<u64>());
    tokio::spawn(run_publisher(url.clone(), replica.clone(), rx));
    tokio::spawn(run_subscriber(url, replica, sessions.clone()));
}

async fn connect_manager(url: &str) -> Result<redis::aio::ConnectionManager, String> {
    let client = redis::Client::open(url.to_string()).map_err(|e| format!("open: {e}"))?;
    client
        .get_connection_manager()
        .await
        .map_err(|e| format!("connect: {e}"))
}

async fn run_publisher(
    url: String,
    replica: String,
    mut rx: mpsc::UnboundedReceiver<(String, String)>,
) {
    loop {
        match connect_manager(&url).await {
            Ok(mgr) => {
                // None = the table dropped its sender (process teardown); exit.
                if drive_publisher(mgr, &replica, &mut rx).await.is_none() {
                    return;
                }
            }
            Err(e) => tracing::warn!(error = %e, "session-sync publisher connect failed, retrying"),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn drive_publisher(
    mut mgr: redis::aio::ConnectionManager,
    replica: &str,
    rx: &mut mpsc::UnboundedReceiver<(String, String)>,
) -> Option<()> {
    loop {
        let (session, backend_id) = rx.recv().await?;
        let d = Delta { r: replica.to_string(), s: session, b: backend_id };
        let body = serde_json::to_string(&d).unwrap_or_default();
        let mut pipe = redis::pipe();
        pipe.publish(CHANNEL, body).ignore();
        if let Err(e) = pipe.query_async::<()>(&mut mgr).await {
            tracing::warn!(error = %e, "session-sync publish failed, reconnecting (delta dropped)");
            return Some(());
        }
    }
}

async fn run_subscriber(url: String, replica: String, sessions: Arc<SessionTable>) {
    loop {
        if let Err(e) = drive_subscriber(&url, &replica, &sessions).await {
            tracing::warn!(error = %e, "session-sync subscriber failed, retrying");
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn drive_subscriber(
    url: &str,
    replica: &str,
    sessions: &SessionTable,
) -> Result<(), String> {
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
    tracing::info!("session-sync subscriber live");
    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let body: String = match msg.get_payload() {
            Ok(b) => b,
            Err(_) => continue,
        };
        let d: Delta = match serde_json::from_str(&body) {
            Ok(d) => d,
            Err(_) => continue,
        };
        if d.r != replica {
            sessions.apply_remote(&d.s, &d.b);
        }
    }
    Err("pubsub stream ended".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_serde_roundtrip() {
        let d = Delta { r: "replica-a".into(), s: "session-a".into(), b: "backend-a".into() };
        let body = serde_json::to_string(&d).unwrap();
        assert_eq!(serde_json::from_str::<Delta>(&body).unwrap(), d);
    }
}
