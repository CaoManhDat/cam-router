//! Traffic mirroring: copy a share of live requests to a canary endpoint and
//! drop its replies, so a new build, model or accelerator serves real traffic
//! (and its quality evals run on it) before it serves any user. Env:
//! `MIRROR_URL` (base URL, unset = off), `MIRROR_PERCENT` (default 1),
//! `MIRROR_MAX_INFLIGHT` (default 64; over it a copy is skipped so a slow
//! canary can never hold router memory or delay the real request).

use crate::metrics::Metrics;
use axum::http::HeaderMap;
use bytes::Bytes;
use std::sync::{Arc, OnceLock};
use tokio::sync::Semaphore;

struct Mirror {
    url: String,
    share: f64,
    slots: Arc<Semaphore>,
}

impl Mirror {
    fn parse(url: Option<String>, percent: Option<String>, max_inflight: Option<String>) -> Option<Self> {
        let url = url.filter(|u| !u.is_empty())?.trim_end_matches('/').to_string();
        let percent: f64 = percent.and_then(|p| p.parse().ok()).unwrap_or(1.0);
        let max: usize = max_inflight.and_then(|m| m.parse().ok()).unwrap_or(64);
        Some(Self { url, share: (percent / 100.0).clamp(0.0, 1.0), slots: Arc::new(Semaphore::new(max)) })
    }
}

fn config() -> Option<&'static Mirror> {
    static M: OnceLock<Option<Mirror>> = OnceLock::new();
    M.get_or_init(|| {
        let var = |k| std::env::var(k).ok();
        Mirror::parse(var("MIRROR_URL"), var("MIRROR_PERCENT"), var("MIRROR_MAX_INFLIGHT"))
    })
    .as_ref()
}

/// Fire-and-forget copy of one request; never blocks or fails the caller.
pub fn maybe_send(client: &reqwest::Client, path: &str, body: &Bytes, headers: HeaderMap, metrics: &Metrics) {
    let Some(m) = config() else { return };
    if rand::random::<f64>() >= m.share {
        return;
    }
    let outcome = |o: &str| metrics.mirror_total.with_label_values(&[o]).inc();
    let Ok(permit) = m.slots.clone().try_acquire_owned() else {
        outcome("skipped");
        return;
    };
    let req = client
        .post(format!("{}{path}", m.url))
        .headers(crate::proxy::with_upstream_auth(headers))
        .header("content-type", "application/json")
        .body(body.clone());
    let counter = metrics.mirror_total.clone();
    tokio::spawn(async move {
        let _permit = permit;
        // Read to the end: the canary does the full generation, like a user call.
        let ok = match req.send().await {
            Ok(resp) => resp.status().is_success() && resp.bytes().await.is_ok(),
            Err(_) => false,
        };
        counter.with_label_values(&[if ok { "ok" } else { "error" }]).inc();
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn off_without_url_and_share_is_clamped() {
        assert!(Mirror::parse(None, Some("50".into()), None).is_none());
        assert!(Mirror::parse(Some("".into()), None, None).is_none());
        let m = Mirror::parse(Some("http://canary:8000/".into()), None, None).unwrap();
        assert_eq!((m.url.as_str(), m.share, m.slots.available_permits()), ("http://canary:8000", 0.01, 64));
        let m = Mirror::parse(Some("http://c".into()), Some("250".into()), Some("2".into())).unwrap();
        assert_eq!((m.share, m.slots.available_permits()), (1.0, 2));
    }
}
