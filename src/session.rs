//! Session affinity: bounded, best-effort stickiness for client-supplied ids.
//!
//! Storage stays in-memory: losing the table just falls back to normal policy
//! routing. Optional Redis sync mirrors changes without moving TTL out of the
//! table. Expired entries are evicted before live ones so stale sessions cannot
//! pin the table under a sustained stream of new ids.

use axum::http::HeaderMap;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Our header first, then the session ids agent harnesses already send
/// (Claude Code, OpenCode, Codex >= 0.131, Codex 0.130), as llm-d reads them.
pub const SESSION_HEADERS: [&str; 5] = [
    "x-cam-router-session",
    "x-claude-code-session-id",
    "x-session-affinity",
    "session-id",
    "session_id",
];
/// Bound session-key length so a hostile header can't bloat the table.
const MAX_SESSION_LEN: usize = 128;

/// `SESSION_RENDEZVOUS=1` (multi-cluster hub): a session with no live
/// mapping goes to its rendezvous owner instead of the policy pick.
pub fn rendezvous_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("SESSION_RENDEZVOUS").is_ok_and(|v| v == "1"))
}

/// Highest-random-weight owner: every hub replica picks the same backend
/// with no shared state, and losing a backend moves only its sessions.
/// DefaultHasher uses fixed keys, so replicas of one build agree.
pub fn rendezvous<'a>(session: &str, ids: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    use std::hash::{DefaultHasher, Hash, Hasher};
    ids.max_by_key(|id| {
        let mut h = DefaultHasher::new();
        (session, *id).hash(&mut h);
        h.finish()
    })
}

#[derive(Debug)]
pub struct SessionTable {
    entries: Mutex<HashMap<String, (String, Instant)>>,
    ttl: Duration,
    max: usize,
    publisher: OnceLock<mpsc::UnboundedSender<(String, String)>>,
}

impl SessionTable {
    pub fn new(ttl: Duration, max: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl,
            max,
            publisher: OnceLock::new(),
        }
    }

    /// Lenient: missing/garbled headers simply disable session affinity.
    pub fn from_headers(h: &HeaderMap) -> Option<String> {
        SESSION_HEADERS
            .iter()
            .filter_map(|name| h.get(*name)?.to_str().ok())
            .map(str::trim)
            .find(|s| !s.is_empty())
            .map(|s| s.chars().take(MAX_SESSION_LEN).collect::<String>())
    }

    pub fn get(&self, session: &str) -> Option<String> {
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap();
        let expired = entries
            .get(session)
            .map(|(_, last_used)| now.duration_since(*last_used) >= self.ttl)
            .unwrap_or(false);
        if expired {
            entries.remove(session);
            return None;
        }
        entries.get(session).map(|(backend_id, _)| backend_id.clone())
    }

    /// Backends already holding `SESSION_CAP` live sessions (ThunderAgent-
    /// style admission): new sessions go elsewhere so resident agents keep
    /// their KV. 0 (default) disables the cap.
    /// shortcut: O(table) scan per new session, index counts if it shows in profiles.
    pub fn full_backends(&self) -> Vec<String> {
        static CAP: OnceLock<usize> = OnceLock::new();
        let cap = *CAP.get_or_init(|| {
            std::env::var("SESSION_CAP").ok().and_then(|v| v.parse().ok()).unwrap_or(0)
        });
        self.full_at(cap)
    }

    fn full_at(&self, cap: usize) -> Vec<String> {
        if cap == 0 {
            return Vec::new();
        }
        let now = Instant::now();
        let mut counts: HashMap<&str, usize> = HashMap::new();
        let entries = self.entries.lock().unwrap();
        for (backend_id, last_used) in entries.values() {
            if now.duration_since(*last_used) < self.ttl {
                *counts.entry(backend_id.as_str()).or_default() += 1;
            }
        }
        counts.into_iter().filter(|&(_, n)| n >= cap).map(|(id, _)| id.to_string()).collect()
    }

    /// Publish local mapping changes; refreshing the same owner stays quiet.
    pub fn record(&self, session: &str, backend_id: &str) {
        if self.upsert(session, backend_id) {
            if let Some(tx) = self.publisher.get() {
                // Sync is best-effort: a dead Redis task must not fail requests.
                let _ = tx.send((session.to_string(), backend_id.to_string()));
            }
        }
    }

    /// Remote writes use the same local semantics but never echo back to Redis.
    pub fn apply_remote(&self, session: &str, backend_id: &str) {
        self.upsert(session, backend_id);
    }

    pub fn set_publisher(&self, tx: mpsc::UnboundedSender<(String, String)>) {
        // One process-lifetime bus; a second attach must not split the stream.
        let _ = self.publisher.set(tx);
    }

    fn upsert(&self, session: &str, backend_id: &str) -> bool {
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap();
        let changed = entries
            .get(session)
            .map(|(current, _)| current.as_str() != backend_id)
            .unwrap_or(true);
        entries.insert(session.to_string(), (backend_id.to_string(), now));
        if entries.len() > self.max {
            let ttl = self.ttl;
            entries.retain(|_, (_, last_used)| now.duration_since(*last_used) < ttl);
        }
        if entries.len() > self.max {
            let oldest = entries
                .iter()
                .min_by_key(|(_, (_, last_used))| *last_used)
                .map(|(session, _)| session.clone());
            if let Some(oldest) = oldest {
                entries.remove(&oldest);
            }
        }
        changed
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_parse_leniently() {
        let mut h = HeaderMap::new();
        assert_eq!(SessionTable::from_headers(&h), None);
        h.insert(SESSION_HEADERS[0], "  ".parse().unwrap());
        assert_eq!(SessionTable::from_headers(&h), None);
        h.insert(SESSION_HEADERS[0], " session-a ".parse().unwrap());
        assert_eq!(SessionTable::from_headers(&h).as_deref(), Some("session-a"));
        h.insert(SESSION_HEADERS[0], "x".repeat(500).parse().unwrap());
        let session = SessionTable::from_headers(&h).unwrap();
        assert_eq!(session.len(), MAX_SESSION_LEN);
    }

    #[test]
    fn full_at_lists_backends_at_cap() {
        let table = SessionTable::new(Duration::from_secs(60), 10);
        assert!(table.full_at(0).is_empty());
        table.record("s1", "a");
        table.record("s2", "a");
        table.record("s3", "b");
        assert_eq!(table.full_at(2), vec!["a".to_string()]);
    }

    #[test]
    fn rendezvous_is_stable_and_moves_only_lost_sessions() {
        let all = ["us-east", "us-west", "eu"];
        let owner = |s: &str, ids: &[&'static str]| rendezvous(s, ids.iter().copied()).unwrap();
        let sessions: Vec<String> = (0..50).map(|i| format!("s{i}")).collect();
        let before: Vec<_> = sessions.iter().map(|s| owner(s, &all)).collect();
        assert!(all.iter().all(|c| before.contains(c)), "spreads over clusters");
        for (s, was) in sessions.iter().zip(&before) {
            let now = owner(s, &["us-east", "eu"]);
            if *was != "us-west" {
                assert_eq!(now, *was, "surviving owners keep their sessions");
            }
        }
        assert_eq!(rendezvous("s", std::iter::empty()), None);
    }

    #[test]
    fn agent_harness_session_headers_are_fallbacks() {
        let mut h = HeaderMap::new();
        h.insert("session-id", "codex-1".parse().unwrap());
        assert_eq!(SessionTable::from_headers(&h).as_deref(), Some("codex-1"));
        h.insert("x-claude-code-session-id", "cc-1".parse().unwrap());
        assert_eq!(SessionTable::from_headers(&h).as_deref(), Some("cc-1"));
        h.insert("x-cam-router-session", "ours".parse().unwrap());
        assert_eq!(SessionTable::from_headers(&h).as_deref(), Some("ours"));
    }

    #[test]
    fn get_returns_recorded_backend() {
        let table = SessionTable::new(Duration::from_secs(60), 10);
        assert_eq!(table.get("s"), None);
        table.record("s", "backend-a");
        assert_eq!(table.get("s").as_deref(), Some("backend-a"));
        table.record("s", "backend-b");
        assert_eq!(table.get("s").as_deref(), Some("backend-b"));
        assert_eq!(table.len(), 1);
    }

    #[test]
    fn remote_apply_does_not_publish() {
        let table = SessionTable::new(Duration::from_secs(60), 10);
        let (tx, mut rx) = mpsc::unbounded_channel();
        table.set_publisher(tx);
        table.apply_remote("s", "backend-a");
        assert_eq!(table.get("s").as_deref(), Some("backend-a"));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn record_publishes_only_on_change() {
        let table = SessionTable::new(Duration::from_secs(60), 10);
        let (tx, mut rx) = mpsc::unbounded_channel();
        table.set_publisher(tx);
        table.record("s", "backend-a");
        assert_eq!(
            rx.try_recv().unwrap(),
            ("s".to_string(), "backend-a".to_string())
        );
        table.record("s", "backend-a");
        assert!(rx.try_recv().is_err());
        table.record("s", "backend-b");
        assert_eq!(
            rx.try_recv().unwrap(),
            ("s".to_string(), "backend-b".to_string())
        );
    }

    #[test]
    fn expired_entries_are_removed() {
        let table = SessionTable::new(Duration::ZERO, 10);
        table.record("s", "backend-a");
        assert_eq!(table.get("s"), None);
        assert_eq!(table.len(), 0);
    }

    #[test]
    fn bounded_size_evicts_oldest() {
        let table = SessionTable::new(Duration::from_secs(60), 2);
        table.record("a", "backend-a");
        std::thread::sleep(Duration::from_millis(2));
        table.record("b", "backend-b");
        std::thread::sleep(Duration::from_millis(2));
        table.record("c", "backend-c");
        assert_eq!(table.len(), 2);
        assert_eq!(table.get("a"), None);
        assert_eq!(table.get("b").as_deref(), Some("backend-b"));
        assert_eq!(table.get("c").as_deref(), Some("backend-c"));
    }
}
