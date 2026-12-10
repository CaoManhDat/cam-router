//! Flow control: priority bands × per-flow fairness for queued requests
//! (llm-d `flowcontrol` subset, no separate queue service).
//!
//! Only active when the router queues at all (`queue_wait_ms > 0`).
//! Requests carry two optional headers:
//! - `x-cam-router-priority`: integer, higher = served first (default 0).
//!   Negative = sheddable (llm-d semantics): never queued, shed fast
//!   when its pick is saturated.
//! - `x-cam-router-flow`: fairness key (tenant / app / user), default
//!   `default`.
//!
//! Dispatch order among waiters (the "head"):
//! 1. Strict priority: highest band with waiters goes first.
//! 2. Earliest `x-slo-ttft-ms` deadline in the band, if any has one.
//! 3. Fairness within the band: the flow with the fewest uncached tokens
//!    dispatched since the queue last emptied (equal sizes = round-robin).
//! 4. FIFO within a flow (oldest ticket).
//!
//! The server's late-binding loop is unchanged in shape: waiters still
//! park on the registry dispatch broadcast and re-select on wake. The
//! gate only decides WHO may try: a non-head waiter keeps waiting, and a
//! new arrival with waiters at its priority or above queues behind them
//! instead of jumping the line on the fast path. Cost: one mutex + O(waiters)
//! scan per attempt, only while something is queued.
//!
//! Cancellation safety: `Ticket` removes itself on drop (client
//! disconnect, deadline shed) and wakes the others, so a dead head can
//! never block the queue.

use axum::http::HeaderMap;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

pub const PRIORITY_HEADER: &str = "x-cam-router-priority";
pub const FLOW_HEADER: &str = "x-cam-router-flow";
const DEFAULT_FLOW: &str = "default";
/// Bound flow-key length so a hostile header can't bloat the gate.
const MAX_FLOW_LEN: usize = 128;

/// Per-priority queue-wait overrides (env `FLOW_TTL_MS`). Bands only
/// reshape an already-enabled queue: a global `queue_wait_ms == 0` still
/// sheds fast.
#[derive(Debug, Default, Clone)]
pub struct BandTtl(Vec<(i32, u64)>);

impl BandTtl {
    /// `"10=5000,0=2000"`: comma-separated `priority=ms`, empty = none.
    pub fn parse(s: &str) -> Result<Self, String> {
        let mut bands = BTreeMap::new();
        for entry in s.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let (p, ms) = entry
                .split_once('=')
                .ok_or_else(|| format!("bad ttl band `{entry}` (want priority=ms)"))?;
            let priority = p
                .trim()
                .parse::<i32>()
                .map_err(|_| format!("bad priority in `{entry}`"))?;
            let ttl = ms
                .trim()
                .parse::<u64>()
                .map_err(|_| format!("bad ttl in `{entry}`"))?;
            bands.insert(priority, ttl);
        }
        // Descending, so the first band <= priority is the nearest one.
        Ok(Self(bands.into_iter().rev().collect()))
    }

    /// Exact priority, else the greatest band at or below it (bands apply
    /// downward), else the global default.
    pub fn ttl_for(&self, priority: i32, default_ms: u64) -> u64 {
        self.0
            .iter()
            .find(|(p, _)| *p <= priority)
            .map(|(_, ms)| *ms)
            .unwrap_or(default_ms)
    }
}

/// Per-request flow identity.
/// Per-flow inflight caps (env `FLOW_LIMITS`, e.g. `"tenant-a=8,tenant-b=2"`):
/// a flow at its cap is shed with 429 so one tenant cannot take the whole
/// fleet. Flows without a cap are unlimited and leave no state behind.
///
/// Per-flow token budgets (env `FLOW_TOKENS`, tokens per minute, e.g.
/// `"tenant-a=60000"`): a token bucket per flow, charged an estimate at
/// admission (prompt chars/4 + `max_tokens`) and settled to the engine's
/// reported usage when the reply ends; a reply with no usage refunds all.
/// An empty bucket sheds with 429 and `Retry-After` until it refills.
#[derive(Debug, Default)]
pub struct FlowLimits {
    caps: HashMap<String, usize>,
    inflight: Mutex<HashMap<String, usize>>,
    budgets: HashMap<String, u64>,
    /// Bucket level (may go negative after a large request) and last refill.
    buckets: Mutex<HashMap<String, (f64, std::time::Instant)>>,
    /// Net tokens charged here since the last peer report.
    spent: Mutex<HashMap<String, f64>>,
    /// Each peer replica's last in-flight counts and when they arrived.
    peers: Mutex<HashMap<String, (HashMap<String, usize>, std::time::Instant)>>,
    /// In-flight counts in this replica's last report: the base its share
    /// of the free slots is counted from until the next report.
    reported: Mutex<HashMap<String, usize>>,
}

/// What one replica tells its peers each tick (`peers`).
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct PeerReport {
    pub r: String,
    pub inflight: HashMap<String, usize>,
    pub spent: HashMap<String, f64>,
}

/// Peer counts older than this are ignored: a dead replica stops counting.
const PEER_FRESH: std::time::Duration = std::time::Duration::from_secs(3);

/// Comma-separated `flow=n`, empty = none.
fn flow_pairs<T: std::str::FromStr>(s: &str) -> Result<HashMap<String, T>, String> {
    let mut out = HashMap::new();
    for entry in s.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let (flow, n) = entry.split_once('=').ok_or_else(|| format!("bad flow limit `{entry}` (want flow=n)"))?;
        let n = n.trim().parse::<T>().map_err(|_| format!("bad number in `{entry}`"))?;
        out.insert(flow.trim().to_string(), n);
    }
    Ok(out)
}

impl FlowLimits {
    /// Comma-separated `flow=cap`, empty = no caps.
    pub fn parse(s: &str) -> Result<Self, String> {
        Ok(Self { caps: flow_pairs(s)?, ..Self::default() })
    }

    /// Adds `FLOW_TOKENS` budgets (`flow=tokens_per_minute`).
    pub fn with_budgets(mut self, s: &str) -> Result<Self, String> {
        self.budgets = flow_pairs(s)?;
        Ok(self)
    }

    /// Metric label for `flow`: client-chosen names stay out of labels
    /// unless configured, so a header cannot grow the series without bound.
    pub fn label<'a>(&self, flow: &'a str) -> &'a str {
        let known = flow == DEFAULT_FLOW || self.caps.contains_key(flow) || self.budgets.contains_key(flow);
        if known { flow } else { "other" }
    }

    /// Charge `estimate` tokens to `flow`'s budget, or the seconds until it
    /// has room again. A non-empty bucket admits any size, so one request
    /// larger than the budget still runs (it drives the bucket negative).
    pub fn try_reserve(self: &Arc<Self>, flow: &str, estimate: u64) -> Result<TokenHold, u64> {
        let hold = |flow: Option<String>| TokenHold { limits: self.clone(), flow, reserved: estimate, used: None };
        let Some(&per_minute) = self.budgets.get(flow) else { return Ok(hold(None)) };
        let rate = per_minute as f64 / 60.0;
        let now = std::time::Instant::now();
        let fresh = self.peer_inflight(flow).1;
        let spent = self.spent.lock().unwrap().get(flow).copied().unwrap_or(0.0).max(0.0);
        let mut buckets = self.buckets.lock().unwrap();
        let (level, at) = buckets.entry(flow.to_string()).or_insert((per_minute as f64, now));
        *level = (*level + rate * now.duration_since(*at).as_secs_f64()).min(per_minute as f64);
        *at = now;
        // Like caps: between reports a replica spends only its share of what
        // the bucket held at the last one, so a burst over N replicas cannot
        // drain it N times. Alone, this is just `level > 0`.
        let over_share = spent >= (*level + spent) / (fresh + 1) as f64;
        if *level <= 0.0 || rate == 0.0 || over_share {
            return Err(if rate == 0.0 { 60 } else { (-*level / rate).ceil() as u64 + 1 });
        }
        *level -= estimate as f64;
        drop(buckets);
        *self.spent.lock().unwrap().entry(flow.to_string()).or_default() += estimate as f64;
        Ok(hold(Some(flow.to_string())))
    }

    fn credit(&self, flow: &str, tokens: f64) {
        if let Some((level, _)) = self.buckets.lock().unwrap().get_mut(flow) {
            *level += tokens;
        }
        *self.spent.lock().unwrap().entry(flow.to_string()).or_default() -= tokens;
    }

    /// This replica's in-flight counts, and its spend since the last call.
    pub fn take_report(&self, replica: &str) -> PeerReport {
        let inflight = self.inflight.lock().unwrap().clone();
        *self.reported.lock().unwrap() = inflight.clone();
        PeerReport {
            r: replica.to_string(),
            inflight,
            spent: std::mem::take(&mut *self.spent.lock().unwrap()),
        }
    }

    /// Fold in a peer's report: its in-flight counts join the cap check and
    /// its spend comes off the local buckets, so every replica's bucket
    /// tracks the fleet-wide one. Unconfigured flows are ignored.
    pub fn apply_peer(&self, report: PeerReport) {
        let now = std::time::Instant::now();
        {
            let mut buckets = self.buckets.lock().unwrap();
            for (flow, tokens) in &report.spent {
                let Some(&per_minute) = self.budgets.get(flow) else { continue };
                buckets.entry(flow.clone()).or_insert((per_minute as f64, now)).0 -= tokens;
            }
        }
        let inflight = report.inflight.into_iter().filter(|(f, _)| self.caps.contains_key(f)).collect();
        let mut peers = self.peers.lock().unwrap();
        peers.retain(|_, (_, at)| now.duration_since(*at) < PEER_FRESH);
        peers.insert(report.r, (inflight, now));
    }

    /// `flow`'s in-flight count on fresh peers, and how many peers are fresh.
    fn peer_inflight(&self, flow: &str) -> (usize, usize) {
        let now = std::time::Instant::now();
        let peers = self.peers.lock().unwrap();
        let fresh: Vec<_> = peers.values().filter(|(_, at)| now.duration_since(*at) < PEER_FRESH).collect();
        (fresh.iter().filter_map(|(m, _)| m.get(flow)).sum(), fresh.len())
    }

    /// A slot for `flow` held until dropped, or None when the flow is at its cap.
    pub fn try_acquire(self: &Arc<Self>, flow: &str) -> Option<FlowSlot> {
        let Some(&cap) = self.caps.get(flow) else {
            return Some(FlowSlot { limits: self.clone(), flow: None });
        };
        let (peers, fresh) = self.peer_inflight(flow);
        // Peer counts are up to a second old, so between reports each replica
        // takes only its share of the slots free at the last one; otherwise a
        // burst spread over N replicas runs N x cap.
        let base = self.reported.lock().unwrap().get(flow).copied().unwrap_or(0);
        let share = cap.saturating_sub(base + peers).div_ceil(fresh + 1);
        let mut inflight = self.inflight.lock().unwrap();
        let n = inflight.entry(flow.to_string()).or_default();
        if *n + peers >= cap || *n >= base + share {
            return None;
        }
        *n += 1;
        Some(FlowSlot { limits: self.clone(), flow: Some(flow.to_string()) })
    }
}

/// One request's token reservation; on drop the bucket gets back the
/// estimate minus what the engine reported (all of it when none was).
pub struct TokenHold {
    limits: Arc<FlowLimits>,
    flow: Option<String>,
    reserved: u64,
    pub used: Option<u64>,
}

impl Drop for TokenHold {
    fn drop(&mut self) {
        let Some(flow) = &self.flow else { return };
        self.limits.credit(flow, self.reserved as f64 - self.used.unwrap_or(0) as f64);
    }
}

/// One request's share of its flow's cap; released on drop (including
/// client disconnect).
pub struct FlowSlot {
    limits: Arc<FlowLimits>,
    flow: Option<String>,
}

impl Drop for FlowSlot {
    fn drop(&mut self) {
        let Some(flow) = &self.flow else { return };
        let mut inflight = self.limits.inflight.lock().unwrap();
        if let Some(n) = inflight.get_mut(flow) {
            *n -= 1;
            if *n == 0 {
                inflight.remove(flow);
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowKey {
    pub priority: i32,
    pub flow: String,
    /// Arrival + `x-slo-ttft-ms`: queued requests with one go first in
    /// their band (earliest first) and are shed once it passes.
    pub deadline: Option<std::time::Instant>,
}

impl Default for FlowKey {
    fn default() -> Self {
        Self { priority: 0, flow: DEFAULT_FLOW.to_string(), deadline: None }
    }
}

impl FlowKey {
    /// Lenient: missing/garbled headers fall back to defaults (never 400).
    pub fn from_headers(h: &HeaderMap) -> Self {
        let priority = h
            .get(PRIORITY_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<i32>().ok())
            .unwrap_or(0);
        let flow = h
            .get(FLOW_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(MAX_FLOW_LEN).collect::<String>())
            .unwrap_or_else(|| DEFAULT_FLOW.to_string());
        let deadline = h
            .get("x-slo-ttft-ms")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|ms| ms.is_finite() && *ms > 0.0)
            .map(|ms| std::time::Instant::now() + std::time::Duration::from_secs_f64(ms.min(3.6e6) / 1000.0));
        Self { priority, flow, deadline }
    }

    /// Negative priority never waits (llm-d "sheddable").
    pub fn sheddable(&self) -> bool {
        self.priority < 0
    }
}

#[derive(Debug, Default)]
struct Inner {
    next_id: u64,
    /// ticket id (monotonic = arrival order) -> key
    waiters: BTreeMap<u64, FlowKey>,
    /// flow -> tokens dispatched in this busy period (virtual time).
    served: HashMap<String, u64>,
}

impl Inner {
    fn head(&self) -> Option<u64> {
        let top = self.waiters.values().map(|k| k.priority).max()?;
        // Earliest deadline first; flow fairness among the rest.
        let edf = self.waiters.iter().filter(|(_, k)| k.priority == top).filter_map(|(id, k)| Some((k.deadline?, *id))).min();
        if let Some((_, id)) = edf {
            return Some(id);
        }
        // The flow with the fewest tokens served goes next, its oldest
        // ticket first: a flow of long prompts gets fewer turns, not more.
        self.waiters
            .iter()
            .filter(|(_, k)| k.priority == top)
            .map(|(id, k)| (self.served.get(&k.flow).copied().unwrap_or(0), *id))
            .min()
            .map(|(_, id)| id)
    }
}

/// Shared gate (one per router process).
#[derive(Debug, Default)]
pub struct FlowGate {
    inner: Mutex<Inner>,
}

impl FlowGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Any waiter at `priority` or above? A new arrival then queues
    /// instead of taking the fast path (no line-jumping).
    pub fn blocks(&self, priority: i32) -> bool {
        let g = self.inner.lock().unwrap();
        g.waiters.values().any(|k| k.priority >= priority)
    }

    #[cfg(test)]
    pub fn depth(&self) -> usize {
        self.inner.lock().unwrap().waiters.len()
    }

    pub fn depth_by_priority(&self) -> Vec<(i32, usize)> {
        let g = self.inner.lock().unwrap();
        let mut depths = BTreeMap::new();
        for key in g.waiters.values() {
            *depths.entry(key.priority).or_insert(0) += 1;
        }
        depths.into_iter().rev().collect()
    }

    /// Register a waiter. The ticket wakes everyone on drop.
    pub fn enqueue(self: &Arc<Self>, key: FlowKey, wake: Arc<Notify>) -> Ticket {
        let mut g = self.inner.lock().unwrap();
        g.next_id += 1;
        let id = g.next_id;
        // A flow joining the backlog starts level with the least-served
        // waiting flow, so it neither starves the others while it catches
        // up on past idle time nor waits for their old debt.
        if !g.waiters.values().any(|k| k.flow == key.flow) {
            let floor = g.waiters.values().filter_map(|k| g.served.get(&k.flow)).min().copied().unwrap_or(0);
            let own = g.served.entry(key.flow.clone()).or_default();
            *own = (*own).max(floor);
        }
        g.waiters.insert(id, key);
        Ticket { gate: self.clone(), id, wake }
    }

    fn is_head(&self, id: u64) -> bool {
        self.inner.lock().unwrap().head() == Some(id)
    }

    fn remove(&self, id: u64, tokens: Option<u64>) {
        let mut g = self.inner.lock().unwrap();
        if let (Some(k), Some(tokens)) = (g.waiters.remove(&id), tokens) {
            *g.served.entry(k.flow).or_default() += tokens.max(1);
        }
        // An empty queue ends the busy period; past many flows, forget the
        // idle ones (they rejoin at the floor). Both keep memory bounded.
        if g.waiters.is_empty() {
            g.served.clear();
        } else if g.served.len() > 4096 {
            let live: std::collections::HashSet<String> = g.waiters.values().map(|k| k.flow.clone()).collect();
            g.served.retain(|f, _| live.contains(f));
        }
    }
}

/// A queued request's place in line. Drop = leave the queue.
#[derive(Debug)]
pub struct Ticket {
    gate: Arc<FlowGate>,
    id: u64,
    wake: Arc<Notify>,
}

impl Ticket {
    pub fn is_head(&self) -> bool {
        self.gate.is_head(self.id)
    }

    /// Admitted: leave the queue and charge the flow `tokens` (fairness).
    pub fn dispatched(self, tokens: u64) {
        self.gate.remove(self.id, Some(tokens));
        // Drop still runs: remove is idempotent, wake lets the next head go.
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.gate.remove(self.id, None);
        self.wake.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(p: i32, f: &str) -> FlowKey {
        FlowKey { priority: p, flow: f.into(), deadline: None }
    }

    fn gate() -> (Arc<FlowGate>, Arc<Notify>) {
        (Arc::new(FlowGate::new()), Arc::new(Notify::new()))
    }

    #[test]
    fn headers_parse_leniently() {
        let mut h = HeaderMap::new();
        assert_eq!(FlowKey::from_headers(&h), FlowKey::default());
        h.insert(PRIORITY_HEADER, "7".parse().unwrap());
        h.insert(FLOW_HEADER, " tenant-a ".parse().unwrap());
        assert_eq!(FlowKey::from_headers(&h), key(7, "tenant-a"));
        h.insert(PRIORITY_HEADER, "high".parse().unwrap());
        assert_eq!(FlowKey::from_headers(&h).priority, 0);
        h.insert(PRIORITY_HEADER, "-1".parse().unwrap());
        assert!(FlowKey::from_headers(&h).sheddable());
        h.insert(FLOW_HEADER, "x".repeat(500).parse().unwrap());
        assert_eq!(FlowKey::from_headers(&h).flow.len(), MAX_FLOW_LEN);
    }

    #[test]
    fn band_ttl_parses() {
        let b = BandTtl::parse(" 10 = 5000 , 0=2000 ").unwrap();
        assert_eq!(b.0, vec![(10, 5000), (0, 2000)]);
        assert!(BandTtl::parse("").unwrap().0.is_empty());
        assert!(BandTtl::parse("10").is_err());
        assert!(BandTtl::parse("x=1").is_err());
        assert!(BandTtl::parse("10=ms").is_err());
    }

    #[test]
    fn band_ttl_applies_downward() {
        let b = BandTtl::parse("10=5000,0=2000").unwrap();
        assert_eq!(b.ttl_for(10, 1000), 5000); // exact
        assert_eq!(b.ttl_for(5, 1000), 2000); // nearest band below
        assert_eq!(b.ttl_for(20, 1000), 5000); // above the top band
        assert_eq!(b.ttl_for(-1, 1000), 1000); // below all bands = default
    }

    #[test]
    fn strict_priority_then_fifo() {
        let (g, w) = gate();
        let low = g.enqueue(key(0, "f"), w.clone());
        let high = g.enqueue(key(5, "f"), w.clone());
        let low2 = g.enqueue(key(0, "f"), w.clone());
        assert!(high.is_head());
        assert!(!low.is_head());
        high.dispatched(1);
        assert!(low.is_head());
        assert!(!low2.is_head());
        assert!(g.blocks(0));
        assert!(!g.blocks(1));
    }

    #[test]
    fn flows_round_robin_within_band() {
        // Flow A floods 3 tickets before B's single one arrives; after one
        // A dispatch, B goes next (least recently served), not A's backlog.
        let (g, w) = gate();
        let a1 = g.enqueue(key(0, "A"), w.clone());
        let a2 = g.enqueue(key(0, "A"), w.clone());
        let _a3 = g.enqueue(key(0, "A"), w.clone());
        let b1 = g.enqueue(key(0, "B"), w.clone());
        assert!(a1.is_head()); // both never served: oldest ticket wins
        a1.dispatched(1);
        assert!(b1.is_head());
        b1.dispatched(1);
        assert!(a2.is_head());
    }

    #[test]
    fn depth_by_priority_counts_descending() {
        let (g, w) = gate();
        assert!(g.depth_by_priority().is_empty());
        let _low = g.enqueue(key(0, "a"), w.clone());
        let _high = g.enqueue(key(5, "a"), w.clone());
        let _high2 = g.enqueue(key(5, "b"), w.clone());
        let _negative = g.enqueue(key(-1, "a"), w.clone());
        let _low2 = g.enqueue(key(0, "b"), w.clone());
        assert_eq!(g.depth_by_priority(), vec![(5, 2), (0, 2), (-1, 1)]);
    }

    #[test]
    fn fairness_counts_tokens_not_requests() {
        let (g, w) = gate();
        let a1 = g.enqueue(key(0, "A"), w.clone());
        let a2 = g.enqueue(key(0, "A"), w.clone());
        let b: Vec<_> = (0..3).map(|_| g.enqueue(key(0, "B"), w.clone())).collect();
        a1.dispatched(1000);
        // B's 100-token requests all go before A's second 1000-token one.
        for t in b {
            assert!(t.is_head());
            t.dispatched(100);
        }
        assert!(a2.is_head());
        // A newcomer starts level with the least-served waiter, not at zero:
        // it ties with A (1000) and A's older ticket goes first.
        let c = g.enqueue(key(0, "C"), w.clone());
        assert!(a2.is_head());
        a2.dispatched(1000);
        assert!(c.is_head());
    }

    #[test]
    fn earliest_deadline_first_within_band() {
        let (g, w) = gate();
        let now = std::time::Instant::now();
        let at = |ms| Some(now + std::time::Duration::from_millis(ms));
        let plain = g.enqueue(key(0, "a"), w.clone());
        let late = g.enqueue(FlowKey { deadline: at(900), ..key(0, "b") }, w.clone());
        let soon = g.enqueue(FlowKey { deadline: at(100), ..key(0, "c") }, w.clone());
        let higher = g.enqueue(key(1, "d"), w.clone());
        assert!(higher.is_head()); // bands still come first
        higher.dispatched(1);
        assert!(soon.is_head());
        soon.dispatched(1);
        assert!(late.is_head());
        late.dispatched(1);
        assert!(plain.is_head());
    }

    #[test]
    fn dropped_ticket_leaves_queue() {
        let (g, w) = gate();
        let t1 = g.enqueue(key(0, "f"), w.clone());
        let t2 = g.enqueue(key(0, "f"), w.clone());
        drop(t1); // cancelled / timed out head
        assert!(t2.is_head());
        assert_eq!(g.depth(), 1);
        drop(t2);
        assert_eq!(g.depth(), 0);
        assert!(!g.blocks(i32::MIN));
    }

    #[test]
    fn flow_limits_cap_only_listed_flows_and_release_on_drop() {
        let limits = Arc::new(FlowLimits::parse("tenant-a=2, tenant-b=0").unwrap());
        let a1 = limits.try_acquire("tenant-a").unwrap();
        let _a2 = limits.try_acquire("tenant-a").unwrap();
        assert!(limits.try_acquire("tenant-a").is_none());
        assert!(limits.try_acquire("tenant-b").is_none());
        assert!(limits.try_acquire("anyone-else").is_some());
        drop(a1);
        assert!(limits.try_acquire("tenant-a").is_some());
        assert!(FlowLimits::parse("tenant-a").is_err());
        assert!(FlowLimits::parse("tenant-a=x").is_err());
    }

    #[test]
    fn token_budget_reserves_settles_and_refunds() {
        let limits = Arc::new(FlowLimits::default().with_budgets("a=600").unwrap());
        // Estimate 500, engine used 100: 400 goes back, 500 left.
        let mut h = limits.try_reserve("a", 500).unwrap();
        h.used = Some(100);
        drop(h);
        // A reply with no usage refunds the whole estimate.
        drop(limits.try_reserve("a", 300).unwrap());
        // Larger than what is left still runs, then the bucket is empty.
        let mut big = limits.try_reserve("a", 900).unwrap();
        big.used = Some(900);
        drop(big);
        let retry = limits.try_reserve("a", 1).err().unwrap();
        assert!((40..=42).contains(&retry), "{retry}"); // 400 short at 10 tokens/s
        assert!(limits.try_reserve("unlisted", 1_000_000).is_ok());
        assert_eq!(limits.label("a"), "a");
        assert_eq!(limits.label("unlisted"), "other");
    }

    #[test]
    fn peer_reports_share_caps_and_spend() {
        let a = Arc::new(FlowLimits::parse("t=3").unwrap().with_budgets("t=600").unwrap());
        let b = Arc::new(FlowLimits::parse("t=3").unwrap().with_budgets("t=600").unwrap());
        let _a1 = a.try_acquire("t").unwrap();
        let _a2 = a.try_acquire("t").unwrap();
        let _ = a.try_reserve("t", 600).map(|mut h| h.used = Some(700));
        b.apply_peer(a.take_report("a"));
        // Two of the cap of three run on the peer, so one slot is left here.
        let _b1 = b.try_acquire("t").unwrap();
        assert!(b.try_acquire("t").is_none());
        // The peer spent the whole budget, so this replica's bucket is empty.
        assert!(b.try_reserve("t", 1).is_err());
        // Spend is reported once, then drained.
        assert!(a.take_report("a").spent.values().all(|t| *t == 0.0));
    }

    #[test]
    fn between_reports_a_replica_spends_its_share_of_the_budget() {
        let a = Arc::new(FlowLimits::parse("").unwrap().with_budgets("t=600").unwrap());
        let b = Arc::new(FlowLimits::parse("").unwrap().with_budgets("t=600").unwrap());
        a.apply_peer(b.take_report("b"));
        b.apply_peer(a.take_report("a"));
        // 200-token requests on both: two each (800), not three each (1200).
        let held: Vec<_> = (0..3).filter_map(|_| a.try_reserve("t", 200).ok()).collect();
        assert_eq!(held.len(), 2);
    }

    #[test]
    fn between_reports_a_replica_takes_its_share_of_free_slots() {
        let a = Arc::new(FlowLimits::parse("t=4").unwrap());
        let b = Arc::new(FlowLimits::parse("t=4").unwrap());
        a.apply_peer(b.take_report("b"));
        b.apply_peer(a.take_report("a"));
        // Both idle at the last report: a burst on both runs 2 + 2, not 4 + 4.
        let held: Vec<_> = (0..4).filter_map(|_| a.try_acquire("t")).chain((0..4).filter_map(|_| b.try_acquire("t"))).collect();
        assert_eq!(held.len(), 4);
        // Without a live peer the whole cap is local again.
        let solo = Arc::new(FlowLimits::parse("t=4").unwrap());
        assert_eq!((0..5).filter_map(|_| solo.try_acquire("t")).collect::<Vec<_>>().len(), 4);
    }
}
