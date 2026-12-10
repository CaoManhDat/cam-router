//! Prefix store: block-level affinity index (llm-d approximate-style).
//!
//! Why blocks instead of one hash (single-hash lesson):
//! - One blake3 over the head is all-or-nothing: two prompts sharing 2000
//!   tokens but differing in the tail score ZERO, so the router sprays them
//!   and both backends recompute the shared prefill. Real workloads (system
//!   prompt + few-shot + varying user turn) live exactly in this partial zone.
//! - Block chain (llm-d `approx-prefix-cache-producer` analogue): split the
//!   head into 256-char blocks (~64 tokens by char-ratio, no tokenizer on
//!   the router), rolling-hash them. A request matching k of n blocks scores k/n and
//!   routes to the owner of the deepest matched block. Partial reuse counts.
//!
//! Key: chain hash `h[i]` = blake3(h[i-1] || block[i]), identifying the
//! prefix of length i+1 blocks. Value: owning backend + depth + stats.
//! Correctness note: chain hashes collide only if blake3 collides (negligible).
//!
//! Eviction: capacity `PREFIX_CAPACITY` block entries (default 100k, ~25 MB) + 5-min TTL, oldest-first on overflow.
//! Victims come from the backend holding the most entries (per-server quota:
//! a flooding backend can't evict a quiet backend's hot prefixes).
//! No backend event feedback (llm-d precise indexing would confirm/expire
//! via KV events; black-box here): a dead Pod's entries go stale and the
//! policy validates owners against the live snapshot.

use dashmap::DashMap;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
/// Max tracked block entries before oldest-first eviction. Up to 8 per
/// prompt head, so 100k tracks ~12k distinct prefixes fleet-wide.
const DEFAULT_CAPACITY: usize = 100_000;
/// Redis key lifetime for mirrored entries; local entries leave by capacity eviction.
const DEFAULT_TTL_SECS: u64 = 300;

/// Store TTL for cross-replica use (Redis EX mirrors local eviction).
pub(crate) fn store_ttl_secs() -> u64 {
    DEFAULT_TTL_SECS
}

/// One block-chain entry: who owns this exact prefix.
#[derive(Debug, Clone)]
pub struct BlockEntry {
    /// Backend id that served this prefix (owns it in KV-cache, presumably).
    pub backend_id: String,
    /// Snapshot index at record time (validated by id, not index).
    pub index: usize,
    /// Prefix length in blocks this hash identifies (1-based).
    pub depth: usize,
    /// Times this block-prefix was routed since insert.
    pub hits: u64,
    /// True once a backend event confirmed the speculative record.
    /// Speculative (unconfirmed) entries still route — confirmation only
    /// informs eviction preference and future tier weighting.
    pub confirmed: bool,
    /// Last time seen (TTL eviction).
    pub last_seen: Instant,
    /// The owner before the latest one. A hot prefix spilled past the load
    /// bound stays warm on both engines instead of migrating (kind
    /// many-prefix: one Zipf-hot prefix flipped owner 6 times in a run).
    pub prev: Option<String>,
}

impl BlockEntry {
    fn take_owner(&mut self, backend_id: &str, index: usize) {
        if self.backend_id != backend_id {
            self.prev = Some(std::mem::replace(&mut self.backend_id, backend_id.to_string()));
        }
        self.index = index;
    }

    /// `backend_id` no longer holds the block; the other owner, if any, keeps
    /// it. False when no owner is left.
    fn release(&mut self, backend_id: &str) -> bool {
        if self.prev.as_deref() == Some(backend_id) {
            self.prev = None;
        } else if self.backend_id == backend_id {
            let Some(other) = self.prev.take() else { return false };
            self.backend_id = other;
        }
        true
    }

    fn owned_by(&self, backend_id: &str) -> bool {
        self.backend_id == backend_id || self.prev.as_deref() == Some(backend_id)
    }
}

/// Thread-safe block index. Clone shares the underlying map (Arc), so
/// replicas of a handle — including the sync bus registration — observe the
/// same entries. (DashMap alone would snapshot on clone; the Arc avoids that.)
#[derive(Debug, Clone)]
pub struct PrefixStore {
    /// chain_hash -> entry. Arc-shared DashMap for lock-free hot-path reads.
    map: Arc<DashMap<String, BlockEntry>>,
    /// Backend-hash -> router-hash aliases, learned from `BlockStored`
    /// `token_ids`: real vLLM hashes its own way (sha256 over pickled
    /// `(parent, ids, extra)`), which the router cannot reproduce — and
    /// doesn't need to. Each stored event carries the token IDs alongside
    /// the hashes, so the router hashes the same IDs its own way and maps
    /// backend-hash -> router-hash positionally. Routing scores router
    /// hashes; confirmed entries are router hashes; removals translate
    /// through this table. Content-derived (backend-independent), so one
    /// global table: the same tokens hash the same everywhere.
    aliases: Arc<DashMap<String, String>>,
    /// Backend -> (decayed pick count, wall-clock ms of its latest pick), from
    /// own picks and peers' deltas: the fleet-wide tie-break for equal scores.
    picks: Arc<DashMap<String, (f64, u64)>>,
    capacity: usize,
}

/// KV block size from the engines' `BlockStored` events (0 = none yet):
/// request tokens chunk at the engine's width so the two chains meet.
static EVENT_BLOCK: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Half-life of the pick count: long enough to remember where a burst of
/// new sessions went, short enough to follow a shift in traffic.
const PICK_HALF_LIFE_MS: f64 = 10_000.0;

fn decayed(count: f64, from_ms: u64, to_ms: u64) -> f64 {
    count * 0.5f64.powf(to_ms.saturating_sub(from_ms) as f64 / PICK_HALF_LIFE_MS)
}

/// Wall-clock ms: comparable across replicas, unlike `Instant`.
pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Tokens per engine KV block: learned from events, else `VLLM_BLOCK_IDS`.
pub fn engine_block_tokens() -> usize {
    match EVENT_BLOCK.load(std::sync::atomic::Ordering::Relaxed) {
        0 => crate::tokenize::block_ids(),
        n => n,
    }
}

impl Default for PrefixStore {
    fn default() -> Self {
        let capacity = std::env::var("PREFIX_CAPACITY").ok().and_then(|v| v.parse().ok());
        Self::new(capacity.filter(|&n| n > 0).unwrap_or(DEFAULT_CAPACITY))
    }
}

impl PrefixStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            map: Arc::new(DashMap::new()),
            aliases: Arc::new(DashMap::new()),
            picks: Arc::new(DashMap::new()),
            capacity,
        }
    }

    /// Rolling chain hashes for the prompt head. `hashes[i]` identifies the
    /// prefix of the first i+1 blocks. Deterministic: same prefix -> same chain.
    /// Tokenizer-aware (16-token blocks when `TOKENIZER_PATH` loaded, else
    /// 256-char fallback) via `tokenize::chain_hashes_routed`.
    /// Engine token IDs of the request (`TOKENIZE_REMOTE`) win: they are
    /// the exact tokens the engine caches and reports in `BlockStored`.
    pub fn chain_hashes(prompt_head: &str) -> Vec<String> {
        let filter = crate::state::registry::REQUEST_FILTER.try_with(|f| (f.salt.clone(), f.tokens.clone(), f.lora.clone()));
        let (salt, ids, lora) = filter.unwrap_or_default();
        let root = crate::chain::scope_root(lora.as_deref(), salt.as_deref());
        let dense = if let Some(ids) = ids {
            crate::chain::chain_hashes_tokens_from(&root, &ids.chunks(engine_block_tokens()).collect::<Vec<_>>())
        } else if let Some(blocks) = crate::tokenize::token_blocks(prompt_head) {
            crate::chain::chain_hashes_tokens_from(&root, &blocks)
        } else if salt.is_some() {
            return Vec::new(); // char chains cannot carry a salt: load-only routing
        } else {
            // Char chains only ever meet the mock's char chains: no LoRA there.
            return crate::tokenize::chain_hashes_routed(prompt_head);
        };
        crate::chain::checkpoints(dense)
    }

    /// Deepest block-prefix owned by `backend_id`, as (depth, ratio), over a
    /// checkpoint chain (`chain_hashes`). Ratio = matched / deepest
    /// checkpoint depth: 1.0 full reuse, 0.0 nothing shared.
    pub fn match_for(&self, hashes: &[String], backend_id: &str) -> (usize, f32) {
        if hashes.is_empty() {
            return (0, 0.0);
        }
        // Deepest first: the longest shared prefix dominates the score.
        for (d, h) in hashes.iter().enumerate().rev() {
            if let Some(e) = self.map.get(h) {
                if e.owned_by(backend_id) {
                    let depth = crate::chain::checkpoint_depth(d);
                    let total = crate::chain::checkpoint_depth(hashes.len() - 1);
                    return (depth, depth as f32 / total as f32);
                }
            }
        }
        (0, 0.0)
    }


    /// `backend_id` was picked at wall-clock `ms` (here or on a peer).
    pub fn note_pick(&self, backend_id: &str, ms: u64) {
        let mut e = self.picks.entry(backend_id.to_string()).or_insert((0.0, ms));
        let at = e.1.max(ms);
        *e = (decayed(e.0, e.1, at) + 1.0, at);
    }

    /// Picks on `backend_id` by any replica, decayed to `now_ms`.
    pub fn recent_picks(&self, backend_id: &str, now_ms: u64) -> f64 {
        self.picks.get(backend_id).map(|e| decayed(e.0, e.1, now_ms)).unwrap_or(0.0)
    }

    /// Speculative record (llm-d calls this speculative indexing): after a
    /// routing decision, assume the chosen backend will host ALL chain
    /// prefixes of this prompt and take ownership. The next identical or
    /// partially-overlapping prompt then matches. The latest writer owns the
    /// block and the one before stays as second owner (`BlockEntry::prev`).
    ///
    /// Lock discipline: short-lived guards only, never `len()` under an entry
    /// guard (DashMap shard deadlock — hung a bench once, don't repeat).
    pub fn record_chain(&self, hashes: &[String], backend_id: &str, index: usize) {
        if hashes.is_empty() {
            return;
        }
        if self.map.len() + hashes.len() >= self.capacity {
            self.evict_oldest();
        }
        let now = Instant::now();
        for (d, h) in hashes.iter().enumerate() {
            if let Some(mut e) = self.map.get_mut(h) {
                e.take_owner(backend_id, index);
                e.depth = crate::chain::checkpoint_depth(d);
                e.hits += 1;
                e.last_seen = now;
            } else {
                self.map.insert(
                    h.clone(),
                    BlockEntry {
                        backend_id: backend_id.to_string(),
                        index,
                        depth: crate::chain::checkpoint_depth(d),
                        hits: 1,
                        confirmed: false,
                        last_seen: now,
                        prev: None,
                    },
                );
            }
        }
        // Cross-replica publish (no-op when REDIS_URL is unset): one channel
        // send, never blocks the hot path. See prefix_sync for the protocol.
        let ms = now_ms();
        let batch: Vec<crate::prefix_sync::Delta> = hashes
            .iter()
            .enumerate()
            .map(|(d, h)| crate::prefix_sync::Delta {
                h: h.clone(),
                b: backend_id.to_string(),
                i: index,
                d: crate::chain::checkpoint_depth(d),
                ms,
            })
            .collect();
        crate::prefix_sync::try_publish(batch);
    }

    /// Apply one cross-replica delta: same overwrite semantics as
    /// [`Self::record_chain`] for a single hash. Receivers stamp local now
    /// (TTL is per-replica liveness; Redis EX bounds global lifetime).
    pub fn apply_remote(&self, hash: &str, backend_id: &str, index: usize, depth: usize) {
        let now = Instant::now();
        if let Some(mut e) = self.map.get_mut(hash) {
            e.take_owner(backend_id, index);
            e.depth = depth;
            e.hits += 1;
            e.last_seen = now;
        } else {
            if self.map.len() >= self.capacity {
                self.evict_oldest();
            }
            self.map.insert(
                hash.to_string(),
                BlockEntry { backend_id: backend_id.to_string(), index, depth, hits: 1, confirmed: false, last_seen: now, prev: None },
            );
        }
    }

    /// White-box confirm: backend events prove these hashes are hosted.
    /// Returns entries touched. Missing hashes are inserted confirmed
    /// (event arrived before any speculative record).
    pub fn confirm_chain(&self, hashes: &[String], backend_id: &str, index: usize) -> usize {
        self.confirm_chain_at(hashes, backend_id, index, 0)
    }

    /// `confirm_chain` for a chain that starts `depth0` blocks deep.
    fn confirm_chain_at(&self, hashes: &[String], backend_id: &str, index: usize, depth0: usize) -> usize {
        if hashes.is_empty() {
            return 0;
        }
        let now = Instant::now();
        let mut n = 0;
        for (d, h) in hashes.iter().enumerate() {
            if let Some(mut e) = self.map.get_mut(h) {
                e.take_owner(backend_id, index);
                e.depth = depth0 + d + 1;
                e.hits += 1;
                e.confirmed = true;
                e.last_seen = now;
            } else {
                if self.map.len() >= self.capacity {
                    self.evict_oldest();
                }
                self.map.insert(
                    h.clone(),
                    BlockEntry {
                        backend_id: backend_id.to_string(),
                        index,
                        depth: depth0 + d + 1,
                        hits: 1,
                        confirmed: true,
                        last_seen: now,
                        prev: None,
                    },
                );
            }
            n += 1;
        }
        n
    }


    /// White-box confirm for foreign (backend-native) hashes: chunk the
    /// event's `token_ids` by `block_size`, hash the same IDs the router's
    /// way, learn backend-hash -> router-hash aliases positionally, and
    /// confirm the router chain. Returns entries touched. Falls back to
    /// raw confirm when the shapes don't line up (fail-open).
    pub fn confirm_foreign(
        &self,
        their_hashes: &[String],
        parent: Option<&str>,
        root: &str,
        token_ids: &[u32],
        block_size: usize,
        backend_id: &str,
        index: usize,
    ) -> usize {
        if block_size == 0 || token_ids.is_empty() {
            return self.confirm_chain(their_hashes, backend_id, index);
        }
        EVENT_BLOCK.store(block_size, std::sync::atomic::Ordering::Relaxed);
        let blocks: Vec<&[u32]> =
            token_ids.chunks(block_size).filter(|c| c.len() == block_size).collect();
        if blocks.is_empty() {
            return self.confirm_chain(their_hashes, backend_id, index);
        }
        // Continuation blocks chain on from their parent; an unknown parent
        // (evicted, or stored before we subscribed) can't be placed.
        let (prev, depth0) = match parent {
            None => (root.to_string(), 0),
            Some(p) => {
                let Some(our) = self.aliases.get(p).map(|e| e.value().clone()) else { return 0 };
                let Some(depth) = self.map.get(&our).map(|e| e.depth) else { return 0 };
                (our, depth)
            }
        };
        let ours = crate::chain::chain_hashes_tokens_from(&prev, &blocks);
        for (their, our) in their_hashes.iter().zip(ours.iter()) {
            self.aliases.insert(their.clone(), our.clone());
        }
        self.confirm_chain_at(&ours, backend_id, index, depth0)
    }

    /// `backend_id` evicted these foreign hashes: translate through learned
    /// aliases, plus the raw hash itself (legacy path where hashes were
    /// confirmed as-is). A second owner keeps the block. Returns entries removed.
    pub fn remove_foreign(&self, hashes: &[String], backend_id: &str) -> usize {
        let mut n = 0;
        for h in hashes {
            let our = self.aliases.get(h).map(|v| v.clone());
            for key in our.iter().chain(std::iter::once(h)) {
                if self.map.remove_if_mut(key, |_, e| !e.release(backend_id)).is_some() {
                    n += 1;
                    // Other engines publish the same hash: keep the alias while one still owns it.
                    self.aliases.remove(h);
                }
            }
        }
        n
    }

    /// Alias count (introspection for tests/logs).
    #[cfg(test)]
    pub fn alias_count(&self) -> usize {
        self.aliases.len()
    }

    /// Drop everything owned by `backend_id` (evicted / wiped / gone).
    /// Returns entries removed.
    /// A block the backend shared with a second owner stays, with that owner.
    pub fn expire_backend(&self, backend_id: &str) -> usize {
        let before = self.map.len();
        self.picks.remove(backend_id);
        self.map.retain(|_, e| e.release(backend_id));
        before - self.map.len()
    }

    /// Speculative TTL (llm-d: confirm or expire): drop unconfirmed entries
    /// idle longer than `ttl`. Only meaningful with KV events on, where a
    /// real store is confirmed within moments; returns entries dropped.
    pub fn expire_unconfirmed(&self, ttl: std::time::Duration) -> usize {
        let before = self.map.len();
        self.map.retain(|_, e| e.confirmed || e.last_seen.elapsed() < ttl);
        before - self.map.len()
    }

    /// Confirmed entries (have backend-event backing, not just speculative).
    #[cfg(test)]
    pub fn confirmed_count(&self) -> usize {
        self.map.iter().filter(|r| r.value().confirmed).count()
    }


    /// Number of tracked block entries (bench dump + future gauge).
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Evict ~10% oldest. Linear scan, runs only near capacity (rare).
    /// White-box preference: unconfirmed (speculative-only) entries go
    /// first; confirmed entries are backend-proven and kept longer.
    /// Per-server quota: victims come from the backend holding the most
    /// entries, so a flooding backend can't evict a quiet backend's hot
    /// prefixes (global-oldest would let it).
    fn evict_oldest(&self) {
        use std::collections::HashMap;
        let mut counts: HashMap<String, usize> = HashMap::new();
        let mut all: Vec<(String, String, Instant, bool)> = Vec::new();
        for r in self.map.iter() {
            counts
                .entry(r.value().backend_id.clone())
                .and_modify(|c| *c += 1)
                .or_insert(1);
            all.push((
                r.key().clone(),
                r.value().backend_id.clone(),
                r.value().last_seen,
                r.value().confirmed,
            ));
        }
        let heaviest = counts
            .into_iter()
            .max_by_key(|(_, c)| *c)
            .map(|(b, _)| b);
        let Some(top) = heaviest else { return };
        let mut victims: Vec<(String, Instant, bool)> = all
            .into_iter()
            .filter(|(_, b, _, _)| *b == top)
            .map(|(k, _, t, c)| (k, t, c))
            .collect();
        victims.sort_by_key(|(_, t, c)| (*c, *t));
        let n = (self.map.len() / 10).max(1);
        for (k, _, _) in victims.into_iter().take(n) {
            self.map.remove(&k);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spilled_prefix_keeps_its_previous_owner() {
        let s = PrefixStore::new(1000);
        let h = PrefixStore::chain_hashes(&"hot-prefix ".repeat(80));
        s.record_chain(&h, "a", 0);
        s.record_chain(&h, "b", 1);
        assert_eq!(s.match_for(&h, "a").1, 1.0);
        assert_eq!(s.match_for(&h, "b").1, 1.0);
        s.record_chain(&h, "c", 2);
        assert_eq!(s.match_for(&h, "a").1, 0.0, "only the two latest owners match");
        assert_eq!(s.match_for(&h, "b").1, 1.0);
    }

    #[test]
    fn expiring_one_owner_keeps_the_other() {
        let s = PrefixStore::new(1000);
        let h = PrefixStore::chain_hashes(&"hot-prefix ".repeat(80));
        s.record_chain(&h, "a", 0);
        s.record_chain(&h, "b", 1);
        assert_eq!(s.expire_backend("b"), 0);
        assert_eq!(s.match_for(&h, "a").1, 1.0);
        assert_eq!(s.match_for(&h, "b").1, 0.0);
        assert_eq!(s.expire_backend("a"), h.len());
    }

    #[test]
    fn chain_is_prefix_rolling() {
        // Same head + different tail: first hashes equal, tail diverges.
        let a = "a".repeat(600);
        let b = format!("{}{}", "a".repeat(300), "b".repeat(300));
        let ha = PrefixStore::chain_hashes(&a);
        let hb = PrefixStore::chain_hashes(&b);
        assert_eq!(ha.len(), 3); // 600 chars / 256 = 3 blocks
        assert_eq!(ha[0], hb[0]); // block0 identical ("a"*256)
        assert_ne!(ha[1], hb[1]); // block1 diverges
    }

    #[test]
    fn sessions_sharing_a_long_system_prompt_stay_apart() {
        // Agent traffic: a system prompt longer than any fixed head, then
        // per-session history. Each session's next turn must match the
        // backend that served its previous turn deeper than any other.
        let store = PrefixStore::new(10_000);
        let system = "tools and rules ".repeat(256); // 4096 chars = 16 blocks
        let turn = |s: &str, n: usize| {
            let history: String = (1..=n).map(|t| format!("{s} turn {t}. ").repeat(40)).collect();
            format!("{system}{history}")
        };
        store.record_chain(&PrefixStore::chain_hashes(&turn("alice", 3)), "a", 0);
        store.record_chain(&PrefixStore::chain_hashes(&turn("bob", 3)), "b", 1);
        let next = PrefixStore::chain_hashes(&turn("alice", 4));
        let (on_a, _) = store.match_for(&next, "a");
        let (on_b, _) = store.match_for(&next, "b");
        assert!(on_a > 16, "alice's history matched past the system prompt: {on_a}");
        assert!(on_a > on_b, "alice -> a ({on_a}) beats b ({on_b})");
    }

    #[test]
    fn eviction_takes_from_heaviest_backend() {
        let s = PrefixStore::new(11);
        // Flood backend owns 8, quiet owns 2 (all unconfirmed).
        for i in 0..8 {
            s.record_chain(&[format!("flood-{i}")], "flood", 0);
        }
        for i in 0..2 {
            s.record_chain(&[format!("quiet-{i}")], "quiet", 0);
        }
        assert_eq!(s.len(), 10);
        // One more insert trips capacity: the victim comes from flood.
        s.record_chain(&["new-0".to_string()], "quiet", 0);
        assert_eq!(s.len(), 10);
        // Quiet backend keeps everything (2 old + 1 new).
        for h in ["quiet-0", "quiet-1", "new-0"] {
            assert_eq!(s.match_for(&[h.to_string()], "quiet").0, 1, "{h} evicted");
        }
        // Flood backend donated the victim.
        let flood_left: usize = (0..8)
            .filter(|i| s.match_for(&[format!("flood-{i}")], "flood").0 > 0)
            .count();
        assert_eq!(flood_left, 7);
    }

    #[test]
    fn partial_match_scores_between_0_and_1() {
        let store = PrefixStore::new(1000);
        let full = "p".repeat(1024); // 4 blocks
        let hashes = PrefixStore::chain_hashes(&full);
        store.record_chain(&hashes, "a", 0);
        // Same request: full match.
        let (d, r) = store.match_for(&hashes, "a");
        assert_eq!((d, r), (4, 1.0));
        // Shares first 2 blocks only: partial 0.5.
        let part = format!("{}{}", "p".repeat(512), "q".repeat(512));
        let hp = PrefixStore::chain_hashes(&part);
        let (d2, r2) = store.match_for(&hp, "a");
        assert_eq!(d2, 2);
        assert!((r2 - 0.5).abs() < 1e-6);
        // Other backend: zero.
        assert_eq!(store.match_for(&hp, "b"), (0, 0.0));
    }

    #[test]
    fn unconfirmed_entries_expire_confirmed_stay() {
        let s = PrefixStore::default();
        let h = PrefixStore::chain_hashes(&"y".repeat(600));
        let salted = crate::state::registry::RequestFilter { salt: Some("t".into()), ..Default::default() };
        let none = crate::state::registry::REQUEST_FILTER.sync_scope(salted, || PrefixStore::chain_hashes(&"y".repeat(600)));
        assert!(none.is_empty(), "salted requests stay out of the shared index");
        s.record_chain(&h, "be-1", 0);
        s.confirm_chain(&h[..1], "be-1", 0);
        assert_eq!(s.expire_unconfirmed(std::time::Duration::from_secs(60)), 0);
        let (total, kept) = (s.len(), s.confirmed_count());
        assert!(total > kept && kept > 0);
        assert_eq!(s.expire_unconfirmed(std::time::Duration::ZERO), total - kept);
        assert_eq!(s.len(), kept);
    }
}
