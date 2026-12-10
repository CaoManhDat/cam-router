//! Composable Filter -> Score -> Pick pipeline (llm-d scheduler shape).
//!
//! llm-d runs every request through filters, then a weighted sum of
//! scorers each normalized to 0–1, then a picker. The other cam-router
//! policies hardwire one scorer each; this one composes them from a spec
//! carried in the policy string itself, so it works unchanged in YAML,
//! `POLICY` env, profiles, and the pool CR (hot-reloadable):
//!
//! ```text
//! pipeline                                   # defaults: prefix=3,queue=2,pick=max
//! pipeline:prefix=1,queue=1,gate=0.8         # explicit scorers replace the defaults
//! pipeline:prefix=2,tokens=1,pick=random
//! pipeline:preset=strict,kv=3                # preset base, later keys override
//! ```
//!
//! Stages:
//! - **Filters.** Health + utilization caps are always on (the
//!   `selectable_snapshot_capped` snapshot, with its panic-mode fail-open).
//!   `gate=<0..1>` adds the prefix-affinity filter: keep only backends with
//!   match_ratio >= gate; empty sticky set fails open to everyone.
//! - **Scorers** (each 0–1, higher = better, normalized over the filtered
//!   candidates, then `Σ w_i·s_i / Σ w_i`):
//!   - `prefix`: llm-d dual-term curve
//!     `(1-pabs)·ratio + pabs·min(1, matched_tokens/pscale)²`. `ratio` is
//!     matched/total blocks; the absolute term rewards long shared
//!     prefixes over short prompts that match "100%" of very little.
//!     Defaults `pabs=0.3`, `pscale=256`: a chat's turn 1 (62 % matched)
//!     stays on its owner through a moderate queue gap (see `Default`).
//!   - `queue`: floored min-max, `1 - (load - min)/max(qfloor, max - min)`
//!     over the candidates. Plain min-max (llm-d) turns a one-request
//!     difference into the full weight, which outvoted partial prefix
//!     matches and dropped skewed hit-rate to round-robin level in the
//!     first bench (0.906 vs 0.969, `bench-results/pipeline`). The old
//!     cap-relative form (`1 - load/(2·mean+1)`) overcorrected: under
//!     overload a pod 16 requests ahead lost only ~half the weight, so
//!     partial matches kept piling onto it (h2h overload p95 640-755ms vs
//!     llm-d ~330ms, one pod at 3x another's share). The floor keeps small
//!     gaps gentle; a pile-up of `qfloor`+ costs the full weight. Default
//!     `qfloor=2` (h2h sweep 8/4/2/1 on 4-slot sims: 8 left a pod idle in
//!     `partial`, p50 86-96ms; 2 spread evenly, p50 58ms, same hit rate).
//!     The floor also scales with load: `max(qfloor, qscale x mean load)`,
//!     default `qscale=1`. A 2-request gap matters on a 4-slot sim but is
//!     noise on a vLLM engine batching 8+; a fixed floor of 2 there broke
//!     cache affinity over noise (2x A6000: llm-d +16 % req/s; Metal:
//!     hit 0.81-0.90 run to run). Scaled: Metal multiturn 0.900 hit every
//!     run, req/s +7 % over llm-d. `qscale=0` restores the fixed floor.
//!     A backend whose scrape shows waiting requests counts at most its
//!     running batch toward that mean, so queue-depth gaps stay costly.
//!   - `tokens`: min-max inverse of estimated inflight prompt tokens
//!     (token-load scorer).
//!   - `kv`: `1 - kv_cache_usage_perc` (kv-cache-utilization scorer; fresh
//!     scrape only, missing = 1.0 so absent data never looks pressured).
//!   - `tier`: device-resident (HBM) cached-token fraction.
//! - **Pickers.** `max`: argmax, exact ties broken by fewest recent picks
//!   on any replica (10 s half-life; peers' picks arrive with their prefix
//!   deltas), then least-recently-picked: spreads cold bursts instead of
//!   piling onto the earliest backend, and evens out a collision.
//!   `random`: A-Res lottery over the final scores (llm-d
//!   weighted-random-picker); all-zero scores draw uniformly.
//!
//! The winner's chain is recorded speculatively (same as
//! `prefix_affinity`) whenever the prefix scorer or gate is active.

use super::{capacity_scaled, effective_load, Decision, Policy};
use crate::{prefix_store::PrefixStore, state::Registry};
use dashmap::DashMap;
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::sync::{
    atomic::{AtomicU64, Ordering as AO},
    Mutex,
};

/// Final-score tolerance for "exact tie" in the max picker.
const TIE_EPS: f32 = 1e-6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Picker {
    Max,
    Random,
}

/// Parsed pipeline spec. `Copy` so it rides the policy string with no
/// config-struct plumbing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PipelineSpec {
    pub prefix: f32,
    pub queue: f32,
    pub tokens: f32,
    pub kv: f32,
    pub tier: f32,
    /// vllm-router kv_aware cost: (uncached + in-flight tokens) x (load + 1).
    pub cost: f32,
    /// Affinity-gate threshold (0 = filter off).
    pub gate: f32,
    /// Weight of the absolute-length term in the prefix score (0..1).
    pub pabs: f32,
    /// Matched tokens at which the absolute term saturates.
    pub pscale: f32,
    /// Queue-scorer span floor: a load gap of `qfloor` requests costs the
    /// full queue weight; smaller gaps cost proportionally less.
    pub qfloor: f32,
    /// The floor grows to `qscale` x the candidates' mean load, so the
    /// gap that counts as "busy" is relative to how busy engines are.
    pub qscale: f32,
    pub picker: Picker,
}

impl Default for PipelineSpec {
    /// Cache-first, load-second: a full prefix match (3) always beats the
    /// queue score (2), so load moves only cold and partial matches. kv is
    /// off: it measures load a second time, and with queue it outvoted
    /// full matches on KV-full engines, moving prefixes and thrashing both
    /// caches (Metal many-prefix: 1 run in 5 at hit 0.81 with kv=2, 13 of
    /// 13 at 0.86-0.89 without; `bench-results/mac-metal-trace*`).
    /// pabs=0.3 at pscale=256: a long partial match (a chat's turn 1, 62 %
    /// matched) scored 0.375 vs an idle peer's 0.4 and moved, leaving one
    /// engine a 17th session that thrashed (kind multiturn 55-57 req/s in
    /// 1-2 runs of 3; with it 65 in 6 of 6). Short shared prefixes gain
    /// little, so pile-ups still spill.
    fn default() -> Self {
        Self {
            prefix: 3.0,
            queue: 2.0,
            tokens: 0.0,
            kv: 0.0,
            tier: 0.0,
            cost: 0.0,
            gate: 0.0,
            pabs: 0.3,
            pscale: 256.0,
            qfloor: 2.0,
            qscale: 1.0,
            picker: Picker::Max,
        }
    }
}

/// Named base specs approximating the standalone policies (so a profile can
/// migrate to the pipeline without re-deriving weights).
const PRESETS: &[&str] = &["affinity", "strict", "load", "tokens", "lottery", "cache", "cost"];

/// Preset names accepted by `preset=<name>`.
pub fn presets() -> &'static [&'static str] {
    PRESETS
}

fn weight(key: &str, val: &str) -> Result<f32, String> {
    let x: f32 = val.parse().map_err(|_| format!("bad number for `{key}`: `{val}`"))?;
    if !x.is_finite() || x < 0.0 {
        return Err(format!("`{key}` must be a finite number >= 0, got `{val}`"));
    }
    Ok(x)
}

/// The full spec in `parse` syntax, so a reading round-trips.
impl std::fmt::Display for PipelineSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pick = match self.picker {
            Picker::Max => "max",
            Picker::Random => "random",
        };
        write!(
            f,
            "prefix={},queue={},tokens={},kv={},tier={},cost={},gate={},pabs={},pscale={},qfloor={},qscale={},pick={pick}",
            self.prefix, self.queue, self.tokens, self.kv, self.tier, self.cost,
            self.gate, self.pabs, self.pscale, self.qfloor, self.qscale
        )
    }
}

impl PipelineSpec {
    /// Base spec for a preset name; `None` if unknown.
    fn from_preset(name: &str) -> Option<Self> {
        let base = Self::default();
        Some(match name {
            "affinity" => base,
            "strict" => Self { gate: 0.8, ..base },
            "load" => Self { prefix: 0.0, queue: 1.0, kv: 0.0, ..base },
            "tokens" => Self { prefix: 0.0, queue: 0.0, tokens: 1.0, kv: 0.0, ..base },
            "lottery" => Self { picker: Picker::Random, ..base },
            "cache" => Self { prefix: 1.0, queue: 0.0, kv: 0.0, pabs: 0.5, ..base },
            "cost" => Self { prefix: 0.0, queue: 0.0, cost: 1.0, ..base },
            _ => return None,
        })
    }

    /// Parse `k=v,k=v`. Empty = defaults. Without a preset, any scorer weight
    /// given makes the scorer set exactly what was given (unlisted scorers =
    /// 0); otherwise default weights apply. A `preset=<name>` first key sets
    /// the whole base spec instead, and later keys override individual fields
    /// (scorers keep their preset weights unless explicitly listed).
    pub fn parse(raw: &str) -> Result<Self, String> {
        let defaults = Self::default();
        let mut out = Self { prefix: 0.0, queue: 0.0, tokens: 0.0, kv: 0.0, tier: 0.0, cost: 0.0, ..defaults };
        let mut preset_given = false;
        let mut scorers_given = false;
        let mut seen_any = false;
        for part in raw.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let (k, v) = part
                .split_once('=')
                .ok_or_else(|| format!("expected key=value, got `{part}`"))?;
            let (k, v) = (k.trim(), v.trim());
            match k {
                "preset" => {
                    // The preset sets every field, so anything before it would
                    // be silently clobbered — reject instead of guessing.
                    if seen_any {
                        return Err("preset must come first".into());
                    }
                    out = Self::from_preset(v).ok_or_else(|| {
                        format!("unknown preset `{v}` ({})", presets().join(" | "))
                    })?;
                    preset_given = true;
                }
                "prefix" => {
                    out.prefix = weight(k, v)?;
                    scorers_given = true;
                }
                "queue" => {
                    out.queue = weight(k, v)?;
                    scorers_given = true;
                }
                "tokens" => {
                    out.tokens = weight(k, v)?;
                    scorers_given = true;
                }
                "kv" => {
                    out.kv = weight(k, v)?;
                    scorers_given = true;
                }
                "tier" => {
                    out.tier = weight(k, v)?;
                    scorers_given = true;
                }
                "cost" => {
                    out.cost = weight(k, v)?;
                    scorers_given = true;
                }
                "gate" => out.gate = weight(k, v)?.min(1.0),
                "pabs" => out.pabs = weight(k, v)?.min(1.0),
                "pscale" => {
                    out.pscale = weight(k, v)?;
                    if out.pscale <= 0.0 {
                        return Err("`pscale` must be > 0".into());
                    }
                }
                "qfloor" => {
                    out.qfloor = weight(k, v)?;
                    if out.qfloor <= 0.0 {
                        return Err("`qfloor` must be > 0".into());
                    }
                }
                "qscale" => out.qscale = weight(k, v)?,
                "pick" => {
                    out.picker = match v {
                        "max" => Picker::Max,
                        "random" => Picker::Random,
                        _ => return Err(format!("unknown picker `{v}` (max | random)")),
                    }
                }
                _ => return Err(format!("unknown key `{k}`")),
            }
            seen_any = true;
        }
        if !preset_given && !scorers_given {
            out.prefix = defaults.prefix;
            out.queue = defaults.queue;
            out.tokens = defaults.tokens;
            out.kv = defaults.kv;
            out.tier = defaults.tier;
            out.cost = defaults.cost;
        }
        if out.total() <= 0.0 {
            return Err("all scorer weights are zero".into());
        }
        Ok(out)
    }

    fn total(&self) -> f32 {
        self.prefix + self.queue + self.tokens + self.kv + self.tier + self.cost
    }

    fn needs_chain(&self) -> bool {
        self.prefix > 0.0 || self.gate > 0.0 || self.cost > 0.0
    }
}

/// Approximate tokens per routing block: real KV block size when the
/// tokenizer is loaded, else 256-char blocks at ~4 chars/token.
fn tokens_per_block() -> f32 {
    let engine_tokens = crate::state::registry::REQUEST_FILTER.try_with(|f| f.tokens.is_some()).unwrap_or(false);
    if engine_tokens {
        crate::prefix_store::engine_block_tokens() as f32
    } else if crate::tokenize::is_active() {
        crate::tokenize::block_ids() as f32
    } else {
        (crate::chain::BLOCK_CHARS / 4) as f32
    }
}

/// llm-d dual-term prefix score (0..1).
fn prefix_score(ratio: f32, depth: usize, pabs: f32, pscale: f32) -> f32 {
    if pabs <= 0.0 {
        return ratio;
    }
    let abs = (depth as f32 * tokens_per_block() / pscale).min(1.0);
    (1.0 - pabs) * ratio + pabs * abs * abs
}

/// vllm-router kv_aware cost per candidate, `(new prompt tokens + uncached
/// tokens still prefilling) x (load + 1)`, scored `min / cost`: cheapest = 1.0.
fn cost_scores(new_tokens: &[f64], active: &[f64], loads: &[f64]) -> Vec<f32> {
    let costs: Vec<f64> =
        (0..loads.len()).map(|j| (new_tokens[j] + active[j]).max(1.0) * (loads[j] + 1.0)).collect();
    let lo = costs.iter().cloned().fold(f64::INFINITY, f64::min);
    costs.iter().map(|c| (lo / c) as f32).collect()
}

/// Min-max inverse: lowest value -> 1.0, highest -> 0.0, all equal -> 1.0.
fn min_max_inverse(vals: &[f64]) -> Vec<f32> {
    let lo = vals.iter().cloned().fold(f64::INFINITY, f64::min);
    let hi = vals.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    if !(hi - lo > f64::EPSILON) {
        return vec![1.0; vals.len()];
    }
    vals.iter().map(|v| ((hi - v) / (hi - lo)) as f32).collect()
}

/// Floored min-max inverse: `1 - (v - min)/max(floor, max - min)`. Small
/// gaps stay small; a gap of `floor`+ requests spans the full 0..1 range.
fn floored_min_max_inverse(vals: &[f64], floor: f64) -> Vec<f32> {
    const FLOOR_MIN: f64 = 1e-9;
    let floor = floor.max(FLOOR_MIN);
    let lo = vals.iter().cloned().fold(f64::INFINITY, f64::min);
    let hi = vals.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let span = floor.max(hi - lo);
    vals.iter().map(|v| (1.0 - (v - lo) / span).clamp(0.0, 1.0) as f32).collect()
}

#[derive(Debug)]
pub struct Pipeline {
    spec: PipelineSpec,
    store: PrefixStore,
    /// Decision sequence + last pick per backend (max-picker tie-break).
    seq: AtomicU64,
    last: DashMap<String, u64>,
    /// Serializes the tie-break read and record: four simultaneous cold
    /// arrivals all saw "never picked" and split 3:1 (Metal multiturn).
    pick: Mutex<()>,
    rng: Mutex<StdRng>,
}

impl Pipeline {
    pub fn new(spec: PipelineSpec) -> Self {
        Self::build(spec, StdRng::from_entropy())
    }

    #[cfg(test)]
    pub fn with_seed(spec: PipelineSpec, seed: u64) -> Self {
        Self::build(spec, StdRng::seed_from_u64(seed))
    }

    fn build(spec: PipelineSpec, rng: StdRng) -> Self {
        let s = Self {
            spec,
            store: PrefixStore::default(),
            // Starts at 1 so never-picked (missing -> 0) sorts first.
            seq: AtomicU64::new(1),
            last: DashMap::new(),
            pick: Mutex::new(()),
            rng: Mutex::new(rng),
        };
        if spec.needs_chain() {
            crate::prefix_sync::maybe_attach(&s.store);
        }
        s
    }

    pub fn spec(&self) -> PipelineSpec {
        self.spec
    }

    fn last_pick(&self, id: &str) -> u64 {
        self.last.get(id).map(|v| *v).unwrap_or(0)
    }
}

// shortcut: fixed factors, make them spec fields if a workload needs tuning.
// 3x on 4+ backends: at 2x, many-prefix bursts spilled 25-35% of prefixes to a
// second replica (mock hit 0.949 -> 0.932-0.943, kind 0.914 -> 0.894). An owner
// holding everything sits at exactly k x mean, so 2-3 backends keep 2x to spill.
const LOAD_BOUND: f64 = 3.0;
const LOAD_BOUND_SMALL: f64 = 2.0;

impl Policy for Pipeline {
    fn select(&self, registry: &Registry, prompt_head: &str, _is_stream: bool, cap: usize) -> Option<Decision> {
        let spec = self.spec;
        // Filter 1+2: health + utilization caps (panic-mode fail-open).
        let snap = registry.selectable_snapshot_capped(cap);
        if snap.is_empty() {
            return None;
        }
        let hashes = if spec.needs_chain() { PrefixStore::chain_hashes(prompt_head) } else { Vec::new() };
        let matches: Vec<(usize, f32)> = snap
            .iter()
            .map(|b| if hashes.is_empty() { (0, 0.0) } else { self.store.match_for(&hashes, &b.id) })
            .collect();
        let ratios: Vec<f32> = matches.iter().map(|m| m.1).collect();

        // Filter 3: affinity gate, fail-open when nobody is sticky.
        let mut cand: Vec<usize> = (0..snap.len()).collect();
        if spec.gate > 0.0 && !hashes.is_empty() {
            let sticky: Vec<usize> = cand.iter().cloned().filter(|&i| ratios[i] >= spec.gate).collect();
            if !sticky.is_empty() {
                cand = sticky;
            }
        }

        // Score: each scorer 0..1 over the candidates, weighted mean.
        let loads = capacity_scaled(
            &cand.iter().map(|&i| effective_load(&snap[i]) as f64).collect::<Vec<_>>(),
            &cand.iter().map(|&i| snap[i].kv_tokens.load(AO::Relaxed)).collect::<Vec<_>>(),
        );
        let mean = loads.iter().sum::<f64>() / loads.len().max(1) as f64;
        // The floor scales with batch size, not queue depth: inside a batch a
        // small gap is noise, but requests waiting behind a full batch run one
        // after another (h2h overload: floor 16 let pods drift 89-107, p95
        // 366ms; capped, 95-97 and 293ms). Scraped `running` is the batch size
        // whenever the engine reports waiting requests.
        let batch_mean = cand
            .iter()
            .zip(&loads)
            .map(|(&i, &l)| match snap[i].telemetry() {
                Some(t) if t.waiting > 0 => l.min(t.running as f64),
                _ => l,
            })
            .sum::<f64>()
            / loads.len().max(1) as f64;
        let queue = floored_min_max_inverse(&loads, (spec.qfloor as f64).max(spec.qscale as f64 * batch_mean));
        // Bounded load: an owner past 3x the mean (2x on small fleets, and the
        // floor) loses its prefix credit, so a hot shared prefix spills and
        // replicates instead of queueing every request on one backend.
        let factor = (loads.len() as f64 - 1.0).clamp(LOAD_BOUND_SMALL, LOAD_BOUND);
        let bound = (spec.qfloor as f64).max(factor * mean);
        let tokens = min_max_inverse(
            &cand.iter().map(|&i| snap[i].inflight_tokens.load(AO::SeqCst) as f64).collect::<Vec<_>>(),
        );
        let cost = if spec.cost > 0.0 {
            let prompt = crate::state::registry::REQUEST_FILTER
                .try_with(|f| f.tokens.as_ref().map(|t| t.len()))
                .ok()
                .flatten()
                .unwrap_or(prompt_head.len() / 4) as f64;
            let tpb = tokens_per_block() as f64;
            // The last prompt token always recomputes (vLLM never serves a
            // full hit), so at least one token is new.
            let new: Vec<f64> = cand.iter().map(|&i| prompt - (matches[i].0 as f64 * tpb).min(prompt - 1.0).max(0.0)).collect();
            let active: Vec<f64> = cand.iter().map(|&i| snap[i].prefill_tokens.load(AO::SeqCst) as f64).collect();
            cost_scores(&new, &active, &loads)
        } else {
            vec![0.0; cand.len()]
        };
        let total = spec.total();
        let scores: Vec<f32> = cand
            .iter()
            .enumerate()
            .map(|(j, &i)| {
                let tel = snap[i].telemetry();
                let kv = tel.as_ref().map(|t| 1.0 - (t.kv_perc as f32).clamp(0.0, 1.0)).unwrap_or(1.0);
                let tier = tel.as_ref().map(|t| t.tier_score() as f32).unwrap_or(0.0);
                let credit = if loads[j] > bound { 0.0 } else { prefix_score(matches[i].1, matches[i].0, spec.pabs, spec.pscale) };
                let s = spec.prefix * credit
                    + spec.queue * queue[j]
                    + spec.tokens * tokens[j]
                    + spec.kv * kv
                    + spec.tier * tier
                    + spec.cost * cost[j];
                let s = s / total;
                tracing::debug!(backend = %snap[i].id, ratio = ratios[i], load = loads[j], foreign = tel.as_ref().map(|t| t.foreign_load()).unwrap_or(0), bound, score = s, "pipeline score");
                s
            })
            .collect();

        // Pick.
        let picking = self.pick.lock().unwrap();
        let j = match spec.picker {
            Picker::Max => {
                let best = scores.iter().cloned().fold(f32::NEG_INFINITY, f32::max);
                // Among exact ties: fewest recent picks by any replica (peers'
                // picks arrive as prefix deltas). Replicas rotating on their
                // own collided and never evened out (kind 2-replica multiturn:
                // 13/16/17/18 sessions per engine); a count corrects a
                // collision, recency alone keeps it. Then least recently
                // picked here, then earliest.
                let now = crate::prefix_store::now_ms();
                let mut pick: Option<(usize, f64, u64)> = None;
                for (j, s) in scores.iter().enumerate() {
                    if best - *s > TIE_EPS {
                        continue;
                    }
                    let id = &snap[cand[j]].id;
                    let (n, lp) = (self.store.recent_picks(id, now), self.last_pick(id));
                    match pick {
                        None => pick = Some((j, n, lp)),
                        Some((_, bn, bl)) if n < bn - 1e-9 || (n <= bn + 1e-9 && lp < bl) => pick = Some((j, n, lp)),
                        _ => {}
                    }
                }
                pick?.0
            }
            Picker::Random => {
                let mut rng = self.rng.lock().unwrap();
                let mut best: Option<(usize, f64)> = None;
                for (j, s) in scores.iter().enumerate() {
                    let w = (*s as f64).max(0.0);
                    if w <= 0.0 {
                        continue;
                    }
                    let u: f64 = rng.gen::<f64>().max(f64::MIN_POSITIVE);
                    let key = -u.ln() / w;
                    match best {
                        None => best = Some((j, key)),
                        Some((_, bk)) if key < bk => best = Some((j, key)),
                        _ => {}
                    }
                }
                match best {
                    Some((j, _)) => j,
                    None => rng.gen_range(0..cand.len()),
                }
            }
        };

        let idx = cand[j];
        let be = snap.get(idx)?;
        let seq = self.seq.fetch_add(1, AO::SeqCst);
        self.last.insert(be.id.clone(), seq);
        self.store.note_pick(&be.id, crate::prefix_store::now_ms());
        drop(picking);
        if !hashes.is_empty() {
            self.store.record_chain(&hashes, &be.id, idx);
        }
        let ratio = ratios[idx];
        tracing::debug!(backend = %be.id, ratio, "pipeline pick");
        Some(Decision {
            backend_id: be.id.clone(),
            affinity_hit: ratio > 0.0,
            match_ratio: ratio,
            transfer_ms: 0.0,
            transfer_pair: None,
        })
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn spec_display_round_trips() {
        for raw in ["", "qscale=0.5", "preset=lottery,gate=0.3", "prefix=1,queue=0,pick=random"] {
            let spec = PipelineSpec::parse(raw).unwrap();
            assert_eq!(PipelineSpec::parse(&spec.to_string()).unwrap(), spec, "{raw}");
        }
    }
    use super::*;
    use std::sync::{atomic::Ordering as O, Arc};

    fn three_backends() -> Arc<Registry> {
        Arc::new(Registry::from_static(vec![
            ("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into()),
            ("b".into(), "http://localhost:2".into(), "local".into(), "coupled".into()),
            ("c".into(), "http://localhost:3".into(), "local".into(), "coupled".into()),
        ]))
    }

    fn spec(s: &str) -> PipelineSpec {
        PipelineSpec::parse(s).unwrap()
    }

    #[test]
    fn queue_floor_scales_with_mean_load() {
        assert_eq!((spec("").qscale, spec("qscale=0").qscale), (1.0, 0.0));
        // Two engines batching 8 and 10: a 2-request gap. Fixed floor 2
        // costs the busier one the full queue weight; scaled (mean 9) only 2/9.
        let fixed = floored_min_max_inverse(&[8.0, 10.0], 2.0);
        let scaled = floored_min_max_inverse(&[8.0, 10.0], 2f64.max(9.0));
        assert_eq!(fixed[1], 0.0);
        assert!((scaled[1] - 7.0 / 9.0).abs() < 1e-6);
        // Light load (sim-sized): mean 1 < qfloor, the fixed floor still rules.
        let light = floored_min_max_inverse(&[0.0, 2.0], 2f64.max(1.0));
        assert_eq!(light[1], 0.0);
    }

    #[test]
    fn parse_defaults_and_explicit_sets() {
        assert_eq!(spec(""), PipelineSpec::default());
        // gate/pick alone keep default scorers.
        let s = spec("gate=0.8,pick=random");
        assert_eq!((s.prefix, s.queue, s.kv), (3.0, 2.0, 0.0));
        assert_eq!((s.gate, s.picker), (0.8, Picker::Random));
        // Any scorer given replaces the default set.
        let s = spec("prefix=1, tokens=2");
        assert_eq!((s.prefix, s.queue, s.tokens, s.kv, s.tier), (1.0, 0.0, 2.0, 0.0, 0.0));
        // Gate clamps to 1.
        assert_eq!(spec("gate=3").gate, 1.0);
    }

    #[test]
    fn presets_parse_and_match_standalone_policies() {
        for name in presets() {
            assert!(PipelineSpec::parse(&format!("preset={name}")).is_ok(), "{name} should parse");
        }
        assert_eq!(spec("preset=affinity"), PipelineSpec::default());
        let s = spec("preset=strict");
        assert_eq!((s.gate, s.prefix, s.queue, s.kv), (0.8, 3.0, 2.0, 0.0));
        let s = spec("preset=load");
        assert_eq!((s.prefix, s.queue, s.tokens, s.kv, s.tier), (0.0, 1.0, 0.0, 0.0, 0.0));
        let s = spec("preset=tokens");
        assert_eq!((s.prefix, s.queue, s.tokens, s.kv), (0.0, 0.0, 1.0, 0.0));
        let s = spec("preset=lottery");
        assert_eq!((s.picker, s.prefix, s.queue, s.kv), (Picker::Random, 3.0, 2.0, 0.0));
        let s = spec("preset=cache");
        assert_eq!((s.prefix, s.queue, s.kv, s.pabs), (1.0, 0.0, 0.0, 0.5));
        let s = spec("preset=cost");
        assert_eq!((s.prefix, s.queue, s.cost), (0.0, 0.0, 1.0));
    }

    #[test]
    fn cost_is_uncached_plus_inflight_tokens_times_batch() {
        // a: cached prompt, 3 running (1 x 4); b: cold, idle (100 x 1);
        // c: cold, busy (100+300 x 2). Cheapest scores 1, others min/cost.
        let s = cost_scores(&[1.0, 100.0, 100.0], &[0.0, 0.0, 300.0], &[3.0, 0.0, 1.0]);
        assert_eq!(s[0], 1.0);
        assert!((s[1] - 0.04).abs() < 1e-6 && (s[2] - 0.005).abs() < 1e-6, "{s:?}");
    }

    #[test]
    fn cost_preset_keeps_cache_until_queue_outweighs_prefill() {
        let r = three_backends();
        let p = Pipeline::new(spec("preset=cost"));
        let prompt = "cost-group-01 ".repeat(46);
        let owner = p.select(&r, &prompt, false, 1000).unwrap().backend_id;
        // ~160 prompt tokens, all cached on the owner: 10 queued requests
        // cost (1) x 11, still under a cold prefill of 160.
        r.get_by_id(&owner).unwrap().inflight.store(10, O::SeqCst);
        assert_eq!(p.select(&r, &prompt, false, 1000).unwrap().backend_id, owner);
        r.get_by_id(&owner).unwrap().inflight.store(200, O::SeqCst);
        assert_ne!(p.select(&r, &prompt, false, 1000).unwrap().backend_id, owner);
    }

    #[test]
    fn preset_keys_override_individual_fields() {
        // The preset set survives: queue stays 1, kv is added.
        let s = spec("preset=load,kv=1");
        assert_eq!((s.prefix, s.queue, s.kv), (0.0, 1.0, 1.0));
        // Non-scorer fields override too.
        let s = spec("preset=cache,gate=0.5,pick=random");
        assert_eq!((s.prefix, s.pabs, s.gate, s.picker), (1.0, 0.5, 0.5, Picker::Random));
    }

    #[test]
    fn preset_must_come_first_and_be_known() {
        assert_eq!(PipelineSpec::parse("kv=1,preset=load").unwrap_err(), "preset must come first");
        let err = PipelineSpec::parse("preset=wat").unwrap_err();
        assert!(err.contains("unknown preset") && err.contains("affinity"), "{err}");
    }

    #[test]
    fn parse_rejects_bad_input() {
        for bad in ["prefix", "prefix=x", "prefix=-1", "wat=1", "pick=best", "prefix=0,queue=0"] {
            assert!(PipelineSpec::parse(bad).is_err(), "{bad} should fail");
        }
    }

    #[test]
    fn prefix_score_dual_term() {
        assert_eq!((spec("").pabs, spec("").pscale), (0.3, 256.0));
        // pabs=0: pure ratio.
        assert_eq!(prefix_score(0.5, 2, 0.0, 1024.0), 0.5);
        // pabs=1: only absolute length; saturates at pscale.
        let tpb = tokens_per_block();
        let full = (1024.0 / tpb).ceil() as usize;
        assert_eq!(prefix_score(0.1, full, 1.0, 1024.0), 1.0);
        let half = prefix_score(1.0, 1, 1.0, 2.0 * tpb);
        assert!((half - 0.25).abs() < 1e-6); // (1/2)^2
        let s = spec("pabs=0.3,pscale=512");
        assert_eq!((s.pabs, s.pscale), (0.3, 512.0));
        assert!(PipelineSpec::parse("pscale=0").is_err());
    }

    #[test]
    fn min_max_inverse_shapes() {
        assert_eq!(min_max_inverse(&[3.0, 3.0]), vec![1.0, 1.0]);
        assert_eq!(min_max_inverse(&[0.0, 5.0, 10.0]), vec![1.0, 0.5, 0.0]);
    }

    #[test]
    fn floored_min_max_is_gentle_on_small_gaps_full_on_pileups() {
        // One request apart on an idle fleet: 1 - 1/8, not 0.
        let v = floored_min_max_inverse(&[1.0, 0.0, 0.0], 8.0);
        assert_eq!(v, vec![0.875, 1.0, 1.0]);
        // Overload pile-up: busiest gets 0, least loaded 1 (the old
        // cap-relative form gave 0.27 vs 0.76 here).
        let v = floored_min_max_inverse(&[24.0, 16.0, 16.0, 8.0], 8.0);
        assert_eq!(v, vec![0.0, 0.5, 0.5, 1.0]);
        // Uniform load scores all 1 regardless of level.
        assert_eq!(floored_min_max_inverse(&[16.0, 16.0], 8.0), vec![1.0, 1.0]);
    }

    #[test]
    fn partial_owner_spills_when_piled_up() {
        // Overload: owner with a partial match 16 requests ahead of an idle
        // peer must lose (prefix 3·~0.5 < queue 2).
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let full = format!("shared-prefix group-05 {} | q1", "x".repeat(600));
        let owner = p.select(&r, &full, false, 100).unwrap().backend_id;
        for b in r.snapshot() {
            b.inflight.store(if b.id == owner { 24 } else { 8 }, O::SeqCst);
        }
        let next = format!("shared-prefix group-05 {} | q2", "y".repeat(600));
        let d = p.select(&r, &next, false, 100).unwrap();
        assert_ne!(d.backend_id, owner);
    }

    #[test]
    fn long_partial_owner_keeps_a_chat_through_a_moderate_gap() {
        // kind multiturn: turn 1 matched 5 of 8 blocks on an owner 5
        // requests busier than an idle peer. Pure ratio moved the chat
        // (0.375 vs 0.4); the absolute term keeps it.
        let r = four_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let turn0 = "s8w ".repeat(320);
        let owner = p.select(&r, &turn0, false, 100).unwrap().backend_id;
        let mut peers = [3, 5, 1].into_iter();
        for b in r.snapshot() {
            b.inflight.store(if b.id == owner { 6 } else { peers.next().unwrap() }, O::SeqCst);
        }
        let turn1 = format!("{turn0}{}", "t1w ".repeat(192));
        let d = p.select(&r, &turn1, false, 100).unwrap();
        assert_eq!(d.backend_id, owner);
        assert!(d.match_ratio > 0.5 && d.match_ratio < 0.7, "{}", d.match_ratio);
    }

    #[test]
    fn partial_owner_one_request_busier_still_wins() {
        // The bench regression: 2/3 match on an owner with 1 more request
        // inflight. Min-max queue made this a tie the LRU broke away from
        // the owner; cap-relative keeps the owner.
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let full = format!("shared-prefix group-03 {} | q1", "x".repeat(600));
        let owner = p.select(&r, &full, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(1, O::SeqCst);
        let next = format!("shared-prefix group-03 {} | q2", "x".repeat(600));
        let d = p.select(&r, &next, false, 100).unwrap();
        assert_eq!(d.backend_id, owner);
        assert!(d.match_ratio > 0.0 && d.match_ratio < 1.0);
    }

    #[test]
    fn cold_burst_spreads_via_lru_ties() {
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let ids: Vec<String> = (0..6)
            .map(|i| p.select(&r, &format!("cold-{i} {}", "q".repeat(600)), false, 100).unwrap().backend_id)
            .collect();
        assert_eq!(ids, vec!["a", "b", "c", "a", "b", "c"]);
    }

    #[test]
    fn tied_cold_pick_skips_backends_a_peer_just_picked() {
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        // A peer replica's deltas report picks on a and b.
        let now = crate::prefix_store::now_ms();
        p.store.note_pick("a", now);
        p.store.note_pick("b", now);
        let d = p.select(&r, &format!("cold {}", "q".repeat(600)), false, 100).unwrap();
        assert_eq!(d.backend_id, "c");
    }

    #[test]
    fn tied_cold_pick_evens_out_a_collision() {
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        // Two replicas both sent sessions to a; b and c got one each, later.
        let now = crate::prefix_store::now_ms();
        for _ in 0..3 {
            p.store.note_pick("a", now - 1_000);
        }
        p.store.note_pick("b", now);
        p.store.note_pick("c", now);
        // Least recently picked would be a again; fewest picks is b, then c.
        let picks: Vec<String> =
            (0..2).map(|i| p.select(&r, &format!("cold-{i} {}", "q".repeat(600)), false, 100).unwrap().backend_id).collect();
        assert_eq!(picks, vec!["b", "c"]);
    }

    #[test]
    fn repeat_prompt_sticks_to_owner() {
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let prompt = "sticky-group-07 ".repeat(40);
        let d1 = p.select(&r, &prompt, false, 100).unwrap();
        let d2 = p.select(&r, &prompt, false, 100).unwrap();
        assert_eq!(d1.backend_id, d2.backend_id);
        assert!(d2.affinity_hit);
        assert_eq!(d2.match_ratio, 1.0);
    }

    #[test]
    fn default_weights_keep_owner_under_moderate_load() {
        // Owner 20 vs peers 10 is inside the load bound: prefix 3 beats queue.
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let prompt = "sticky-group-07 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        for b in r.snapshot() {
            b.inflight.store(if b.id == owner { 20 } else { 10 }, O::SeqCst);
        }
        assert_eq!(p.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn simultaneous_cold_picks_split_evenly() {
        // Four cold arrivals at once tie on every score; each round of four
        // must split 2/2 between two idle backends.
        let r = Arc::new(Registry::from_static(
            ["a", "b"].iter().map(|id| (id.to_string(), format!("http://{id}:1"), "local".into(), "coupled".into())).collect(),
        ));
        let p = Arc::new(Pipeline::new(PipelineSpec::default()));
        let start = Arc::new(std::sync::Barrier::new(4));
        for round in 0..200 {
            let threads: Vec<_> = (0..4)
                .map(|t| {
                    let (r, p, start) = (r.clone(), p.clone(), start.clone());
                    std::thread::spawn(move || {
                        let prompt = format!("cold-{round}-{t} ").repeat(40);
                        start.wait();
                        p.select(&r, &prompt, false, 100).unwrap().backend_id
                    })
                })
                .collect();
            let picks: Vec<String> = threads.into_iter().map(|h| h.join().unwrap()).collect();
            assert_eq!(picks.iter().filter(|b| *b == "a").count(), 2, "round {round}: {picks:?}");
        }
    }

    fn four_backends() -> Arc<Registry> {
        Arc::new(Registry::from_static(
            ["a", "b", "c", "d"].iter().map(|id| (id.to_string(), format!("http://{id}:1"), "local".into(), "coupled".into())).collect(),
        ))
    }

    #[test]
    fn burst_between_2x_and_3x_mean_keeps_owner_on_four_backends() {
        // Many-prefix bursts: owner 9 vs peers 3,2,2 (mean 4) is past 2x but
        // inside 3x; spilling here only made a cold second replica.
        let r = four_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let prompt = "burst-group-11 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        let mut peers = [3, 2, 2].into_iter();
        for b in r.snapshot() {
            b.inflight.store(if b.id == owner { 9 } else { peers.next().unwrap() }, O::SeqCst);
        }
        assert_eq!(p.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn hot_owner_spills_on_four_backends() {
        let r = four_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let prompt = "sticky-group-07 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(20, O::SeqCst);
        assert_ne!(p.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn hot_owner_past_load_bound_spills() {
        // Every session shares one prompt: the owner piles up while peers
        // idle. Past 2x the mean it loses prefix credit and the prompt
        // replicates to a peer.
        let r = three_backends();
        let p = Pipeline::new(PipelineSpec::default());
        let prompt = "sticky-group-07 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(20, O::SeqCst);
        assert_ne!(p.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn saturated_fleet_floor_tracks_batch_not_queue() {
        // Every engine runs a full batch of 4 with a queue behind it. The
        // owner is 7 requests deeper: with the floor at the mean queue (~18)
        // that gap is cheap and the prefix keeps it; at batch size it costs
        // the full queue weight.
        let r = three_backends();
        let p = Pipeline::new(spec("prefix=1,queue=2"));
        let prompt = "sticky-group-07 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        for b in r.snapshot() {
            let load = if b.id == owner { 23 } else { 16 };
            b.inflight.store(load, O::SeqCst);
            b.record_telemetry(load as u64 - 4, 4, 0.5, 0, 0, true, 0, 0);
        }
        assert_ne!(p.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn queue_heavy_spec_routes_around_busy_owner() {
        let r = three_backends();
        let p = Pipeline::new(spec("prefix=1,queue=3"));
        let prompt = "sticky-group-07 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(20, O::SeqCst);
        let d = p.select(&r, &prompt, false, 100).unwrap();
        assert_ne!(d.backend_id, owner);
        assert!(!d.affinity_hit);
    }

    #[test]
    fn gate_pins_owner_where_blend_would_tie() {
        // prefix=1,queue=1: busy owner (1+0)/2 ties idle (0+1)/2 and the
        // LRU tie-break leaves. The gate removes the idle backends first.
        let prompt = "gate-group-03 ".repeat(40);
        let r = three_backends();
        let blend = Pipeline::new(spec("prefix=1,queue=1"));
        let owner = blend.select(&r, &prompt, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(50, O::SeqCst);
        assert_ne!(blend.select(&r, &prompt, false, 100).unwrap().backend_id, owner);

        let r = three_backends();
        let gated = Pipeline::new(spec("prefix=1,queue=1,gate=0.8"));
        let owner = gated.select(&r, &prompt, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(50, O::SeqCst);
        assert_eq!(gated.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn saturated_owner_is_filtered_even_with_gate() {
        let r = three_backends();
        let p = Pipeline::new(spec("prefix=1,gate=0.8"));
        let prompt = "gate-group-03 ".repeat(40);
        let owner = p.select(&r, &prompt, false, 100).unwrap().backend_id;
        r.get_by_id(&owner).unwrap().inflight.store(100, O::SeqCst);
        assert_ne!(p.select(&r, &prompt, false, 100).unwrap().backend_id, owner);
    }

    #[test]
    fn tokens_scorer_prefers_fewest_tokens() {
        let r = three_backends();
        r.get_by_id("a").unwrap().inflight_tokens.store(2000, O::SeqCst);
        r.get_by_id("b").unwrap().inflight_tokens.store(75, O::SeqCst);
        r.get_by_id("c").unwrap().inflight_tokens.store(500, O::SeqCst);
        let p = Pipeline::new(spec("tokens=1"));
        assert_eq!(p.select(&r, "short", false, 100).unwrap().backend_id, "b");
    }

    #[test]
    fn random_picker_spreads_equal_scores() {
        let r = three_backends();
        let p = Pipeline::with_seed(spec("queue=1,pick=random"), 7);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..60 {
            seen.insert(p.select(&r, "x", false, 100).unwrap().backend_id);
        }
        assert_eq!(seen.len(), 3);
    }

    #[test]
    fn empty_registry_selects_nothing() {
        let r = Arc::new(Registry::from_static(vec![]));
        assert!(Pipeline::new(PipelineSpec::default()).select(&r, "p", false, 100).is_none());
    }
}
