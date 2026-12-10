//! Router configuration.
//!
//! Precedence (highest wins):
//!   1. CLI/env overrides (`LISTEN`, `POLICY`, `BACKENDS`, `MODEL_ALIASES`, `CONFIG`)
//!   2. Config file (`cam-router.yaml` or path in `CONFIG`)
//!   3. Built-in local defaults (3 mocks on 8001-8003)
//!
//! Why file-first instead of env-only:
//! - K8s is the target: we want the same struct to be buildable from a
//!   ConfigMap-mounted YAML *and* from discovered vLLM Pods, not from a
//!   comma-separated env string that breaks the moment URLs contain commas.
//! - Env remains only as an escape hatch for `cargo run` / docker compose.
//!
//! K8s direction (see `discovery.rs`):
//! - In cluster we do NOT list backends statically. We watch Pods with
//!   `cam-router.ai/backend=vllm` and build
//!   `http://<podIP>:8000` URLs. The file then only carries
//!   `listen/policy/discovery`, not the backend list.

use crate::alias::ModelAliases;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, env, path::Path};

// ---------------------------------------------------------------------------
// Public shapes: these mirror `cam-router.yaml` 1:1 so operators can read the
// file and predict router behaviour without reading code.
// ---------------------------------------------------------------------------

/// One upstream inference server (vLLM-only, see docs/notes/vision.md).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Backend {
    /// Stable name used in logs, metrics labels, `x-cam-router-backend` header.
    /// Example: `vllm-0`. Must be unique.
    pub id: String,
    /// Base URL without trailing path, e.g. `http://10.0.1.4:8000`.
    pub url: String,
    /// Logical cluster/region, e.g. `kind-a`, `eu-west`. Used by the
    /// hierarchical overseer to prefer local before remote.
    #[serde(default = "default_cluster")]
    pub cluster: String,
    /// P/D role: `prefill`, `decode`, or `coupled` (both, default).
    /// The `pd_aware` policy filters pools by this; K8s discovery reads it
    /// from the `cam-router.ai/role` (or `llm-d.ai/role`) Pod label.
    #[serde(default = "default_role")]
    pub role: String,
    /// Data-parallel ranks behind this one URL (vLLM `--data-parallel-size`
    /// with its internal load balancer); each rank is routed as its own
    /// backend `<id>-dp<rank>`. 0 or 1 = one engine.
    #[serde(default)]
    pub dp_size: u32,
    /// This engine's own KV event publisher, e.g. `tcp://127.0.0.1:5577`
    /// (vLLM `--kv-events-config` endpoint), for engines that share a host
    /// and so cannot share one `ZMQ_KV_PORT`. Static backends only.
    #[serde(default)]
    pub kv_events: Option<String>,
    /// Its replay socket (vLLM `replay_endpoint`).
    #[serde(default)]
    pub kv_replay: Option<String>,
}

fn default_role() -> String {
    "coupled".to_string()
}

fn default_cluster() -> String {
    "local".to_string()
}

/// How the router learns about backends.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Discovery {
    /// Fixed list from the YAML file. Used for local runs / compose.
    Static { backends: Vec<Backend> },
    /// Watch K8s Pods by label and build URLs from PodIP.
    /// Used in kind / real clusters. No restarts on scale up/down.
    K8s {
        /// Namespace to watch, e.g. `llm`. Omitted = the router's own
        /// namespace (service account in-cluster, kubeconfig context locally).
        #[serde(default)]
        namespace: String,
        /// Label selector, e.g. `cam-router.ai/backend=vllm`.
        #[serde(default = "default_selector")]
        selector: String,
        /// Port exposed by the vLLM container.
        #[serde(default = "default_port")]
        port: u16,
    },
}

fn default_selector() -> String {
    "cam-router.ai/backend=vllm".to_string()
}
fn default_port() -> u16 {
    8000
}

/// Top-level router config = what is in `cam-router.yaml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    /// Bind addr, e.g. `0.0.0.0:8000`.
    #[serde(default = "default_listen")]
    pub listen: String,
    /// `round_robin` | `least_inflight` | `prefix_affinity`.
    #[serde(default = "default_policy")]
    pub policy: String,
    /// Requested-model aliases with weighted concrete targets. Resolution and
    /// body rewrite happen before model filtering, so upstreams see targets.
    #[serde(default)]
    pub model_aliases: ModelAliases,
    /// Where backends come from. Defaults to 3 local mocks.
    #[serde(default = "default_discovery")]
    pub discovery: Discovery,
    /// Per-backend inflight cap. A pick arriving at a backend already above
    /// this sheds immediately (429 + `retry-after: 1`) when `queue_wait_ms`
    /// is 0, or waits up to that budget for a slot before shedding.
    /// Must exceed bench concurrency per backend or every run sheds; the
    /// chaos/shed tests set it low on purpose (MAX_INFLIGHT=2).
    #[serde(default = "default_max_inflight")]
    pub max_inflight: usize,
    /// Bounded wait (ms) for an inflight slot before shedding with 429.
    /// Default 0 = shed-fast (no router queueing — bounded tail latency
    /// over hopeful queueing). Set > 0 to absorb transient bursts: waiters
    /// park on the backend's slot signal and shed on deadline. Env
    /// `QUEUE_WAIT_MS` overrides for overload benches. KV-pressure shed
    /// never waits (memory pressure is not transient concurrency).
    #[serde(default = "default_queue_wait_ms")]
    pub queue_wait_ms: u64,
    /// One failover retry on upstream error (502/timeout) to a DIFFERENT
    /// backend (least-loaded excluding the failed one). Default ON: this is
    /// correctness (dead Pod must not lose the request), not speculation.
    /// Hedge (duplicate speculative request) stays OUT — off by design.
    #[serde(default = "default_true")]
    pub enable_retry: bool,
    /// Passive health check: consecutive failures before a backend is
    /// ejected from selection (Envoy `consecutive_5xx`). K8s readiness owns
    /// *liveness*; this owns *quality* (Ready-but-erroring backends).
    #[serde(default = "default_outlier_errors")]
    pub outlier_errors: usize,
    /// Ejection window in seconds. A recovered backend rejoins earlier on
    /// its first success (record_success lifts ejection); the window only
    /// bounds how long a still-dead backend stays out without traffic.
    #[serde(default = "default_ejection_secs")]
    pub ejection_secs: u64,
    /// KV-pressure shed threshold (fraction 0–1, default 0.9). Env
    /// `KV_SHED_PERC` overrides for chaos tests.
    #[serde(default = "default_kv_shed_perc")]
    pub kv_shed_perc: f64,
    /// Scorer weights. File-first: YAML only, no
    /// env overrides — a sweep edits the file, keeping runs reproducible.
    #[serde(default = "default_weights")]
    pub weights: WeightsCfg,
    /// Disaggregation: assumed KV-transfer cost, ms per KB of prompt.
    /// Shared assumption with the decode mock's `TRANSFER_MS_PER_KB` —
    /// a stand-in for measured `vllm:nixl_xfer_time_seconds`, grounded
    /// against real NIXL measurements once a GPU run is available.
    /// Env `TRANSFER_MS_PER_KB` overrides for bench sweeps.
    #[serde(default = "default_transfer_per_kb")]
    pub transfer_ms_per_kb: f64,
    /// Assumed full-prefill recompute cost in ms. If estimated transfer
    /// exceeds this, `pd_aware` runs the request where its KV lives instead
    /// of transferring. Default = mock MISS TTFT; replace with measured values.
    #[serde(default = "default_recompute_ms")]
    pub recompute_ms: f64,
    /// Backend telemetry poll interval in seconds (scrape each
    /// backend's `/metrics` into the registry snapshot). 0 disables.
    /// Env `TELEMETRY_INTERVAL` overrides for local dev.
    #[serde(default = "default_telemetry_interval")]
    pub telemetry_interval_secs: u64,
    /// Named routing profiles: policy + scorer weights + limits in one
    /// handle. Selected with `policy: "profile:<name>"` (file, `POLICY`
    /// env, or pool CR). Missing file = no profiles (plain names work).
    #[serde(default)]
    pub profiles: HashMap<String, ProfileCfg>,
}

/// One named profile. Every field optional — missing values inherit the
/// file top level, so `fast: {policy: least_inflight}` is a complete
/// profile. Weights are per-field optional for the same reason.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProfileCfg {
    pub policy: String,
    pub weights: Option<ProfileWeights>,
    pub max_inflight: Option<usize>,
    pub queue_wait_ms: Option<u64>,
    pub kv_shed_perc: Option<f64>,
}

/// Per-field optional scorer weights (inherit file top level per field).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProfileWeights {
    pub prefix: Option<f64>,
    pub load: Option<f64>,
    pub kv: Option<f64>,
    pub tier: Option<f64>,
}

/// Fully-resolved profile: every knob concrete (file top level filled
/// the gaps at boot). Stored in `LiveConfig` so pool-CR `profile:<name>`
/// switches resolve deterministically without re-reading the file.
#[derive(Debug, Clone)]
pub struct ResolvedProfile {
    pub policy: String,
    pub weights: WeightsCfg,
    pub max_inflight: usize,
    pub queue_wait_ms: u64,
    pub kv_shed_perc: f64,
}

/// Scorer weights, mirroring `policy::Weights` (f64 in config, f32 in code).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct WeightsCfg {
    #[serde(default = "w_prefix")]
    pub prefix: f64,
    #[serde(default = "w_load")]
    pub load: f64,
    #[serde(default = "w_kv")]
    pub kv: f64,
    #[serde(default = "w_tier")]
    pub tier: f64,
}

fn w_prefix() -> f64 {
    1.0
}
fn w_load() -> f64 {
    0.5
}
fn w_kv() -> f64 {
    0.5
}
fn w_tier() -> f64 {
    0.2
}
fn default_weights() -> WeightsCfg {
    WeightsCfg { prefix: w_prefix(), load: w_load(), kv: w_kv(), tier: w_tier() }
}
fn default_transfer_per_kb() -> f64 {
    2.0
}
fn default_recompute_ms() -> f64 {
    150.0
}

fn default_listen() -> String {
    "0.0.0.0:8000".to_string()
}
fn default_policy() -> String {
    "round_robin".to_string()
}
fn default_max_inflight() -> usize {
    100
}
fn default_queue_wait_ms() -> u64 {
    0
}
fn default_true() -> bool {
    true
}
fn default_outlier_errors() -> usize {
    3
}
fn default_ejection_secs() -> u64 {
    30
}
fn default_kv_shed_perc() -> f64 {
    0.9
}
fn default_telemetry_interval() -> u64 {
    5
}
fn default_discovery() -> Discovery {
    Discovery::Static {
        backends: vec![
            Backend {
                id: "a".into(),
                url: "http://localhost:8001".into(),
                cluster: "local".into(),
                role: default_role(),
                dp_size: 0,
                kv_events: None,
                kv_replay: None,
            },
            Backend {
                id: "b".into(),
                url: "http://localhost:8002".into(),
                cluster: "local".into(),
                role: default_role(),
                dp_size: 0,
                kv_events: None,
                kv_replay: None,
            },
            Backend {
                id: "c".into(),
                url: "http://localhost:8003".into(),
                cluster: "local".into(),
                role: default_role(),
                dp_size: 0,
                kv_events: None,
                kv_replay: None,
            },
        ],
    }
}

// ---------------------------------------------------------------------------
// Loading: file first, env patch after.
// ---------------------------------------------------------------------------

impl AppConfig {
    /// Load order: `CONFIG` path or `./cam-router.yaml` if present, else defaults.
    /// Then apply env overrides (`LISTEN`, `POLICY`, `BACKENDS`, aliases, limits).
    pub fn load() -> Self {
        // 1. File (or defaults when no file exists — keeps `cargo run` zero-config).
        let mut cfg = Self::from_file_or_default();
        // 2. Env patches for fast local iteration without editing YAML.
        if let Ok(v) = env::var("LISTEN") {
            cfg.listen = v;
        }
        if let Ok(v) = env::var("POLICY") {
            cfg.policy = v;
        }
        if let Ok(raw) = env::var("MODEL_ALIASES") {
            match ModelAliases::parse(&raw) {
                Ok(aliases) => cfg.model_aliases = aliases,
                // An env typo must not discard valid file aliases or stop boot.
                Err(e) => tracing::warn!(error = %e, "bad MODEL_ALIASES, ignoring"),
            }
        }
        // BACKENDS=a:http://localhost:8001,b:http://... — dev escape hatch only.
        // In K8s mode this is ignored on purpose: Pods are the source of truth.
        if let Ok(raw) = env::var("BACKENDS") {
            if let Discovery::Static { .. } = cfg.discovery {
                cfg.discovery = Discovery::Static {
                    backends: parse_backends_env(&raw),
                };
            }
        }
        // Shed threshold + retry toggle, env-overridable so tests
        // (chaos.sh) can force sheds without editing YAML.
        if let Ok(v) = env::var("MAX_INFLIGHT") {
            if let Ok(n) = v.parse() {
                cfg.max_inflight = n;
            }
        }
        // Bounded slot-wait budget (0 = shed-fast). Overload benches set
        // this to absorb bursts instead of shedding them.
        if let Ok(v) = env::var("QUEUE_WAIT_MS") {
            if let Ok(n) = v.parse() {
                cfg.queue_wait_ms = n;
            }
        }
        if let Ok(v) = env::var("ENABLE_RETRY") {
            cfg.enable_retry = v != "0" && v.to_lowercase() != "false";
        }
        // Passive-HC knobs: tests force fast eject/readmit without YAML edits.
        if let Ok(v) = env::var("OUTLIER_ERRORS") {
            if let Ok(n) = v.parse() {
                cfg.outlier_errors = n;
            }
        }
        if let Ok(v) = env::var("EJECTION_SECS") {
            if let Ok(n) = v.parse() {
                cfg.ejection_secs = n;
            }
        }
        // KV-pressure shed threshold override for chaos tests.
        if let Ok(v) = env::var("KV_SHED_PERC") {
            if let Ok(n) = v.parse() {
                cfg.kv_shed_perc = n;
            }
        }
        // Telemetry: poll interval override (0 pauses scraping).
        if let Ok(v) = env::var("TELEMETRY_INTERVAL") {
            if let Ok(n) = v.parse() {
                cfg.telemetry_interval_secs = n;
            }
        }
        // Disaggregation knobs (kept in sync with mock env of same names).
        if let Ok(v) = env::var("TRANSFER_MS_PER_KB") {
            if let Ok(n) = v.parse() {
                cfg.transfer_ms_per_kb = n;
            }
        }
        if let Ok(v) = env::var("RECOMPUTE_MS") {
            if let Ok(n) = v.parse() {
                cfg.recompute_ms = n;
            }
        }
        cfg
    }

    /// `Ok(None)` when no file exists (zero-config `cargo run`).
    fn from_file(path: &str) -> Result<Option<Self>, String> {
        if !Path::new(path).exists() {
            return Ok(None);
        }
        let text = std::fs::read_to_string(path).map_err(|e| format!("cannot read config {path}: {e}"))?;
        serde_yaml::from_str(&text).map(Some).map_err(|e| format!("bad config {path}: {e}"))
    }

    fn from_file_or_default() -> Self {
        // Explicit path wins: CONFIG=/etc/cam-router/config.yaml
        let candidate = env::var("CONFIG").unwrap_or_else(|_| "cam-router.yaml".to_string());
        match Self::from_file(&candidate) {
            Ok(Some(cfg)) => return cfg,
            Ok(None) => {}
            // A broken file must not boot on defaults: the router would pass
            // readiness with the wrong discovery and policy.
            Err(e) => {
                tracing::error!(error = %e, "refusing to start");
                eprintln!("cam-router: {e}");
                std::process::exit(2);
            }
        }
        AppConfig {
            listen: default_listen(),
            policy: default_policy(),
            model_aliases: Default::default(),
            discovery: default_discovery(),
            max_inflight: default_max_inflight(),
            queue_wait_ms: default_queue_wait_ms(),
            enable_retry: default_true(),
            outlier_errors: default_outlier_errors(),
            ejection_secs: default_ejection_secs(),
            telemetry_interval_secs: default_telemetry_interval(),
            kv_shed_perc: default_kv_shed_perc(),
            weights: default_weights(),
            transfer_ms_per_kb: default_transfer_per_kb(),
            recompute_ms: default_recompute_ms(),
            profiles: Default::default(),
        }
    }

    /// Flatten the static list for bootstrap. K8s mode returns empty here —
    /// the watcher fills the registry asynchronously (see `discovery.rs`).
    pub fn static_backends(&self) -> Vec<Backend> {
        match &self.discovery {
            Discovery::Static { backends } => backends.clone(),
            Discovery::K8s { .. } => vec![],
        }
    }

    /// Resolve a policy selector — plain name (`prefix_affinity`) or
    /// `profile:<name>` — to fully-concrete routing inputs. Unknown
    /// profile warns and falls back to the file top level (fail-open: a
    /// typo must not flip live traffic to a surprise policy).
    pub fn resolve_policy(&self, name: &str) -> ResolvedProfile {
        let top = ResolvedProfile {
            policy: self.policy.clone(),
            weights: self.weights,
            max_inflight: self.max_inflight,
            queue_wait_ms: self.queue_wait_ms,
            kv_shed_perc: self.kv_shed_perc,
        };
        let Some(pname) = name.strip_prefix("profile:") else {
            return ResolvedProfile { policy: name.to_string(), ..top };
        };
        let Some(p) = self.profiles.get(pname) else {
            tracing::warn!(profile = %pname, "unknown profile, using top-level policy");
            return top;
        };
        let w = p.weights.unwrap_or_default();
        ResolvedProfile {
            policy: if p.policy.is_empty() { top.policy } else { p.policy.clone() },
            weights: WeightsCfg {
                prefix: w.prefix.unwrap_or(top.weights.prefix),
                load: w.load.unwrap_or(top.weights.load),
                kv: w.kv.unwrap_or(top.weights.kv),
                tier: w.tier.unwrap_or(top.weights.tier),
            },
            max_inflight: p.max_inflight.unwrap_or(top.max_inflight),
            queue_wait_ms: p.queue_wait_ms.unwrap_or(top.queue_wait_ms),
            kv_shed_perc: p.kv_shed_perc.unwrap_or(top.kv_shed_perc),
        }
    }

    /// Resolve every declared profile once at boot (stored in `LiveConfig`
    /// so pool-CR switches don't re-read the file).
    pub fn resolve_all_profiles(&self) -> HashMap<String, ResolvedProfile> {
        self.profiles
            .keys()
            .map(|k| (k.clone(), self.resolve_policy(&format!("profile:{k}"))))
            .collect()
    }
}

/// Parse `a:http://h:8000,b:http://h:8001`. First `:` splits id from URL
/// (URLs themselves contain `:` so `splitn(2)` matters, not `split`).
fn parse_backends_env(raw: &str) -> Vec<Backend> {
    let mut out = vec![];
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let mut it = part.splitn(2, ':');
        let id = it.next().unwrap_or("x").to_string();
        let url = it.next().unwrap_or("").to_string();
        if url.is_empty() {
            continue;
        }
        out.push(Backend {
            id,
            url,
            cluster: "local".to_string(),
            role: default_role(),
            dp_size: 0,
                kv_events: None,
                kv_replay: None,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn broken_config_file_is_an_error_not_defaults() {
        let dir = std::env::temp_dir().join(format!("cam-router-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bad = dir.join("bad.yaml");
        std::fs::write(&bad, "listen: [unclosed\n").unwrap();
        assert!(AppConfig::from_file(bad.to_str().unwrap()).is_err());
        let missing = dir.join("missing.yaml");
        assert!(AppConfig::from_file(missing.to_str().unwrap()).unwrap().is_none());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    use super::*;

    fn cfg_with(profiles: HashMap<String, ProfileCfg>) -> AppConfig {
        AppConfig {
            listen: default_listen(),
            policy: default_policy(),
            model_aliases: Default::default(),
            discovery: default_discovery(),
            max_inflight: 100,
            queue_wait_ms: 0,
            enable_retry: true,
            outlier_errors: 3,
            ejection_secs: 30,
            kv_shed_perc: 0.9,
            weights: default_weights(),
            transfer_ms_per_kb: 2.0,
            recompute_ms: 150.0,
            telemetry_interval_secs: 5,
            profiles,
        }
    }

    #[test]
    fn plain_name_uses_top_level() {
        let c = cfg_with(HashMap::new());
        let r = c.resolve_policy("least_inflight");
        assert_eq!(r.policy, "least_inflight");
        assert_eq!((r.max_inflight, r.queue_wait_ms), (100, 0));
    }

    #[test]
    fn profile_inherits_missing_fields() {
        let mut profs = HashMap::new();
        profs.insert("fast".into(), ProfileCfg {
            policy: "least_inflight".into(),
            max_inflight: Some(7),
            ..Default::default()
        });
        let c = cfg_with(profs);
        let r = c.resolve_policy("profile:fast");
        assert_eq!((r.policy.as_str(), r.max_inflight), ("least_inflight", 7));
        // Weights + KV threshold inherit the file top level.
        assert!((r.weights.prefix - 1.0).abs() < 1e-9);
        assert!((r.kv_shed_perc - 0.9).abs() < 1e-9);
        assert_eq!(c.resolve_all_profiles().len(), 1);
    }

    #[test]
    fn unknown_profile_falls_back_top_level() {
        let c = cfg_with(HashMap::new());
        let r = c.resolve_policy("profile:nope");
        assert_eq!(r.policy, "round_robin"); // file default policy
        assert_eq!(r.max_inflight, 100);
    }
}
