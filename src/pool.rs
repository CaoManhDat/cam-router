//! InferencePool subset: CRD-driven pool membership + EPP config.
//!
//! ONE pool CR (env `POOL_NAME`, namespace `POOL_NAMESPACE`) is the live
//! source of truth for: pod label selector + port (pool membership, fed to
//! the Pod watcher via a watch channel) and policy/weights/limits (applied
//! into `SharedLive` — no router restart). `kubectl apply` on the CR
//! hot-reloads routing behavior; the file/env config is the boot default
//! that the CR overrides field-by-field (empty/zero = keep current).
//!
//! Black-box note: this is the control-plane half (CRD → config).
//! There is no scoring interface and never will be: insertion topology is
//! chained Envoy → cam-router upstream, with replicas converging via shared
//! state (route-to-any). Our axum proxy is the data plane. No new deps:
//! the CR is read via kube's dynamic API against the hand-written CRD in
//! `k8s/p6/inferencepool.yaml`.
//!
//! Disabled (default): `POOL_NAME` unset/empty → file/env config only.

use crate::policy::{AnyPolicy, PolicyCfg};
use serde::Deserialize;
use std::{collections::HashMap, sync::Arc, time::Duration};

/// Live routing config, hot-swappable by the pool watcher. The policy is
/// behind `Arc` so readers clone the pointer and drop the lock before the
/// (synchronous) select — writers replace the whole `Arc` on CR change.
/// A policy switch resets the prefix store (new `AnyPolicy`); document, don't
/// hide: affinity memory does not survive a pool-policy change.
pub struct LiveConfig {
    pub policy: Arc<AnyPolicy>,
    pub max_inflight: usize,
    /// Bounded slot-wait budget (ms, 0 = shed-fast). Hot-reloadable like
    /// the cap: a burst absorbs, then sheds on deadline as before.
    pub queue_wait_ms: u64,
    pub kv_shed_perc: f64,
    /// Validated aliases, swapped as one table so requests never see a
    /// partially-applied traffic split.
    pub model_aliases: Arc<crate::alias::ModelAliases>,
    pub transfer_per_kb: f64,
    pub recompute_ms: f64,
    /// Backend `/metrics` poll secs, read fresh every scraper iteration
    /// (0 = scraping paused; boot default from file/env).
    pub telemetry_interval_secs: u64,
    /// Boot-resolved profiles (`policy: "profile:<name>"` in file or CR).
    /// Stored so CR switches resolve without re-reading the file.
    pub profiles: HashMap<String, crate::config::ResolvedProfile>,
    /// One built policy per profile, for `x-cam-router-profile` requests.
    /// Built once so each keeps its own prefix memory across requests.
    pub profile_routes: HashMap<String, Route>,
}

/// Policy plus limits: what one request routes with.
#[derive(Clone)]
pub struct Route {
    pub policy: Arc<AnyPolicy>,
    pub max_inflight: usize,
    pub queue_wait_ms: u64,
    pub kv_shed_perc: f64,
}

pub type SharedLive = Arc<std::sync::RwLock<LiveConfig>>;

impl LiveConfig {
    #[allow(clippy::too_many_arguments)]
    pub fn boot(policy: AnyPolicy, max_inflight: usize, queue_wait_ms: u64,
                 kv_shed_perc: f64, transfer_per_kb: f64, recompute_ms: f64,
                 telemetry_interval_secs: u64,
                 profiles: HashMap<String, crate::config::ResolvedProfile>,
                 model_aliases: crate::alias::ModelAliases) -> Self {
        Self {
            policy: Arc::new(policy),
            max_inflight,
            queue_wait_ms,
            kv_shed_perc,
            model_aliases: Arc::new(model_aliases),
            transfer_per_kb,
            recompute_ms,
            telemetry_interval_secs,
            profile_routes: profiles
                .iter()
                .map(|(name, p)| (name.clone(), profile_route(p, transfer_per_kb, recompute_ms)))
                .collect(),
            profiles,
        }
    }

    pub fn route(&self) -> Route {
        Route {
            policy: self.policy.clone(),
            max_inflight: self.max_inflight,
            queue_wait_ms: self.queue_wait_ms,
            kv_shed_perc: self.kv_shed_perc,
        }
    }

    /// Build the policy + limits for a resolved profile (shared by boot
    /// and CR switches so the two paths can't diverge).
    pub fn apply_profile(l: &mut LiveConfig, p: &crate::config::ResolvedProfile) {
        let r = profile_route(p, l.transfer_per_kb, l.recompute_ms);
        l.policy = r.policy;
        l.max_inflight = r.max_inflight;
        l.queue_wait_ms = r.queue_wait_ms;
        l.kv_shed_perc = r.kv_shed_perc;
    }
}

/// Build the policy + limits for a resolved profile (shared by boot, CR
/// switches and per-request profiles so the paths can't diverge).
fn profile_route(p: &crate::config::ResolvedProfile, transfer_per_kb: f64, recompute_ms: f64) -> Route {
    let cfg = PolicyCfg {
        weights: crate::policy::Weights {
            prefix: p.weights.prefix as f32,
            load: p.weights.load as f32,
            kv: p.weights.kv as f32,
            tier: p.weights.tier as f32,
        },
        transfer_per_kb,
        recompute_ms,
    };
    Route {
        policy: Arc::new(AnyPolicy::from_name(&p.policy, &cfg)),
        max_inflight: p.max_inflight,
        queue_wait_ms: p.queue_wait_ms,
        kv_shed_perc: p.kv_shed_perc,
    }
}

/// Subset of the InferencePool spec (`k8s/p6/inferencepool.yaml`).
/// `rename_all camelCase` matches the CRD schema. Unknown fields ignored
/// (forward-compatible with fuller Gateway API shapes).
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
pub struct PoolSpec {
    pub selector: HashMap<String, String>,
    pub port: u16,
    /// Further ports per Pod (`extraPorts`, or upstream `targetPorts[1..]`;
    /// e.g. data-parallel ranks): one backend per (Pod, port).
    pub extra_ports: Vec<u16>,
    pub policy: String,
    pub weights: Option<PoolWeights>,
    pub max_inflight: usize,
    /// Bounded slot-wait ms (0 keeps current: like the interval, a partial
    /// CR can't re-arm shed-fast; disable via file/env at boot).
    pub queue_wait_ms: u64,
    pub kv_shed_perc: f64,
    /// Missing keeps the boot table; an empty map explicitly clears aliases.
    pub model_aliases: Option<crate::alias::ModelAliases>,
    pub transfer_ms_per_kb: f64,
    pub recompute_ms: f64,
    /// Poll secs for the backend scraper (0 = keep current: partial CRs
    /// don't stall scraping; disable only via file/env at boot).
    pub telemetry_interval_secs: u64,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
pub struct PoolWeights {
    pub prefix: f32,
    pub load: f32,
    pub kv: f32,
    pub tier: f32,
}

impl Default for PoolWeights {
    fn default() -> Self {
        Self { prefix: 1.0, load: 0.5, kv: 0.5, tier: 0.2 }
    }
}

/// `{"a":"1","b":"2"}` → `"a=1,b=v2"` (sorted, K8s label-selector form).
pub fn selector_string(sel: &HashMap<String, String>) -> String {
    let mut kv: Vec<_> = sel.iter().collect();
    kv.sort_by(|a, b| a.0.cmp(b.0));
    kv.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(",")
}

/// Apply a pool spec to live config. Empty/zero scalar fields keep current
/// values (partial CRs don't zero the router); a present alias map replaces
/// the table, including an empty map. `policy: "profile:<name>"`
/// switches to a boot-resolved profile (unknown name warns and keeps the
/// current policy — a CR typo must not flip live traffic). Returns the
/// (selector, ports) the Pod watcher should use, or `None` when membership
/// is unchanged/empty.
pub fn apply_spec(live: &SharedLive, spec: &PoolSpec) -> Option<(String, Vec<u16>)> {
    let mut l = live.write().unwrap();
    if !spec.policy.is_empty() {
        if let Some(pname) = spec.policy.strip_prefix("profile:") {
            match l.profiles.get(pname).cloned() {
                Some(p) => LiveConfig::apply_profile(&mut l, &p),
                None => tracing::warn!(profile = %pname, "unknown profile in pool spec, keeping current policy"),
            }
        } else if let Err(e) = crate::policy::validate_name(&spec.policy) {
            // from_name would fall back to round_robin and drop affinity fleet-wide.
            tracing::warn!(error = %e, "bad policy in pool spec, keeping current policy");
        } else {
        let w = spec.weights.unwrap_or_default();
        let cfg = PolicyCfg {
            weights: crate::policy::Weights {
                prefix: w.prefix,
                load: w.load,
                kv: w.kv,
                tier: w.tier,
            },
            transfer_per_kb: if spec.transfer_ms_per_kb > 0.0 {
                spec.transfer_ms_per_kb
            } else {
                l.transfer_per_kb
            },
            recompute_ms: if spec.recompute_ms > 0.0 {
                spec.recompute_ms
            } else {
                l.recompute_ms
            },
        };
        l.policy = Arc::new(AnyPolicy::from_name(&spec.policy, &cfg));
        l.transfer_per_kb = cfg.transfer_per_kb;
        l.recompute_ms = cfg.recompute_ms;
        }
    }
    if spec.max_inflight > 0 {
        l.max_inflight = spec.max_inflight;
    }
    if spec.queue_wait_ms > 0 {
        l.queue_wait_ms = spec.queue_wait_ms;
    }
    if spec.kv_shed_perc > 0.0 {
        l.kv_shed_perc = spec.kv_shed_perc;
    }
    if let Some(aliases) = &spec.model_aliases {
        l.model_aliases = Arc::new(aliases.clone());
    }
    // The scraper loop re-reads its interval every iteration. 0 keeps current
    // (see field doc).
    if spec.telemetry_interval_secs > 0 {
        l.telemetry_interval_secs = spec.telemetry_interval_secs;
    }
    if spec.selector.is_empty() || spec.port == 0 {
        return None;
    }
    let ports = std::iter::once(spec.port).chain(spec.extra_ports.iter().copied()).collect();
    Some((selector_string(&spec.selector), ports))
}

/// `POOL_API` value that reads the upstream Gateway API Inference Extension
/// pool (the one llm-d deploys) instead of the `cam-router.ai` CRD.
pub const UPSTREAM_POOL_API: &str = "inference.networking.k8s.io/v1";

/// Upstream InferencePool spec -> membership-only `PoolSpec`: upstream has
/// no routing fields (llm-d keeps them in EPP config), so policy and limits
/// stay on the file/env values.
pub fn upstream_spec(spec: &serde_json::Value) -> PoolSpec {
    let selector = spec["selector"]["matchLabels"]
        .as_object()
        .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string()))).collect())
        .unwrap_or_default();
    let mut ports = spec["targetPorts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| u16::try_from(p["number"].as_u64()?).ok());
    let port = ports.next().unwrap_or(0);
    PoolSpec { selector, port, extra_ports: ports.collect(), ..PoolSpec::default() }
}

/// Poll loop: GET the named InferencePool every 5s, apply changes.
/// Runs only when `POOL_NAME` is set; API failure keeps last config.
pub async fn run_pool_poll(
    live: SharedLive,
    pool_tx: tokio::sync::watch::Sender<(String, Vec<u16>)>,
    namespace: String,
    name: String,
) {
    use kube::api::{Api, ApiResource, DynamicObject};
    let client = match kube::Client::try_default().await {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "pool watcher: k8s client failed, file config only");
            return;
        }
    };
    let upstream = std::env::var("POOL_API").as_deref() == Ok(UPSTREAM_POOL_API);
    let (group, version) = if upstream {
        ("inference.networking.k8s.io", "v1")
    } else {
        ("cam-router.ai", "v1alpha1")
    };
    let ar = ApiResource {
        group: group.to_string(),
        version: version.to_string(),
        api_version: format!("{group}/{version}"),
        kind: "InferencePool".to_string(),
        plural: "inferencepools".to_string(),
    };
    let namespace = if namespace.is_empty() { client.default_namespace().to_string() } else { namespace };
    tracing::info!(pool = %name, %namespace, api = %ar.api_version, "pool watcher starting");
    let api: Api<DynamicObject> = Api::namespaced_with(client, &namespace, &ar);
    let mut last: Option<PoolSpec> = None;
    loop {
        match api.get(&name).await {
            Ok(obj) => match {
                let raw = obj.data.get("spec").cloned().unwrap_or_default();
                if upstream {
                    Ok(upstream_spec(&raw))
                } else {
                    serde_json::from_value::<PoolSpec>(raw)
                }
            } {
                Ok(spec) => {
                    if last.as_ref() != Some(&spec) {
                        tracing::info!(pool = %name, spec = ?spec, "pool CR changed, hot-reloading");
                        if let Some(m) = apply_spec(&live, &spec) {
                            pool_tx.send_if_modified(|cur| {
                                let changed = *cur != m;
                                *cur = m;
                                changed
                            });
                        }
                        last = Some(spec);
                    }
                }
                Err(e) => tracing::warn!(error = %e, "pool CR spec parse failed, keeping last"),
            },
            Err(e) => tracing::warn!(error = %e, pool = %name, "pool CR get failed, keeping last"),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn live() -> SharedLive {
        live_with(HashMap::new())
    }

    fn live_with(profiles: HashMap<String, crate::config::ResolvedProfile>) -> SharedLive {
        Arc::new(std::sync::RwLock::new(LiveConfig::boot(
            AnyPolicy::from_name("round_robin", &PolicyCfg::default()),
            100,
            0,
            0.9,
            2.0,
            150.0,
            5,
            profiles,
            crate::alias::ModelAliases::default(),
        )))
    }

    fn resolved(policy: &str, max_inflight: usize) -> crate::config::ResolvedProfile {
        crate::config::ResolvedProfile {
            policy: policy.into(),
            weights: crate::config::WeightsCfg {
                prefix: 1.0,
                load: 0.5,
                kv: 0.5,
                tier: 0.2,
            },
            max_inflight,
            queue_wait_ms: 0,
            kv_shed_perc: 0.9,
        }
    }

    #[test]
    fn every_profile_gets_its_own_route_at_boot() {
        let live = live_with(HashMap::from([("batch".to_string(), resolved("least_inflight", 7))]));
        let l = live.read().unwrap();
        let r = &l.profile_routes["batch"];
        assert_eq!((r.policy.name(), r.max_inflight), ("least_inflight", 7));
        assert_eq!(l.route().policy.name(), "round_robin");
    }

    #[test]
    fn upstream_pool_maps_membership_only() {
        let spec = serde_json::json!({
            "selector": {"matchLabels": {"app": "vllm", "llm-d.ai/role": "decode"}},
            "targetPorts": [{"number": 8000}, {"number": 8001}],
            "endpointPickerRef": {"name": "epp", "port": {"number": 9002}}
        });
        let s = upstream_spec(&spec);
        assert_eq!(selector_string(&s.selector), "app=vllm,llm-d.ai/role=decode");
        assert_eq!((s.port, s.policy.as_str(), s.max_inflight), (8000, "", 0));
        // Membership flows to discovery; the live policy is untouched.
        let l = live();
        let before = l.read().unwrap().policy.name();
        assert_eq!(apply_spec(&l, &s), Some(("app=vllm,llm-d.ai/role=decode".into(), vec![8000, 8001])));
        assert_eq!(l.read().unwrap().policy.name(), before);
        // A malformed pool yields no membership change.
        assert_eq!(apply_spec(&l, &upstream_spec(&serde_json::json!({}))), None);
    }

    #[test]
    fn own_crd_reads_extra_ports() {
        let s: PoolSpec = serde_json::from_value(serde_json::json!({
            "selector": {"app": "vllm"}, "port": 8000, "extraPorts": [8001]
        }))
        .unwrap();
        assert_eq!(apply_spec(&live(), &s), Some(("app=vllm".into(), vec![8000, 8001])));
    }

    #[test]
    fn selector_string_sorts() {
        let sel: HashMap<String, String> = [("b".into(), "2".into()), ("a".into(), "1".into())]
            .into_iter()
            .collect();
        assert_eq!(selector_string(&sel), "a=1,b=2");
    }

    #[test]
    fn apply_switches_policy_and_limits() {
        let l = live();
        let spec = PoolSpec {
            selector: [("cam-router.ai/backend".into(), "vllm".into())].into_iter().collect(),
            port: 8001,
            policy: "least_inflight".into(),
            weights: None, // keep boot weights (partial CR)
            max_inflight: 7,
            kv_shed_perc: 0.5,
            ..Default::default()
        };
        let membership = apply_spec(&l, &spec);
        assert_eq!(
            membership,
            Some(("cam-router.ai/backend=vllm".to_string(), vec![8001]))
        );
        let g = l.read().unwrap();
        assert_eq!(g.policy.name(), "least_inflight");
        assert_eq!((g.max_inflight, g.transfer_per_kb, g.recompute_ms), (7, 2.0, 150.0));
        assert!((g.kv_shed_perc - 0.5).abs() < 1e-9);
        // Zero interval in the CR keeps the boot value (partial CRs must
        // not stall scraping as a side effect).
        assert_eq!(g.telemetry_interval_secs, 5);
    }

    #[test]
    fn nonzero_interval_applies() {
        let l = live();
        let spec = PoolSpec { telemetry_interval_secs: 15, ..Default::default() };
        assert!(apply_spec(&l, &spec).is_none());
        assert_eq!(l.read().unwrap().telemetry_interval_secs, 15);
    }

    #[test]
    fn empty_spec_keeps_everything() {
        let l = live();
        assert!(apply_spec(&l, &PoolSpec::default()).is_none());
        let g = l.read().unwrap();
        assert_eq!(g.policy.name(), "round_robin");
        assert_eq!(g.max_inflight, 100);
    }

    #[test]
    fn aliases_hot_swap_and_clear() {
        let l = live();
        let spec = PoolSpec {
            model_aliases: Some(crate::alias::ModelAliases::parse("chat=qwen").unwrap()),
            ..Default::default()
        };
        apply_spec(&l, &spec);
        assert_eq!(
            l.read().unwrap().model_aliases.resolve("chat", None),
            Some("qwen")
        );
        let clear = PoolSpec {
            model_aliases: Some(crate::alias::ModelAliases::default()),
            ..Default::default()
        };
        apply_spec(&l, &clear);
        assert_eq!(l.read().unwrap().model_aliases.resolve("chat", None), None);
    }

    #[test]
    fn profile_switch_applies_bundle() {
        let mut profs = HashMap::new();
        profs.insert("fast".into(), resolved("least_inflight", 7));
        let l = live_with(profs);
        let spec = PoolSpec { policy: "profile:fast".into(), ..Default::default() };
        assert!(apply_spec(&l, &spec).is_none());
        let g = l.read().unwrap();
        assert_eq!(g.policy.name(), "least_inflight");
        assert_eq!(g.max_inflight, 7);
    }

    #[test]
    fn unknown_profile_keeps_current() {
        let l = live();
        let spec = PoolSpec { policy: "profile:nope".into(), ..Default::default() };
        assert!(apply_spec(&l, &spec).is_none());
        let g = l.read().unwrap();
        assert_eq!(g.policy.name(), "round_robin");
        assert_eq!(g.max_inflight, 100);
    }

    #[test]
    fn misspelled_policy_keeps_current() {
        let l = live();
        apply_spec(&l, &PoolSpec { policy: "least_inflight".into(), ..Default::default() });
        apply_spec(&l, &PoolSpec { policy: "prefx_affinity".into(), ..Default::default() });
        apply_spec(&l, &PoolSpec { policy: "pipeline:prefix=x".into(), ..Default::default() });
        assert_eq!(l.read().unwrap().policy.name(), "least_inflight");
    }
}
