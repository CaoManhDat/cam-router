//! How the router learns about vLLM backends.
//!
//! Two modes, same `Registry` sink:
//! - `Static`: from `cam-router.yaml` (local runs, compose). Nothing watches.
//! - `K8s`: watch Pods by label (`cam-router.ai/backend=vllm`), map each
//!   Ready Pod to `http://<podIP>:<port>`. Scale/restart/rollout flows into
//!   the registry with no router restart — the thing static env config cannot do.
//!
//! Mapping Pod -> backend id: Pod name (`vllm-0`, `vllm-7f9c-abc`). Stable
//! across re-lists, unique per replica, visible in `kubectl get pods`.

use crate::state::SharedRegistry;
use futures::{StreamExt, TryStreamExt};
use k8s_openapi::api::core::v1::Pod;
use kube::{api::ListParams, runtime::watcher, Api, Client};

// ---------------------------------------------------------------------------
// K8s Pod watcher: the replacement for env-var backend lists.
// ---------------------------------------------------------------------------

/// Watch vLLM Pods forever, translating Pod events into registry upserts.
/// Never returns; logs errors and keeps serving the last-known set.
///
/// Membership (label selector + port) arrives on a watch channel and is
/// re-read on every outer-loop pass: the pool watcher sends a new pair
/// when the InferencePool CR changes, and this task rebuilds its K8s
/// watcher — `kubectl apply` re-targets the fleet with no router restart.
pub async fn run_k8s_watcher(
    registry: SharedRegistry,
    namespace: String,
    mut membership: tokio::sync::watch::Receiver<(String, Vec<u16>)>,
) {
    // `Client::try_default`: in-cluster config as a Pod, kubeconfig locally
    // against kind. One client reused for both watch + reconcile lists.
    let client = match Client::try_default().await {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "k8s client failed, static set only");
            return;
        }
    };
    let namespace = if namespace.is_empty() { client.default_namespace().to_string() } else { namespace };
    // False once the pool sender is gone; a closed watch channel resolves
    // `changed()` immediately, so it must be switched off, not polled.
    let mut pool_open = true;
    loop {
        // Current pool membership (selector + port). Boot values come
        // from file/env; the pool CR overrides them live.
        let (selector, ports) = membership.borrow().clone();
        // Initial reconcile BEFORE watching: the stream only fires on *changes*,
        // so a router starting into a steady-state cluster would otherwise serve
        // 503s until the next Pod event. Seed the registry first, then watch.
        if let Err(e) = reconcile(&client, &registry, &namespace, &selector, &ports).await {
            tracing::warn!(error = %e, "initial reconcile failed, starting empty");
        }
        // kube 1.x watcher takes a Config (not ListParams) for label selection.
        let wc = watcher::Config {
            label_selector: Some(selector.clone()),
            ..Default::default()
        };
        let pods: Api<Pod> = Api::namespaced(client.clone(), &namespace);
        let mut stream = watcher(pods, wc).boxed();
        tracing::info!(%namespace, %selector, ?ports, "k8s pod watcher (re)started");

        // Periodic resync: the watch stream only fires on *changes* after its
        // internal LIST. A backend that flips Ready in the gap between our
        // initial reconcile and the watcher's LIST (seen live: prefill pod
        // missing until router restart) would otherwise stay invisible until
        // the next Pod event. 10s bounds that staleness; reconcile is a
        // tiny LIST at our scale.
        // A fixed interval, not a per-iteration `sleep`: a sleep recreated on
        // every select! round restarts whenever any watch event lands, so a
        // chatty stream could starve the resync. Observed on kind: sims that
        // turned Ready after router boot stayed invisible until restart.
        let mut resync = tokio::time::interval(std::time::Duration::from_secs(10));
        resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        resync.tick().await; // first tick is immediate; initial reconcile already ran
        loop {
            tokio::select! {
                ev = stream.try_next() => {
                    match ev {
                        // We deliberately ignore the event payload shape (Apply/Delete etc.)
                        // and reconcile from a fresh LIST on every event. Pod count is tiny
                        // (single digits), so full reconcile is cheaper than getting
                        // incremental bookkeeping wrong (missed delete = blackhole traffic).
                        Ok(_) => {
                            if let Err(e) = reconcile(&client, &registry, &namespace, &selector, &ports).await
                            {
                                tracing::warn!(error = %e, "reconcile failed, keeping stale set");
                            }
                        }
                        Err(e) => {
                            // Watcher stream error (RBAC, API flap): backoff, rebuild stream.
                            tracing::warn!(error = %e, "watch error, retrying in 5s");
                            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                            break;
                        }
                    }
                }
                changed = membership.changed(), if pool_open => {
                    if changed.is_err() {
                        // No pool CR watcher (sender dropped at boot) or it
                        // exited: membership is fixed from here on. Keep
                        // watching Pods. Returning here froze discovery
                        // after the first LIST on every deploy without an
                        // InferencePool CR (found on the kind h2h harness).
                        pool_open = false;
                        continue;
                    }
                    tracing::info!("pool membership changed, rebuilding pod watcher");
                    break;
                }
                _ = resync.tick() => {
                    if let Err(e) = reconcile(&client, &registry, &namespace, &selector, &ports).await {
                        tracing::warn!(error = %e, "periodic resync failed, keeping stale set");
                    }
                }
            }
        }
    }
}

/// List Ready Pods now and upsert each; prune registry entries whose Pod
/// vanished. Called on every watch event (cheap at our scale).
async fn reconcile(
    client: &Client,
    registry: &SharedRegistry,
    namespace: &str,
    selector: &str,
    ports: &[u16],
) -> Result<(), String> {
    let before = registry.len();
    let pods: Api<Pod> = Api::namespaced(client.clone(), namespace);
    let list = pods
        .list(&ListParams::default().labels(selector))
        .await
        .map_err(|e| format!("list pods: {e}"))?;

    // Collect live Pod names first so we can prune stale entries after.
    let mut live = std::collections::HashSet::new();
    for pod in list.items {
        let name = pod.metadata.name.clone().unwrap_or_default();
        if name.is_empty() || is_group_worker(pod.metadata.labels.as_ref()) {
            continue;
        }
        // PodIP is None while Pending — skip until kubelet assigns it.
        let Some(ip) = pod.status.as_ref().and_then(|s| s.pod_ip.clone()) else {
            continue;
        };
        // Only advertise Ready Pods: vLLM model load takes minutes, and a
        // PodIP that answers TCP but not /health is a tail-latency trap.
        // A terminating Pod (deletionTimestamp set) can still report
        // Ready=True for seconds while it shuts down; stop picking it at
        // once so scale-down does not route into a closing engine.
        let terminating = pod.metadata.deletion_timestamp.is_some();
        let ready = !terminating
            && pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .map(|conds| {
                conds
                    .iter()
                    .any(|c| c.type_ == "Ready" && c.status == "True")
            })
            .unwrap_or(false);
        if !ready {
            // Explicitly de-advertise: router stops picking it immediately.
            for port in ports {
                registry.remove_with_ranks(&backend_id(&name, *port, ports.len()));
            }
            continue;
        }
        // Prefer zone label for hierarchical routing; fallback "k8s".
        let cluster = pod
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("topology.kubernetes.io/zone").cloned())
            .unwrap_or_else(|| "k8s".to_string());
        let role = pod_role(pod.metadata.labels.as_ref());
        let dp_size = pod_dp_size(pod.metadata.labels.as_ref());
        for &port in ports {
            let id = backend_id(&name, port, ports.len());
            live.extend(registry.upsert_ranks(id, format!("http://{ip}:{port}"), cluster.clone(), role.clone(), dp_size));
        }
    }
    // Prune K8s-learned entries whose Pod is gone. Local dev backends
    // (`cluster == "local"`) are left alone for hybrid static+k8s setups.
    for be in registry.snapshot() {
        if !live.contains(&be.id) && be.cluster != "local" {
            tracing::info!(backend = %be.id, "pod gone, removing backend");
            registry.remove(&be.id);
        }
    }
    if registry.len() != before {
        tracing::info!(listed = live.len(), backends = registry.len(), "k8s reconcile");
    }
    Ok(())
}

/// One port keeps the bare Pod name (unchanged ids, metrics, sessions);
/// multi-port Pods (data-parallel ranks) get one backend per port.
fn backend_id(pod: &str, port: u16, port_count: usize) -> String {
    if port_count > 1 { format!("{pod}:{port}") } else { pod.to_string() }
}

/// LeaderWorkerSet worker (index > 0) of a multi-host replica (TPU slice,
/// Trn2 UltraServer, multi-node vLLM): it inherits the leader's labels but
/// only the leader serves HTTP, so the replica is routed as its leader.
fn is_group_worker(labels: Option<&std::collections::BTreeMap<String, String>>) -> bool {
    labels
        .and_then(|l| l.get("leaderworkerset.sigs.k8s.io/worker-index"))
        .is_some_and(|i| i != "0")
}

/// P/D role from Pod labels: ours (`cam-router.ai/role`) wins, llm-d's
/// (`llm-d.ai/role`) lets an llm-d fleet drop in unchanged. Unlabeled Pods
/// are `coupled` (both pools), so existing manifests keep working.
/// `cam-router.ai/dp-size`: data-parallel ranks behind the Pod's port.
fn pod_dp_size(labels: Option<&std::collections::BTreeMap<String, String>>) -> u32 {
    labels.and_then(|l| l.get("cam-router.ai/dp-size")).and_then(|v| v.parse().ok()).unwrap_or(1)
}

fn pod_role(labels: Option<&std::collections::BTreeMap<String, String>>) -> String {
    labels
        .and_then(|l| l.get("cam-router.ai/role").or_else(|| l.get("llm-d.ai/role")))
        .cloned()
        .unwrap_or_else(|| "coupled".to_string())
}

#[cfg(test)]
mod tests {
    use super::{backend_id, is_group_worker, pod_dp_size, pod_role};

    #[test]
    fn dp_size_comes_from_the_pod_label() {
        assert_eq!(pod_dp_size(Some(&labels(&[("cam-router.ai/dp-size", "4")]))), 4);
        assert_eq!(pod_dp_size(Some(&labels(&[("cam-router.ai/dp-size", "x")]))), 1);
        assert_eq!(pod_dp_size(None), 1);
    }
    use std::collections::BTreeMap;

    fn labels(kv: &[(&str, &str)]) -> BTreeMap<String, String> {
        kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn role_reads_ours_then_llm_d_then_defaults() {
        assert_eq!(pod_role(None), "coupled");
        assert_eq!(pod_role(Some(&labels(&[("llm-d.ai/role", "decode")]))), "decode");
        let both = labels(&[("llm-d.ai/role", "decode"), ("cam-router.ai/role", "prefill")]);
        assert_eq!(pod_role(Some(&both)), "prefill");
    }

    #[test]
    fn only_group_leaders_serve() {
        let index = |i| labels(&[("leaderworkerset.sigs.k8s.io/worker-index", i)]);
        assert!(!is_group_worker(None));
        assert!(!is_group_worker(Some(&index("0"))));
        assert!(is_group_worker(Some(&index("1"))));
    }

    #[test]
    fn multi_port_pods_get_one_id_per_port() {
        assert_eq!(backend_id("vllm-0", 8000, 1), "vllm-0");
        assert_eq!(backend_id("vllm-0", 8001, 2), "vllm-0:8001");
    }
}
