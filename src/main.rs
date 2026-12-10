//! cam-router router binary: wire config + discovery + policy + server.
//!
//! Startup sequence:
//!   1. Load `cam-router.yaml` (or defaults) + env overrides (`config.rs`).
//!   2. Seed registry from static list (empty in K8s mode).
//!   3. Spawn K8s Pod watcher if `discovery.mode == k8s` (background task).
//!   4. Serve axum on `listen` forever.
//!
//! Shutdown: SIGTERM drains in-flight proxied requests (see below).

mod alias;
mod config;
mod discovery;
mod files;
mod flow;
mod metrics;
mod evict;
mod lora_load;
mod migrate;
mod mirror;
mod normalize;
mod otel;
mod policy;
mod pool;
// shortcut: parked until the GPU run gives real traces; wire into routing then.
#[allow(dead_code)]
mod prefix_store;
mod prefix_sync;
mod kv_events;
mod batch;
mod chain;
mod tokenize;
mod zmq_gateway;
mod proxy;
mod queue;
mod session;
mod session_sync;
mod server;
mod state;
mod telemetry;
mod peers;
mod usage;

use config::{AppConfig, Discovery};
use policy::{AnyPolicy, Weights};
use state::Registry;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    // `RUST_LOG=debug` for policy decisions, default info for normal runs.
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer())
        .with(otel::layer())
        .init();

    // File-first config: same struct serves local YAML and K8s ConfigMap.
    let cfg = AppConfig::load();
    tracing::info!(
        listen = %cfg.listen, policy = %cfg.policy,
        discovery = ?cfg.discovery,
        "cam-router starting"
    );

    // Registry starts from static list; K8s watcher upserts live Pods after.
    // (from_static already inserts; no separate seed step needed.)
    let mut reg = Registry::from_static(vec![]);
    let mut own_publishers = Vec::new();
    for b in cfg.static_backends() {
        if let Some(endpoint) = b.kv_events.clone() {
            own_publishers.push(zmq_gateway::ZmqConfig { endpoint, topic: String::new(), backend_id: b.id.clone(), replay: b.kv_replay.clone() });
        }
        reg.upsert_ranks(b.id, b.url, b.cluster, b.role, b.dp_size);
    }
    reg.set_outlier(cfg.outlier_errors, cfg.ejection_secs);
    let registry: state::SharedRegistry = Arc::new(reg);

    // Optional HF tokenizer for token-true block boundaries
    // (`TOKENIZER_PATH` unset = char-ratio fallback, zero behavior change).
    tokenize::init_from_env();
    if tokenize::is_active() {
        tracing::info!(block_ids = crate::tokenize::block_ids(), "tokenizer blocks active");
    }

    // Runtime policy from config: RR default, least_inflight/prefix switchable,
    // or `profile:<name>` for a named bundle (policy + weights + limits).
    // Scorer weights + P/D cost model ride along (pool-agnostic policies
    // ignore the P/D half). This is the boot default — the pool watcher
    // below hot-swaps it when POOL_NAME is set (CR `profile:<name>` works too).
    use policy::PolicyCfg;
    use pool::LiveConfig;
    let profiles = cfg.resolve_all_profiles();
    let active = cfg.resolve_policy(&cfg.policy);
    tracing::info!(policy = %active.policy, profile = %cfg.policy, "routing profile resolved");
    // Inactive profiles too: the pool CR can switch to one at any time.
    let invalid = std::iter::once(("policy".to_string(), &active.policy))
        .chain(profiles.iter().map(|(n, p)| (format!("profile {n}"), &p.policy)))
        .find_map(|(what, pol)| policy::validate_name(pol).err().map(|e| format!("{what}: {e}")));
    if let Some(e) = invalid {
        tracing::error!(error = %e, "invalid routing policy, refusing to start");
        eprintln!("cam-router: {e}");
        std::process::exit(2);
    }
    let weights = Weights {
        prefix: active.weights.prefix as f32,
        load: active.weights.load as f32,
        kv: active.weights.kv as f32,
        tier: active.weights.tier as f32,
    };
    let pcfg = PolicyCfg {
        weights,
        transfer_per_kb: cfg.transfer_ms_per_kb,
        recompute_ms: cfg.recompute_ms,
    };
    let live: pool::SharedLive = Arc::new(std::sync::RwLock::new(LiveConfig::boot(
        AnyPolicy::from_name(&active.policy, &pcfg),
        active.max_inflight,
        active.queue_wait_ms,
        active.kv_shed_perc,
        cfg.transfer_ms_per_kb,
        cfg.recompute_ms,
        cfg.telemetry_interval_secs,
        profiles,
        cfg.model_aliases.clone(),
    )));

    // Background Pod watcher (K8s mode only). Membership is a watch channel
    // so the pool watcher can re-target the fleet live (selector + port
    // from the InferencePool CR). Static mode + POOL_NAME: policy/limits
    // hot-reload still works (membership is the static list).
    let pool_name = std::env::var("POOL_NAME").ok().filter(|s| !s.is_empty());
    match cfg.discovery.clone() {
        Discovery::K8s { namespace, selector, port } => {
            let (pool_tx, pool_rx) = tokio::sync::watch::channel((selector, vec![port]));
            let reg = registry.clone();
            let ns = namespace.clone();
            tokio::spawn(async move {
                discovery::run_k8s_watcher(reg, ns, pool_rx).await;
            });
            if let Some(name) = pool_name {
                let pool_ns =
                    std::env::var("POOL_NAMESPACE").unwrap_or(namespace);
                let pool_live = live.clone();
                tokio::spawn(async move {
                    pool::run_pool_poll(pool_live, pool_tx, pool_ns, name).await;
                });
            }
        }
        Discovery::Static { .. } => {
            if let Some(name) = pool_name {
                let (pool_tx, _pool_rx) =
                    tokio::sync::watch::channel((String::new(), Vec::<u16>::new()));
                let pool_ns =
                    std::env::var("POOL_NAMESPACE").unwrap_or_default();
                let pool_live = live.clone();
                tokio::spawn(async move {
                    pool::run_pool_poll(pool_live, pool_tx, pool_ns, name).await;
                });
            }
        }
    }

    let (metrics, prom_reg) = metrics::Metrics::new();
    // Telemetry scraper (background, never on hot path). Always spawned:
    // interval 0 pauses scraping, and the CR can retune it live.
    {
        let reg = registry.clone();
        let m = metrics.clone();
        let live_scrape = live.clone();
        tracing::info!(interval_secs = cfg.telemetry_interval_secs, "backend telemetry scraper starting");
        tokio::spawn(async move {
            telemetry::run_loop(reg, m, live_scrape).await;
        });
    }
    // ZMQ gateway (white-box native wire). Disabled unless
    // `ZMQ_KV_ENDPOINT` or `ZMQ_KV_BIND` is set; same apply path as POST /kv-events.
    if let Some(bind) = zmq_gateway::ZmqConfig::bind_from_env() {
        tracing::info!(endpoint = %bind, "zmq bind gateway starting");
        let reg = registry.clone();
        tokio::spawn(async move {
            zmq_gateway::run_bind_loop(bind, reg).await;
        });
    } else if let Some(port) = zmq_gateway::pull_port() {
        tracing::info!(port, "zmq gateway pulling from every backend");
        let reg = registry.clone();
        tokio::spawn(async move {
            zmq_gateway::run_pull_loop(port, reg).await;
        });
    } else if let Some(zcfg) = zmq_gateway::ZmqConfig::from_env() {
        tracing::info!(endpoint = %zcfg.endpoint, backend = %zcfg.backend_id, "zmq gateway starting");
        tokio::spawn(async move {
            zmq_gateway::run_loop(zcfg).await;
        });
    }
    for zcfg in own_publishers {
        tracing::info!(endpoint = %zcfg.endpoint, backend = %zcfg.backend_id, "zmq subscriber for the backend's own publisher");
        tokio::spawn(zmq_gateway::run_loop(zcfg));
    }
    // Speculative TTL: with KV events on, an unconfirmed prefix entry the
    // engine never stored stops attracting traffic after this long.
    let ttl_ms: u64 = std::env::var("SPECULATIVE_TTL_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0);
    if ttl_ms > 0 {
        let ttl = std::time::Duration::from_millis(ttl_ms);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(ttl).await;
                if let Some(store) = crate::prefix_sync::registered_store() {
                    store.expire_unconfirmed(ttl);
                }
            }
        });
    }
    // One client for all backends: pooling matters once RPS grows under bench load.
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(32)
        // A deleted Pod's IP often drops SYNs instead of refusing; without
        // this a request waits the OS connect timeout (>1 min) before failover.
        // Safe to retry: nothing was sent.
        .connect_timeout(std::time::Duration::from_secs(3))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let session_ttl = std::env::var("SESSION_TTL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600);
    let session_max = std::env::var("SESSION_MAX")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let sessions = Arc::new(crate::session::SessionTable::new(
        std::time::Duration::from_secs(session_ttl),
        session_max,
    ));
    session_sync::maybe_attach(&sessions);
    let st = server::AppState {
        live: live.clone(),
        registry: registry.clone(),
        metrics,
        prom_reg,
        client,
        enable_retry: cfg.enable_retry,
        batches: crate::batch::BatchStore::new(),
        flows: Arc::new(crate::flow::FlowGate::new()),
        flow_control: std::env::var("FLOW_CONTROL").map(|v| v != "0").unwrap_or(true),
        sessions,
        evictions: Default::default(),
        flow_limits: Arc::new(
            crate::flow::FlowLimits::parse(&std::env::var("FLOW_LIMITS").unwrap_or_default())
                .and_then(|l| l.with_budgets(&std::env::var("FLOW_TOKENS").unwrap_or_default()))
                .unwrap_or_else(|e| {
                    tracing::warn!("ignoring FLOW_LIMITS and FLOW_TOKENS: {e}");
                    crate::flow::FlowLimits::default()
                }),
        ),
        cold_start_wait: std::time::Duration::from_millis(
            std::env::var("COLD_START_WAIT_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(0),
        ),
        band_ttl: Arc::new(
            crate::flow::BandTtl::parse(&std::env::var("FLOW_TTL_MS").unwrap_or_default())
                .unwrap_or_else(|e| {
                    // Bad config shouldn't take the router down: fall back
                    // to the global queue_wait_ms.
                    tracing::warn!("ignoring FLOW_TTL_MS: {e}");
                    crate::flow::BandTtl::default()
                }),
        ),
    };
    tokio::spawn(crate::batch::resume_sweeper(st.clone()));
    crate::peers::share_flows(st.flow_limits.clone());
    let app = server::router(st);
    let listener = tokio::net::TcpListener::bind(&cfg.listen).await.unwrap();
    tracing::info!("listening on {}", cfg.listen);
    // Honor SIGTERM (K8s scale-down, rollout). As container PID 1 the
    // kernel ignores SIGTERM without an explicit handler — without this the
    // Pod stays Terminating forever and chaos tests silently pass. Drain
    // in-flight proxied requests (mock delays are ms-scale) then exit so
    // endpoints update and traffic moves to live backends.
    // TCP_NODELAY: SSE chunks are tiny; with Nagle on, each small write
    // waits for the client's delayed ACK (~40ms on Linux). Measured on the
    // kind h2h harness: +30ms per streamed request at concurrency 1.
    axum::serve(listener, app)
        .tcp_nodelay(true)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap();
    // The exporter's HTTP client blocks: flush off the async workers.
    let _ = tokio::task::spawn_blocking(otel::shutdown).await;
}

/// Ctrl-C (local dev) or SIGTERM (K8s). Whichever fires first wins.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("ctrl-c handler failed");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler failed")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    let sigterm = tokio::select! {
        _ = ctrl_c => false,
        _ = terminate => true,
    };
    // On SIGTERM keep accepting for a short grace period: Service endpoints
    // and kube-proxy rules update asynchronously, so new connections still
    // arrive for a moment after the Pod is told to stop. Closing the
    // listener at once refuses them (measured: 1 of 212 requests failed in
    // a rolling restart). SHUTDOWN_DELAY_SECS=0 disables.
    if sigterm {
        let delay = std::env::var("SHUTDOWN_DELAY_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(3);
        tracing::info!(delay_secs = delay, "SIGTERM: serving through endpoint removal");
        tokio::time::sleep(std::time::Duration::from_secs(delay)).await;
    }
    tracing::info!("shutdown signal received, draining in-flight");
}
