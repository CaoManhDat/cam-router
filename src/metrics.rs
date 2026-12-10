//! Prometheus metrics: the evidence behind every routing claim.
//!
//! Four core series, all labelled by backend (and policy where relevant):
//! - `cam_router_requests_total{backend,status}`: ok vs error per backend.
//! - `cam_router_model_requests_total{model}`: requests by advertised model,
//!   with `none`/`unknown` sentinels to bound label cardinality.
//! - `cam_router_model_alias_total{alias,target}`: config-bounded alias decisions.
//! - `cam_router_context_unfit_total{model}`: requests no serving backend can hold.
//! - `cam_router_mirror_total{outcome}`: canary copies (ok, error, skipped).
//! - `cam_router_inflight{backend}`: live gauge, inc on pick / dec on finish.
//! - `cam_router_duration_seconds{backend}`: E2E histogram for p50/p95/p99.
//! - `cam_router_selected_total{backend,policy}`: routing decisions per policy.
//!
//! Plus routing extensions: `prefix_hits/misses`, `shed_total`,
//! `retry_total`, `ejections_total`, `ttft_seconds` (stream TTFT),
//! `scheduling_seconds` (decision latency), `ready_endpoints` gauge,
//! `queue_wait_seconds` + `queue_total` + `queue_depth` (bounded slot wait),
//! `flow_queue_depth` + `flow_dispatched_total` (priority/fairness gate),
//! `inflight_tokens` + `saturation` (size-aware load + composite signal),
//! `burst_rate` (sliding-window dispatch count / burst guard),
//! `session_total` (client-session affinity hit/miss), `policy_info` (live policy).
//!
//! Served on `/metrics` (same port as traffic).
//! Bench results + these series are what make "prefix affinity +X%" credible.

use prometheus::core::{Collector, MetricVec, MetricVecBuilder};
use prometheus::{GaugeVec, HistogramVec, IntCounterVec, IntGaugeVec, Opts, Registry};
use std::{collections::HashMap, sync::Arc};

/// Handles to increment/observe. Clone is cheap (inner Arc).
#[derive(Debug, Clone)]
pub struct Metrics {
    /// Counter: routed requests by backend + outcome.
    pub requests_total: IntCounterVec,
    /// Counter: requests by routed model (after alias resolution). Only
    /// discovered model ids become labels; absent and unadvertised ids use
    /// `none` and `unknown` respectively.
    pub model_requests_total: IntCounterVec,
    pub context_unfit_total: IntCounterVec,
    /// Counter: engine-reported tokens by flow (named in `FLOW_LIMITS`, else
    /// `default`/`other`) and type (prompt, completion, cached).
    pub tokens_total: IntCounterVec,
    /// Counter: mirrored canary copies by outcome (ok, error, skipped).
    pub mirror_total: IntCounterVec,
    /// Counter: resolved aliases by configured alias and concrete target.
    pub model_alias_total: IntCounterVec,
    /// Gauge: current in-flight per backend (drives least_inflight).
    pub inflight: IntGaugeVec,
    /// Gauge: estimated prompt tokens in flight per backend (chars/4,
    /// drives token_load). Rises/falls with the inflight gauge.
    pub inflight_tokens: IntGaugeVec,
    /// Gauge: saturation composite per backend (max of concurrency,
    /// KV-pressure, remote-queue terms, 0..1+). The autoscaler's signal.
    pub saturation: GaugeVec,
    /// Gauge: recent dispatches per backend in the burst window, set at
    /// `/metrics` scrape from the registry's sliding counter. The burst
    /// guard's observable signal (registry has no metrics handle, so a
    /// counter incremented at exclusion time would invert the dependency).
    pub burst_rate: GaugeVec,
    pub kv_events: GaugeVec,
    /// Histogram: end-to-end seconds per backend (default buckets fine for ms).
    pub duration: HistogramVec,
    /// Counter: decisions per backend per policy (proves policy actually ran).
    pub selected_total: IntCounterVec,
    /// Counter: affinity HITs per backend (table owned the prefix).
    pub prefix_hits: IntCounterVec,
    /// Counter: affinity MISSes per backend (new prefix or shed).
    pub prefix_misses: IntCounterVec,
    /// Counter: session affinity lookups by outcome (`hit` / `miss`).
    pub session_total: IntCounterVec,
    /// Counter: shed decisions by reason (`overload` when a pick lands on
    /// a backend already above max_inflight; client should retry elsewhere).
    pub shed_total: IntCounterVec,
    /// Counter: failover retries by outcome (`ok` rescued on fallback,
    /// `error` both backends failed). Proves chaos-test resilience.
    pub retry_total: IntCounterVec,
    /// Counter: passive-health-check ejections per backend. A backend that
    /// crosses `OUTLIER_ERRORS` consecutive failures stops receiving traffic
    /// for `EJECTION_SECS`. Spikes here = gray failure K8s didn't catch.
    pub ejections_total: IntCounterVec,
    /// Histogram: TTFT (time-to-first-token) per backend, stream path only
    /// (non-stream has no first-chunk signal). Calibration needs measured
    /// TTFT, not mock constants.
    pub ttft: HistogramVec,
    /// Histogram: routing-decision latency (policy.select time) per policy.
    /// Proves router overhead stays a small fraction of request latency.
    pub scheduling: HistogramVec,
    /// Gauge: backends currently eligible for selection (not ejected).
    /// Set on every `/metrics` scrape from `selectable_snapshot`.
    pub ready_endpoints: prometheus::IntGauge,
    // --- Backend telemetry (scraped from backend `/metrics`) ---
    /// Last-scraped vLLM `num_requests_waiting` per backend.
    pub backend_waiting: IntGaugeVec,
    /// Last-scraped vLLM `kv_cache_usage_perc` per backend.
    pub backend_kv_perc: GaugeVec,
    /// Last-scraped vLLM prefix-cache query counter per backend.
    pub backend_prefix_queries: IntGaugeVec,
    /// Last-scraped vLLM prefix-cache hit counter per backend.
    pub backend_prefix_hits: IntGaugeVec,
    /// Scrape attempts by backend + outcome (`ok` / `error`).
    pub telemetry_scrape_total: IntCounterVec,
    /// Estimated KV-transfer cost per disaggregated decision, labeled
    /// `prefill_backend -> decode_backend`. Simulated (mock sleeps it);
    /// real NIXL would report `vllm:nixl_xfer_time_seconds` here instead.
    pub transfer: HistogramVec,
    /// Scheduler attempts per policy (every select call).
    pub scheduler_attempts: IntCounterVec,
    /// Scheduler failures per policy + reason (`no_backends` = empty
    /// selectable set, `bad_backend` = winner vanished before lookup).
    /// llm-d tracks attempts/failures/filter-eliminated; filter-eliminated
    /// is N/A here (one ejection filter, counted via ejections_total).
    pub scheduler_failures: IntCounterVec,
    // --- Router queue (bounded slot wait) ---
    /// Histogram: seconds spent waiting for an inflight slot per backend.
    /// 0-observations (fast path) keep the mean honest across all picks.
    /// `role` (prefill/decode/coupled) lets the autoscaler scale one pool
    /// on its own pressure instead of fleet-wide noise.
    pub queue_wait: HistogramVec,
    /// Queue outcomes per backend + role (`admitted` served after waiting,
    /// `timeout` shed on deadline — counted in shed_total too).
    pub queue_total: IntCounterVec,
    /// Gauge: requests currently parked waiting for a slot per backend.
    /// The scaler signal shed-rate + inflight couldn't give.
    pub queue_depth: IntGaugeVec,
    // --- Flow gate (priority + fairness) ---
    /// Gauge: requests waiting in the flow gate by priority.
    /// Refreshed from the gate on every `/metrics` scrape.
    pub flow_queue_depth: IntGaugeVec,
    /// Counter: queued requests admitted through the flow gate by priority.
    pub flow_dispatched_total: IntCounterVec,
    /// Counter: finished batches by outcome (`completed` all items ran,
    /// `cancelled` the flag landed first). Per-item traffic is already in
    /// the request series (batched items are normal `serve_one` calls).
    pub batch_total: IntCounterVec,
    /// Info gauge: the live routing policy (1 on its label). Set on every
    /// scrape from the live config, so pool hot-reloads show without traffic.
    pub policy_info: IntGaugeVec,
}

impl Metrics {
    /// Build + register all series into a fresh registry (one per process).
    pub fn new() -> (Self, Arc<Registry>) {
        let registry = Arc::new(Registry::new());
        let requests_total = IntCounterVec::new(
            Opts::new("cam_router_requests_total", "total requests"),
            &["backend", "status"],
        )
        .unwrap();
        let context_unfit_total = IntCounterVec::new(
            Opts::new(
                "cam_router_context_unfit_total",
                "requests larger than every serving backend's max_model_len (routed anyway; upstream rejects)",
            ),
            &["model"],
        )
        .unwrap();
        let tokens_total = IntCounterVec::new(
            Opts::new("cam_router_tokens_total", "engine-reported tokens by flow and type"),
            &["flow", "type"],
        )
        .unwrap();
        let mirror_total = IntCounterVec::new(
            Opts::new("cam_router_mirror_total", "request copies sent to MIRROR_URL, by outcome"),
            &["outcome"],
        )
        .unwrap();
        let model_requests_total = IntCounterVec::new(
            Opts::new("cam_router_model_requests_total", "requests by advertised model"),
            &["model"],
        )
        .unwrap();
        let model_alias_total = IntCounterVec::new(
            Opts::new("cam_router_model_alias_total", "resolved model aliases"),
            &["alias", "target"],
        )
        .unwrap();
        let inflight = IntGaugeVec::new(
            Opts::new("cam_router_inflight", "inflight per backend"),
            &["backend"],
        )
        .unwrap();
        let inflight_tokens = IntGaugeVec::new(
            Opts::new("cam_router_inflight_tokens", "estimated prompt tokens inflight per backend"),
            &["backend"],
        )
        .unwrap();
        let saturation = GaugeVec::new(
            Opts::new("cam_router_saturation", "saturation composite per backend (0..1+)"),
            &["backend"],
        )
        .unwrap();
        let kv_events = GaugeVec::new(
            Opts::new(
                "cam_router_kv_events_total",
                "KV-cache events received per backend and type (POST /kv-events or ZMQ)",
            ),
            &["backend", "type"],
        )
        .unwrap();
        let burst_rate = GaugeVec::new(
            Opts::new(
                "cam_router_burst_rate",
                "recent dispatches per backend in the burst window",
            ),
            &["backend"],
        )
        .unwrap();
        let duration = HistogramVec::new(
            prometheus::HistogramOpts::new("cam_router_duration_seconds", "e2e seconds"),
            &["backend"],
        )
        .unwrap();
        let selected_total = IntCounterVec::new(
            Opts::new("cam_router_selected_total", "routing decisions"),
            &["backend", "policy"],
        )
        .unwrap();
        // Affinity hit vs miss per backend. hit_rate = hits/(hits+misses).
        // RR/Least always report miss (affinity_hit=false) — honest baseline.
        let prefix_hits = IntCounterVec::new(
            Opts::new("cam_router_prefix_hits_total", "affinity table hits"),
            &["backend"],
        )
        .unwrap();
        let prefix_misses = IntCounterVec::new(
            Opts::new("cam_router_prefix_misses_total", "affinity table misses"),
            &["backend"],
        )
        .unwrap();
        let session_total = IntCounterVec::new(
            Opts::new("cam_router_session_total", "session affinity outcomes"),
            &["result"],
        )
        .unwrap();
        // Shed + retry. Reasons/outcomes are low-cardinality by design
        // (overload/ok/error) so label explosion is impossible.
        let shed_total = IntCounterVec::new(
            Opts::new("cam_router_shed_total", "shed decisions by reason"),
            &["backend", "reason"],
        )
        .unwrap();
        let retry_total = IntCounterVec::new(
            Opts::new("cam_router_retry_total", "failover retries by outcome"),
            &["backend", "result"],
        )
        .unwrap();
        let ejections_total = IntCounterVec::new(
            Opts::new("cam_router_ejections_total", "passive health-check ejections"),
            &["backend"],
        )
        .unwrap();
        // Register each explicitly (avoids trait-object clone issues).
        registry.register(Box::new(requests_total.clone())).ok();
        registry.register(Box::new(model_requests_total.clone())).ok();
        registry.register(Box::new(context_unfit_total.clone())).ok();
        registry.register(Box::new(mirror_total.clone())).ok();
        registry.register(Box::new(tokens_total.clone())).ok();
        registry.register(Box::new(model_alias_total.clone())).ok();
        registry.register(Box::new(inflight.clone())).ok();
        registry.register(Box::new(inflight_tokens.clone())).ok();
        registry.register(Box::new(saturation.clone())).ok();
        registry.register(Box::new(burst_rate.clone())).ok();
        registry.register(Box::new(kv_events.clone())).ok();
        registry.register(Box::new(duration.clone())).ok();
        registry.register(Box::new(selected_total.clone())).ok();
        registry.register(Box::new(prefix_hits.clone())).ok();
        registry.register(Box::new(prefix_misses.clone())).ok();
        registry.register(Box::new(session_total.clone())).ok();
        registry.register(Box::new(shed_total.clone())).ok();
        registry.register(Box::new(retry_total.clone())).ok();
        registry.register(Box::new(ejections_total.clone())).ok();
        let ttft = HistogramVec::new(
            prometheus::HistogramOpts::new("cam_router_ttft_seconds", "time to first token (stream only)"),
            &["backend"],
        )
        .unwrap();
        let scheduling = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "cam_router_scheduling_seconds",
                "routing decision latency",
            ),
            &["policy"],
        )
        .unwrap();
        let ready_endpoints = prometheus::IntGauge::new(
            "cam_router_ready_endpoints",
            "backends currently eligible for selection",
        )
        .unwrap();
        registry.register(Box::new(ttft.clone())).ok();
        registry.register(Box::new(scheduling.clone())).ok();
        registry.register(Box::new(ready_endpoints.clone())).ok();
        let backend_waiting = IntGaugeVec::new(
            Opts::new("cam_router_backend_waiting", "scraped backend queue depth"),
            &["backend"],
        )
        .unwrap();
        let backend_kv_perc = GaugeVec::new(
            Opts::new("cam_router_backend_kv_perc", "scraped backend KV-cache pressure"),
            &["backend"],
        )
        .unwrap();
        let backend_prefix_queries = IntGaugeVec::new(
            Opts::new(
                "cam_router_backend_prefix_queries",
                "scraped backend prefix-cache queries",
            ),
            &["backend"],
        )
        .unwrap();
        let backend_prefix_hits = IntGaugeVec::new(
            Opts::new(
                "cam_router_backend_prefix_hits",
                "scraped backend prefix-cache hits",
            ),
            &["backend"],
        )
        .unwrap();
        let telemetry_scrape_total = IntCounterVec::new(
            Opts::new("cam_router_telemetry_scrape_total", "backend scrape attempts"),
            &["backend", "result"],
        )
        .unwrap();
        registry.register(Box::new(backend_waiting.clone())).ok();
        registry.register(Box::new(backend_kv_perc.clone())).ok();
        registry.register(Box::new(backend_prefix_queries.clone())).ok();
        registry.register(Box::new(backend_prefix_hits.clone())).ok();
        registry.register(Box::new(telemetry_scrape_total.clone())).ok();
        let transfer = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "cam_router_transfer_seconds",
                "estimated KV-transfer cost per disaggregated decision",
            ),
            &["pair"],
        )
        .unwrap();
        registry.register(Box::new(transfer.clone())).ok();
        let scheduler_attempts = IntCounterVec::new(
            Opts::new("cam_router_scheduler_attempts_total", "scheduler select calls"),
            &["policy"],
        )
        .unwrap();
        let scheduler_failures = IntCounterVec::new(
            Opts::new("cam_router_scheduler_failures_total", "scheduler failures by reason"),
            &["policy", "reason"],
        )
        .unwrap();
        registry.register(Box::new(scheduler_attempts.clone())).ok();
        registry.register(Box::new(scheduler_failures.clone())).ok();
        // Router queue: wait time (observe even the 0 fast path),
        // outcomes, and live depth (the autoscaler's future input).
        let queue_wait = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "cam_router_queue_wait_seconds",
                "time waiting for an inflight slot",
            ),
            &["backend", "role"],
        )
        .unwrap();
        let queue_total = IntCounterVec::new(
            Opts::new("cam_router_queue_total", "queue outcomes by result"),
            &["backend", "role", "result"],
        )
        .unwrap();
        let queue_depth = IntGaugeVec::new(
            Opts::new("cam_router_queue_depth", "requests waiting for a slot"),
            &["backend", "role"],
        )
        .unwrap();
        registry.register(Box::new(queue_wait.clone())).ok();
        registry.register(Box::new(queue_total.clone())).ok();
        registry.register(Box::new(queue_depth.clone())).ok();
        let flow_queue_depth = IntGaugeVec::new(
            Opts::new("cam_router_flow_queue_depth", "requests waiting in the flow gate"),
            &["priority"],
        )
        .unwrap();
        let flow_dispatched_total = IntCounterVec::new(
            Opts::new(
                "cam_router_flow_dispatched_total",
                "queued requests admitted through the flow gate",
            ),
            &["priority"],
        )
        .unwrap();
        registry.register(Box::new(flow_queue_depth.clone())).ok();
        let policy_info = IntGaugeVec::new(
            Opts::new("cam_router_policy_info", "live routing policy (value is always 1)"),
            &["policy", "spec"],
        )
        .unwrap();
        registry.register(Box::new(policy_info.clone())).ok();
        registry.register(Box::new(flow_dispatched_total.clone())).ok();
        let batch_total = IntCounterVec::new(
            Opts::new("cam_router_batch_total", "finished batches by outcome"),
            &["result"],
        )
        .unwrap();
        registry.register(Box::new(batch_total.clone())).ok();
        (
            Self {
                requests_total,
                model_requests_total,
                context_unfit_total,
                tokens_total,
                mirror_total,
                model_alias_total,
                inflight,
                inflight_tokens,
                saturation,
                burst_rate,
                kv_events,
                duration,
                selected_total,
                prefix_hits,
                prefix_misses,
                session_total,
                shed_total,
                retry_total,
                ejections_total,
                ttft,
                scheduling,
                ready_endpoints,
                backend_waiting,
                backend_kv_perc,
                backend_prefix_queries,
                backend_prefix_hits,
                telemetry_scrape_total,
                transfer,
                scheduler_attempts,
                scheduler_failures,
                queue_wait,
                queue_total,
                queue_depth,
                flow_queue_depth,
                policy_info,
                flow_dispatched_total,
                batch_total,
            },
            registry,
        )
    }

    /// Render Prometheus text exposition for `/metrics`.
    pub fn gather(&self, reg: &Registry) -> String {
        use prometheus::Encoder;
        let mfs = reg.gather();
        let mut buf = vec![];
        prometheus::TextEncoder::new().encode(&mfs, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    /// Drop every series of backends that left the fleet, so Pod churn does
    /// not grow the exposition forever and dashboards stop showing dead Pods.
    /// Guard-driven gauges (inflight, inflight_tokens, queue_depth) go only
    /// at 0: while one is above 0 a request still holds a Guard, whose drop
    /// would recreate a removed series at -1. Returns the ids still busy.
    pub fn forget_backends<'a>(&self, gone: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let mut busy = Vec::new();
        for id in gone {
            drop_backend(&self.requests_total, id);
            drop_backend(&self.model_alias_total, id);
            drop_backend(&self.saturation, id);
            drop_backend(&self.kv_events, id);
            drop_backend(&self.burst_rate, id);
            drop_backend(&self.duration, id);
            drop_backend(&self.selected_total, id);
            drop_backend(&self.prefix_hits, id);
            drop_backend(&self.prefix_misses, id);
            drop_backend(&self.shed_total, id);
            drop_backend(&self.retry_total, id);
            drop_backend(&self.ejections_total, id);
            drop_backend(&self.ttft, id);
            drop_backend(&self.backend_waiting, id);
            drop_backend(&self.backend_kv_perc, id);
            drop_backend(&self.backend_prefix_queries, id);
            drop_backend(&self.backend_prefix_hits, id);
            drop_backend(&self.telemetry_scrape_total, id);
            drop_backend(&self.queue_wait, id);
            drop_backend(&self.queue_total, id);
            let kept = drop_backend_if_idle(&self.inflight, id)
                | drop_backend_if_idle(&self.inflight_tokens, id)
                | drop_backend_if_idle(&self.queue_depth, id);
            if kept {
                busy.push(id.to_string());
            }
        }
        busy
    }
}

/// Remove each series of `vec` labelled `backend=id`, whatever its other
/// labels (the crate only removes by a full label set).
fn drop_backend<T: MetricVecBuilder>(vec: &MetricVec<T>, id: &str) {
    drop_matching(vec, id, |_| true);
}

/// True when a busy series of `id` had to stay.
fn drop_backend_if_idle(vec: &IntGaugeVec, id: &str) -> bool {
    drop_matching(vec, id, |m| m.get_gauge().get_value() == 0.0)
}

/// Remove `backend=id` series that pass `removable`; true if any were kept.
fn drop_matching<T: MetricVecBuilder>(
    vec: &MetricVec<T>,
    id: &str,
    removable: impl Fn(&prometheus::proto::Metric) -> bool,
) -> bool {
    let mut kept = false;
    for family in vec.collect() {
        for m in family.get_metric() {
            let labels: HashMap<&str, &str> =
                m.get_label().iter().map(|l| (l.get_name(), l.get_value())).collect();
            if labels.get("backend") != Some(&id) {
                continue;
            }
            if removable(m) {
                let _ = vec.remove(&labels);
            } else {
                kept = true;
            }
        }
    }
    kept
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forget_backends_drops_only_departed_series() {
        let (m, registry) = Metrics::new();
        for id in ["gone", "live"] {
            m.backend_waiting.with_label_values(&[id]).set(5);
            m.backend_kv_perc.with_label_values(&[id]).set(0.5);
            m.requests_total.with_label_values(&[id, "200"]).inc();
            m.requests_total.with_label_values(&[id, "error"]).inc();
        }
        m.forget_backends(["gone"]);
        let backends: Vec<String> = registry
            .gather()
            .iter()
            .filter(|f| f.get_name().starts_with("cam_router_backend_") || f.get_name() == "cam_router_requests_total")
            .flat_map(|f| f.get_metric().iter().map(|s| s.get_label()[0].get_value().to_string()).collect::<Vec<_>>())
            .collect();
        assert!(backends.iter().all(|b| b == "live"), "{backends:?}");
        assert_eq!(backends.len(), 4);
    }

    #[test]
    fn forget_backends_keeps_guard_gauges_until_idle() {
        let (m, _) = Metrics::new();
        m.inflight.with_label_values(&["idle"]).set(0);
        m.inflight.with_label_values(&["busy"]).set(1);
        assert_eq!(m.forget_backends(["idle", "busy"]), ["busy"]);
        let left: Vec<String> = m.inflight.collect()[0]
            .get_metric()
            .iter()
            .map(|s| s.get_label()[0].get_value().to_string())
            .collect();
        assert_eq!(left, ["busy"]);
    }
}
