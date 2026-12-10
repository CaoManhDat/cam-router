//! Backend telemetry: poll each backend's `/metrics` (vLLM V1 exposition
//! shape; SGLang and trtllm-serve load/KV names too) and `/v1/models`, snapshotting the signals routers need into the
//! registry. Black-box only: plain HTTP scrape, no ZMQ, no vLLM changes.
//!
//! Design rules:
//! - Never on the hot path: one background task, live-retunable interval
//!   (boot default 5s, same cadence as `prometheus.yml`), 2s per-backend
//!   timeout.
//! - Stale fails open: scrapes older than `TELEMETRY_STALE_MS` read as
//!   `None` (`BackendState::telemetry`), so scorers fall back to
//!   local inflight instead of routing on dead data. Scrape failure is a
//!   counter, never a shed.
//! - Tolerant parser: matches metric names with or without the `_total`
//!   exposition suffix, ignores unknown lines/labels/buckets (real vLLM
//!   exposes hundreds of series; we need ~8).

use crate::{metrics::Metrics, state::SharedRegistry};
use futures::StreamExt;
use std::{collections::HashSet, time::Duration};

/// One parsed scrape: the subset of vLLM signals routing consumes.
#[derive(Debug, Default, Clone)]
pub struct Scrape {
    pub waiting: u64,
    pub running: u64,
    pub kv_perc: f64,
    pub prefix_queries: u64,
    pub prefix_hits: u64,
    /// Cached tokens served from the device tier (HBM); `tier_total` covers
    /// all tiers. Ratio = device-residency of this backend's hits.
    pub tier_weighted: u64,
    pub tier_total: u64,
    /// False only when `cache_config_info` explicitly says
    /// `enable_prefix_caching="False"`; absent label defaults true.
    pub prefix_caching: bool,
    /// Cumulative inter-token latency histogram (sum secs, count).
    pub itl_sum: f64,
    pub itl_count: u64,
    pub ttft_sum: f64,
    pub ttft_count: u64,
    /// Engine prefill time histogram (sum secs, count): what a P/D pull saves.
    pub prefill_sum: f64,
    pub prefill_count: u64,
    /// NIXL KV pull histogram on a decode engine (sum secs, count).
    pub xfer_sum: f64,
    pub xfer_count: u64,
    /// KV-cache size in tokens; 0 when `cache_config_info` lacks it.
    pub kv_tokens: u64,
    /// Newest `lora_requests_info` sample: (its timestamp value, state).
    pub lora: Option<(f64, crate::state::registry::Lora)>,
}

impl Scrape {
    fn new() -> Self {
        Self { prefix_caching: true, ..Self::default() }
    }
}

/// Value of `key="..."` in a labelled sample line. Only a whole label
/// name counts: `block_size` never matches `effective_attention_block_size`.
fn label<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let pat = format!("{key}=\"");
    line.match_indices(&pat)
        .find(|&(at, _)| at > 0 && matches!(line.as_bytes()[at - 1], b'{' | b','))
        .and_then(|(at, _)| line[at + pat.len()..].split('"').next())
}

/// Parse Prometheus text exposition, extracting only the vLLM signals we
/// route on. Accepts real vLLM output and the mock's `/metrics` identically
/// (the mock mirrors the real shape — see `src/bin/mock.rs`).
pub fn parse_vllm_metrics(text: &str) -> Option<Scrape> {
    let mut out = Scrape::new();
    let mut matched = 0;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // `name{labels} value` or `name value`: value is after last space.
        let sp = line.rfind(' ')?;
        let value: f64 = line[sp + 1..].parse().ok()?;
        let mut name = &line[..sp];
        // Tier breakdown is per-source; accumulate device share + total.
        let mut source: Option<&str> = None;
        if let Some(br) = name.find('{') {
            // Base name without labels or `_total` suffix (exposition
            // appends `_total` to counters; gauges are bare).
            let raw = name[..br].trim();
            let base = raw.strip_suffix("_total").unwrap_or(raw);
            // `cache_config_info` carries the prefix-caching flag as a label.
            if base == "vllm:cache_config_info" {
                if label(line, "enable_prefix_caching") == Some("False") {
                    out.prefix_caching = false;
                    matched += 1;
                }
                let num = |k| label(line, k).and_then(|v| v.parse::<u64>().ok());
                out.kv_tokens = num("num_gpu_blocks").unwrap_or(0) * num("block_size").unwrap_or(0);
            }
            if base == "vllm:prompt_tokens_cached_by_source" {
                source = label(line, "source");
            }
            // One series per label set, valued by its timestamp: newest wins.
            if base == "vllm:lora_requests_info" && out.lora.as_ref().is_none_or(|(t, _)| value > *t) {
                let names = |k| label(line, k).unwrap_or("").split(',').filter(|a| !a.is_empty()).map(str::to_string);
                let active = names("running_lora_adapters").chain(names("waiting_lora_adapters")).collect();
                let max = label(line, "max_lora").and_then(|v| v.parse().ok()).unwrap_or(0);
                out.lora = Some((value, crate::state::registry::Lora { active, max }));
                matched += 1;
            }
            name = name[..br].trim();
        }
        // Counters gain `_total` in exposition (`vllm:prompt_tokens_total`);
        // strip it so mock and real parse identically.
        let base = name.strip_suffix("_total").unwrap_or(name);
        match base {
            // SGLang and trtllm-serve names per the Gateway API Inference
            // Extension model-server protocol.
            // A child cam-router (multi-cluster hub) reports its whole cluster.
            "vllm:num_requests_waiting"
            | "sglang:num_queue_reqs"
            | "trtllm_num_requests_waiting"
            | "cam_router_queue_depth" => {
                out.waiting += value as u64;
                matched += 1;
            }
            "vllm:num_requests_running"
            | "sglang:num_running_reqs"
            | "trtllm_num_requests_running"
            | "cam_router_inflight" => {
                out.running += value as u64;
                matched += 1;
            }
            "vllm:kv_cache_usage_perc" | "sglang:token_usage" => {
                out.kv_perc = out.kv_perc.max(value);
                matched += 1;
            }
            // shortcut: trtllm-serve does not document the unit; > 1 is read
            // as percent, so a percent value under 1 % reads too high. Pin it
            // once a real trtllm-serve exposition is in testdata.
            "trtllm_kv_cache_utilization" => {
                out.kv_perc = out.kv_perc.max(if value > 1.0 { value / 100.0 } else { value });
                matched += 1;
            }
            "vllm:prefix_cache_queries" => {
                out.prefix_queries += value as u64;
                matched += 1;
            }
            "vllm:prefix_cache_hits" => {
                out.prefix_hits += value as u64;
                matched += 1;
            }
            // Per-tier cached tokens, weighted by how cheap the tier is to
            // load from (llm-d's 5-tier curve): prefer HBM-resident hits.
            "vllm:prompt_tokens_cached_by_source" => {
                out.tier_total += value as u64;
                out.tier_weighted += (value * tier_weight(source)) as u64;
                matched += 1;
            }
            // Inter-token latency: vLLM's current name and the deprecated
            // one. If an engine exposes both, summing keeps the mean exact.
            "vllm:inter_token_latency_seconds_sum" | "vllm:time_per_output_token_seconds_sum" => {
                out.itl_sum += value;
                matched += 1;
            }
            "vllm:inter_token_latency_seconds_count" | "vllm:time_per_output_token_seconds_count" => {
                out.itl_count += value as u64;
                matched += 1;
            }
            "vllm:time_to_first_token_seconds_sum" => {
                out.ttft_sum += value;
                matched += 1;
            }
            "vllm:time_to_first_token_seconds_count" => {
                out.ttft_count += value as u64;
                matched += 1;
            }
            "vllm:request_prefill_time_seconds_sum" => out.prefill_sum += value,
            "vllm:request_prefill_time_seconds_count" => out.prefill_count += value as u64,
            "vllm:nixl_xfer_time_seconds_sum" => out.xfer_sum += value,
            "vllm:nixl_xfer_time_seconds_count" => out.xfer_count += value as u64,
            // Labeled `request_success_total{finished_reason=...}` lines also
            // land here (base strips `_total`); counted, not stored — their
            // presence still proves "this speaks vLLM".
            "vllm:request_success" | "vllm:prompt_tokens" | "vllm:generation_tokens" => {
                matched += 1;
            }
            _ => {}
        }
    }
    if matched == 0 { None } else { Some(out) }
}

#[derive(serde::Deserialize)]
struct ModelList {
    data: Vec<ModelId>,
}

#[derive(serde::Deserialize)]
struct ModelId {
    id: String,
    /// vLLM extension; other engines omit it (limit stays unknown).
    #[serde(default)]
    max_model_len: Option<u64>,
    /// vLLM sets it on LoRA adapters (the base model's id).
    #[serde(default)]
    parent: Option<String>,
}

/// Discovery shares the metrics scrape cadence and client timeout. Any
/// transport, status, or JSON error leaves the last known list untouched.
async fn scrape_models(client: &reqwest::Client, be: &crate::state::BackendState) {
    let url = format!("{}/v1/models", be.url.trim_end_matches('/'));
    let Ok(resp) = client.get(&url).send().await else {
        return;
    };
    if resp.status() != reqwest::StatusCode::OK {
        return;
    }
    let Ok(list) = resp.json::<ModelList>().await else {
        return;
    };
    // shortcut: one limit per backend (the largest), fine while a backend
    // serves one base model; per-model limits if pods ever mix lengths.
    let max_context = list.data.iter().filter_map(|m| m.max_model_len).max().unwrap_or(0);
    be.max_context.store(max_context, std::sync::atomic::Ordering::Relaxed);
    *be.adapters.write().unwrap() = list.data.iter().filter(|m| m.parent.is_some()).map(|m| m.id.clone()).collect();
    *be.models.write().unwrap() = list.data.into_iter().map(|m| m.id).collect();
}

/// The exposition lines of one data-parallel rank: vLLM labels each
/// rank's series `engine="<rank>"`; lines without the label stay.
fn only_rank(text: &str, rank: u32) -> String {
    let mine = format!("engine=\"{rank}\"");
    text.lines()
        .filter(|l| !l.contains("engine=\"") || l.contains(&mine))
        .flat_map(|l| [l, "\n"])
        .collect()
}

/// Max backends scraped at once per pass.
const SCRAPE_CONCURRENCY: usize = 64;

/// One backend: `/metrics` into the registry + router gauges, then `/v1/models`.
/// Scrape path, env `METRICS_PATH` (default `/metrics`; trtllm-serve
/// serves `/prometheus/metrics`).
fn metrics_path() -> &'static str {
    static P: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    P.get_or_init(|| std::env::var("METRICS_PATH").unwrap_or_else(|_| "/metrics".into()))
}

async fn scrape_one(
    client: &reqwest::Client,
    metrics: &Metrics,
    be: std::sync::Arc<crate::state::BackendState>,
) {
    let url = format!("{}{}", be.url.trim_end_matches('/'), metrics_path());
    match client.get(&url).send().await {
        Ok(resp) => match resp.text().await.map(|t| match be.dp_rank.get() {
            Some(&rank) => only_rank(&t, rank),
            None => t,
        }) {
            Ok(text) => match parse_vllm_metrics(&text) {
                Some(s) => {
                    be.record_telemetry(
                        s.waiting,
                        s.running,
                        s.kv_perc,
                        s.prefix_queries,
                        s.prefix_hits,
                        s.prefix_caching,
                        s.tier_weighted,
                        s.tier_total,
                    );
                    be.itl.record(s.itl_sum, s.itl_count);
                    be.ttft.record(s.ttft_sum, s.ttft_count);
                    be.prefill_time.record(s.prefill_sum, s.prefill_count);
                    be.nixl_xfer.record(s.xfer_sum, s.xfer_count);
                    be.kv_tokens.store(s.kv_tokens, std::sync::atomic::Ordering::Relaxed);
                    *be.lora.write().unwrap() = s.lora.map(|(_, l)| l).unwrap_or_default();
                    metrics
                        .backend_waiting
                        .with_label_values(&[&be.id])
                        .set(s.waiting as i64);
                    metrics
                        .backend_kv_perc
                        .with_label_values(&[&be.id])
                        .set(s.kv_perc);
                    metrics
                        .backend_prefix_queries
                        .with_label_values(&[&be.id])
                        .set(s.prefix_queries as i64);
                    metrics
                        .backend_prefix_hits
                        .with_label_values(&[&be.id])
                        .set(s.prefix_hits as i64);
                    metrics
                        .telemetry_scrape_total
                        .with_label_values(&[&be.id, "ok"])
                        .inc();
                }
                None => {
                    metrics
                        .telemetry_scrape_total
                        .with_label_values(&[&be.id, "error"])
                        .inc();
                }
            },
            Err(_) => {
                metrics
                    .telemetry_scrape_total
                    .with_label_values(&[&be.id, "error"])
                    .inc();
            }
        },
        Err(_) => {
            metrics
                .telemetry_scrape_total
                .with_label_values(&[&be.id, "error"])
                .inc();
        }
    }
    scrape_models(client, &be).await;
}

/// Scrape loop: poll every backend, snapshot into the registry, mirror into
/// router gauges. Runs forever. The interval is sampled live from
/// `SharedLive` each iteration so the InferencePool CR can retune (or pause
/// with 0) scraping without a restart; boot default comes from file/env.
pub async fn run_loop(registry: SharedRegistry, metrics: Metrics, live: crate::pool::SharedLive) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let mut known = HashSet::new();
    loop {
        let interval_secs = live.read().unwrap().telemetry_interval_secs;
        if interval_secs == 0 {
            // Paused via CR: don't spin, re-check on a slow cadence.
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }
        tokio::time::sleep(Duration::from_secs(interval_secs)).await;
        let snapshot = registry.snapshot();
        let ids: HashSet<String> = snapshot.iter().map(|b| b.id.clone()).collect();
        // Departed backends still holding a Guard stay known: retried next pass.
        let gone: Vec<&str> = known.difference(&ids).map(String::as_str).collect();
        crate::kv_events::forget_received(&gone);
        let busy = metrics.forget_backends(gone);
        known = ids;
        known.extend(busy);
        // Concurrent: a serial pass over hundreds of engines (2s timeout
        // each) outlives the interval and leaves every signal stale.
        futures::stream::iter(snapshot)
            .for_each_concurrent(SCRAPE_CONCURRENCY, |be| scrape_one(&client, &metrics, be))
            .await;
        for id in registry.eject_slow() {
            metrics.ejections_total.with_label_values(&[&id]).inc();
        }
    }
}

/// llm-d's tier curve (gpu 1.0, cpu 0.8, storage 0.6, shared 0.4, object
/// 0.2) over vLLM's `source` label; unknown sources count as the slowest.
fn tier_weight(source: Option<&str>) -> f64 {
    match source {
        Some("device" | "gpu") => 1.0,
        Some("host" | "cpu" | "local_cpu") => 0.8,
        Some("disk" | "storage" | "local_disk") => 0.6,
        Some("p2p" | "shared") => 0.4,
        _ => 0.2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Real vLLM exposition shape (from vLLM docs/design/metrics.md).
    const SAMPLE: &str = r#"# HELP vllm:num_requests_running Number of requests in model execution batches.
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{model_name="llama"} 8.0
vllm:num_requests_waiting{model_name="llama"} 3.0
vllm:kv_cache_usage_perc{model_name="llama"} 0.42
# HELP vllm:prefix_cache_queries_total Number of prefix cache queries.
# TYPE vllm:prefix_cache_queries_total counter
vllm:prefix_cache_queries_total{model_name="llama"} 1000.0
vllm:prefix_cache_hits_total{model_name="llama"} 750.0
vllm:request_success_total{finished_reason="stop",model_name="llama"} 131.0
vllm:time_to_first_token_seconds_bucket{le="0.02",model_name="llama"} 13.0
vllm:cache_config_info{block_size="16",enable_prefix_caching="True",model_name="llama"} 1.0
"#;

    #[test]
    fn parses_real_shape() {
        let s = parse_vllm_metrics(SAMPLE).expect("must parse");
        assert_eq!((s.running, s.waiting), (8, 3));
        assert!((s.kv_perc - 0.42).abs() < 1e-9);
        assert_eq!((s.prefix_queries, s.prefix_hits), (1000, 750));
        assert!(s.prefix_caching);
    }

    #[test]
    fn detects_disabled_prefix_cache() {
        let t = "vllm:cache_config_info{block_size=\"16\",enable_prefix_caching=\"False\"} 1.0\n";
        let s = parse_vllm_metrics(t).expect("must parse");
        assert!(!s.prefix_caching);
        assert_eq!(s.kv_tokens, 0);
    }

    #[test]
    fn parses_tier_breakdown() {
        let t = "vllm:prompt_tokens_cached_by_source_total{source=\"device\",model_name=\"m\"} 800.0\nvllm:prompt_tokens_cached_by_source_total{source=\"host\",model_name=\"m\"} 200.0\n";
        let s = parse_vllm_metrics(t).expect("must parse");
        assert_eq!((s.tier_weighted, s.tier_total), (960, 1000));
    }

    #[test]
    fn child_router_metrics_read_as_cluster_load() {
        let t = "cam_router_inflight{backend=\"a\"} 3\ncam_router_inflight{backend=\"b\"} 4\ncam_router_queue_depth{flow=\"none\",reason=\"slot\"} 2\n";
        let s = parse_vllm_metrics(t).expect("must parse");
        assert_eq!((s.running, s.waiting), (7, 2));
    }

    #[test]
    fn a_rank_reads_only_its_own_engine_series() {
        let t = "# HELP vllm:num_requests_waiting x\n\
                 vllm:num_requests_waiting{engine=\"0\",model_name=\"m\"} 5.0\n\
                 vllm:num_requests_waiting{engine=\"1\",model_name=\"m\"} 2.0\n\
                 vllm:num_requests_running{engine=\"1\",model_name=\"m\"} 3.0\n\
                 vllm:num_requests_running{engine=\"0\",model_name=\"m\"} 9.0\n";
        let one = parse_vllm_metrics(&only_rank(t, 1)).expect("must parse");
        assert_eq!((one.waiting, one.running), (2, 3));
        let zero = parse_vllm_metrics(&only_rank(t, 0)).expect("must parse");
        assert_eq!((zero.waiting, zero.running), (5, 9));
    }

    #[test]
    fn parses_newest_lora_state() {
        let t = "vllm:lora_requests_info{max_lora=\"2\",running_lora_adapters=\"old\",waiting_lora_adapters=\"\"} 1.0e9\n\
                 vllm:lora_requests_info{max_lora=\"2\",running_lora_adapters=\"sql,chat\",waiting_lora_adapters=\"math\"} 2.0e9\n";
        let (_, l) = parse_vllm_metrics(t).expect("must parse").lora.unwrap();
        assert_eq!((l.active, l.max), (vec!["sql".into(), "chat".into(), "math".into()], 2));
    }

    #[test]
    fn tier_weights_follow_the_five_tier_curve() {
        let w: Vec<f64> = ["device", "host", "disk", "p2p", "external"]
            .iter()
            .map(|s| tier_weight(Some(s)))
            .collect();
        assert_eq!(w, vec![1.0, 0.8, 0.6, 0.4, 0.2]);
    }

    /// Fixture: the real vLLM exposition shape (transcribed from vLLM
    /// docs/source) must parse with exact expected values. Live-GPU
    /// confirm of the names is still open (paid run).
    #[test]
    fn parses_vllm_sample() {
        let text = include_str!("../docs/vllm-metrics-sample.txt");
        let s = parse_vllm_metrics(text).expect("must parse");
        assert_eq!((s.running, s.waiting), (8, 3));
        assert!((s.kv_perc - 0.42).abs() < 1e-9);
        assert_eq!((s.prefix_queries, s.prefix_hits), (100000, 75000));
        assert_eq!((s.tier_weighted, s.tier_total), (71200, 75000));
        assert!(s.prefix_caching);
    }

    /// Captured from a real vLLM 0.34.0 engine (macOS CPU backend,
    /// Qwen3-0.6B) after one cold and one warm 2300-token request.
    #[test]
    fn parses_real_vllm_034() {
        let text = include_str!("testdata/vllm-0.34-cpu-metrics.txt");
        let s = parse_vllm_metrics(text).expect("must parse");
        assert_eq!((s.running, s.waiting), (0, 0));
        assert_eq!((s.prefix_queries, s.prefix_hits), (4600, 2176));
        assert!(s.prefix_caching);
        assert_eq!(s.kv_tokens, 73 * 128); // == its kv_cache_size_tokens label
        assert_eq!(s.ttft_count, 2);
        assert!((s.ttft_sum - 5.184).abs() < 1e-3);
    }

    #[test]
    fn label_skips_longer_names_ending_in_the_key() {
        let l = r#"vllm:cache_config_info{effective_attention_block_size="64",block_size="128",num_gpu_blocks="9"} 1"#;
        assert_eq!(label(l, "block_size"), Some("128"));
        assert_eq!(label(l, "num_gpu_blocks"), Some("9"));
        assert_eq!(label(l, "missing"), None);
    }

    #[test]
    fn parses_sglang_and_trtllm_names() {
        let sglang = "sglang:num_queue_reqs{model_name=\"m\"} 3\nsglang:num_running_reqs{model_name=\"m\"} 7\nsglang:token_usage{model_name=\"m\"} 0.42\n";
        let s = parse_vllm_metrics(sglang).expect("sglang parses");
        assert_eq!((s.waiting, s.running), (3, 7));
        assert!((s.kv_perc - 0.42).abs() < 1e-9);
        let trt = "trtllm_num_requests_waiting 2\ntrtllm_num_requests_running 5\ntrtllm_kv_cache_utilization 64.0\n";
        let s = parse_vllm_metrics(trt).expect("trtllm parses");
        assert_eq!((s.waiting, s.running), (2, 5));
        assert!((s.kv_perc - 0.64).abs() < 1e-9, "percent normalised");
        let s = parse_vllm_metrics("trtllm_kv_cache_utilization 0.3\n").unwrap();
        assert!((s.kv_perc - 0.3).abs() < 1e-9, "fraction kept");
    }

    #[test]
    fn rejects_garbage() {
        assert!(parse_vllm_metrics("not metrics at all\n").is_none());
        assert!(parse_vllm_metrics("").is_none());
    }
}
