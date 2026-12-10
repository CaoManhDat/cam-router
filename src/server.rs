//! HTTP surface: the three routes clients and Prometheus see.
//!
//! - `POST /v1/chat/completions`, `/v1/completions`, `/v1/messages`: parse
//!   cheaply for `stream` + `prefix_key`, ask policy, proxy raw body, record metrics.
//! - `GET /healthz`: liveness (K8s probe, compose depends).
//! - `GET /metrics`: Prometheus text (same port).
//!
//! Hot-path order per request:
//!   parse (serde) -> normalize (blake3) -> optional alias rewrite ->
//!   policy.select (snapshot) -> Guard::new (inflight++) -> proxy::forward ->
//!   metrics + header. Without an alias the raw body stays byte-identical;
//!   only a resolved alias pays for JSON re-serialization.

use crate::{
    batch::BatchStore,
    metrics::Metrics,
    normalize::{output_budget, prompt_for},
    policy::Policy,
    pool::SharedLive,
    proxy,
    state::{registry::{fits, serves, RequestFilter, REQUEST_FILTER}, Guard, SharedRegistry},
};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use std::sync::Arc;

/// Shared across all handlers (axum `State`). Everything behind `Arc` so
/// handlers stay `Clone + Send` and never block on a lock across await.
#[derive(Clone)]
pub struct AppState {
    /// Live routing config (hot-swapped by the InferencePool watcher;
    /// file/env values are the boot default). Read per request, lock
    /// dropped before any await — select itself is synchronous.
    pub live: SharedLive,
    /// Live backend set (mutated by discovery watcher, read per request).
    pub registry: SharedRegistry,
    /// Prometheus handles + registry for `/metrics` rendering.
    pub metrics: Metrics,
    pub prom_reg: Arc<prometheus::Registry>,
    /// Reused reqwest client (connection pooling to backends).
    pub client: reqwest::Client,
    /// One failover retry on upstream error. Default true.
    pub enable_retry: bool,
    /// Async batch jobs; optional Redis mirror survives router restarts.
    pub batches: BatchStore,
    /// Priority × fairness gate for queued requests (`flow.rs`).
    pub flows: Arc<crate::flow::FlowGate>,
    /// Env `FLOW_CONTROL=0` disables the gate (A/B benches); default on.
    pub flow_control: bool,
    /// Bounded client-session stickiness; misses fall back to the policy.
    pub sessions: Arc<crate::session::SessionTable>,
    /// Running sheddable requests a full backend may cancel for a normal one.
    pub evictions: Arc<crate::evict::Evictions>,
    /// Per-priority queue-wait overrides (`FLOW_TTL_MS`), applied only
    /// while the queue is enabled.
    pub band_ttl: Arc<crate::flow::BandTtl>,
    /// Per-flow inflight caps (`FLOW_LIMITS`); empty = none.
    pub flow_limits: Arc<crate::flow::FlowLimits>,
    /// Scale-from-zero hold (`COLD_START_WAIT_MS`, default 0 = 503 at once):
    /// with no backend at all, requests wait this long for one to appear.
    pub cold_start_wait: std::time::Duration,
}

/// Build the axum router. Route list is intentionally tiny: OpenAI compat
/// + batch jobs + health + metrics + KV event ingest. Auth/rate-limit are explicitly out.
pub fn router(st: AppState) -> Router {
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/models", get(models))
        .route("/metrics", get(metrics))
        .route("/v1/chat/completions", post(chat))
        .route("/v1/completions", post(chat))
        .route("/v1/messages", post(chat))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .route("/v1/responses", post(chat))
        .route("/v1/embeddings", post(chat))
        // vLLM utility endpoints: no prompt signal, routed by load.
        .route("/tokenize", post(chat))
        .route("/detokenize", post(chat))
        .route("/v1/batches", post(crate::batch::submit))
        .route("/v1/batches/:id", get(crate::batch::status))
        .route("/v1/batches/:id/cancel", post(crate::batch::cancel))
        .route("/v1/files", post(crate::files::upload))
        .route("/v1/files/:id/content", get(crate::files::content));
    // Unauthenticated and on the client port: anyone could wipe or steer the
    // prefix index. Production gets events over ZMQ; this is for the mock.
    let app = if std::env::var("KV_EVENTS_HTTP").as_deref() == Ok("1") {
        app.route("/kv-events", post(kv_events))
    } else {
        app
    };
    let app = if crate::peers::enabled() {
        // The token check runs before the body is read or parsed.
        app.merge(
            Router::new()
                .route("/internal/flows", post(peer_flows))
                .route("/internal/prefix", post(peer_prefix))
                .route("/internal/sessions", post(peer_sessions))
                .route_layer(axum::middleware::from_fn(peer_auth)),
        )
    } else {
        app
    };
    app.with_state(st)
}

/// Anthropic `count_tokens` (Claude Code calls it to size its context),
/// answered in the router: the loaded tokenizer's count through the chat
/// template when the request is plain text, else body bytes / 4 (the same
/// estimate `FLOW_TOKENS` charges).
async fn count_tokens(raw: Bytes) -> Response {
    let Some(chat) = anthropic_as_chat(&raw) else {
        return (StatusCode::BAD_REQUEST, "count_tokens: want an Anthropic messages body").into_response();
    };
    let n = crate::tokenize::local_tokens(&chat).map_or(raw.len().div_ceil(4), |ids| ids.len());
    Json(serde_json::json!({ "input_tokens": n })).into_response()
}

/// An Anthropic messages body as the chat `/tokenize` body: `system` becomes
/// the first message, tools take the OpenAI function shape.
fn anthropic_as_chat(raw: &[u8]) -> Option<serde_json::Value> {
    let body: serde_json::Value = serde_json::from_slice(raw).ok()?;
    let mut messages: Vec<serde_json::Value> = body.get("system").map(|s| serde_json::json!({"role": "system", "content": s})).into_iter().collect();
    messages.extend(body.get("messages")?.as_array()?.iter().cloned());
    let mut chat = serde_json::json!({ "messages": messages, "add_generation_prompt": true });
    if let Some(tools) = body.get("tools").and_then(|t| t.as_array()) {
        let tools: Vec<_> = tools
            .iter()
            .map(|t| serde_json::json!({"type": "function", "function": {"name": t["name"], "description": t["description"], "parameters": t["input_schema"]}}))
            .collect();
        chat["tools"] = tools.into();
    }
    Some(chat)
}

/// Peer replica messages (`peers`); each needs the shared `PEER_TOKEN`.
async fn peer_auth(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if !crate::peers::authorized(req.headers()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
}

async fn peer_flows(
    State(st): State<AppState>,
    Json(report): Json<crate::flow::PeerReport>,
) -> StatusCode {
    crate::peers::receive_flows(&st.flow_limits, report);
    StatusCode::NO_CONTENT
}

async fn peer_prefix(Json(batch): Json<crate::peers::Batch<Vec<crate::prefix_sync::Delta>>>) -> StatusCode {
    if let (Some(items), Some(store)) = (crate::peers::from_peer(batch), crate::prefix_sync::registered_store()) {
        for d in items.iter().flatten() {
            store.apply_remote(&d.h, &d.b, d.i, d.d);
            if d.d == crate::chain::checkpoint_depth(0) {
                    store.note_pick(&d.b, d.ms); // one per peer pick: its chain's first block
                }
        }
    }
    StatusCode::NO_CONTENT
}

async fn peer_sessions(
    State(st): State<AppState>,
    Json(batch): Json<crate::peers::Batch<(String, String)>>,
) -> StatusCode {
    for (session, backend) in crate::peers::from_peer(batch).unwrap_or_default() {
        st.sessions.apply_remote(&session, &backend);
    }
    StatusCode::NO_CONTENT
}

/// Liveness: returns 200 without touching registry/policy (safe for K8s probe
/// even when zero backends are known).
async fn healthz() -> &'static str {
    "ok"
}

/// OpenAI model list: every model a selectable backend serves plus the
/// configured aliases. Clients (SDK pickers, chat UIs) call this first;
/// without it they see a 404 from the router.
async fn models(State(st): State<AppState>) -> Json<serde_json::Value> {
    let backend_models: Vec<String> = st
        .registry
        .selectable_snapshot()
        .iter()
        .flat_map(|be| be.models.read().unwrap().clone())
        .collect();
    let aliases = st.live.read().unwrap().model_aliases.clone();
    Json(model_list(backend_models, aliases.names()))
}

fn model_list<'a>(
    backend_models: impl IntoIterator<Item = String>,
    aliases: impl Iterator<Item = &'a str>,
) -> serde_json::Value {
    let ids: std::collections::BTreeSet<String> =
        backend_models.into_iter().chain(aliases.map(str::to_string)).collect();
    let data: Vec<_> = ids
        .into_iter()
        .map(|id| serde_json::json!({"id": id, "object": "model", "owned_by": "cam-router"}))
        .collect();
    serde_json::json!({"object": "list", "data": data})
}

/// Prometheus scrape endpoint. Renders the registry built in `metrics.rs`.
/// Refreshes `ready_endpoints` from the selectable snapshot first, so the
/// gauge always reflects ejection state at scrape time. Also publishes the
/// burst guard's sliding count per backend.
async fn metrics(State(st): State<AppState>) -> impl IntoResponse {
    st.metrics
        .ready_endpoints
        .set(st.registry.selectable_snapshot().len() as i64);
    let (policy, spec) = {
        let live = st.live.read().unwrap();
        (live.policy.name(), live.policy.spec_label())
    };
    st.metrics.policy_info.reset();
    st.metrics.policy_info.with_label_values(&[policy, &spec]).set(1);
    st.metrics.burst_rate.reset();
    let now = crate::state::registry::mono_ms();
    let window = st.registry.burst_window_ms();
    for b in st.registry.snapshot() {
        st.metrics
            .burst_rate
            .with_label_values(&[&b.id])
            .set(b.recent_dispatches(now, window));
    }
    for (backend, kind, n) in crate::kv_events::received_counts() {
        st.metrics.kv_events.with_label_values(&[&backend, kind]).set(n as f64);
    }
    st.metrics.flow_queue_depth.reset();
    for (priority, depth) in st.flows.depth_by_priority() {
        st.metrics
            .flow_queue_depth
            .with_label_values(&[&priority.to_string()])
            .set(depth as i64);
    }
    let body = st.metrics.gather(&st.prom_reg);
    ([("content-type", "text/plain; version=0.0.4")], body)
}

/// Main proxy handler: route + forward + observe.
///
/// Failure mapping: no backends -> 503, upstream unreachable -> 502.
/// Both increment `requests_total{status=...}` so benches see errors in metrics.
async fn chat(State(st): State<AppState>, uri: Uri, headers: HeaderMap, raw: Bytes) -> Response {
    // Trace and log every outcome, early sheds included.
    let mut forwarded = proxy::forwarded(&headers);
    let trace_id = proxy::trace_id(&forwarded).unwrap_or_default().to_string();
    let flow = crate::flow::FlowKey::from_headers(&headers);
    let started = std::time::Instant::now();
    let span = crate::otel::request_span(&mut forwarded, st.flow_limits.label(&flow.flow));
    let mut response = tracing::Instrument::instrument(proxy_chat(&st, uri, &headers, raw, forwarded), span.clone()).await;
    span.record("http.response.status_code", response.status().as_u16());
    if let Some(b) = response.headers().get("x-cam-router-backend").and_then(|v| v.to_str().ok()) {
        span.record("backend", b);
    }
    if let Ok(value) = axum::http::HeaderValue::from_str(&trace_id) {
        response.headers_mut().insert("x-cam-router-trace-id", value);
    }
    // Logged when the body is done (or the client left), so streams get
    // their real duration.
    let line = AccessLog::new(&response, st.flow_limits.label(&flow.flow), started, span);
    if axum::body::HttpBody::size_hint(response.body()).exact().is_some() {
        return response; // buffered: `line` logs now, and the body keeps its length
    }
    log_when_done(response, line)
}

async fn proxy_chat(st: &AppState, uri: Uri, headers: &HeaderMap, raw: Bytes, forwarded: HeaderMap) -> Response {
    // Cheap parse: only `stream` + prompt text needed for routing. Except for
    // an alias rewrite below, the raw bytes (not the parsed struct) go upstream.
    // The affinity policy hashes the prompt head itself into a block chain,
    // so we pass text (not a precomputed key): one hash site, no skew between
    // router-key and policy-key.
    let (is_stream, prompt_head, model) = prompt_for(uri.path(), &raw)
        // Unknown/unparseable body: still proxy (upstream returns the real
        // 400), routed by least-load with a sentinel head.
        .unwrap_or_else(|| (false, "unparsed".to_string(), None));
    let flow = crate::flow::FlowKey::from_headers(headers);
    let Some(flow_slot) = st.flow_limits.try_acquire(&flow.flow) else {
        st.metrics.shed_total.with_label_values(&["none", "flow_limit"]).inc();
        return shed_response("flow-limit", "shed: flow at its inflight limit, retry");
    };
    let estimate = raw.len() as u64 / 4 + crate::normalize::output_budget(&raw);
    let mut token_hold = match st.flow_limits.try_reserve(&flow.flow, estimate) {
        Ok(hold) => hold,
        Err(retry_after) => {
            st.metrics.shed_total.with_label_values(&["none", "token_budget"]).inc();
            return (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    (axum::http::header::RETRY_AFTER, retry_after.to_string()),
                    (axum::http::HeaderName::from_static("x-llm-d-request-dropped-reason"), "token-budget".to_string()),
                ],
                "shed: flow out of its token budget, retry",
            )
                .into_response();
        }
    };
    let session = crate::session::SessionTable::from_headers(headers);
    let hints = RouteHints::from_headers(headers);
    // Snapshot the pick while holding the live lock, then drop it before any
    // await. The session ticket makes weighted assignment deterministic.
    let resolved = {
        let live = st.live.read().unwrap();
        model.as_deref().and_then(|requested| {
            live.model_aliases
                .resolve(requested, session.as_deref())
                .map(|target| (requested.to_string(), target.to_string()))
        })
    };
    let (raw, model, resolved_model) = match resolved {
        Some((alias, target)) => match crate::alias::rewrite_model(&raw, &target) {
            Some(rewritten) => {
                st.metrics
                    .model_alias_total
                    .with_label_values(&[&alias, &target])
                    .inc();
                (rewritten, Some(target.clone()), Some(target))
            }
            None => {
                // prompt_for already accepted this shape, so this is defensive:
                // never send the alias upstream while filtering on its target.
                tracing::warn!(alias = %alias, target = %target, "alias body rewrite failed, keeping original model");
                (raw, model, None)
            }
        },
        None => (raw, model, None),
    };
    let raw = engine_priority(raw, flow.priority);
    let raw = if is_stream { crate::usage::with_stream_usage(&raw).unwrap_or(raw) } else { raw };
    let flow_label = st.flow_limits.label(&flow.flow).to_string();
    crate::mirror::maybe_send(&st.client, uri.path(), &raw, forwarded.clone(), &st.metrics);
    let mut response = proxy::FORWARD_HEADERS
        .scope(
            forwarded,
            serve_one(st, uri.path().to_string(), raw, is_stream, prompt_head, model, flow, session, hints),
        )
        .await;
    if let Some(target) = resolved_model {
        if let Ok(value) = axum::http::HeaderValue::from_str(&target) {
            response.headers_mut().insert("x-cam-router-model", value);
        }
    }
    // A stream's tenant slot lasts until its last chunk, not just its
    // headers; buffered bodies are complete already, so keep their length.
    let tokens_total = st.metrics.tokens_total.clone();
    if is_stream {
        let metered = crate::usage::meter(response, move |u| {
            // Bind the whole hold: a bare field write would capture only
            // `used` and let the hold drop (refunding all) at return.
            let mut hold = token_hold;
            u.record(&tokens_total, &flow_label);
            hold.used = Some(u.prompt + u.completion);
        });
        return hold_until_body_done(metered, flow_slot);
    }
    let (parts, body) = response.into_parts();
    match axum::body::to_bytes(body, usize::MAX).await {
        Ok(bytes) => {
            let usage = crate::usage::Usage::of_reply(&bytes);
            usage.record(&tokens_total, &flow_label);
            if usage != crate::usage::Usage::default() {
                token_hold.used = Some(usage.prompt + usage.completion);
            }
            Response::from_parts(parts, axum::body::Body::from(bytes))
        }
        Err(e) => (StatusCode::BAD_GATEWAY, format!("upstream body: {e}")).into_response(),
    }
}

/// One line per request at response headers (target `cam_router::access`,
/// e.g. `RUST_LOG=info`): the trace id joins it to the engine's spans.
/// One `cam_router::access` line, written on drop: once the response body is
/// fully sent or the client went away.
struct AccessLog {
    headers: HeaderMap,
    status: u16,
    flow: String,
    started: std::time::Instant,
    /// False until the body's end was reached: a stream the client cut
    /// short logs `complete=false`.
    complete: bool,
    /// The request's OTLP span: held here so it ends with the body, and
    /// the access line is its last event.
    span: tracing::Span,
}

/// Stream the body, writing `line` at its end (complete) or when dropped early.
fn log_when_done(response: Response, mut line: AccessLog) -> Response {
    use futures::StreamExt;
    line.complete = false;
    let mut line = Some(line);
    let (parts, body) = response.into_parts();
    let end = futures::stream::poll_fn(move |_| {
        if let Some(mut l) = line.take() {
            l.complete = true;
        }
        std::task::Poll::Ready(None)
    });
    Response::from_parts(parts, axum::body::Body::from_stream(body.into_data_stream().chain(end)))
}

impl AccessLog {
    fn new(response: &Response, flow: &str, started: std::time::Instant, span: tracing::Span) -> Self {
        let (headers, status) = (response.headers().clone(), response.status().as_u16());
        Self { headers, status, flow: flow.to_string(), started, complete: true, span }
    }
}

impl Drop for AccessLog {
    fn drop(&mut self) {
        let header = |name| self.headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or("");
        let _in_span = self.span.enter();
        tracing::info!(
            target: "cam_router::access",
            trace_id = header("x-cam-router-trace-id"),
            flow = self.flow,
            status = self.status,
            backend = header("x-cam-router-backend"),
            prefix_ratio = header("x-cam-router-prefix-ratio"),
            ttft_ms = header("x-cam-router-ttft-ms"),
            e2e_ms = self.started.elapsed().as_millis() as u64,
            complete = self.complete,
            reason = header("x-llm-d-request-dropped-reason"),
        );
    }
}

/// Keep `held` alive until the response body is fully sent or dropped
/// (client disconnect).
fn hold_until_body_done<T: Send + 'static>(response: Response, held: T) -> Response {
    let (parts, body) = response.into_parts();
    Response::from_parts(parts, hold_body(body, held))
}

fn hold_body<T: Send + 'static>(body: axum::body::Body, held: T) -> axum::body::Body {
    use futures::StreamExt;
    let chunks = body.into_data_stream().map(move |chunk| {
        let _ = &held;
        chunk
    });
    axum::body::Body::from_stream(chunks)
}

/// Client routing hints: `x-cam-router-profile` picks a named profile for this
/// request; `x-cam-router-cluster` (else `LOCAL_CLUSTER`) is the preferred
/// cluster; `x-slo-ttft-ms` / `x-slo-tpot-ms` are latency budgets.
/// Unknown or garbled values fall back to the defaults.
#[derive(Default)]
pub(crate) struct RouteHints {
    profile: Option<String>,
    cluster: Option<String>,
    slo_ttft_ms: f64,
    slo_tpot_ms: f64,
}

impl RouteHints {
    fn from_headers(h: &HeaderMap) -> Self {
        let get = |name| h.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
        let ms = |name| get(name).and_then(|v| v.trim().parse().ok()).unwrap_or(0.0);
        Self {
            profile: get("x-cam-router-profile"),
            cluster: get("x-cam-router-cluster"),
            slo_ttft_ms: ms("x-slo-ttft-ms"),
            slo_tpot_ms: ms("x-slo-tpot-ms"),
        }
    }
}

/// One routed request, shared by live traffic and batch items. The task-local
/// model scope covers every selection and re-selection in the inner future.
pub(crate) async fn serve_one(
    st: &AppState,
    path: String,
    raw: Bytes,
    is_stream: bool,
    prompt_head: String,
    model: Option<String>,
    flow: crate::flow::FlowKey,
    session: Option<String>,
    hints: RouteHints,
) -> Response {
    let model_label = match model.as_deref() {
        None => "none",
        Some(requested)
            if st.registry.snapshot().iter().any(|b| {
                b.models.read().unwrap().iter().any(|m| m == requested)
            }) =>
        {
            requested
        }
        Some(_) => "unknown",
    };
    st.metrics
        .model_requests_total
        .with_label_values(&[model_label])
        .inc();
    let tokens = engine_tokens(st, &path, &raw, model.as_deref()).await.map(Arc::new);
    // Engine token count when known, else the chars/4 estimate token-load
    // accounting uses; plus reserved output.
    let prompt_tokens = tokens.as_ref().map_or(raw.len() / 4, |t| t.len()) as u64;
    let context_tokens = prompt_tokens + output_budget(&raw);
    let unfit = {
        let snapshot = st.registry.snapshot();
        let serving: Vec<_> =
            snapshot.iter().filter(|b| model.as_deref().is_none_or(|m| serves(b, m))).collect();
        !serving.is_empty() && !serving.iter().any(|b| fits(b, context_tokens))
    };
    if unfit {
        st.metrics.context_unfit_total.with_label_values(&[model_label]).inc();
    }
    let session_full = match &session {
        Some(s) if st.sessions.get(s).is_none() => st.sessions.full_backends(),
        _ => Vec::new(),
    };
    let lora = model.clone().filter(|m| {
        st.registry.selectable_snapshot().iter().any(|b| b.adapters.read().unwrap().contains(m))
    });
    REQUEST_FILTER
        .scope(
            RequestFilter {
                lora,
                model,
                context_tokens,
                prompt_tokens,
                session_full,
                cluster: hints.cluster.or_else(local_cluster),
                slo_ttft_ms: hints.slo_ttft_ms,
                slo_tpot_ms: hints.slo_tpot_ms,
                tokens,
                salt: crate::normalize::cache_salt(&raw),
            },
            serve_one_inner(st, path, raw, is_stream, prompt_head, flow, session, hints.profile),
        )
        .await
}

/// The prompt's token IDs from a serving engine's `/tokenize` (vLLM):
/// chat template, tools and special tokens applied exactly as the engine
/// will, so routing chains meet `BlockStored` chains block for block.
/// Opt-in (`TOKENIZE_REMOTE=1`): one extra engine round trip per request.
/// Fail-open: any error routes on the estimate.
async fn engine_tokens(st: &AppState, path: &str, raw: &[u8], model: Option<&str>) -> Option<Vec<u32>> {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !*ON.get_or_init(|| std::env::var("TOKENIZE_REMOTE").is_ok_and(|v| v == "1")) {
        return None;
    }
    let body = tokenize_body(path, raw)?;
    // shortcut: renders and tokenizes on the async worker (~1 ms per 5k
    // tokens); move to spawn_blocking if prompts reach 100k+ tokens.
    if let Some(ids) = crate::tokenize::local_tokens(&body) {
        return Some(ids);
    }
    let backend = st
        .registry
        .selectable_snapshot()
        .into_iter()
        .filter(|b| model.is_none_or(|m| serves(b, m)))
        .min_by_key(|b| b.inflight.load(std::sync::atomic::Ordering::Relaxed))?;
    let resp = st
        .client
        .post(format!("{}/tokenize", backend.url.trim_end_matches('/')))
        .headers(proxy::upstream_headers())
        .json(&body)
        .timeout(std::time::Duration::from_millis(500))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        tracing::debug!(backend = %backend.id, status = %resp.status(), "tokenize failed, routing on estimate");
        return None;
    }
    let v: serde_json::Value = resp.json().await.ok()?;
    v.get("tokens")?.as_array()?.iter().map(|t| t.as_u64().and_then(|n| u32::try_from(n).ok())).collect()
}

/// vLLM `/tokenize` request for a chat or completions body: the fields
/// that shape the prompt's tokens, nothing else.
fn tokenize_body(path: &str, raw: &[u8]) -> Option<serde_json::Value> {
    let serde_json::Value::Object(mut req) = serde_json::from_slice(raw).ok()? else { return None };
    let mut out = serde_json::Map::new();
    let keys: &[&str] = match path {
        "/v1/chat/completions" => &["model", "messages", "tools", "chat_template", "chat_template_kwargs", "add_generation_prompt", "continue_final_message"],
        "/v1/completions" => &["model", "prompt"],
        _ => return None,
    };
    for k in keys {
        if let Some(v) = req.remove(*k) {
            out.insert((*k).into(), v);
        }
    }
    if path == "/v1/chat/completions" {
        out.entry("add_generation_prompt").or_insert(true.into());
    }
    Some(out.into())
}

/// Engine priority (`ENGINE_PRIORITY=1`): copy the router band into vLLM's
/// `priority` field, so the engine queue honours it too once a request has
/// left the router. vLLM serves lower values first and rejects a nonzero
/// priority unless the engine runs `--scheduling-policy priority`, hence opt-in.
fn engine_priority(raw: Bytes, priority: i32) -> Bytes {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if priority == 0 || !*ON.get_or_init(|| std::env::var("ENGINE_PRIORITY").is_ok_and(|v| v == "1")) {
        return raw;
    }
    with_engine_priority(&raw, priority).unwrap_or(raw)
}

/// None keeps the body as sent: not a JSON object, or the client set its own.
fn with_engine_priority(raw: &[u8], priority: i32) -> Option<Bytes> {
    let mut body: serde_json::Value = serde_json::from_slice(raw).ok()?;
    let obj = body.as_object_mut()?;
    if obj.contains_key("priority") {
        return None;
    }
    obj.insert("priority".into(), (-priority).into());
    serde_json::to_vec(&body).ok().map(Bytes::from)
}

/// The request's prompt + output budget minus the part its pick has cached.
fn uncached_tokens(match_ratio: f32) -> f64 {
    REQUEST_FILTER.try_with(|f| f.context_tokens).unwrap_or(0) as f64 * (1.0 - match_ratio as f64)
}

/// Does a KV-pressured pick move to a backend with headroom? Not a warm
/// normal request: moving it re-prefills its whole match elsewhere and
/// copies it into a second cache. On two capped vllm-metal engines that
/// churn cut multiturn hits from 0.92 to 0.51-0.87; the engine queues it.
fn kv_moves(match_ratio: f32, sheddable: bool) -> bool {
    const WARM: f32 = 0.5;
    sheddable || match_ratio < WARM
}

/// KV-token admission (`KV_ADMIT=1`, vllm-router's RequestPool): a request
/// waits in the router until its uncached tokens fit the pick's free KV,
/// rather than queueing or preempting inside the engine. Fail-open without
/// a fresh scrape or a known KV size.
fn kv_admits(backend: &crate::state::BackendState, match_ratio: f32) -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !*ON.get_or_init(|| std::env::var("KV_ADMIT").is_ok_and(|v| v == "1")) {
        return true;
    }
    let Some(t) = backend.telemetry() else { return true };
    let need = uncached_tokens(match_ratio);
    kv_room(
        backend.kv_tokens.load(std::sync::atomic::Ordering::Relaxed),
        t.kv_perc,
        backend.inflight.load(std::sync::atomic::Ordering::Relaxed),
        need,
    )
}

/// Does `need` tokens fit `cap x (1 - used)`? An idle engine always
/// admits (a stale `used` must not deadlock it), and so does a request
/// bigger than the whole cache (only the engine can reject that).
fn kv_room(cap: u64, used: f64, inflight: usize, need: f64) -> bool {
    // shortcut: `used` is as old as the last scrape, so a burst admitted
    // between scrapes over-commits; subtract tokens admitted since if seen.
    cap == 0 || inflight == 0 || need > cap as f64 || need <= cap as f64 * (1.0 - used.clamp(0.0, 1.0))
}

fn local_cluster() -> Option<String> {
    static C: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    C.get_or_init(|| std::env::var("LOCAL_CLUSTER").ok().filter(|c| !c.is_empty())).clone()
}

/// Policy select → slot acquire → proxy → observe.
async fn serve_one_inner(
    st: &AppState,
    path: String,
    raw: Bytes,
    is_stream: bool,
    prompt_head: String,
    flow: crate::flow::FlowKey,
    session: Option<String>,
    profile: Option<String>,
) -> Response {
    // Live config snapshot: clone the policy Arc + copy limits, drop
    // the lock before any await. Select itself is synchronous.
    let crate::pool::Route { policy, max_inflight, queue_wait_ms, kv_shed_perc } = {
        let l = st.live.read().unwrap();
        profile.and_then(|p| l.profile_routes.get(&p).cloned()).unwrap_or_else(|| l.route())
    };
    // Per-priority wait override: only reshapes an already-enabled queue,
    // so a global 0 keeps its shed-fast meaning regardless of bands.
    let queue_wait_ms = if queue_wait_ms > 0 && st.flow_control {
        st.band_ttl.ttl_for(flow.priority, queue_wait_ms)
    } else {
        queue_wait_ms
    };
    // Waiting past the TTFT budget is pointless: shed at the deadline instead.
    let queue_wait_ms = match flow.deadline {
        Some(d) if queue_wait_ms > 0 => queue_wait_ms.min(d.saturating_duration_since(std::time::Instant::now()).as_millis() as u64).max(1),
        _ => queue_wait_ms,
    };
    let sel = Selector { st, policy: &policy, prompt_head: &prompt_head, is_stream, max_inflight };
    let picked = match pick(&sel, session.as_deref()).await {
        Ok(picked) => picked,
        Err(response) => return response,
    };
    let (decision, backend) = match admit(&sel, &flow, queue_wait_ms, kv_shed_perc, picked).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    record_routing(st, session.as_deref(), &decision, &backend);
    if !flow.sheddable() {
        return proxy_with_failover(&sel, &path, raw, &decision, &backend).await;
    }
    // Evictable only until headers: that is how long a request holds its
    // router slot. Dropping the upstream call aborts it in the engine.
    let evictable = st.evictions.register(&backend.id, flow.priority);
    tokio::select! {
        response = proxy_with_failover(&sel, &path, raw, &decision, &backend) => response,
        _ = evictable.cancel.notified() => shed_response("evicted", "shed: evicted for a higher-priority request, retry"),
    }
}

/// One request's view of the live policy: everything a selection round needs.
struct Selector<'a> {
    st: &'a AppState,
    policy: &'a crate::policy::AnyPolicy,
    prompt_head: &'a str,
    is_stream: bool,
    max_inflight: usize,
}

type Picked = (crate::policy::Decision, std::sync::Arc<crate::state::BackendState>);

impl Selector<'_> {
    fn name(&self) -> &'static str {
        self.policy.name()
    }

    /// Plain policy select over a consistent registry snapshot.
    fn select(&self) -> Option<crate::policy::Decision> {
        self.policy.select(&self.st.registry, self.prompt_head, self.is_stream, self.max_inflight)
    }

    /// Select, timed for `cam_router_scheduling_seconds{policy}`.
    fn select_timed(&self) -> Option<crate::policy::Decision> {
        let t0 = std::time::Instant::now();
        let decision = self.select();
        self.st
            .metrics
            .scheduling
            .with_label_values(&[self.name()])
            .observe(t0.elapsed().as_secs_f64());
        decision
    }

    /// Resolve by id, not index: ejection can shrink the selectable set
    /// between decision and lookup, so an index would mis-resolve.
    fn resolve(&self, decision: Option<crate::policy::Decision>) -> Result<Picked, Response> {
        let Some(decision) = decision else {
            return Err(no_endpoints(self.st, self.name(), "no_backends"));
        };
        let Some(backend) = self.st.registry.get_by_id(&decision.backend_id) else {
            return Err(no_endpoints(self.st, self.name(), "bad_backend"));
        };
        Ok((decision, backend))
    }
}

/// Pick-time choice: policy select, then a live sticky session overrides
/// it, then (fleet at zero) the cold-start hold waits for a backend.
async fn pick(sel: &Selector<'_>, session: Option<&str>) -> Result<Picked, Response> {
    let st = sel.st;
    let mut decision = sel.select_timed();
    st.metrics
        .scheduler_attempts
        .with_label_values(&[sel.name()])
        .inc();
    // A live, unsaturated sticky backend overrides even a failed policy
    // select; otherwise the policy result stands (including its shed path).
    if let Some(s) = session {
        let candidates = st.registry.selectable_snapshot_capped(sel.max_inflight);
        let ids = || candidates.iter().map(|b| b.id.as_str());
        let sticky = st.sessions.get(s).filter(|backend_id| ids().any(|id| id == backend_id));
        st.metrics
            .session_total
            .with_label_values(&[if sticky.is_some() { "hit" } else { "miss" }])
            .inc();
        let owner = sticky.or_else(|| {
            crate::session::rendezvous_enabled()
                .then(|| crate::session::rendezvous(s, ids()))
                .flatten()
                .map(str::to_string)
        });
        if let Some(backend_id) = owner {
            decision = Some(crate::policy::Decision {
                backend_id,
                affinity_hit: true,
                match_ratio: 1.0,
                transfer_ms: 0.0,
                transfer_pair: None,
            });
        }
    }
    if decision.is_none() && !st.cold_start_wait.is_zero() {
        // Held requests show in queue_depth: the autoscaler's wake signal.
        let _held = HeldGauge::new(st.metrics.queue_depth.with_label_values(&["none", "cold_start"]));
        if wait_for_backend(&st.registry, st.cold_start_wait).await {
            decision = sel.select();
        }
    }
    sel.resolve(decision)
}

/// Late-binding admission (llm-d scheduling-regret avoidance): take a slot
/// on the pick, or wait and re-select every round, so a slot freed on a
/// better backend wins the request instead of the stale pick.
/// queue_wait_ms == 0 runs exactly one round (shed-fast). Check-then-act
/// races stay benign: a few extra slip through under concurrency, never a
/// correctness issue. Sheds return the 429 as Err.
async fn admit(
    sel: &Selector<'_>,
    flow: &crate::flow::FlowKey,
    queue_wait_ms: u64,
    kv_shed_perc: f64,
    (mut decision, mut backend): Picked,
) -> Result<Picked, Response> {
    let st = sel.st;
    let t0 = std::time::Instant::now();
    // Flow control (`flow.rs`): only when the router queues at all, and
    // never for sheddable (negative-priority) requests.
    let gated = st.flow_control && queue_wait_ms > 0 && !flow.sheddable();
    let mut ticket: Option<crate::flow::Ticket> = None;
    // A KV shed is only honest when every other selectable backend is also
    // at/over the threshold. Reroute through every backend that still has
    // headroom; `kv_tried` makes the walk finite (no ping-pong between two
    // pressured picks) and sheds only once all alternatives are exhausted.
    let mut kv_tried: Vec<String> = Vec::new();
    // A pick records this request's chain on its backend, so re-selecting
    // the same backend reads a 100% match: keep each backend's first ratio.
    let mut first_ratio: Vec<(String, f32)> = Vec::new();
    let mut evicted = false;
    loop {
        // Saturation is observed even when this request sheds, so the
        // autoscaler sees the pressure that caused the shed.
        st.metrics
            .saturation
            .with_label_values(&[&backend.id])
            .set(crate::policy::saturation_of(&backend, sel.max_inflight));
        // KV-pressure shed for the CURRENT pick, sheddable requests only
        // (llm-d): a normal request goes to the backend with the most
        // headroom and queues in the engine. Shedding those too failed 123
        // of 200 metal multiturn requests a bounded client would have had
        // served. Fresh scrape only; stale/never fails open.
        if kv_moves(decision.match_ratio, flow.sheddable())
            && backend.telemetry().is_some_and(|t| t.kv_perc >= kv_shed_perc)
        {
            if !kv_tried.iter().any(|id| id == &backend.id) {
                kv_tried.push(backend.id.clone());
            }
            if let Some(alt) = crate::policy::kv_headroom_alternate(
                &st.registry,
                &kv_tried,
                sel.max_inflight,
                kv_shed_perc,
            ) {
                decision = crate::policy::Decision {
                    backend_id: alt.id.clone(),
                    affinity_hit: false,
                    match_ratio: 0.0,
                    transfer_ms: 0.0,
                    transfer_pair: None,
                };
                backend = alt;
                continue;
            }
            if flow.sheddable() {
                st.metrics
                    .shed_total
                    .with_label_values(&[&backend.id, "kv_pressure"])
                    .inc();
                return Err(shed_response("saturated", "shed: backend KV-cache saturated, retry"));
            }
        }
        // Fast-path slot check only (never blocks here — waiting happens
        // on the registry broadcast below, one wakeup per freed slot
        // anywhere). Role labels the queue series so the autoscaler can
        // scale one pool (decode) on its own pressure.
        let role = backend.role.read().unwrap().clone();
        let queue_depth = st.metrics.queue_depth.with_label_values(&[&backend.id, &role]);
        queue_depth.inc();
        // Gate: a queued request tries only as head of the line; a new
        // arrival queues behind waiters at its priority or above.
        let may_try = !gated
            || match &ticket {
                Some(t) => t.is_head(),
                None => !st.flows.blocks(flow.priority),
            };
        let match_ratio = match first_ratio.iter().find(|(id, _)| *id == backend.id) {
            Some((_, r)) => *r,
            None => {
                first_ratio.push((backend.id.clone(), decision.match_ratio));
                decision.match_ratio
            }
        };
        let acquired = if may_try && (queue_wait_ms == 0 || kv_admits(&backend, match_ratio)) {
            crate::queue::acquire_slot(&backend, sel.max_inflight)
        } else {
            crate::queue::Acquire::Shed
        };
        queue_depth.dec();
        let elapsed_ms = t0.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        if let crate::queue::Acquire::Admitted = acquired {
            st.metrics
                .queue_total
                .with_label_values(&[&backend.id, &role, "admitted"])
                .inc();
            st.metrics
                .queue_wait
                .with_label_values(&[&backend.id, &role])
                .observe(elapsed_ms as f64 / 1000.0);
            if let Some(t) = ticket.take() {
                st.metrics
                    .flow_dispatched_total
                    .with_label_values(&[&flow.priority.to_string()])
                    .inc();
                t.dispatched(uncached_tokens(match_ratio) as u64);
            }
            return Ok((decision, backend));
        }
        // Sheddable never waits; the ticket (if any) leaves the queue on
        // drop when we return.
        if queue_wait_ms == 0 || elapsed_ms >= queue_wait_ms || flow.sheddable() {
            st.metrics
                .queue_total
                .with_label_values(&[&backend.id, &role, "timeout"])
                .inc();
            let shed_reason = if flow.sheddable() && queue_wait_ms > 0 && elapsed_ms < queue_wait_ms {
                "sheddable"
            } else if flow.deadline.is_some_and(|d| std::time::Instant::now() >= d) {
                "deadline"
            } else {
                "overload"
            };
            st.metrics
                .shed_total
                .with_label_values(&[&backend.id, shed_reason])
                .inc();
            return Err(shed_response("saturated", "shed: backend saturated, retry"));
        }
        // A normal request about to wait frees one slot by evicting a
        // sheddable request on its pick (once per request).
        if !evicted && st.evictions.evict_one(&backend.id) {
            evicted = true;
            st.metrics.shed_total.with_label_values(&[&backend.id, "evicted"]).inc();
        }
        // Park until ANY slot frees anywhere, then re-decide: the freed
        // slot may be on a better backend than the pick-time choice (this
        // is the late binding — decision at dispatch, not at enqueue). A
        // spurious wake just re-selects early.
        if gated && ticket.is_none() {
            // Join the line, then retry at once: we may be head.
            ticket = Some(st.flows.enqueue(flow.clone(), st.registry.dispatch_signal()));
            continue;
        }
        let remaining = std::time::Duration::from_millis(queue_wait_ms - elapsed_ms);
        // Gated waiters re-check at least every 50ms: a broadcast that
        // fires between the head check and `notified()` would otherwise
        // strand the next head until its deadline.
        let remaining = if gated {
            remaining.min(std::time::Duration::from_millis(50))
        } else {
            remaining
        };
        let _ = tokio::time::timeout(remaining, st.registry.dispatch_signal().notified()).await;
        (decision, backend) = sel.resolve(sel.select_timed())?;
    }
}

/// Bookkeeping for an admitted request's FINAL decision. Only an admitted
/// request refreshes stickiness (a shed must not move a session onto a
/// backend that never served it). Affinity is the routing decision, not
/// the cache result: `x-prefix-hit` reports routing hit-rate, upstream
/// `x-mock-hit` the true cache hit-rate; the gap between them is warmup.
fn record_routing(
    st: &AppState,
    session: Option<&str>,
    decision: &crate::policy::Decision,
    backend: &crate::state::BackendState,
) {
    if let Some(s) = session {
        st.sessions.record(s, &backend.id);
    }
    let counter = if decision.affinity_hit { &st.metrics.prefix_hits } else { &st.metrics.prefix_misses };
    counter.with_label_values(&[&backend.id]).inc();
}

/// Proxy to the admitted backend; on a transport failure or an engine that
/// refuses (503, 429), one retry on a DIFFERENT backend (least-loaded,
/// excluding the failed one).
async fn proxy_with_failover(
    sel: &Selector<'_>,
    path: &str,
    raw: Bytes,
    decision: &crate::policy::Decision,
    backend: &std::sync::Arc<crate::state::BackendState>,
) -> Response {
    let st = sel.st;
    let holder = prefill_holder(&st.registry, decision.transfer_ms, decision.transfer_pair.as_deref());
    let (raw, sidecar_prefill) = match holder {
        Some(p) if nixl_connector() => (nixl_prefill(st, path, &raw, p).await.unwrap_or(raw), None),
        other => (raw, other.and_then(|p| proxy::host_port(&p.url))),
    };
    let est_tokens = prompt_tokens(&raw);
    let timer = std::time::Instant::now();
    // `raw.clone()` is O(1) (Bytes refcount); the retry needs the body again.
    let uncached = (est_tokens as f64 * (1.0 - decision.match_ratio as f64)) as u64;
    let out = forward_counted(st, backend, path, raw.clone(), sel.is_stream, est_tokens, uncached).await;
    let elapsed = timer.elapsed().as_secs_f64();
    let fb = if st.enable_retry { fallback(&st.registry, &backend.id, sel.max_inflight) } else { None };

    let e = match out {
        // A refusing engine (503 draining or restarting, 429 full) has sent
        // only its status, so the request can still land elsewhere. A 429
        // is load, not ill health: it skips the failure streak.
        Ok(r) if fb.is_some() && matches!(r.status, StatusCode::SERVICE_UNAVAILABLE | StatusCode::TOO_MANY_REQUESTS) => {
            if r.status == StatusCode::SERVICE_UNAVAILABLE {
                record_failure(st, &backend.id);
            }
            st.metrics.requests_total.with_label_values(&[&backend.id, "refused"]).inc();
            format!("upstream {}", r.status)
        }
        Ok(mut r) => {
            if sel.is_stream && r.status == StatusCode::OK && st.enable_retry {
                r.body = migrating(st.clone(), path.to_string(), raw, backend.clone(), sel.max_inflight, est_tokens, r.body);
            }
            // Passive health check: a 5xx counts as a failure though it is
            // passed through untouched; transport errors get the failover.
            record_status(st, &backend.id, r.status);
            record_served(st, &backend.id, sel.name());
            st.metrics
                .duration
                .with_label_values(&[&backend.id])
                .observe(elapsed);
            if let Some(ttft) = r.ttft {
                st.metrics.ttft.with_label_values(&[&backend.id]).observe(ttft);
            }
            // Estimated transfer on disaggregated decisions (`pd_aware` only).
            let (transfer_ms, transfer_pair) = (decision.transfer_ms, decision.transfer_pair.as_deref());
            if transfer_ms > 0.0 {
                st.metrics
                    .transfer
                    .with_label_values(&[transfer_pair.unwrap_or("?")])
                    .observe(transfer_ms / 1000.0);
            }
            let mut resp = proxy::to_response(
                r,
                &backend.id,
                decision.affinity_hit,
                false,
                Some(elapsed * 1000.0),
                sidecar_prefill.as_deref(),
            );
            // Share of the prompt's blocks the chosen engine already holds,
            // so an operator can see per request why it went there.
            if let Ok(v) = axum::http::HeaderValue::from_str(&format!("{:.2}", decision.match_ratio)) {
                resp.headers_mut().insert("x-cam-router-prefix-ratio", v);
            }
            return resp;
        }
        Err(e) => {
            // Transport failure (refused/timeout): streak + maybe eject.
            // Ejected backends leave the selectable set, so sustained
            // failure converges to zero wasted picks, not endless retries.
            record_failure(st, &backend.id);
            st.metrics.requests_total.with_label_values(&[&backend.id, "error"]).inc();
            e
        }
    };
    // Failover is load-based, not affinity-based: on failure the priority
    // is landing somewhere alive. Streams retry too: `forward` only errs
    // before the upstream answered, so nothing was flushed to the client.
    let Some(fb) = fb else {
        return (StatusCode::BAD_GATEWAY, e).into_response();
    };
    match forward_counted(st, &fb, path, raw, sel.is_stream, est_tokens, est_tokens).await {
        Ok(r) => {
            record_status(st, &fb.id, r.status);
            st.metrics.retry_total.with_label_values(&[&fb.id, "ok"]).inc();
            record_served(st, &fb.id, sel.name());
            proxy::to_response(r, &fb.id, false, true, None, None)
        }
        Err(e2) => {
            record_failure(st, &fb.id);
            st.metrics.retry_total.with_label_values(&[&fb.id, "error"]).inc();
            st.metrics
                .requests_total
                .with_label_values(&[&fb.id, "error"])
                .inc();
            (StatusCode::BAD_GATEWAY, e2).into_response()
        }
    }
}

/// Relays a stream; if the engine dies before the reply finished, one other
/// engine finishes it from what the client already has (`migrate`).
fn migrating(
    st: AppState,
    path: String,
    raw: Bytes,
    failed: std::sync::Arc<crate::state::BackendState>,
    max_inflight: usize,
    est_tokens: u64,
    body: axum::body::Body,
) -> axum::body::Body {
    use futures::{SinkExt, StreamExt};
    // Capacity 1 keeps backpressure: a slow client still slows the engine.
    let (mut tx, rx) = futures::channel::mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    tokio::spawn(async move {
        let mut tracker = crate::migrate::Tracker::new(&path);
        let mut upstream = body.into_data_stream();
        let cut = loop {
            match upstream.next().await {
                Some(Ok(bytes)) => {
                    let events = tracker.feed(&bytes);
                    if !events.is_empty() && tx.send(Ok(events)).await.is_err() {
                        return;
                    }
                }
                Some(Err(e)) => break e.to_string(),
                None => {
                    let _ = tx.send(Ok(tracker.rest())).await;
                    return;
                }
            }
        };
        record_failure(&st, &failed.id);
        if tx.is_closed() {
            return; // the client left too: nothing to finish
        }
        let fb = fallback(&st.registry, &failed.id, max_inflight);
        let resumed = match (tracker.continuation(&raw), fb) {
            (Some(body), Some(fb)) => forward_counted(&st, &fb, &path, body, true, est_tokens, est_tokens)
                .await
                .ok()
                .filter(|r| r.status == StatusCode::OK)
                .map(|r| (fb, r)),
            _ => None,
        };
        let Some((fb, r)) = resumed else {
            tracing::warn!(backend = %failed.id, error = %cut, "stream cut, not migrated");
            let _ = tx.send(Err(std::io::Error::other(cut))).await;
            return;
        };
        tracing::warn!(from = %failed.id, to = %fb.id, error = %cut, "stream migrated");
        st.metrics.retry_total.with_label_values(&[&fb.id, "migrated"]).inc();
        let mut splitter = crate::migrate::Tracker::new(&path);
        let mut rest = r.body.into_data_stream();
        while let Some(chunk) = rest.next().await {
            let out = chunk.map(|b| tracker.relabel(&splitter.feed(&b))).map_err(std::io::Error::other);
            if tx.send(out).await.is_err() {
                return;
            }
        }
        let _ = tx.send(Ok(splitter.rest())).await;
    });
    axum::body::Body::from_stream(rx)
}

/// `proxy::forward` inside an RAII inflight slot (visible to concurrent
/// load-aware picks, released on every path) plus the inflight gauges.
async fn forward_counted(
    st: &AppState,
    backend: &std::sync::Arc<crate::state::BackendState>,
    path: &str,
    raw: Bytes,
    is_stream: bool,
    est_tokens: u64,
    uncached_tokens: u64,
) -> Result<proxy::ProxyResult, String> {
    if let Some(model) = REQUEST_FILTER.try_with(|f| f.model.clone()).ok().flatten() {
        crate::lora_load::ensure(&st.client, backend, &model).await;
    }
    let counted = Counted::new(st, backend, est_tokens);
    // Prefill ends at the first streamed byte; a non-stream reply arrives
    // after it, so the hold drops on return.
    let mut prefill = Some(crate::state::registry::PrefillHold::new(backend.clone(), uncached_tokens));
    let out = proxy::forward(&st.client, &backend.url, path, raw, is_stream, backend.dp_rank.get().copied()).await;
    out.map(|mut r| {
        if is_stream {
            use futures::StreamExt;
            let chunks = r.body.into_data_stream().map(move |chunk| {
                prefill.take();
                chunk
            });
            // A stream is in flight until its body ends (or the client
            // leaves), not when the engine sends headers.
            r.body = hold_body(axum::body::Body::from_stream(chunks), counted);
        }
        r
    })
}

/// One request's inflight slot and gauges, released on drop.
struct Counted {
    _guard: Guard,
    inflight: prometheus::IntGauge,
    tokens: prometheus::IntGauge,
    est_tokens: i64,
}

impl Counted {
    fn new(st: &AppState, backend: &std::sync::Arc<crate::state::BackendState>, est_tokens: u64) -> Self {
        let inflight = st.metrics.inflight.with_label_values(&[&backend.id]);
        let tokens = st.metrics.inflight_tokens.with_label_values(&[&backend.id]);
        inflight.inc();
        tokens.add(est_tokens as i64);
        Self { _guard: Guard::new(backend.clone(), est_tokens), inflight, tokens, est_tokens: est_tokens as i64 }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.inflight.dec();
        self.tokens.sub(self.est_tokens);
    }
}

fn record_served(st: &AppState, backend_id: &str, policy_name: &str) {
    st.metrics.requests_total.with_label_values(&[backend_id, "ok"]).inc();
    st.metrics
        .selected_total
        .with_label_values(&[backend_id, policy_name])
        .inc();
}

/// Passive health: a 5xx is a failure; anything else (4xx too: the backend
/// is alive, the client is wrong) clears the streak.
fn record_status(st: &AppState, backend_id: &str, status: StatusCode) {
    if status.is_server_error() {
        record_failure(st, backend_id);
    } else {
        st.registry.record_success(backend_id);
    }
}

fn record_failure(st: &AppState, backend_id: &str) {
    if st.registry.record_error(backend_id) {
        st.metrics.ejections_total.with_label_values(&[backend_id]).inc();
    }
}

/// 429 + `retry-after: 1` with llm-d's machine-readable drop reason.
fn shed_response(reason: &'static str, body: &'static str) -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        [
            (axum::http::header::RETRY_AFTER, "1"),
            (axum::http::HeaderName::from_static("x-llm-d-request-dropped-reason"), reason),
        ],
        body,
    )
        .into_response()
}

/// KV event ingest (white-box feedback).
/// Body: one `KvEvent` or a list of them. Applies to the registered store;
/// unknown backends/hashes are no-ops. Returns entries touched.
async fn kv_events(State(_st): State<AppState>, body: Bytes) -> impl IntoResponse {
    let single: Result<crate::kv_events::KvEvent, _> = serde_json::from_slice(&body);
    let evs: Vec<crate::kv_events::KvEvent> = match single {
        Ok(ev) => vec![ev],
        Err(_) => match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                return (StatusCode::BAD_REQUEST, format!("bad kv-event: {e}")).into_response();
            }
        },
    };
    let mut touched = 0;
    for ev in &evs {
        touched += crate::kv_events::apply_to_registered(ev);
    }
    (StatusCode::OK, format!("{{\"touched\":{touched}}}")).into_response()
}

/// Least-loaded backend excluding `failed_id`. Returns None when no
/// alternative exists (single-backend deploy — retry would loop to itself).
/// Selectable snapshot: never fail over onto an ejected backend (that would
/// waste the one retry on a backend we already know is bad). Load is
/// `effective_load`: local inflight + scraped backend queue. Saturated
/// backends are skipped first (panic-mode: if all alternatives are
/// saturated, the least-loaded still gets the retry — a shed there beats
/// a certain 502).
fn fallback(
    registry: &SharedRegistry,
    failed_id: &str,
    cap: usize,
) -> Option<std::sync::Arc<crate::state::BackendState>> {
    use crate::policy::effective_load;
    registry
        .selectable_snapshot_capped(cap)
        .into_iter()
        .filter(|b| b.id != failed_id)
        .min_by_key(|b| effective_load(b))
}

/// +1 on a gauge for this guard's life; the drop also runs when the client
/// disconnects mid-wait, so the gauge cannot leak.
struct HeldGauge(prometheus::IntGauge);
impl HeldGauge {
    fn new(g: prometheus::IntGauge) -> Self {
        g.inc();
        Self(g)
    }
}
impl Drop for HeldGauge {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// True once the fleet has any selectable backend, waiting up to `wait`.
/// Returns at once when backends exist (the miss was saturation, not an
/// empty fleet), so only scale-from-zero requests are held.
/// shortcut: 200 ms polling, not a registry signal; fine for cold starts
/// that take seconds.
async fn wait_for_backend(registry: &SharedRegistry, wait: std::time::Duration) -> bool {
    let deadline = tokio::time::Instant::now() + wait;
    while registry.selectable_snapshot().is_empty() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    true
}

/// No selectable endpoint: 503 with llm-d's drop-reason header (parity with
/// the 429 contract) and `Retry-After`, since engines come back within
/// seconds (restart, ejection cool-down, scale-up).
fn no_endpoints(st: &AppState, policy_name: &str, reason: &'static str) -> Response {
    st.metrics
        .scheduler_failures
        .with_label_values(&[policy_name, reason])
        .inc();
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [
            (axum::http::header::RETRY_AFTER, "1"),
            (
                axum::http::HeaderName::from_static("x-llm-d-request-dropped-reason"),
                "rejected-no-endpoints",
            ),
        ],
        reason,
    )
        .into_response()
}

/// Prefill-holder host:port for the `x-llm-d-prefiller-host-port` header
/// (llm-d contract name for compat). Only on disaggregated decisions
/// (`transfer_ms > 0` with a `holder->executor` pair): resolves the
/// holder id through the registry and strips its URL to host:port.
/// None whenever anything is missing (never emit garbage).
fn prefill_holder(
    registry: &SharedRegistry,
    transfer_ms: f64,
    transfer_pair: Option<&str>,
) -> Option<std::sync::Arc<crate::state::BackendState>> {
    if transfer_ms <= 0.0 {
        return None;
    }
    let (holder, _) = transfer_pair?.split_once("->")?;
    registry.get_by_id(holder)
}

/// The request's prompt tokens for load accounting: the engine's count
/// when known, else body bytes/4 (≈ chars/4 for JSON, as the mock counts).
fn prompt_tokens(raw: &[u8]) -> u64 {
    REQUEST_FILTER.try_with(|f| f.prompt_tokens).ok().filter(|&t| t > 0).unwrap_or((raw.len() / 4).max(1) as u64)
}

/// `PD_CONNECTOR=nixl`: the router runs the prefill itself (vLLM NIXL
/// connector, no llm-d sidecar on the decode pod).
fn nixl_connector() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("PD_CONNECTOR").is_ok_and(|v| v == "nixl"))
}

/// Prefill on P as a one-token, non-streamed request that keeps its KV for
/// a remote decoder, then the decode body for D carrying the
/// `kv_transfer_params` P returned, so D pulls the blocks instead of
/// recomputing them. `None` (P failed) = D recomputes from the original.
async fn nixl_prefill(
    st: &AppState,
    path: &str,
    raw: &[u8],
    prefill: std::sync::Arc<crate::state::BackendState>,
) -> Option<Bytes> {
    let body = nixl_prefill_body(raw)?;
    let _slot = crate::state::Guard::new(prefill.clone(), prompt_tokens(raw));
    let resp = st
        .client
        .post(format!("{}{path}", prefill.url.trim_end_matches('/')))
        .headers(proxy::upstream_headers())
        .json(&body)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        tracing::warn!(backend = %prefill.id, status = %resp.status(), "nixl prefill failed, decode recomputes");
        return None;
    }
    let out: serde_json::Value = resp.json().await.ok()?;
    nixl_decode_body(raw, out.get("kv_transfer_params")?.clone())
}

fn nixl_prefill_body(raw: &[u8]) -> Option<serde_json::Value> {
    let serde_json::Value::Object(mut body) = serde_json::from_slice(raw).ok()? else { return None };
    body.insert(
        "kv_transfer_params".into(),
        serde_json::json!({"do_remote_decode": true, "do_remote_prefill": false,
            "remote_engine_id": null, "remote_block_ids": null, "remote_host": null, "remote_port": null}),
    );
    body.insert("stream".into(), false.into());
    body.remove("stream_options");
    body.insert("max_tokens".into(), 1.into());
    if body.contains_key("max_completion_tokens") {
        body.insert("max_completion_tokens".into(), 1.into());
    }
    Some(body.into())
}

fn nixl_decode_body(raw: &[u8], params: serde_json::Value) -> Option<Bytes> {
    let serde_json::Value::Object(mut body) = serde_json::from_slice(raw).ok()? else { return None };
    body.insert("kv_transfer_params".into(), params);
    serde_json::to_vec(&body).ok().map(Bytes::from)
}

#[cfg(test)]
mod tests {
    use super::{anthropic_as_chat, hold_until_body_done, with_engine_priority, kv_moves, kv_room, model_list, nixl_decode_body, nixl_prefill_body, tokenize_body, wait_for_backend};

    #[test]
    fn anthropic_body_becomes_chat_tokenize_body() {
        let chat = anthropic_as_chat(
            br#"{"model":"m","system":"be terse","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}],
                "tools":[{"name":"get_weather","description":"d","input_schema":{"type":"object"}}]}"#,
        )
        .unwrap();
        assert_eq!(chat["messages"][0], serde_json::json!({"role": "system", "content": "be terse"}));
        assert_eq!(chat["messages"][1]["content"][0]["text"], "hi");
        assert_eq!(chat["tools"][0]["function"]["parameters"]["type"], "object");
        assert!(anthropic_as_chat(br#"{"model":"m"}"#).is_none());
    }

    #[test]
    fn engine_priority_flips_sign_and_keeps_client_value() {
        let body = |b: &[u8]| serde_json::from_slice::<serde_json::Value>(b).unwrap();
        let high = with_engine_priority(br#"{"model":"m","prompt":"x"}"#, 10).unwrap();
        assert_eq!(body(&high)["priority"], -10);
        assert!(with_engine_priority(br#"{"model":"m","priority":3}"#, 10).is_none());
        assert!(with_engine_priority(b"not json", 10).is_none());
    }

    #[test]
    fn nixl_bodies_prefill_one_token_then_decode_with_params() {
        let raw = br#"{"model":"m","messages":[],"stream":true,"stream_options":{"include_usage":true},"max_tokens":64,"max_completion_tokens":64}"#;
        let pre = nixl_prefill_body(raw).unwrap();
        assert_eq!((pre["stream"].clone(), pre["max_tokens"].clone(), pre["max_completion_tokens"].clone()), (false.into(), 1.into(), 1.into()));
        assert!(pre.get("stream_options").is_none());
        assert_eq!(pre["kv_transfer_params"]["do_remote_decode"], true);
        let params = serde_json::json!({"remote_engine_id": "e1", "remote_block_ids": [1, 2]});
        let dec: serde_json::Value = serde_json::from_slice(&nixl_decode_body(raw, params.clone()).unwrap()).unwrap();
        assert_eq!((dec["kv_transfer_params"].clone(), dec["stream"].clone(), dec["max_tokens"].clone()), (params, true.into(), 64.into()));
    }

    #[test]
    fn kv_pressure_moves_only_cold_or_sheddable_picks() {
        assert!(!kv_moves(0.9, false), "warm normal request stays on its cache");
        assert!(kv_moves(0.1, false), "cold request goes where memory is free");
        assert!(kv_moves(0.9, true), "sheddable requests still reroute, then shed");
    }

    #[test]
    fn kv_room_holds_only_what_the_free_cache_cannot_take() {
        assert!(kv_room(10_000, 0.5, 3, 5_000.0));
        assert!(!kv_room(10_000, 0.9, 3, 2_000.0));
        assert!(kv_room(10_000, 0.9, 0, 2_000.0), "idle engine admits");
        assert!(kv_room(10_000, 0.9, 3, 20_000.0), "too big for any cache: the engine decides");
        assert!(kv_room(0, 0.9, 3, 2_000.0), "unknown KV size fails open");
    }

    #[test]
    fn tokenize_body_keeps_prompt_shaping_fields_only() {
        let chat = br#"{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[],"max_tokens":9,"stream":true}"#;
        assert_eq!(
            tokenize_body("/v1/chat/completions", chat).unwrap(),
            serde_json::json!({"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[],"add_generation_prompt":true})
        );
        let done = br#"{"model":"m","prompt":"hi","max_tokens":9}"#;
        assert_eq!(tokenize_body("/v1/completions", done).unwrap(), serde_json::json!({"model":"m","prompt":"hi"}));
        assert!(tokenize_body("/v1/embeddings", done).is_none());
    }
    use axum::response::IntoResponse;

    #[tokio::test]
    async fn flow_slot_is_held_until_the_body_is_consumed() {
        let limits = Arc::new(crate::flow::FlowLimits::parse("t=1").unwrap());
        let slot = limits.try_acquire("t").unwrap();
        let response = hold_until_body_done("streamed".into_response(), slot);
        assert!(limits.try_acquire("t").is_none());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"streamed");
        assert!(limits.try_acquire("t").is_some());
    }
    #[tokio::test]
    async fn a_stream_holds_its_backend_slot_until_the_body_ends() {
        let reg = Registry::default();
        reg.upsert("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into());
        let backend = reg.snapshot()[0].clone();
        let body = super::hold_body(axum::body::Body::from("tokens"), crate::state::Guard::new(backend.clone(), 5));
        assert_eq!(backend.inflight.load(std::sync::atomic::Ordering::SeqCst), 1);
        axum::body::to_bytes(body, usize::MAX).await.unwrap();
        assert_eq!(backend.inflight.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
    use crate::state::registry::Registry;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn cold_start_waits_until_a_backend_appears() {
        let reg = Arc::new(Registry::default());
        assert!(!wait_for_backend(&reg, Duration::from_millis(50)).await);
        let r2 = reg.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            r2.upsert("a".into(), "http://localhost:1".into(), "local".into(), "coupled".into());
        });
        assert!(wait_for_backend(&reg, Duration::from_secs(5)).await);
    }

    #[test]
    fn model_list_merges_backends_and_aliases_once() {
        let v = model_list(
            ["qwen".to_string(), "llama".to_string(), "qwen".to_string()],
            ["chat"].into_iter(),
        );
        let ids: Vec<_> = v["data"].as_array().unwrap().iter().map(|m| m["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["chat", "llama", "qwen"]);
        assert_eq!(v["object"], "list");
    }
}
