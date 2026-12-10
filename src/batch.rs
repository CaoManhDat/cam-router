//! Async batch processor (skeleton): submit N chat requests, poll, fetch.
//!
//! Shape mirrors the OpenAI Batch API (submit → status → cancel), scoped to
//! one endpoint set: every item is a non-stream `/v1/chat/completions` body
//! executed through `serve_one`, so batched items get identical routing,
//! shedding, failover, and per-request metrics — a batch is N normal
//! requests, only the transport (job store vs HTTP response) differs.
//!
//! Limits (skeleton, not the final scheduler): parallel dispatch (width 4),
//! 32 items max, streams rejected (can't buffer SSE into a job). Cancel is
//! cooperative: checked between items, in-flight items finish before the job
//! flips to cancelled.
//!
//! With `REDIS_URL`, public status snapshots are mirrored to Redis through a
//! non-blocking channel. Missing local jobs can then be read from any replica.
//! A queued/running record owned by another process and unchanged for 60s is
//! interrupted. The reader that sees it first claims it (`SET NX`) and
//! resumes it locally: items without a result run again under the same id
//! (request bodies are stored once at submit). Jobs submitted before this
//! existed, or a lost claim race, report `interrupted`.
//! Every replica also sweeps Redis every 30 s (`resume_sweeper`), so a job
//! nobody polls is still finished.
//! shortcut: the sweep SCANs all batch keys per replica; fine for thousands
//! of jobs, use a sorted set of active ids beyond that.

use crate::server::{serve_one, AppState};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};
use tokio::sync::mpsc;

/// Max items per batch. Bounds memory (buffered responses) and worst-case
/// job latency under parallel execution.
pub const MAX_BATCH_ITEMS: usize = 32;
/// Per-item response cap: upstream chat bodies are KB-scale; anything
/// bigger is a backend bug, not a batch payload.
const MAX_ITEM_BYTES: usize = 1024 * 1024;
const REDIS_KEY_PREFIX: &str = "cam-router:batch:";
const ITEMS_KEY_PREFIX: &str = "cam-router:batch-items:";
const CLAIM_KEY_PREFIX: &str = "cam-router:batch-claim:";
const DEFAULT_BATCH_TTL_SECS: u64 = 86_400;
const INTERRUPTED_AFTER_MS: u64 = 60_000;

/// Job lifecycle. `Queued` is momentary (worker spawns on submit);
/// `Running` → `Completed`, or → `Cancelled` when the flag lands first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobStatus {
    Queued,
    Running,
    Completed,
    Cancelled,
}

impl JobStatus {
    fn as_str(self) -> &'static str {
        match self {
            JobStatus::Queued => "queued",
            JobStatus::Running => "running",
            JobStatus::Completed => "completed",
            JobStatus::Cancelled => "cancelled",
        }
    }
}

/// One finished item: upstream status + parsed body, in submit order.
#[derive(Debug, Clone)]
pub struct ItemResult {
    pub status: u16,
    pub response: Value,
}

/// The exact status document served by GET and persisted to Redis.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct BatchStatus {
    id: String,
    status: String,
    completed: usize,
    total: usize,
    results: Vec<Value>,
    owner: String,
    updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    openai: Option<FileBatch>,
}

/// A batch submitted the OpenAI way (`input_file_id`): what its batch
/// object and output file need beyond the plain job.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct FileBatch {
    input_file_id: String,
    created_at: u64,
    custom_ids: Vec<String>,
}

/// A batch job. `results[i]` fills as items finish (`None` = pending).
#[derive(Debug)]
pub struct BatchJob {
    pub id: String,
    status: RwLock<JobStatus>,
    pub total: usize,
    done: AtomicUsize,
    cancelled: AtomicBool,
    results: Mutex<Vec<Option<ItemResult>>>,
    updated_at_ms: AtomicU64,
    openai: Option<FileBatch>,
}

#[derive(Debug)]
struct Persistence {
    url: String,
    tx: mpsc::UnboundedSender<BatchStatus>,
}

/// Local workers plus an optional best-effort Redis mirror. Clone is cheap.
#[derive(Debug, Clone)]
pub struct BatchStore {
    inner: Arc<DashMap<String, Arc<BatchJob>>>,
    replica: Arc<str>,
    persistence: Option<Arc<Persistence>>,
}

impl Default for BatchStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(DashMap::new()),
            replica: Arc::from(format!(
                "{}-{:016x}",
                std::process::id(),
                rand::random::<u64>()
            )),
            persistence: None,
        }
    }
}

impl BatchStore {
    /// Attach persistence inside a Tokio runtime. `Default` stays local-only
    /// so pure tests never depend on environment or Redis.
    pub fn new() -> Self {
        let mut store = Self::default();
        if let Some(url) = crate::prefix_sync::redis_url() {
            let (tx, rx) = mpsc::unbounded_channel();
            let ttl = batch_ttl_secs();
            match tokio::runtime::Handle::try_current() {
                Ok(rt) => {
                    rt.spawn(run_publisher(url.clone(), ttl, rx));
                }
                Err(_) => drop(rx),
            }
            store.persistence = Some(Arc::new(Persistence { url, tx }));
        }
        store
    }

    fn alloc(&self, total: usize, openai: Option<FileBatch>) -> (String, Arc<BatchJob>) {
        // The id is the only credential for status and cancel: unguessable,
        // so one client cannot read or cancel another's batch.
        let id = format!("batch-{:032x}", rand::random::<u128>());
        let job = self.insert_job(id.clone(), vec![None; total], openai);
        (id, job)
    }

    fn insert_job(&self, id: String, results: Vec<Option<ItemResult>>, openai: Option<FileBatch>) -> Arc<BatchJob> {
        let job = Arc::new(BatchJob {
            id: id.clone(),
            status: RwLock::new(JobStatus::Queued),
            total: results.len(),
            done: AtomicUsize::new(results.iter().filter(|r| r.is_some()).count()),
            cancelled: AtomicBool::new(false),
            results: Mutex::new(results),
            updated_at_ms: AtomicU64::new(now_ms()),
            openai,
        });
        self.inner.insert(id, job.clone());
        job
    }

    /// Store the request bodies once, so another replica can resume the job.
    fn save_items(&self, id: &str, items: &[Bytes]) {
        let Some(p) = &self.persistence else { return };
        let bodies: Vec<String> = items.iter().map(|b| String::from_utf8_lossy(b).into_owned()).collect();
        let (url, key) = (p.url.clone(), format!("{ITEMS_KEY_PREFIX}{id}"));
        tokio::spawn(async move {
            let write = async {
                let mut mgr = connect_manager(&url).await?;
                let body = serde_json::to_string(&bodies).map_err(|e| e.to_string())?;
                redis::cmd("SET").arg(&key).arg(body).arg("EX").arg(batch_ttl_secs())
                    .query_async::<()>(&mut mgr).await.map_err(|e| format!("set: {e}"))
            };
            if let Err(e) = write.await {
                tracing::warn!(error = %e, %key, "batch items persist failed (job not resumable)");
            }
        });
    }

    /// Claim an interrupted remote job and run its unfinished items here.
    /// Ok(None): claimed elsewhere, or no stored items (not resumable).
    async fn resume(&self, st: &AppState, persisted: &BatchStatus) -> Result<Option<Arc<BatchJob>>, String> {
        let Some(p) = &self.persistence else { return Ok(None) };
        let mut mgr = connect_manager(&p.url).await?;
        let claimed: Option<String> = redis::cmd("SET")
            .arg(format!("{CLAIM_KEY_PREFIX}{}", persisted.id))
            .arg(&*self.replica).arg("NX").arg("PX").arg(INTERRUPTED_AFTER_MS)
            .query_async(&mut mgr).await.map_err(|e| format!("claim: {e}"))?;
        if claimed.is_none() {
            return Ok(None);
        }
        let items: Option<String> = redis::cmd("GET")
            .arg(format!("{ITEMS_KEY_PREFIX}{}", persisted.id))
            .query_async(&mut mgr).await.map_err(|e| format!("get items: {e}"))?;
        let Some(items) = items else { return Ok(None) };
        let bodies: Vec<String> = serde_json::from_str(&items).map_err(|e| format!("decode items: {e}"))?;
        let results = prefill(&persisted.results);
        if bodies.len() != results.len() {
            return Err(format!("items/results length mismatch: {} vs {}", bodies.len(), results.len()));
        }
        let pending: Vec<(usize, Bytes)> = results.iter().zip(bodies)
            .enumerate()
            .filter(|(_, (r, _))| r.is_none())
            .map(|(i, (_, b))| (i, Bytes::from(b)))
            .collect();
        let job = self.insert_job(persisted.id.clone(), results, persisted.openai.clone());
        *job.status.write().unwrap() = JobStatus::Running;
        self.persist(&job);
        tracing::info!(batch_id = %job.id, pending = pending.len(), "resuming interrupted batch");
        tokio::spawn(run_job(st.clone(), job.clone(), pending));
        Ok(Some(job))
    }

    /// Re-persist `job` every `every` until aborted. Progress alone is not a
    /// liveness signal: four slow items can outlast `INTERRUPTED_AFTER_MS`,
    /// and another replica would then resume (re-run) a live job.
    fn heartbeat(&self, job: Arc<BatchJob>, every: Duration) -> tokio::task::JoinHandle<()> {
        let store = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                store.persist(&job);
            }
        })
    }

    /// Drop a finished job from memory when its Redis record expires too;
    /// later reads fall back to Redis.
    fn forget_after(&self, id: String, after: Duration) {
        let inner = self.inner.clone();
        tokio::spawn(async move {
            tokio::time::sleep(after).await;
            inner.remove(&id);
        });
    }

    pub fn get(&self, id: &str) -> Option<Arc<BatchJob>> {
        self.inner.get(id).map(|v| v.clone())
    }

    fn snapshot(&self, job: &BatchJob) -> BatchStatus {
        let results = job.results.lock().unwrap();
        Self::snapshot_locked(job, &self.replica, &results)
    }

    fn snapshot_locked(
        job: &BatchJob,
        replica: &str,
        results: &[Option<ItemResult>],
    ) -> BatchStatus {
        let items = results
            .iter()
            .map(|r| match r {
                Some(it) => serde_json::json!({"status": it.status, "response": it.response}),
                None => Value::Null,
            })
            .collect();
        BatchStatus {
            id: job.id.clone(),
            status: job.status.read().unwrap().as_str().to_string(),
            completed: job.done.load(Ordering::SeqCst),
            total: job.total,
            results: items,
            owner: replica.to_string(),
            updated_at_ms: job.updated_at_ms.load(Ordering::SeqCst),
            source: None,
            openai: job.openai.clone(),
        }
    }

    /// Touch and enqueue one snapshot; Redis IO and JSON encoding stay off
    /// the request path. Holding the results lock through send prevents a
    /// slower item task from publishing an older snapshot after a newer one.
    fn persist(&self, job: &BatchJob) {
        job.updated_at_ms.store(now_ms(), Ordering::SeqCst);
        let Some(p) = &self.persistence else {
            return;
        };
        let results = job.results.lock().unwrap();
        let snapshot = Self::snapshot_locked(job, &self.replica, &results);
        let _ = p.tx.send(snapshot);
    }

    async fn read_remote(&self, id: &str) -> Result<Option<String>, String> {
        let Some(p) = &self.persistence else {
            return Ok(None);
        };
        let mut mgr = connect_manager(&p.url).await?;
        redis::cmd("GET")
            .arg(batch_key(id))
            .query_async::<Option<String>>(&mut mgr)
            .await
            .map_err(|e| format!("get: {e}"))
    }

    async fn read_remote_status(&self, id: &str) -> Result<Option<BatchStatus>, String> {
        let Some(body) = self.read_remote(id).await? else {
            return Ok(None);
        };
        serde_json::from_str(&body)
            .map(Some)
            .map_err(|e| format!("decode: {e}"))
    }
}

pub fn batch_ttl_secs() -> u64 {
    std::env::var("BATCH_TTL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|ttl| *ttl > 0)
        .unwrap_or(DEFAULT_BATCH_TTL_SECS)
}

fn batch_key(id: &str) -> String {
    format!("{REDIS_KEY_PREFIX}{id}")
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Persisted per-item results back into job slots (`null` = not finished).
fn prefill(results: &[Value]) -> Vec<Option<ItemResult>> {
    results
        .iter()
        .map(|r| {
            (!r.is_null()).then(|| ItemResult {
                status: r["status"].as_u64().unwrap_or(0) as u16,
                response: r["response"].clone(),
            })
        })
        .collect()
}

/// A fresh remote running record may still be making progress. Once its
/// owner stops updating it, readers can tell the truth without resuming it.
fn interrupted(
    status: &str,
    owner: &str,
    local_owner: &str,
    updated_at_ms: u64,
    now: u64,
) -> bool {
    matches!(status, "queued" | "running")
        && owner != local_owner
        && now.saturating_sub(updated_at_ms) > INTERRUPTED_AFTER_MS
}

async fn connect_manager(url: &str) -> Result<redis::aio::ConnectionManager, String> {
    let client = redis::Client::open(url.to_string()).map_err(|e| format!("open: {e}"))?;
    client
        .get_connection_manager()
        .await
        .map_err(|e| format!("connect: {e}"))
}

async fn run_publisher(
    url: String,
    ttl: u64,
    mut rx: mpsc::UnboundedReceiver<BatchStatus>,
) {
    loop {
        match connect_manager(&url).await {
            Ok(mgr) => {
                // None = every store dropped its sender (process teardown).
                if drive_publisher(mgr, ttl, &mut rx).await.is_none() {
                    return;
                }
            }
            Err(e) => tracing::warn!(error = %e, "batch publisher connect failed, retrying"),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn drive_publisher(
    mut mgr: redis::aio::ConnectionManager,
    ttl: u64,
    rx: &mut mpsc::UnboundedReceiver<BatchStatus>,
) -> Option<()> {
    loop {
        let first = rx.recv().await?;
        let mut latest = HashMap::new();
        latest.insert(first.id.clone(), first);
        // Only the newest state per id matters; drain bursts into one pipe.
        while let Ok(status) = rx.try_recv() {
            latest.insert(status.id.clone(), status);
        }
        let mut pipe = redis::pipe();
        for status in latest.into_values() {
            let key = batch_key(&status.id);
            let Ok(body) = serde_json::to_string(&status) else {
                continue;
            };
            pipe.set_ex(key, body, ttl).ignore();
        }
        if let Err(e) = pipe.query_async::<()>(&mut mgr).await {
            tracing::warn!(error = %e, "batch persist failed, reconnecting (snapshot dropped)");
            return Some(());
        }
    }
}

/// Validate + freeze the submit body into per-item raw bodies.
/// Pure (no IO): unit-tested without backends.
fn validate(items: &[Value]) -> Result<Vec<Bytes>, String> {
    if items.is_empty() {
        return Err("requests must be non-empty".to_string());
    }
    if items.len() > MAX_BATCH_ITEMS {
        return Err(format!("too many requests (max {MAX_BATCH_ITEMS})"));
    }
    items
        .iter()
        .enumerate()
        .map(|(i, v)| {
            if !v.is_object() {
                return Err(format!("request {i} is not a JSON object"));
            }
            if v.get("stream").and_then(|s| s.as_bool()).unwrap_or(false) {
                return Err(format!("request {i} streams: batches are non-stream only"));
            }
            serde_json::to_vec(v)
                .map(Bytes::from)
                .map_err(|e| format!("request {i} unserializable: {e}"))
        })
        .collect()
}

/// `POST /v1/batches` — validate, register, spawn the worker, return the id.
/// Worker runs detached: the response means "accepted", not "done".
/// The OpenAI form (`{"input_file_id", "endpoint", "completion_window"}`)
/// answers with an OpenAI batch object.
pub async fn submit(State(st): State<AppState>, body: Bytes) -> Response {
    let mut m = match serde_json::from_slice(&body) {
        Ok(Value::Object(m)) => m,
        _ => return (StatusCode::BAD_REQUEST, "body must be {\"requests\": [...]} or {\"input_file_id\": ...}").into_response(),
    };
    if let Some(file_id) = m.get("input_file_id").and_then(Value::as_str) {
        return match from_file(file_id, m.get("endpoint").and_then(Value::as_str)) {
            Ok((items, openai)) => match start(&st, &items, Some(openai)) {
                Ok(job) => (StatusCode::OK, Json(openai_view(&st.batches.snapshot(&job)).unwrap())).into_response(),
                Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
            },
            Err((code, e)) => (code, e).into_response(),
        };
    }
    let Some(Value::Array(items)) = m.remove("requests") else {
        return (StatusCode::BAD_REQUEST, "body.requests must be an array").into_response();
    };
    match start(&st, &items, None) {
        Ok(job) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({"id": job.id, "status": "running", "total": job.total})),
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

/// Validate, register and spawn the worker; the job runs detached.
fn start(st: &AppState, items: &[Value], openai: Option<FileBatch>) -> Result<Arc<BatchJob>, String> {
    let raw_items = validate(items)?;
    let (id, job) = st.batches.alloc(raw_items.len(), openai);
    *job.status.write().unwrap() = JobStatus::Running;
    st.batches.persist(&job);
    st.batches.save_items(&id, &raw_items);
    tokio::spawn(run_job(st.clone(), job.clone(), raw_items.into_iter().enumerate().collect()));
    Ok(job)
}

/// The request bodies of an uploaded JSONL input, one
/// `{"custom_id", "method": "POST", "url", "body"}` per line.
fn from_file(file_id: &str, endpoint: Option<&str>) -> Result<(Vec<Value>, FileBatch), (StatusCode, String)> {
    let bad = |e: String| (StatusCode::BAD_REQUEST, e);
    if endpoint.is_some_and(|e| e != CHAT) {
        return Err(bad(format!("only endpoint {CHAT} is supported")));
    }
    let jsonl = crate::files::get(file_id).ok_or((StatusCode::NOT_FOUND, format!("unknown file {file_id}")))?;
    let (custom_ids, bodies) = parse_input(&jsonl).map_err(bad)?;
    let created_at = now_ms() / 1000;
    Ok((bodies, FileBatch { input_file_id: file_id.to_string(), created_at, custom_ids }))
}

const CHAT: &str = "/v1/chat/completions";

fn parse_input(jsonl: &[u8]) -> Result<(Vec<String>, Vec<Value>), String> {
    let mut ids = Vec::new();
    let mut bodies = Vec::new();
    for (n, line) in jsonl.split(|&b| b == b'\n').enumerate() {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let v: Value = serde_json::from_slice(line).map_err(|e| format!("line {}: {e}", n + 1))?;
        if v["url"] != CHAT {
            return Err(format!("line {}: only url {CHAT} is supported", n + 1));
        }
        let id = v["custom_id"].as_str().ok_or(format!("line {}: custom_id is required", n + 1))?;
        if ids.iter().any(|seen| seen == id) {
            return Err(format!("line {}: duplicate custom_id {id}", n + 1));
        }
        ids.push(id.to_string());
        bodies.push(v["body"].clone());
    }
    Ok((ids, bodies))
}

/// The OpenAI batch object for a file-submitted job; None for the plain form.
fn openai_view(s: &BatchStatus) -> Option<Value> {
    let f = s.openai.as_ref()?;
    let done = matches!(s.status.as_str(), "completed" | "cancelled" | "interrupted");
    let ok = s.results.iter().filter(|r| r["status"].as_u64().is_some_and(|c| (200..300).contains(&c))).count();
    Some(serde_json::json!({
        "id": s.id,
        "object": "batch",
        "endpoint": CHAT,
        "input_file_id": f.input_file_id,
        "completion_window": "24h",
        "status": match s.status.as_str() { "running" | "queued" => "in_progress", "interrupted" => "failed", other => other },
        "output_file_id": done.then(|| format!("{}{OUTPUT_SUFFIX}", s.id)),
        "error_file_id": null,
        "created_at": f.created_at,
        "request_counts": {"total": s.total, "completed": ok, "failed": s.completed - ok},
    }))
}

/// A batch's output file id is its batch id plus this suffix.
pub const OUTPUT_SUFFIX: &str = "-output";

/// The OpenAI output file of a file-submitted batch: one line per finished
/// request, in input order.
pub async fn output_jsonl(st: &AppState, id: &str) -> Option<String> {
    let s = lookup(st, id).await?;
    let f = s.openai.as_ref()?;
    let lines = s.results.iter().zip(&f.custom_ids).enumerate().filter(|(_, (r, _))| !r.is_null()).map(|(i, (r, custom_id))| {
        serde_json::json!({
            "id": format!("{id}-{i}"),
            "custom_id": custom_id,
            "response": {"status_code": r["status"], "request_id": format!("{id}-{i}"), "body": r["response"]},
            "error": null,
        })
        .to_string()
            + "\n"
    });
    Some(lines.collect())
}

/// Parallel worker: up to `BATCH_WIDTH` items in flight, results
/// buffered into the job in submit order. Cooperative cancel is checked
/// before each dispatch; in-flight items finish (their slots stay valid —
/// results are indexed, never appended). Sequential would head-of-line
/// block a 32-item job behind one slow backend; width 4 absorbs that
/// without thundering the fleet.
const BATCH_WIDTH: usize = 4;

/// Worker: same `serve_one` as live traffic, results buffered in submit order.
async fn run_job(st: AppState, job: Arc<BatchJob>, items: Vec<(usize, Bytes)>) {
    let beat = st.batches.heartbeat(job.clone(), Duration::from_millis(INTERRUPTED_AFTER_MS / 3));
    let sem = Arc::new(tokio::sync::Semaphore::new(BATCH_WIDTH));
    let mut handles = Vec::with_capacity(items.len());
    for (i, raw) in items {
        // Dispatch gate: cancel-checked, then a width slot. Poll (don't
        // block-await) so cancel lands within ~10ms even when saturated.
        let _permit = loop {
            if job.cancelled.load(Ordering::SeqCst) {
                break None;
            }
            match sem.clone().try_acquire_owned() {
                Ok(p) => break Some(p),
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        let Some(permit) = _permit else { break };
        let (st, job) = (st.clone(), job.clone());
        handles.push(tokio::spawn(async move {
            let _permit = permit; // held until task end (width enforcement)
            // Same parse as live chat, so content parts route the same way.
            let (prompt_head, model) = crate::normalize::prompt_for("/v1/chat/completions", &raw)
                .map(|(_, text, model)| (text, model))
                .unwrap_or_else(|| ("unparsed".to_string(), None));
            let resp =
                serve_one(
                    &st,
                    "/v1/chat/completions".to_string(),
                    raw,
                    false,
                    prompt_head,
                    model,
                    // Batch items share one fairness flow: a big batch
                    // round-robins with interactive flows, never starves them.
                    crate::flow::FlowKey { priority: 0, flow: "batch".into(), deadline: None },
                    None,
                    Default::default(),
                )
                .await;
            let status = resp.status().as_u16();
            let body = axum::body::to_bytes(resp.into_body(), MAX_ITEM_BYTES).await;
            let response = body
                .ok()
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or(Value::Null);
            {
                let mut results = job.results.lock().unwrap();
                results[i] = Some(ItemResult { status, response });
                // Keep the count and its result atomic to status readers.
                job.done.fetch_add(1, Ordering::SeqCst);
            }
            st.batches.persist(&job);
        }));
    }
    for h in handles {
        let _ = h.await;
    }
    beat.abort();
    let _ = beat.await; // no heartbeat snapshot may land after the final one
    let final_status = if job.cancelled.load(Ordering::SeqCst) {
        JobStatus::Cancelled
    } else {
        JobStatus::Completed
    };
    *job.status.write().unwrap() = final_status;
    st.batches.persist(&job);
    st.batches.forget_after(job.id.clone(), Duration::from_secs(batch_ttl_secs()));
    st.metrics
        .batch_total
        .with_label_values(&[match final_status {
            JobStatus::Cancelled => "cancelled",
            _ => "completed",
        }])
        .inc();
}

/// `GET /v1/batches/:id` — status + counts + results so far (`null`
/// per pending item). Missing local ids fall back to Redis; unknown id → 404.
pub async fn status(State(st): State<AppState>, Path(id): Path<String>) -> Response {
    match lookup(&st, &id).await {
        Some(s) => match openai_view(&s) {
            Some(v) => (StatusCode::OK, Json(v)).into_response(),
            None => (StatusCode::OK, Json(s)).into_response(),
        },
        None => (StatusCode::NOT_FOUND, "unknown batch id").into_response(),
    }
}

/// A job's status from this process, else from Redis (resuming it here if
/// its owner died).
async fn lookup(st: &AppState, id: &str) -> Option<BatchStatus> {
    if let Some(job) = st.batches.get(id) {
        return Some(st.batches.snapshot(&job));
    }
    match st.batches.read_remote_status(id).await {
        Ok(Some(mut persisted)) => {
            if let Some(job) = try_resume(st, &persisted).await {
                return Some(st.batches.snapshot(&job));
            }
            if is_stale(st, &persisted) {
                persisted.status = "interrupted".to_string();
            }
            persisted.source = Some("redis".to_string());
            Some(persisted)
        }
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(error = %e, batch_id = %id, "batch Redis read failed");
            None
        }
    }
}

fn is_stale(st: &AppState, persisted: &BatchStatus) -> bool {
    interrupted(
        &persisted.status,
        &persisted.owner,
        &st.batches.replica,
        persisted.updated_at_ms,
        now_ms(),
    )
}

/// Resume `persisted` here if its owner died; None if it is live, done,
/// claimed by another replica, or not resumable.
async fn try_resume(st: &AppState, persisted: &BatchStatus) -> Option<Arc<BatchJob>> {
    if !is_stale(st, persisted) || st.batches.get(&persisted.id).is_some() {
        return None;
    }
    match st.batches.resume(st, persisted).await {
        Ok(job) => job,
        Err(e) => {
            tracing::warn!(error = %e, batch_id = %persisted.id, "batch resume failed");
            None
        }
    }
}

/// Background: every 30 s, resume stale jobs found in Redis. No-op without
/// `REDIS_URL`.
pub async fn resume_sweeper(st: AppState) {
    let Some(url) = st.batches.persistence.as_ref().map(|p| p.url.clone()) else { return };
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let sweep = async {
            let mut mgr = connect_manager(&url).await?;
            let mut cursor = 0u64;
            loop {
                let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                    .arg(cursor).arg("MATCH").arg(format!("{REDIS_KEY_PREFIX}*")).arg("COUNT").arg(500)
                    .query_async(&mut mgr).await.map_err(|e| format!("scan: {e}"))?;
                for key in keys {
                    let id = &key[REDIS_KEY_PREFIX.len()..];
                    if let Ok(Some(persisted)) = st.batches.read_remote_status(id).await {
                        try_resume(&st, &persisted).await;
                    }
                }
                if next == 0 {
                    return Ok::<(), String>(());
                }
                cursor = next;
            }
        };
        if let Err(e) = sweep.await {
            tracing::warn!(error = %e, "batch resume sweep failed");
        }
    }
}

/// `POST /v1/batches/:id/cancel` — cooperative, idempotent. In-flight
/// items finish; undispatched items never start. A remote record cannot be
/// cancelled safely because its worker is not in this process.
pub async fn cancel(State(st): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(job) = st.batches.get(&id) else {
        return match st.batches.read_remote(&id).await {
            Ok(Some(_)) => (
                StatusCode::CONFLICT,
                "batch is owned by another router process",
            )
                .into_response(),
            Ok(None) => (StatusCode::NOT_FOUND, "unknown batch id").into_response(),
            Err(e) => {
                tracing::warn!(error = %e, batch_id = %id, "batch Redis read failed");
                (StatusCode::NOT_FOUND, "unknown batch id").into_response()
            }
        };
    };
    job.cancelled.store(true, Ordering::SeqCst);
    st.batches.persist(&job);
    let status = job.status.read().unwrap().as_str();
    (StatusCode::OK, Json(serde_json::json!({"id": id, "status": status}))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obj(s: &str) -> Value {
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn status_json_round_trip() {
        let store = BatchStore::default();
        let (_, job) = store.alloc(2, None);
        *job.status.write().unwrap() = JobStatus::Running;
        job.results.lock().unwrap()[0] = Some(ItemResult {
            status: 200,
            response: obj(r#"{"ok":true}"#),
        });
        job.done.store(1, Ordering::SeqCst);
        job.updated_at_ms.store(12_345, Ordering::SeqCst);

        let snapshot = store.snapshot(&job);
        let body = serde_json::to_string(&snapshot).unwrap();
        let decoded: BatchStatus = serde_json::from_str(&body).unwrap();
        assert_eq!(decoded, snapshot);
        assert_eq!(decoded.completed, 1);
        assert_eq!(decoded.results[1], Value::Null);
        let value: Value = serde_json::from_str(&body).unwrap();
        assert!(value.get("source").is_none());
    }

    #[test]
    fn interrupted_requires_stale_remote_running_record() {
        assert!(!interrupted("running", "other", "me", 1_000, 61_000));
        assert!(interrupted("running", "other", "me", 1_000, 61_001));
        assert!(interrupted("queued", "other", "me", 1_000, 61_001));
        assert!(!interrupted("running", "me", "me", 1_000, 61_001));
        assert!(!interrupted("completed", "other", "me", 1_000, 61_001));
        assert!(!interrupted("cancelled", "other", "me", 1_000, 61_001));
        assert!(!interrupted("running", "other", "me", 62_000, 61_001));
    }

    #[tokio::test]
    async fn heartbeat_refreshes_a_job_with_no_progress() {
        let store = BatchStore::default();
        let (_, job) = store.alloc(1, None);
        job.updated_at_ms.store(0, Ordering::SeqCst);
        let beat = store.heartbeat(job.clone(), Duration::from_millis(10));
        tokio::time::sleep(Duration::from_millis(50)).await;
        beat.abort();
        assert!(job.updated_at_ms.load(Ordering::SeqCst) > 0);
    }

    #[tokio::test]
    async fn finished_job_leaves_memory_after_its_ttl() {
        let store = BatchStore::default();
        let (id, _) = store.alloc(1, None);
        store.forget_after(id.clone(), Duration::from_millis(10));
        assert!(store.get(&id).is_some());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(store.get(&id).is_none());
    }

    #[test]
    fn batch_ids_are_unguessable() {
        let store = BatchStore::default();
        let (a, _) = store.alloc(1, None);
        let (b, _) = store.alloc(1, None);
        assert_ne!(a, b);
        assert_eq!(a.len(), "batch-".len() + 32);
    }

    #[test]
    fn prefill_keeps_finished_items_and_marks_the_rest_pending() {
        let results = vec![
            serde_json::json!({"status": 200, "response": {"id": "a"}}),
            Value::Null,
        ];
        let slots = prefill(&results);
        assert_eq!(slots[0].as_ref().map(|r| (r.status, r.response["id"].clone())), Some((200, "a".into())));
        assert!(slots[1].is_none());
    }

    #[test]
    fn openai_input_lines_give_ids_and_bodies() {
        let jsonl = b"{\"custom_id\":\"a\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{\"model\":\"m\"}}\n\n{\"custom_id\":\"b\",\"url\":\"/v1/chat/completions\",\"body\":{}}\n";
        let (ids, bodies) = parse_input(jsonl).unwrap();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(bodies[0], serde_json::json!({"model": "m"}));

        let other_url = br#"{"custom_id":"a","url":"/v1/embeddings","body":{}}"#;
        assert!(parse_input(other_url).unwrap_err().contains("only url"));
        let twice = b"{\"custom_id\":\"a\",\"url\":\"/v1/chat/completions\",\"body\":{}}\n{\"custom_id\":\"a\",\"url\":\"/v1/chat/completions\",\"body\":{}}";
        assert!(parse_input(twice).unwrap_err().contains("duplicate"));
        assert!(parse_input(b"{\"url\":\"/v1/chat/completions\"}").unwrap_err().contains("custom_id"));
    }

    #[test]
    fn a_file_batch_reads_as_an_openai_batch_object() {
        let mut s: BatchStatus = serde_json::from_value(serde_json::json!({
            "id": "batch-1", "status": "running", "completed": 2, "total": 3,
            "results": [{"status": 200, "response": {}}, {"status": 500, "response": {}}, null],
            "owner": "x", "updated_at_ms": 0,
        }))
        .unwrap();
        assert!(openai_view(&s).is_none(), "the plain form keeps its own shape");
        s.openai = Some(FileBatch { input_file_id: "file-1".into(), created_at: 7, custom_ids: vec![] });
        let v = openai_view(&s).unwrap();
        assert_eq!(v["status"], "in_progress");
        assert_eq!(v["output_file_id"], Value::Null);
        assert_eq!(v["request_counts"], serde_json::json!({"total": 3, "completed": 1, "failed": 1}));
        s.status = "completed".into();
        assert_eq!(openai_view(&s).unwrap()["output_file_id"], "batch-1-output");
    }

    #[test]
    fn empty_batch_rejected() {
        assert!(validate(&[]).is_err());
    }

    #[test]
    fn oversize_batch_rejected() {
        let items = vec![obj(r#"{"model":"m","messages":[]}"#); MAX_BATCH_ITEMS + 1];
        let err = validate(&items).unwrap_err();
        assert!(err.contains("too many"), "{err}");
    }

    #[test]
    fn stream_item_rejected() {
        let items = vec![obj(r#"{"model":"m","messages":[],"stream":true}"#)];
        let err = validate(&items).unwrap_err();
        assert!(err.contains("non-stream"), "{err}");
    }

    #[test]
    fn non_object_item_rejected() {
        assert!(validate(&[Value::Null]).is_err());
    }

    #[test]
    fn valid_items_freeze_to_bytes() {
        let items = vec![
            obj(r#"{"model":"m","messages":[{"role":"user","content":"hi"}]}"#),
            obj(r#"{"model":"m","messages":[]}"#),
        ];
        let raw = validate(&items).unwrap();
        assert_eq!(raw.len(), 2);
        let back: Value = serde_json::from_slice(&raw[0]).unwrap();
        assert_eq!(back["messages"][0]["content"], "hi");
    }
}
