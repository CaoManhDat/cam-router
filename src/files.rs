//! OpenAI Files, only as far as the Batch API needs: upload a JSONL batch
//! input (`POST /v1/files`, multipart `file` + `purpose=batch`) and download
//! it or a batch's output (`GET /v1/files/{id}/content`, where a batch's
//! output file id is `{batch_id}-output`).
//!
//! shortcut: uploads live in this router's memory for the batch TTL, so a
//! batch must be created on the replica that took the upload (outputs are
//! read from Redis like batch status); mirror uploads to Redis if fleets
//! run file batches behind a load balancer.

use crate::server::AppState;
use axum::{
    body::Bytes,
    extract::{Multipart, Path, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use dashmap::DashMap;
use std::sync::LazyLock;

static UPLOADS: LazyLock<DashMap<String, Bytes>> = LazyLock::new(DashMap::new);

pub fn get(id: &str) -> Option<Bytes> {
    UPLOADS.get(id).map(|b| b.clone())
}

pub async fn upload(mut form: Multipart) -> Response {
    let (mut file, mut filename, mut purpose) = (None, String::from("input.jsonl"), String::new());
    loop {
        let field = match form.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
        };
        match field.name() {
            Some("file") => {
                if let Some(name) = field.file_name() {
                    filename = name.to_string();
                }
                match field.bytes().await {
                    Ok(bytes) => file = Some(bytes),
                    Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
                }
            }
            Some("purpose") => purpose = field.text().await.unwrap_or_default(),
            _ => {}
        }
    }
    let Some(bytes) = file else {
        return (StatusCode::BAD_REQUEST, "multipart field `file` is required").into_response();
    };
    if purpose != "batch" {
        return (StatusCode::BAD_REQUEST, "only purpose=batch is supported").into_response();
    }
    let id = format!("file-{:032x}", rand::random::<u128>());
    let size = bytes.len();
    UPLOADS.insert(id.clone(), bytes);
    let forget = id.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(crate::batch::batch_ttl_secs())).await;
        UPLOADS.remove(&forget);
    });
    let created_at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    Json(serde_json::json!({
        "id": id, "object": "file", "bytes": size, "created_at": created_at,
        "filename": filename, "purpose": "batch", "status": "processed",
    }))
    .into_response()
}

pub async fn content(State(st): State<AppState>, Path(id): Path<String>) -> Response {
    let body = match id.strip_suffix(crate::batch::OUTPUT_SUFFIX) {
        Some(batch) => crate::batch::output_jsonl(&st, batch).await.map(Bytes::from),
        None => get(&id),
    };
    match body {
        Some(b) => ([(header::CONTENT_TYPE, "application/jsonl")], b).into_response(),
        None => (StatusCode::NOT_FOUND, "unknown file id").into_response(),
    }
}
