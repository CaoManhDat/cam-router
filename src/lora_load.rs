//! Dynamic LoRA load (`LORA_ADAPTERS="sql=/models/sql,chat=org/chat-lora"`):
//! a request for a listed adapter that the picked engine does not list in
//! `/v1/models` loads it there first through vLLM's `/v1/load_lora_adapter`
//! (engine started with `VLLM_ALLOW_RUNTIME_LORA_UPDATING=True`). Unloading
//! stays with the engine's own LRU (`--max-cpu-loras`).

use crate::state::BackendState;
use std::collections::HashMap;
use std::sync::LazyLock;

static ADAPTERS: LazyLock<HashMap<String, String>> =
    LazyLock::new(|| parse(&std::env::var("LORA_ADAPTERS").unwrap_or_default()));

// shortcut: one load at a time across all engines (loads are rare and a
// second request must not race the first); per-engine locks if fleets load often.
static LOADING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A configured adapter: any engine can serve it after a load.
pub fn is_loadable(model: &str) -> bool {
    ADAPTERS.contains_key(model)
}

fn parse(spec: &str) -> HashMap<String, String> {
    spec.split(',')
        .filter_map(|pair| pair.split_once('='))
        .map(|(name, path)| (name.trim().to_string(), path.trim().to_string()))
        .filter(|(name, path)| !name.is_empty() && !path.is_empty())
        .collect()
}

/// Loads `model` on `backend` when it is a configured adapter the engine
/// does not list. An engine with no model list yet is left alone (unknown).
/// A failed load only logs: the request goes on and the engine's own 404
/// reaches the client.
pub async fn ensure(client: &reqwest::Client, backend: &BackendState, model: &str) {
    ensure_with(&ADAPTERS, client, backend, model).await
}

async fn ensure_with(adapters: &HashMap<String, String>, client: &reqwest::Client, backend: &BackendState, model: &str) {
    let Some(path) = adapters.get(model) else { return };
    let missing = || {
        let models = backend.models.read().unwrap();
        !models.is_empty() && !models.iter().any(|m| m == model)
    };
    if !missing() {
        return;
    }
    let _one_at_a_time = LOADING.lock().await;
    if !missing() {
        return;
    }
    let url = format!("{}/v1/load_lora_adapter", backend.url.trim_end_matches('/'));
    let body = serde_json::json!({"lora_name": model, "lora_path": path});
    match client.post(&url).headers(crate::proxy::with_upstream_auth(Default::default())).json(&body).send().await {
        Ok(r) if r.status().is_success() => {
            tracing::info!(backend = %backend.id, adapter = model, "LoRA adapter loaded");
            backend.models.write().unwrap().push(model.to_string());
            backend.adapters.write().unwrap().push(model.to_string());
        }
        Ok(r) => tracing::warn!(backend = %backend.id, adapter = model, status = %r.status(), "LoRA load refused"),
        Err(e) => tracing::warn!(backend = %backend.id, adapter = model, error = %e, "LoRA load failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[test]
    fn parses_name_path_pairs_and_skips_junk() {
        let a = parse(" sql = /m/sql ,chat=org/chat,bad,=x,y=");
        assert_eq!(a.len(), 2);
        assert_eq!(a["sql"], "/m/sql");
        assert_eq!(a["chat"], "org/chat");
    }

    #[tokio::test]
    async fn loads_a_missing_adapter_once_and_leaves_others_alone() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let app = axum::Router::new().route(
            "/v1/load_lora_adapter",
            axum::routing::post(move |axum::Json(b): axum::Json<serde_json::Value>| async move {
                assert_eq!(b, serde_json::json!({"lora_name": "sql", "lora_path": "/m/sql"}));
                seen.fetch_add(1, Ordering::SeqCst);
                "ok"
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let r = crate::state::registry::Registry::from_static(vec![("a".into(), url, "local".into(), "coupled".into())]);
        let b = r.get_by_id("a").unwrap();
        let adapters = parse("sql=/m/sql");
        let client = reqwest::Client::new();

        ensure_with(&adapters, &client, &b, "sql").await;
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no model list yet: unknown, left alone");

        *b.models.write().unwrap() = vec!["base".into()];
        ensure_with(&adapters, &client, &b, "base").await;
        ensure_with(&adapters, &client, &b, "other-adapter").await;
        assert_eq!(calls.load(Ordering::SeqCst), 0, "base model and unconfigured adapters load nothing");

        ensure_with(&adapters, &client, &b, "sql").await;
        ensure_with(&adapters, &client, &b, "sql").await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(b.adapters.read().unwrap().contains(&"sql".to_string()));
    }
}
