//! Per-flow token usage from the engine's own `usage` blocks (one JSON reply
//! or SSE events), counted once when the body ends or the client leaves, so
//! an edge gateway or billing job can enforce limits without parsing bodies.

use axum::{body::Body, response::Response};
use futures::StreamExt;
use serde_json::Value;

#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub struct Usage {
    pub prompt: u64,
    pub completion: u64,
    pub cached: u64,
}

impl Usage {
    /// A buffered (non-stream) reply: one JSON document.
    pub fn of_reply(body: &[u8]) -> Self {
        let mut u = Self::default();
        u.observe_line(body);
        u
    }

    /// Adds to `cam_router_tokens_total{flow,type}`.
    pub fn record(self, tokens_total: &prometheus::IntCounterVec, flow: &str) {
        for (kind, n) in [("prompt", self.prompt), ("completion", self.completion), ("cached", self.cached)] {
            tokens_total.with_label_values(&[flow, kind]).inc_by(n);
        }
    }
    /// Fold in one JSON line (an SSE `data:` line or a whole reply). Every
    /// engine shape reports cumulative counts (OpenAI's final chunk, vLLM's
    /// continuous stats, Anthropic's message_start then message_delta), so
    /// fields take the max, never the sum.
    fn observe_line(&mut self, line: &[u8]) {
        let line = line.strip_prefix(b"data:").unwrap_or(line);
        if !line.windows(7).any(|w| w == b"\"usage\"") {
            return;
        }
        let Ok(v) = serde_json::from_slice::<Value>(line.trim_ascii()) else { return };
        let Some(u) = v.get("usage").or_else(|| v.pointer("/message/usage")).filter(|u| u.is_object()) else {
            return;
        };
        let field = |a: &str, b: &str| u.pointer(a).or_else(|| u.pointer(b)).and_then(Value::as_u64).unwrap_or(0);
        self.prompt = self.prompt.max(field("/prompt_tokens", "/input_tokens"));
        self.completion = self.completion.max(field("/completion_tokens", "/output_tokens"));
        self.cached = self.cached.max(field("/prompt_tokens_details/cached_tokens", "/cache_read_input_tokens"));
    }
}

/// Line-buffered so a usage event split across chunks still parses.
struct Meter<F: FnOnce(Usage)> {
    usage: Usage,
    carry: Vec<u8>,
    record: Option<F>,
}

impl<F: FnOnce(Usage)> Meter<F> {
    fn feed(&mut self, chunk: &[u8]) {
        self.carry.extend_from_slice(chunk);
        let Some(end) = self.carry.iter().rposition(|b| *b == b'\n') else { return };
        let rest = self.carry.split_off(end + 1);
        for line in self.carry.split(|b| *b == b'\n') {
            self.usage.observe_line(line);
        }
        self.carry = rest;
    }
}

impl<F: FnOnce(Usage)> Drop for Meter<F> {
    fn drop(&mut self) {
        // A non-stream reply has no trailing newline: it is all carry.
        let carry = std::mem::take(&mut self.carry);
        self.usage.observe_line(&carry);
        if let Some(record) = self.record.take() {
            if self.usage != Usage::default() {
                record(self.usage);
            }
        }
    }
}

/// Wrap the response body; `record` runs once with what the engine reported.
pub fn meter(resp: Response, record: impl FnOnce(Usage) + Send + 'static) -> Response {
    let mut meter = Meter { usage: Usage::default(), carry: Vec::new(), record: Some(record) };
    resp.map(|body| {
        Body::from_stream(body.into_data_stream().map(move |chunk| {
            if let Ok(c) = &chunk {
                meter.feed(c);
            }
            chunk
        }))
    })
}

/// Ask an OpenAI-shaped stream for its final usage chunk when the client set
/// no `stream_options`; None keeps the body as sent.
pub fn with_stream_usage(raw: &[u8]) -> Option<bytes::Bytes> {
    let mut body: Value = serde_json::from_slice(raw).ok()?;
    let obj = body.as_object_mut()?;
    if obj.get("stream") != Some(&Value::Bool(true)) || obj.contains_key("stream_options") {
        return None;
    }
    obj.insert("stream_options".into(), serde_json::json!({"include_usage": true}));
    serde_json::to_vec(&body).ok().map(bytes::Bytes::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    async fn metered(chunks: Vec<&'static str>) -> Option<Usage> {
        let seen = Arc::new(Mutex::new(None));
        let sink = seen.clone();
        let body = Body::from_stream(futures::stream::iter(chunks.into_iter().map(Ok::<_, std::io::Error>)));
        let resp = meter(Response::new(body), move |u| *sink.lock().unwrap() = Some(u));
        axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let u = *seen.lock().unwrap();
        u
    }

    #[tokio::test]
    async fn openai_json_reply() {
        let u = metered(vec![r#"{"choices":[],"usage":{"prompt_tokens":120,"completion_tokens":8,"prompt_tokens_details":{"cached_tokens":96}}}"#]).await;
        assert_eq!(u, Some(Usage { prompt: 120, completion: 8, cached: 96 }));
    }

    #[tokio::test]
    async fn sse_usage_split_across_chunks() {
        let u = metered(vec![
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}],\"usage\":null}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tok",
            "ens\":50,\"completion_tokens\":3}}\n\ndata: [DONE]\n\n",
        ])
        .await;
        assert_eq!(u, Some(Usage { prompt: 50, completion: 3, cached: 0 }));
    }

    #[tokio::test]
    async fn anthropic_stream_takes_cumulative_max() {
        let u = metered(vec![
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":40,\"output_tokens\":1,\"cache_read_input_tokens\":32}}}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":15}}\n\n",
        ])
        .await;
        assert_eq!(u, Some(Usage { prompt: 40, completion: 15, cached: 32 }));
    }

    #[tokio::test]
    async fn no_usage_records_nothing() {
        assert_eq!(metered(vec!["data: {\"choices\":[]}\n\n"]).await, None);
    }

    #[test]
    fn stream_usage_only_when_client_left_it_unset() {
        let set: Value = serde_json::from_slice(&with_stream_usage(br#"{"stream":true}"#).unwrap()).unwrap();
        assert_eq!(set["stream_options"]["include_usage"], true);
        assert!(with_stream_usage(br#"{"stream":true,"stream_options":{}}"#).is_none());
        assert!(with_stream_usage(br#"{"stream":false}"#).is_none());
    }
}
