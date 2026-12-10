//! Reverse proxy: forward the raw body untouched, stream SSE without buffering.
//!
//! Two paths, chosen by the `stream` flag parsed upstream in `server.rs`:
//! - Non-stream: buffer full JSON, return with backend header. Simple.
//! - Stream (`text/event-stream`): relay `bytes_stream` chunk-by-chunk via
//!   `Body::from_stream`. Never collect: TTFT is recorded at first chunk,
//!   and the client sees tokens as the mock/vLLM emits them.
//!
//! Identity: adds `x-cam-router-backend` so the bench can attribute each
//! response to a backend without parsing bodies.

use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use futures::TryStreamExt;

tokio::task_local! {
    /// Client headers to pass upstream for the current request.
    pub static FORWARD_HEADERS: HeaderMap;
}

/// Client headers the engine needs: auth (vLLM `--api-key`), W3C trace
/// context, request id, and session ids so a child cam-router (multi-cluster
/// hub) keeps the session sticky inside its cluster. The rest stays here.
const FORWARDED: [&str; 4] = ["authorization", "traceparent", "tracestate", "x-request-id"];

/// Forwarded client headers; `UPSTREAM_API_KEY` (read once) replaces the
/// client's auth, so client keys never reach engines and batch items,
/// which have no client headers, still authenticate.
pub(crate) fn upstream_headers() -> HeaderMap {
    with_upstream_auth(FORWARD_HEADERS.try_with(HeaderMap::clone).unwrap_or_default())
}

pub fn with_upstream_auth(mut headers: HeaderMap) -> HeaderMap {
    static KEY: std::sync::OnceLock<Option<HeaderValue>> = std::sync::OnceLock::new();
    let key = KEY.get_or_init(|| {
        let key = std::env::var("UPSTREAM_API_KEY").ok().filter(|k| !k.is_empty())?;
        HeaderValue::from_str(&format!("Bearer {key}")).ok()
    });
    if let Some(key) = key {
        headers.insert(axum::http::header::AUTHORIZATION, key.clone());
    }
    headers
}

pub fn forwarded(client: &HeaderMap) -> HeaderMap {
    let mut headers: HeaderMap = FORWARDED
        .iter()
        .chain(&crate::session::SESSION_HEADERS)
        .filter_map(|&name| Some((axum::http::HeaderName::from_static(name), client.get(name)?.clone())))
        .collect();
    // Start a W3C trace when the client sent none or an invalid one (whose
    // tracestate the spec says to drop too), so the engine's spans (vLLM
    // `--otlp-traces-endpoint`) and the router's log share one id.
    let valid = headers.get("traceparent").and_then(|v| v.to_str().ok()).is_some_and(valid_traceparent);
    if !valid {
        headers.remove("tracestate");
        let id = format!("00-{:032x}-{:016x}-01", rand::random::<u128>(), rand::random::<u64>());
        headers.insert("traceparent", HeaderValue::from_str(&id).expect("hex is a valid header"));
    }
    headers
}

/// W3C `traceparent`: `vv-<32 hex>-<16 hex>-ff`, lowercase, version not
/// `ff`, ids not all zero.
fn valid_traceparent(v: &str) -> bool {
    let hex = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    let parts: Vec<&str> = v.split('-').collect();
    match parts[..] {
        [version, trace, span, flags] => {
            hex(version, 2) && version != "ff" && hex(trace, 32) && hex(span, 16) && hex(flags, 2)
                && trace.bytes().any(|b| b != b'0') && span.bytes().any(|b| b != b'0')
        }
        // A future version may append fields; version 00 may not.
        [version, trace, span, flags, ..] => version != "00" && valid_traceparent(&[version, trace, span, flags].join("-")),
        _ => false,
    }
}

/// The trace id of a `traceparent` (`00-<trace id>-<span id>-<flags>`).
pub fn trace_id(headers: &HeaderMap) -> Option<&str> {
    headers.get("traceparent")?.to_str().ok()?.split('-').nth(1)
}

/// Outcome of one proxied upstream call.
pub struct ProxyResult {
    /// Upstream HTTP status, passed through (200 / 4xx / 5xx).
    pub status: StatusCode,
    /// Subset of upstream headers we propagate (mock cache hit, content-type).
    /// Everything else is dropped: the router is not a transparent proxy,
    /// only these two headers are part of the bench contract.
    pub headers: HeaderMap,
    /// Body: buffered JSON or live SSE stream.
    pub body: Body,
    /// Seconds to first upstream byte (Some only for stream path).
    pub ttft: Option<f64>,
}

/// POST `backend_url + path` with `raw_body`, relaying the response.
/// `path` keeps the original route (`/v1/chat/completions`), so mocks and
/// real vLLM see the same request they would get directly.
pub async fn forward(
    client: &reqwest::Client,
    backend_url: &str,
    path: &str,
    raw_body: bytes::Bytes,
    is_stream: bool,
    dp_rank: Option<u32>,
) -> Result<ProxyResult, String> {
    let t0 = std::time::Instant::now();
    let url = format!("{}{}", backend_url.trim_end_matches('/'), path);
    let mut headers = upstream_headers();
    if let Some(rank) = dp_rank {
        headers.insert("x-data-parallel-rank", rank.into());
    }
    let resp = client
        .post(&url)
        .headers(headers)
        .header("content-type", "application/json")
        .body(raw_body.to_vec())
        .send()
        .await
        .map_err(|e| e.to_string())?;

    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    // Propagate only the headers in our bench contract. `x-mock-hit` tells
    // the bench whether the backend's prefix cache hit; everything
    // else upstream sends is intentionally dropped.
    let mut headers = axum::http::HeaderMap::new();
    if let Some(v) = resp.headers().get("x-mock-hit") {
        headers.insert("x-mock-hit", v.clone());
    }
    if let Some(v) = resp.headers().get("content-type") {
        headers.insert("content-type", v.clone());
    }

    if !is_stream {
        // Non-stream: one JSON object. Buffer fully (small: few KB).
        let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
        return Ok(ProxyResult {
            status,
            headers,
            body: Body::from(bytes.to_vec()),
            ttft: None,
        });
    }

    // Stream: convert reqwest byte stream into an axum body stream.
    // `map_ok` adapts error types; backpressure flows end-to-end (slow
    // client pauses upstream read — no unbounded buffering in router).
    let byte_stream = resp
        .bytes_stream()
        .map_ok(|b| axum::body::Bytes::from(b.to_vec()));
    let body = Body::from_stream(byte_stream);
    let ttft = t0.elapsed().as_secs_f64();
    Ok(ProxyResult {
        status,
        headers,
        body,
        ttft: Some(ttft),
    })
}

/// Attach backend identity + propagated upstream headers, convert to response.
/// `affinity_hit` is exposed as `x-prefix-hit: 1/0` so the bench can
/// report routing-hit-rate without scraping `/metrics`. `retried` marks
/// failover rescues as `x-cam-router-retried: 1` so chaos.sh can count them.
/// SLO stamps: `x-cam-router-ttft-ms` (stream only — proxy-measured
/// send→first-chunk) and `x-cam-router-e2e-ms` (router-measured response
/// latency: true end-to-end for non-stream; time-to-first-byte for
/// streams, since headers flush before the body completes — full drain
/// can only be measured client-side, which is what the bench does).
/// Absent when unmeasured (never zero-filled — a missing stamp means
/// "no signal", not "instant").
/// `http://host:port/path` -> `host:port` for the prefill-holder header.
/// Returns None when no host:port survives (never emit garbage).
pub fn host_port(url: &str) -> Option<String> {
    let h = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))?
        .split('/')
        .next()?;
    if h.contains(':') {
        Some(h.to_string())
    } else {
        None
    }
}

pub fn to_response(
    r: ProxyResult,
    backend_id: &str,
    affinity_hit: bool,
    retried: bool,
    e2e_ms: Option<f64>,
    prefill_hostport: Option<&str>,
) -> Response {
    let mut resp = r.body.into_response();
    *resp.status_mut() = r.status;
    resp.headers_mut().insert(
        "x-cam-router-backend",
        HeaderValue::from_str(backend_id).unwrap_or(HeaderValue::from_static("?")),
    );
    // Merge propagated upstream headers (x-mock-hit) + our routing signal.
    for (k, v) in r.headers.iter() {
        resp.headers_mut().insert(k.clone(), v.clone());
    }
    resp.headers_mut().insert(
        "x-prefix-hit",
        HeaderValue::from_static(if affinity_hit { "1" } else { "0" }),
    );
    if retried {
        resp.headers_mut().insert(
            "x-cam-router-retried",
            HeaderValue::from_static("1"),
        );
    }
    if let Some(t) = r.ttft {
        // Stream TTFT in ms, one decimal (sub-ms precision is noise).
        let v = HeaderValue::from_str(&format!("{:.1}", t * 1000.0)).ok();
        if let Some(v) = v {
            resp.headers_mut().insert("x-cam-router-ttft-ms", v);
        }
    }
    if let Some(e) = e2e_ms {
        let v = HeaderValue::from_str(&format!("{:.1}", e)).ok();
        if let Some(v) = v {
            resp.headers_mut().insert("x-cam-router-e2e-ms", v);
        }
    }
    if let Some(hp) = prefill_hostport {
        // llm-d contract name (compat): where the KV lives that served
        // this request. Only present on disaggregated decisions.
        if let Ok(v) = HeaderValue::from_str(hp) {
            resp.headers_mut().insert("x-llm-d-prefiller-host-port", v);
        }
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_allowlisted_client_headers_go_upstream() {
        let mut client = HeaderMap::new();
        client.insert("authorization", "Bearer k".parse().unwrap());
        let sent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        client.insert("traceparent", sent.parse().unwrap());
        client.insert("cookie", "session=1".parse().unwrap());
        let up = forwarded(&client);
        assert_eq!(up.len(), 2);
        assert_eq!(up["traceparent"], sent, "a valid trace is kept");
        let started = forwarded(&HeaderMap::new());
        let id = trace_id(&started).unwrap();
        assert_eq!((id.len(), started["traceparent"].len()), (32, 55));
        assert_ne!(trace_id(&forwarded(&HeaderMap::new())), Some(id));
        assert_eq!(up["authorization"], "Bearer k");
        assert!(up.get("cookie").is_none());
    }

    #[test]
    fn an_invalid_traceparent_is_replaced_and_its_tracestate_dropped() {
        for bad in ["00-abc-def-01", "00-00000000000000000000000000000000-b7ad6b7169203331-01", "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01"] {
            let mut client = HeaderMap::new();
            client.insert("traceparent", bad.parse().unwrap());
            client.insert("tracestate", "k=v".parse().unwrap());
            let up = forwarded(&client);
            assert!(valid_traceparent(up["traceparent"].to_str().unwrap()) && up["traceparent"] != bad, "{bad}");
            assert!(up.get("tracestate").is_none(), "{bad}");
        }
        assert!(valid_traceparent("01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-extra"));
    }

    #[test]
    fn host_port_strips_scheme_and_path() {
        assert_eq!(host_port("http://localhost:8001"), Some("localhost:8001".into()));
        assert_eq!(
            host_port("http://10.244.0.9:8000/v1/chat"),
            Some("10.244.0.9:8000".into())
        );
        assert_eq!(host_port("https://h:443/x"), Some("h:443".into()));
    }

    #[test]
    fn host_port_rejects_garbage() {
        assert_eq!(host_port("localhost"), None); // no port, not contract-shaped
        assert_eq!(host_port("not a url ://"), None);
        assert_eq!(host_port(""), None);
    }
}
