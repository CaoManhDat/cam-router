//! OTLP trace export, on when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (e.g.
//! `http://otel-collector:4318`, OTLP over HTTP/protobuf; plain http only,
//! the exporter is built without TLS). One `chat` span per request: a child
//! of the client's `traceparent` (or of the one the router started), and
//! the parent the engine sees in the forwarded `traceparent`. The span
//! carries flow, backend and status, and the access line as an event.

use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_http::{HeaderExtractor, HeaderInjector};
use opentelemetry_sdk::{propagation::TraceContextPropagator, trace::SdkTracerProvider, Resource};
use std::sync::OnceLock;
use tracing_opentelemetry::OpenTelemetrySpanExt;

static PROVIDER: OnceLock<SdkTracerProvider> = OnceLock::new();

/// The tracing layer that exports spans, when an endpoint is configured.
pub fn layer<S>() -> Option<impl tracing_subscriber::Layer<S>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
    let exporter = match opentelemetry_otlp::SpanExporter::builder().with_http().build() {
        Ok(e) => e,
        Err(e) => {
            eprintln!("OTLP export off: {e}");
            return None;
        }
    };
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(Resource::builder().with_service_name("cam-router").build())
        .build();
    let tracer = provider.tracer("cam-router");
    PROVIDER.set(provider).ok()?;
    Some(tracing_opentelemetry::layer().with_tracer(tracer))
}

/// Sends the spans still buffered; call once on shutdown.
pub fn shutdown() {
    if let Some(p) = PROVIDER.get() {
        let _ = p.shutdown();
    }
}

/// The request's span, parented on `forwarded`'s `traceparent`, which is
/// then rewritten to the span itself. A no-op span when export is off.
pub fn request_span(forwarded: &mut axum::http::HeaderMap, flow: &str) -> tracing::Span {
    if PROVIDER.get().is_none() {
        return tracing::Span::none();
    }
    let propagator = TraceContextPropagator::new();
    let parent = propagator.extract(&HeaderExtractor(forwarded));
    let span = tracing::info_span!(
        "chat",
        otel.kind = "server",
        flow,
        backend = tracing::field::Empty,
        http.response.status_code = tracing::field::Empty,
    );
    let _ = span.set_parent(parent);
    propagator.inject_context(&span.context(), &mut HeaderInjector(forwarded));
    span
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::TraceContextExt;

    #[test]
    fn the_engine_gets_the_request_span_inside_the_client_trace() {
        let provider = SdkTracerProvider::builder().build();
        let tracer = provider.tracer("t");
        let subscriber = tracing_subscriber::layer::SubscriberExt::with(
            tracing_subscriber::registry(),
            tracing_opentelemetry::layer().with_tracer(tracer),
        );
        PROVIDER.set(provider).ok();
        tracing::subscriber::with_default(subscriber, || {
            let client = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
            let mut headers = axum::http::HeaderMap::new();
            headers.insert("traceparent", client.parse().unwrap());
            let span = request_span(&mut headers, "default");
            let sent = headers["traceparent"].to_str().unwrap().to_string();
            let ctx = span.context();
            let own = ctx.span().span_context().clone();
            assert!(sent.starts_with("00-0af7651916cd43dd8448eb211c80319c-"), "same trace: {sent}");
            assert_ne!(sent, client, "the engine's parent is the router span");
            assert_eq!(sent, format!("00-{}-{}-01", own.trace_id(), own.span_id()));
        });
    }
}
