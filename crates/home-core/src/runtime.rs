//! HTTP and tracing adapters; Encore owns infrastructure, telemetry and shutdown.
use axum::{
    Router,
    extract::{MatchedPath, Request},
    middleware::{self, Next},
    response::Response,
    routing::get,
};
use encore::opentelemetry::{
    Context,
    trace::{FutureExt, SpanBuilder, SpanId, TraceContextExt, TraceId},
};
use serde::Serialize;
use std::{borrow::Cow, future::Future, time::Instant};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span};
use tracing_opentelemetry::{OpenTelemetrySpanExt, OtelData, PreSampledTracer};
use tracing_subscriber::{Layer, filter::Targets, layer::SubscriberExt};

#[derive(Debug, Clone)]
struct Tracer(encore::telemetry::Tracer);
impl encore::opentelemetry::trace::Tracer for Tracer {
    type Span = <encore::telemetry::Tracer as encore::opentelemetry::trace::Tracer>::Span;
    fn build_with_context(&self, builder: SpanBuilder, cx: &Context) -> Self::Span {
        self.0.build_with_context(builder, cx)
    }
}
impl PreSampledTracer for Tracer {
    fn sampled_context(&self, data: &mut OtelData) -> Context {
        data.parent_cx
            .with_remote_span_context(self.0.span_context(&mut data.builder, &data.parent_cx))
    }
    fn new_trace_id(&self) -> TraceId {
        TraceId::from_bytes(*uuid::Uuid::new_v4().as_bytes())
    }
    fn new_span_id(&self) -> SpanId {
        let bytes = uuid::Uuid::new_v4();
        SpanId::from_bytes(bytes.as_bytes()[..8].try_into().expect("eight bytes"))
    }
}

/// Forward tracing events to Encore's structured logger, preserving typed fields.
struct EncoreLogs;
#[derive(Default)]
struct Fields(serde_json::Map<String, serde_json::Value>);
impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().into(), format!("{value:?}").into());
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_f64(&mut self, field: &tracing::field::Field, value: f64) {
        self.0.insert(field.name().into(), value.into());
    }
}
impl log::kv::Source for Fields {
    fn visit<'kvs>(
        &'kvs self,
        visitor: &mut dyn log::kv::VisitSource<'kvs>,
    ) -> Result<(), log::kv::Error> {
        for (key, value) in &self.0 {
            visitor.visit_pair(key.as_str().into(), log::kv::Value::from_serde(value))?;
        }
        Ok(())
    }
}
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EncoreLogs {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let message = fields
            .0
            .remove("message")
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_default();
        let level = match *event.metadata().level() {
            tracing::Level::ERROR => log::Level::Error,
            tracing::Level::WARN => log::Level::Warn,
            tracing::Level::INFO => log::Level::Info,
            tracing::Level::DEBUG => log::Level::Debug,
            tracing::Level::TRACE => log::Level::Trace,
        };
        log::logger().log(
            &log::Record::builder()
                .args(format_args!("{message}"))
                .level(level)
                .target(event.metadata().target())
                .file(event.metadata().file())
                .line(event.metadata().line())
                .key_values(&fields)
                .build(),
        );
    }
}

pub fn initialize(service: &'static str) -> anyhow::Result<()> {
    encore::initialize();
    // Register cooperation before a signal can arrive during startup.
    drop(encore::shutdown::signal());
    encore::log::init();
    let subscriber = tracing_subscriber::registry()
        .with(EncoreLogs.with_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        ))
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(Tracer(encore::telemetry::tracer(Cow::Borrowed(service))))
                .with_threads(false)
                .with_tracked_inactivity(false)
                .with_filter(
                    Targets::new()
                        .with_target(service, tracing::Level::INFO)
                        .with_target("home_core", tracing::Level::INFO),
                ),
        );
    // Encore already owns log; avoid SubscriberInitExt installing another logger.
    tracing::subscriber::set_global_default(subscriber)?;
    Ok(())
}

pub async fn in_span<T>(span: Span, future: impl Future<Output = T>) -> T {
    let cx = span.context();
    future.with_context(cx).instrument(span).await
}
pub fn traceparent() -> String {
    let cx = Context::current();
    let span = cx.span();
    let sc = span.span_context();
    if sc.is_valid() {
        format!(
            "00-{}-{}-{:02x}",
            sc.trace_id(),
            sc.span_id(),
            sc.trace_flags().to_u8()
        )
    } else {
        String::new()
    }
}
pub fn parent_current(span: &Span) {
    span.set_parent(Context::current());
}
pub fn parent(span: &Span, traceparent: &str) {
    if let Some(sc) = encore::telemetry::parse_traceparent(traceparent, None) {
        span.set_parent(Context::new().with_remote_span_context(sc));
    }
}
pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .expect("HTTP client")
}
pub fn traced(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    request.header("traceparent", traceparent())
}

#[derive(encore::metrics::Labels)]
struct ResponseLabels {
    method: String,
    route: String,
    status: u16,
}
/// Requests completed by the HTTP adapters.
static REQUESTS: encore::metrics::GlobalCounterGroup<ResponseLabels> =
    encore::metrics::GlobalCounterGroup::new("home_http_requests_total");
/// Duration of requests, in seconds.
static LATENCY: encore::metrics::GlobalHistogram =
    encore::metrics::GlobalHistogram::new("home_http_request_duration_seconds")
        .unit("s")
        .buckets(&[
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0,
        ]);
/// Requests currently running.
static IN_FLIGHT: encore::metrics::GlobalUpDownCounter =
    encore::metrics::GlobalUpDownCounter::new("home_requests_in_flight");
struct InFlight;
impl Drop for InFlight {
    fn drop(&mut self) {
        IN_FLIGHT.decrement();
    }
}
async fn instrument(request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str())
        .unwrap_or("unmatched")
        .to_owned();
    let method = request.method().to_string();
    let span = tracing::info_span!("http.request", otel.kind = "server", method, route);
    if let Some(value) = request
        .headers()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
    {
        parent(&span, value);
    }
    in_span(span, async move {
        let start = Instant::now();
        IN_FLIGHT.increment();
        let _guard = InFlight;
        let response = next.run(request).await;
        REQUESTS
            .with(&ResponseLabels {
                method,
                route,
                status: response.status().as_u16(),
            })
            .increment();
        LATENCY.record(start.elapsed().as_secs_f64());
        response
    })
    .await
}

#[derive(Serialize)]
pub struct Metadata {
    service: &'static str,
    public_url: String,
    environment: String,
    version: &'static str,
    revision: String,
    deployment: String,
}
pub fn metadata(service: &'static str) -> Metadata {
    let meta = encore::app_meta();
    Metadata {
        service,
        public_url: meta
            .gateways
            .values()
            .next()
            .map(|g| g.base_url.clone())
            .unwrap_or_default(),
        environment: meta.environment.name.clone(),
        version: env!("CARGO_PKG_VERSION"),
        revision: meta.build.revision.clone(),
        deployment: meta.deploy.id.clone(),
    }
}
pub fn router(router: Router) -> Router {
    router
        .route("/healthz", get(|| async { "ok" }))
        .layer(middleware::from_fn(instrument))
}

pub async fn serve(
    router: Router,
    stop: CancellationToken,
    workers: Vec<tokio::task::JoinHandle<anyhow::Result<()>>>,
) -> anyhow::Result<()> {
    let addr = std::env::var("ENCORE_LISTEN_ADDR")?;
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    let signal_stop = stop.clone();
    let signal = tokio::spawn(async move {
        encore::shutdown::signal().await;
        signal_stop.cancel();
    });
    let server_stop = stop.clone();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, self::router(router))
            .with_graceful_shutdown(server_stop.cancelled_owned())
            .await
    });
    let aborts: Vec<_> = workers.iter().map(|w| w.abort_handle()).collect();
    let mut tasks = tokio::task::JoinSet::new();
    for worker in workers {
        tasks.spawn(worker);
    }
    tracing::info!(bind = addr, "service ready");
    let mut failure = None;
    let mut server_result = None;
    tokio::select! {
        _ = stop.cancelled() => {},
        result = tasks.join_next(), if !tasks.is_empty() => { failure = Some(anyhow::anyhow!("background worker exited: {result:?}")); stop.cancel(); },
        result = &mut server => { failure = Some(anyhow::anyhow!("HTTP server exited: {result:?}")); server_result = Some(result); stop.cancel(); },
    }
    let drain = async {
        match server_result.take() {
            Some(result) => result??,
            None => (&mut server).await??,
        };
        while let Some(result) = tasks.join_next().await {
            result???;
        }
        anyhow::Ok(())
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(25), drain).await;
    signal.abort();
    for abort in aborts {
        abort.abort();
    }
    if result.is_err() {
        server.abort();
    }
    let shutdown = encore::shutdown::drained().await;
    result??;
    anyhow::ensure!(
        shutdown.code() == 0,
        "Encore shutdown did not finish: {shutdown:?}"
    );
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}
