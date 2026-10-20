use crate::{ApiError, SecretString, ServiceConfig, authorize, load_secret};
use anyhow::Context;
use axum::{
    Json, Router,
    extract::{MatchedPath, Request, State},
    middleware::{self, Next},
    response::Response,
    routing::get,
};
use metrics_exporter_prometheus::PrometheusBuilder;
use opentelemetry::{
    global,
    propagation::{Extractor, Injector},
    trace::{TraceContextExt, TracerProvider},
};
use opentelemetry_sdk::{Resource, propagation::TraceContextPropagator, trace::SdkTracerProvider};
use serde::Serialize;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;

/// Keep structured JSON logs correlated with the exported OpenTelemetry trace.
struct TraceJson;
impl<S, N> tracing_subscriber::fmt::FormatEvent<S, N> for TraceJson
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    N: for<'a> tracing_subscriber::fmt::FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &tracing_subscriber::fmt::FmtContext<'_, S, N>,
        mut writer: tracing_subscriber::fmt::format::Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        use tracing_subscriber::fmt::format::Writer;
        let mut line = String::new();
        tracing_subscriber::fmt::format().json().format_event(
            ctx,
            Writer::new(&mut line),
            event,
        )?;
        let mut record: serde_json::Value =
            serde_json::from_str(&line).map_err(|_| std::fmt::Error)?;
        if let Some(message) = record["fields"]
            .as_object_mut()
            .and_then(|fields| fields.remove("message"))
        {
            record["message"] = message;
        }
        let context = Span::current().context();
        record["trace_id"] = context.span().span_context().trace_id().to_string().into();
        writeln!(writer, "{record}")
    }
}

pub struct TelemetryGuard(Option<SdkTracerProvider>);
impl TelemetryGuard {
    pub async fn shutdown(self) {
        if let Some(provider) = self.0 {
            let _ = tokio::task::spawn_blocking(move || provider.shutdown()).await;
        }
    }
}

pub fn observability(service: &str) -> anyhow::Result<TelemetryGuard> {
    global::set_text_map_propagator(TraceContextPropagator::new());
    let provider = if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok_and(|v| !v.is_empty()) {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()?;
        Some(
            SdkTracerProvider::builder()
                .with_resource(
                    Resource::builder()
                        .with_service_name(service.to_owned())
                        .build(),
                )
                .with_batch_exporter(exporter)
                .build(),
        )
    } else {
        None
    };
    let layer = provider
        .as_ref()
        .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer("home-stack")));
    let subscriber = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .event_format(TraceJson)
                .with_writer(std::io::stderr),
        )
        .with(layer);
    use tracing_subscriber::util::SubscriberInitExt;
    subscriber
        .try_init()
        .context("install tracing subscriber")?;
    Ok(TelemetryGuard(provider))
}

struct Headers<'a>(&'a axum::http::HeaderMap);
impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}
struct Carrier(HashMap<String, String>);
impl Injector for Carrier {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.into(), value);
    }
}
pub fn traceparent() -> String {
    let mut carrier = Carrier(HashMap::new());
    global::get_text_map_propagator(|p| p.inject_context(&Span::current().context(), &mut carrier));
    carrier.0.remove("traceparent").unwrap_or_default()
}
pub fn parent(span: &Span, traceparent: &str) {
    let mut headers = axum::http::HeaderMap::new();
    if let Ok(value) = traceparent.parse() {
        headers.insert("traceparent", value);
    }
    let context = global::get_text_map_propagator(|p| p.extract(&Headers(&headers)));
    let _ = span.set_parent(context);
}
pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .expect("HTTP client")
}
pub fn traced(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    request.header("traceparent", traceparent())
}

struct InFlight;
impl Drop for InFlight {
    fn drop(&mut self) {
        metrics::gauge!("home_requests_in_flight").decrement(1.0);
    }
}
async fn instrument(request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str().to_owned())
        .unwrap_or_else(|| "unmatched".into());
    let method = request.method().to_string();
    let span = tracing::info_span!("http.request", method, route);
    let context = global::get_text_map_propagator(|p| p.extract(&Headers(request.headers())));
    let _ = span.set_parent(context);
    async move {
        let start = Instant::now();
        metrics::gauge!("home_requests_in_flight").increment(1.0);
        let _guard = InFlight;
        let response = next.run(request).await;
        metrics::counter!("home_http_requests_total", "route" => route.clone(), "status" => response.status().as_u16().to_string()).increment(1);
        metrics::histogram!("home_http_request_duration_seconds", "route" => route).record(start.elapsed().as_secs_f64());
        response
    }.instrument(span).await
}

#[derive(Clone, Serialize)]
struct Metadata {
    service: String,
    public_url: String,
    environment: String,
    version: String,
    revision: String,
    deployment: String,
}
#[derive(Clone)]
struct MetaState {
    metadata: Metadata,
    token: SecretString,
}
async fn metadata(
    State(state): State<MetaState>,
    headers: axum::http::HeaderMap,
) -> Result<Json<Metadata>, ApiError> {
    authorize(&headers, &state.token)?;
    Ok(Json(state.metadata))
}

/// SIGTERM/SIGINT: stop HTTP accepts, finish requests, stop message intake,
/// finish the in-flight message, then release clients. A shared deadline bounds it.
pub async fn serve(
    config: ServiceConfig,
    router: Router,
    workers_stop: CancellationToken,
    workers: Vec<tokio::task::JoinHandle<anyhow::Result<()>>>,
) -> anyhow::Result<()> {
    // Aborting a wrapper that awaits a JoinHandle otherwise detaches the actual
    // worker. Keep explicit abort handles for startup errors and deadline exits.
    struct AbortWorkers(Vec<tokio::task::AbortHandle>);
    impl Drop for AbortWorkers {
        fn drop(&mut self) {
            for worker in &self.0 {
                worker.abort();
            }
        }
    }
    let _abort_workers = AbortWorkers(workers.iter().map(|worker| worker.abort_handle()).collect());
    anyhow::ensure!(
        config.shutdown_seconds > 0,
        "shutdown_seconds must be positive"
    );
    let recorder = PrometheusBuilder::new()
        .set_buckets(&[
            0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0,
        ])?
        .install_recorder()?;
    let meta = MetaState {
        metadata: Metadata {
            service: config.name.clone(),
            public_url: config.public_url.clone(),
            environment: std::env::var("APP_ENV").unwrap_or_else(|_| "local".into()),
            version: env!("CARGO_PKG_VERSION").into(),
            revision: option_env!("BUILD_REVISION")
                .unwrap_or("working-tree")
                .into(),
            deployment: std::env::var("DEPLOYMENT_ID").unwrap_or_else(|_| "local".into()),
        },
        token: load_secret("HOUSE_INTERNAL_TOKEN")?,
    };
    let stop_http = CancellationToken::new();
    let signal_stop = stop_http.clone();
    let signal = tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM listener");
            tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        signal_stop.cancel();
    });
    let router = router
        .merge(Router::new().route("/meta", get(metadata)).with_state(meta))
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(move || {
                let handle = recorder.clone();
                async move {
                    (
                        [("content-type", "text/plain; version=0.0.4")],
                        handle.render(),
                    )
                }
            }),
        )
        .layer(middleware::from_fn(instrument));
    let listener = tokio::net::TcpListener::bind(&config.bind).await?;
    tracing::info!(
        service = config.name.as_str(),
        bind = config.bind.as_str(),
        "service ready"
    );
    let server_stop = stop_http.clone();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(server_stop.cancelled_owned())
            .await
    });
    // Keep the deadline inactive until shutdown is requested. If a worker dies,
    // stop the service instead of silently leaving an unhealthy HTTP process.
    let mut tasks = tokio::task::JoinSet::new();
    for worker in workers {
        tasks.spawn(worker);
    }
    let mut failure = None;
    tokio::select! {
        _ = stop_http.cancelled() => {},
        result = tasks.join_next(), if !tasks.is_empty() => {
            failure = Some(anyhow::anyhow!("background worker exited: {result:?}"));
            stop_http.cancel();
        },
        result = &mut server => {
            workers_stop.cancel(); signal.abort();
            result??;
            anyhow::bail!("HTTP server exited unexpectedly");
        }
    }
    tracing::info!(
        service = config.name.as_str(),
        "draining requests and messages"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(config.shutdown_seconds);
    let result = tokio::time::timeout_at(deadline, &mut server).await;
    workers_stop.cancel();
    let drained = tokio::time::timeout_at(deadline, async {
        while let Some(result) = tasks.join_next().await {
            result???;
        }
        anyhow::Ok(())
    })
    .await;
    signal.abort();
    if result.is_err() || drained.is_err() {
        server.abort();
        anyhow::bail!("shutdown deadline exceeded; unfinished messages remain unacknowledged");
    }
    result???;
    drained??;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}
