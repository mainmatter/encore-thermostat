use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use home_core::{
    ApiError, Reading, SecretString, ServiceConfig, Telemetry, authorize, bus, config, load_secret,
    required, runtime,
};
use redis::aio::ConnectionManager;
use serde::Deserialize;
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    requests_per_minute: i64,
    cache_ttl_seconds: u64,
    outbox_poll_ms: u64,
}
#[derive(Clone)]
struct App {
    db: PgPool,
    cache: ConnectionManager,
    token: SecretString,
    signing: SecretString,
    internal: SecretString,
    config: Config,
}

#[tracing::instrument(name = "devices.accept_reading", skip_all, fields(device_id = %input.device_id, event_id = %input.event_id))]
async fn ingest(
    State(app): State<App>,
    headers: HeaderMap,
    Json(input): Json<Telemetry>,
) -> Result<(StatusCode, Json<Reading>), ApiError> {
    authorize(&headers, &app.token)?;
    input.validate().map_err(|e| ApiError::bad(e.to_string()))?;
    let mut cache = app.cache.clone();
    let count: i64 = redis::Script::new(include_str!("rate_limit.lua"))
        .key(format!("ingest:{}", input.device_id))
        .arg(60)
        .invoke_async(&mut cache)
        .await
        .map_err(anyhow::Error::from)?;
    if count > app.config.requests_per_minute {
        return Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "device rate limit exceeded",
        ));
    }
    let mut tx = app.db.begin().await?;
    // Serialize acceptance so sequence order matches commit/outbox order. This
    // deliberately favors understandable global ordering over ingest throughput.
    sqlx::query("SELECT pg_advisory_xact_lock(1001)")
        .execute(&mut *tx)
        .await?;
    let inserted = sqlx::query_as::<_, Reading>(
        "INSERT INTO readings(event_id, device_id, room, temperature_c) VALUES ($1,$2,$3,$4) ON CONFLICT(event_id) DO NOTHING RETURNING *"
    ).bind(input.event_id).bind(&input.device_id).bind(&input.room).bind(input.temperature_c)
        .fetch_optional(&mut *tx).await?;
    let (reading, status) = if let Some(reading) = inserted {
        let event = bus::Envelope::sign(reading.clone(), runtime::traceparent(), &app.signing)?;
        sqlx::query("INSERT INTO outbox(sequence, envelope) VALUES ($1,$2)")
            .bind(reading.sequence)
            .bind(serde_json::to_value(event).map_err(anyhow::Error::from)?)
            .execute(&mut *tx)
            .await?;
        (reading, StatusCode::CREATED)
    } else {
        let previous = sqlx::query_as::<_, Reading>("SELECT * FROM readings WHERE event_id=$1")
            .bind(input.event_id)
            .fetch_one(&mut *tx)
            .await?;
        if previous.device_id != input.device_id
            || previous.room != input.room
            || previous.temperature_c != input.temperature_c
        {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "event_id already used for different telemetry",
            ));
        }
        (previous, StatusCode::OK)
    };
    tx.commit().await?;
    metrics::counter!("home_readings_accepted_total").increment(1);
    tracing::info!(
        device_id = reading.device_id.as_str(),
        sequence = reading.sequence,
        "telemetry accepted"
    );
    Ok((status, Json(reading)))
}

async fn readings(
    State(app): State<App>,
    headers: HeaderMap,
) -> Result<Json<Vec<Reading>>, ApiError> {
    authorize(&headers, &app.internal)?;
    Ok(Json(
        sqlx::query_as(
            "SELECT DISTINCT ON (device_id) * FROM readings ORDER BY device_id, sequence DESC",
        )
        .fetch_all(&app.db)
        .await?,
    ))
}

async fn publish_outbox(app: App, stop: CancellationToken) -> anyhow::Result<()> {
    let (client, js) = bus::connect().await?;
    loop {
        if stop.is_cancelled() {
            break;
        }
        let outcome = async {
            let mut tx = app.db.begin().await?;
            // One publisher across replicas; never publish a later row past a failed row.
            sqlx::query("SELECT pg_advisory_xact_lock(1002)").execute(&mut *tx).await?;
            let row: Option<(i64, serde_json::Value)> = sqlx::query_as("SELECT sequence, envelope FROM outbox WHERE published_at IS NULL ORDER BY sequence LIMIT 1 FOR UPDATE")
                .fetch_optional(&mut *tx).await?;
            if let Some((sequence, payload)) = row {
                let event: bus::Envelope = serde_json::from_value(payload.clone())?;
                let span = tracing::info_span!("devices.publish_outbox", sequence);
                runtime::parent(&span, &event.traceparent);
                async {
                    // Wait for the broker's persistence acknowledgement before marking sent.
                    js.publish(bus::TOPIC, serde_json::to_vec(&payload)?.into()).await?.await?;
                    sqlx::query("UPDATE outbox SET published_at=now() WHERE sequence=$1").bind(sequence).execute(&mut *tx).await?;
                    tx.commit().await?;
                    // MULTI/EXEC groups the cache value and last-seen marker.
                    // A cache failure cannot roll back durable telemetry; GET reads Postgres.
                    let mut cache = app.cache.clone();
                    let cached: redis::RedisResult<()> = redis::pipe().atomic()
                        .cmd("SET").arg(format!("latest:{}", event.reading.device_id)).arg(serde_json::to_string(&event.reading)?).arg("EX").arg(app.config.cache_ttl_seconds).ignore()
                        .cmd("SET").arg("last-published-sequence").arg(sequence).ignore()
                        .query_async(&mut cache).await;
                    if let Err(error) = cached { tracing::warn!(error = %error, "cache update failed after durable publish"); }
                    metrics::counter!("home_events_published_total").increment(1);
                    anyhow::Ok(true)
                }.instrument(span).await
            } else { tx.commit().await?; Ok(false) }
        }.await;
        let delay = match outcome {
            Ok(true) => continue,
            Ok(false) => app.config.outbox_poll_ms,
            Err(error) => {
                metrics::counter!("home_outbox_errors_total").increment(1);
                tracing::error!(error = %error, "outbox will retry");
                1000
            }
        };
        tokio::select! { _ = stop.cancelled() => break, _ = tokio::time::sleep(Duration::from_millis(delay)) => {} }
    }
    client.flush().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let service: ServiceConfig = config(include_str!("../service.toml"), "DEVICES_SERVICE_FILE")?;
    let telemetry = runtime::observability(&service.name)?;
    let settings: Config = config(include_str!("../config.toml"), "DEVICES_CONFIG_FILE")?;
    anyhow::ensure!(
        settings.requests_per_minute > 0
            && settings.cache_ttl_seconds > 0
            && settings.outbox_poll_ms > 0,
        "device settings must be positive"
    );
    let db = PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(5))
        .max_connections(8)
        .connect(&required("DEVICES_DATABASE_URL")?)
        .await?;
    sqlx::migrate!("./migrations").run(&db).await?;
    let app = App {
        db: db.clone(),
        cache: ConnectionManager::new(redis::Client::open(required("REDIS_URL")?)?).await?,
        token: load_secret("DEVICES_INGEST_TOKEN")?,
        signing: load_secret("HOUSE_EVENT_SIGNING_KEY")?,
        internal: load_secret("HOUSE_INTERNAL_TOKEN")?,
        config: settings,
    };
    let stop = CancellationToken::new();
    let worker = tokio::spawn(publish_outbox(app.clone(), stop.clone()));
    let router = Router::new()
        .route("/telemetry", post(ingest))
        .route("/readings", get(readings))
        .with_state(app);
    let result = runtime::serve(service, router, stop, vec![worker]).await;
    db.close().await;
    telemetry.shutdown().await;
    result
}
