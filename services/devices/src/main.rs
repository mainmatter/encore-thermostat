use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use encore::{
    config::{Config, ConfigType},
    metrics::Counter,
    pubsub::OrderedTopic,
    secrets::SharedSecret,
    storage::{
        postgres::{Database, Row},
        redis::{Database as RedisDatabase, Script},
    },
};
use home_core::INTERNAL_TOKEN;
use home_core::SIGNING_KEY;
use home_core::{ApiError, ProtectedSecret, Reading, Telemetry, authorize, bus::Envelope, runtime};
use serde::Deserialize;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

static DB: Database = Database::new("devices").migrations("./migrations");
static CACHE: RedisDatabase = RedisDatabase::new("device-cache").persistent();
static TELEMETRY: OrderedTopic<Envelope> = OrderedTopic::new("home.telemetry");
static INGEST_TOKEN: SharedSecret<ProtectedSecret> = SharedSecret::new("DevicesIngestToken");

static SETTINGS: Config<Settings> = Config::new("ingest");
/// Accepted telemetry requests, including identical retries.
static ACCEPTED: Counter = Counter::new("home_readings_accepted_total");
/// Durable outbox messages successfully published.
static PUBLISHED: Counter = Counter::new("home_events_published_total");
/// Failed outbox attempts, retried without losing their database row.
static OUTBOX_ERRORS: Counter = Counter::new("home_outbox_errors_total");
static RATE_LIMIT: Script = Script::new(
    r#"
local count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return count
"#,
);

#[derive(Deserialize, ConfigType)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[config(min = 1)]
    requests_per_minute: i64,
    #[config(min = 1)]
    cache_ttl_seconds: u64,
    #[config(min = 1)]
    outbox_poll_ms: u64,
}
fn reading(row: &Row) -> Result<Reading, encore::Error> {
    Ok(Reading {
        event_id: row.try_get("event_id")?,
        sequence: row.try_get("sequence")?,
        device_id: row.try_get("device_id")?,
        room: row.try_get("room")?,
        temperature_c: row.try_get("temperature_c")?,
        observed_at: row.try_get("observed_at")?,
    })
}

#[tracing::instrument(name = "devices.accept_reading", skip_all, fields(device_id = %input.device_id, event_id = %input.event_id))]
async fn accept(input: Telemetry) -> Result<(StatusCode, Reading), ApiError> {
    input.validate().map_err(|e| ApiError::bad(e.to_string()))?;
    let settings = SETTINGS.get();
    let count: i64 = CACHE
        .script(&RATE_LIMIT)
        .key(format!("ingest:{}", input.device_id))
        .arg(60)
        .invoke()
        .await?;
    if count > settings.requests_per_minute {
        return Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "device rate limit exceeded",
        ));
    }
    let tx = DB.transaction().await?;
    // Acceptance order, commit order and outbox order must agree across replicas.
    tx.execute("SELECT pg_advisory_xact_lock(1001)", &[])
        .await?;
    let inserted = tx.query_opt("INSERT INTO readings(event_id, device_id, room, temperature_c) VALUES ($1,$2,$3,$4) ON CONFLICT(event_id) DO NOTHING RETURNING *",
        &[&input.event_id, &input.device_id, &input.room, &input.temperature_c]).await?;
    let (value, status) = if let Some(row) = inserted {
        let value = reading(&row)?;
        let event = Envelope::sign(
            value.clone(),
            runtime::traceparent(),
            SIGNING_KEY.value()?.expose(),
        )?;
        tx.execute(
            "INSERT INTO outbox(sequence, envelope) VALUES ($1,$2)",
            &[
                &value.sequence,
                &serde_json::to_value(event).map_err(anyhow::Error::from)?,
            ],
        )
        .await?;
        (value, StatusCode::CREATED)
    } else {
        let previous = reading(
            &tx.query_one(
                "SELECT * FROM readings WHERE event_id=$1",
                &[&input.event_id],
            )
            .await?,
        )?;
        if previous.device_id != input.device_id
            || previous.room != input.room
            || previous.temperature_c != input.temperature_c
        {
            tx.rollback().await?;
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "event_id already used for different telemetry",
            ));
        }
        (previous, StatusCode::OK)
    };
    tx.commit().await?;
    ACCEPTED.increment();
    tracing::info!(
        device_id = value.device_id,
        sequence = value.sequence,
        "telemetry accepted"
    );
    Ok((status, value))
}
async fn ingest(
    headers: HeaderMap,
    Json(input): Json<Telemetry>,
) -> Result<(StatusCode, Json<Reading>), ApiError> {
    authorize(&headers, INGEST_TOKEN.value()?.expose())?;
    let (status, value) = accept(input).await?;
    Ok((status, Json(value)))
}
async fn readings(headers: HeaderMap) -> Result<Json<Vec<Reading>>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    let rows = DB
        .query(
            "SELECT DISTINCT ON (device_id) * FROM readings ORDER BY device_id, sequence DESC",
            &[],
        )
        .await?;
    Ok(Json(rows.iter().map(reading).collect::<Result<_, _>>()?))
}
async fn metadata(headers: HeaderMap) -> Result<Json<runtime::Metadata>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    Ok(Json(runtime::metadata("devices")))
}

async fn publish_one() -> anyhow::Result<bool> {
    let tx = DB.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock(1002)", &[])
        .await?;
    let Some(row) = tx.query_opt("SELECT sequence, envelope FROM outbox WHERE published_at IS NULL ORDER BY sequence LIMIT 1 FOR UPDATE", &[]).await? else { tx.commit().await?; return Ok(false); };
    let sequence: i64 = row.try_get("sequence")?;
    let event: Envelope = serde_json::from_value(row.try_get("envelope")?)?;
    let span = tracing::info_span!("devices.publish_outbox", sequence);
    runtime::parent(&span, &event.traceparent);
    runtime::in_span(span, async {
        // One ordering key preserves the existing global ordering, rather than per-device ordering.
        TELEMETRY.publish(&event, "all-devices").await?;
        tx.execute(
            "UPDATE outbox SET published_at=now() WHERE sequence=$1",
            &[&sequence],
        )
        .await?;
        tx.commit().await?;
        // Cache failure never rolls back durable telemetry or a successful publish.
        let mut cache = CACHE.transaction();
        cache.string().set_ex(
            format!("latest:{}", event.reading.device_id),
            serde_json::to_string(&event.reading)?,
            SETTINGS.get().cache_ttl_seconds,
        );
        cache.string().set("last-published-sequence", sequence);
        let cached: Result<((), ()), _> = cache.exec().await;
        if let Err(error) = cached {
            tracing::warn!(error = %error, "cache update failed after durable publish");
        }
        PUBLISHED.increment();
        Ok(true)
    })
    .await
}
async fn publish_outbox(stop: CancellationToken) -> anyhow::Result<()> {
    loop {
        if stop.is_cancelled() {
            return Ok(());
        }
        let delay = match publish_one().await {
            Ok(true) => continue,
            Ok(false) => SETTINGS.get().outbox_poll_ms,
            Err(error) => {
                OUTBOX_ERRORS.increment();
                tracing::error!(error = %error, "outbox will retry");
                1000
            }
        };
        tokio::select! { _ = stop.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_millis(delay)) => {} }
    }
}
fn router() -> Router {
    Router::new()
        .route("/telemetry", post(ingest))
        .route("/readings", get(readings))
        .route("/meta", get(metadata))
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    runtime::initialize("devices")?;
    // Validate credentials at startup; handlers take fresh snapshots to allow rotation.
    INGEST_TOKEN.value()?;
    INTERNAL_TOKEN.value()?;
    SIGNING_KEY.value()?;
    SETTINGS.get();
    let stop = CancellationToken::new();
    let worker = tokio::spawn(publish_outbox(stop.clone()));
    runtime::serve(router(), stop, vec![worker]).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;
    fn input() -> Telemetry {
        Telemetry {
            event_id: uuid::Uuid::new_v4(),
            device_id: "sensor".into(),
            room: "living-room".into(),
            temperature_c: 18.0,
        }
    }
    fn secrets() {
        encore::testing::set_secret(&INGEST_TOKEN, "ingest-test").unwrap();
        encore::testing::set_secret(&INTERNAL_TOKEN, "internal-test").unwrap();
        encore::testing::set_secret(&SIGNING_KEY, "signing-test").unwrap();
    }
    #[encore::test]
    async fn authenticated_ingest_is_idempotent_and_outbox_is_durable() -> anyhow::Result<()> {
        secrets();
        let value = input();
        let request = |token: &str, value: &Telemetry| {
            Request::builder()
                .method("POST")
                .uri("/telemetry")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::from(serde_json::to_vec(value).unwrap()))
                .unwrap()
        };
        assert_eq!(
            router().oneshot(request("wrong", &value)).await?.status(),
            StatusCode::UNAUTHORIZED
        );
        let response = router().oneshot(request("ingest-test", &value)).await?;
        assert_eq!(response.status(), StatusCode::CREATED);
        let accepted: Reading =
            serde_json::from_slice(&to_bytes(response.into_body(), 16384).await?)?;
        assert_eq!(
            router()
                .oneshot(request("ingest-test", &value))
                .await?
                .status(),
            StatusCode::OK
        );
        let mut conflicting = value.clone();
        conflicting.temperature_c = 22.0;
        assert_eq!(
            router()
                .oneshot(request("ingest-test", &conflicting))
                .await?
                .status(),
            StatusCode::CONFLICT
        );
        assert_eq!(
            DB.query_one(
                "SELECT count(*) FROM outbox WHERE published_at IS NULL",
                &[]
            )
            .await?
            .get::<_, i64>(0),
            1
        );
        assert!(publish_one().await?);
        assert!(!publish_one().await?);
        let published = encore::testing::published(&TELEMETRY)?;
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].data.reading.event_id, accepted.event_id);
        assert_eq!(published[0].ordering_key.as_deref(), Some("all-devices"));
        let cached: String = CACHE.string().get("latest:sensor").await?;
        assert_eq!(
            serde_json::from_str::<Reading>(&cached)?.event_id,
            accepted.event_id
        );
        assert!(CACHE.generic().ttl("ingest:sensor").await? > 0);
        // Replaying an outbox row deliberately republishes; consumers must deduplicate.
        DB.execute("UPDATE outbox SET published_at=NULL", &[])
            .await?;
        assert!(publish_one().await?);
        assert_eq!(encore::testing::published(&TELEMETRY)?.len(), 2);
        Ok(())
    }
    #[encore::test]
    async fn rate_limit_and_validation() -> anyhow::Result<()> {
        secrets();
        encore::testing::set_config(
            &SETTINGS,
            serde_json::json!({"requests_per_minute": 1, "cache_ttl_seconds": 300, "outbox_poll_ms": 50}),
        )?;
        let mut invalid = input();
        invalid.temperature_c = 100.0;
        assert_eq!(
            accept(invalid).await.unwrap_err().into_response().status(),
            StatusCode::BAD_REQUEST
        );
        accept(input()).await?;
        assert_eq!(
            accept(input()).await.unwrap_err().into_response().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        Ok(())
    }
    use axum::response::IntoResponse;
}
