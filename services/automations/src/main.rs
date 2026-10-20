use axum::{Json, Router, extract::State, http::HeaderMap, routing::get};
use futures_util::StreamExt;
use home_core::{
    ApiError, SecretString, ServiceConfig, authorize, bus, config, heating_action, load_secret,
    required, runtime,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    target_temperature_c: f64,
    deadband_c: f64,
}
#[derive(Clone)]
struct App {
    db: PgPool,
    token: SecretString,
    signing: SecretString,
    config: Config,
}
#[derive(Serialize, sqlx::FromRow)]
struct Decision {
    event_id: uuid::Uuid,
    sequence: i64,
    device_id: String,
    room: String,
    temperature_c: f64,
    action: String,
    decided_at: chrono::DateTime<chrono::Utc>,
}

async fn decisions(
    State(app): State<App>,
    headers: HeaderMap,
) -> Result<Json<Vec<Decision>>, ApiError> {
    authorize(&headers, &app.token)?;
    Ok(Json(
        sqlx::query_as("SELECT * FROM decisions ORDER BY sequence DESC LIMIT 100")
            .fetch_all(&app.db)
            .await?,
    ))
}

#[tracing::instrument(name = "automations.evaluate_rule", skip_all, fields(event_id = %event.reading.event_id, sequence = event.reading.sequence))]
async fn evaluate(app: &App, event: &bus::Envelope) -> anyhow::Result<()> {
    event.verify(&app.signing)?;
    let reading = &event.reading;
    let action = serde_json::to_value(heating_action(
        reading.temperature_c,
        app.config.target_temperature_c,
        app.config.deadband_c,
    ))?
    .as_str()
    .expect("action string")
    .to_owned();
    let mut tx = app.db.begin().await?;
    let result = sqlx::query("INSERT INTO decisions(event_id,sequence,device_id,room,temperature_c,action) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(event_id) DO NOTHING")
        .bind(reading.event_id).bind(reading.sequence).bind(&reading.device_id).bind(&reading.room).bind(reading.temperature_c).bind(&action)
        .execute(&mut *tx).await?;
    if result.rows_affected() > 0 {
        // Sequence guard prevents an old replay from reversing newer room state.
        sqlx::query("INSERT INTO room_state(room,sequence,action) VALUES($1,$2,$3) ON CONFLICT(room) DO UPDATE SET sequence=EXCLUDED.sequence, action=EXCLUDED.action WHERE room_state.sequence < EXCLUDED.sequence")
            .bind(&reading.room).bind(reading.sequence).bind(&action).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    if result.rows_affected() > 0 {
        metrics::counter!("home_heating_decisions_total", "action" => action.clone()).increment(1);
        tracing::info!(
            room = reading.room.as_str(),
            action = action.as_str(),
            sequence = reading.sequence,
            "simulated heating decision"
        );
    } else {
        metrics::counter!("home_events_deduplicated_total").increment(1);
    }
    Ok(())
}

async fn subscribe(app: App, stop: CancellationToken) -> anyhow::Result<()> {
    let (client, js) = bus::connect().await?;
    let consumer = bus::subscription(&js).await?;
    // Enforce one ordered worker even if multiple replicas are started. The
    // dedicated Postgres session owns this lock until it disconnects.
    let mut lease = app.db.acquire().await?;
    loop {
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(2001)")
            .fetch_one(&mut *lease)
            .await?;
        if acquired {
            break;
        }
        tokio::select! { _ = stop.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
    }
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await?;
    loop {
        let message = tokio::select! {
            _ = stop.cancelled() => break,
            message = messages.next() => match message { Some(result) => result?, None => anyhow::bail!("subscription ended") }
        };
        let event: bus::Envelope = serde_json::from_slice(&message.payload)?;
        let span = tracing::info_span!(
            "automations.consume",
            subscription = bus::SUBSCRIPTION,
            sequence = event.reading.sequence
        );
        runtime::parent(&span, &event.traceparent);
        let start = Instant::now();
        // Do not advance to a later message on failure. Redelivery is possible
        // after a crash; the database event_id constraint makes effects idempotent.
        loop {
            // A lost lease session stops this worker before another decision.
            sqlx::query("SELECT 1").execute(&mut *lease).await?;
            match evaluate(&app, &event).instrument(span.clone()).await {
                Ok(()) => {
                    message.double_ack().await.map_err(anyhow::Error::msg)?;
                    break;
                }
                Err(error) => {
                    tracing::error!(error = %error, "rule failed; holding ordered delivery");
                    message
                        .ack_with(async_nats::jetstream::AckKind::Progress)
                        .await
                        .map_err(anyhow::Error::msg)?;
                    tokio::select! { _ = stop.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                }
            }
        }
        metrics::histogram!("home_rule_duration_seconds").record(start.elapsed().as_secs_f64());
    }
    drop(messages);
    client.flush().await?;
    sqlx::query("SELECT pg_advisory_unlock(2001)")
        .execute(&mut *lease)
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let service: ServiceConfig =
        config(include_str!("../service.toml"), "AUTOMATIONS_SERVICE_FILE")?;
    let telemetry = runtime::observability(&service.name)?;
    let settings: Config = config(include_str!("../config.toml"), "AUTOMATIONS_CONFIG_FILE")?;
    anyhow::ensure!(
        settings.target_temperature_c.is_finite()
            && (5.0..=30.0).contains(&settings.target_temperature_c)
            && settings.deadband_c.is_finite()
            && (0.0..=5.0).contains(&settings.deadband_c),
        "invalid thermostat settings"
    );
    let db = PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(5))
        .max_connections(8)
        .connect(&required("AUTOMATIONS_DATABASE_URL")?)
        .await?;
    sqlx::migrate!("./migrations").run(&db).await?;
    let app = App {
        db: db.clone(),
        token: load_secret("HOUSE_INTERNAL_TOKEN")?,
        signing: load_secret("HOUSE_EVENT_SIGNING_KEY")?,
        config: settings,
    };
    let stop = CancellationToken::new();
    let worker = tokio::spawn(subscribe(app.clone(), stop.clone()));
    let router = Router::new()
        .route("/decisions", get(decisions))
        .with_state(app);
    let result = runtime::serve(service, router, stop, vec![worker]).await;
    db.close().await;
    telemetry.shutdown().await;
    result
}
