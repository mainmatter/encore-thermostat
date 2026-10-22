use axum::{Json, Router, http::HeaderMap, routing::get};
use encore::{
    config::{Config, ConfigType},
    metrics::{Counter, CounterGroup, Histogram, Labels},
    pubsub::{Message, OrderedTopic, Subscription},
    storage::postgres::{Database, Row},
};
use home_core::INTERNAL_TOKEN;
use home_core::SIGNING_KEY;
use home_core::{ApiError, authorize, bus::Envelope, heating_action, runtime};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

static DB: Database = Database::new("automations").migrations("./migrations");
static TELEMETRY: OrderedTopic<Envelope> = OrderedTopic::named("home.telemetry");

static SETTINGS: Config<Settings> = Config::new("thermostat");
#[encore::pubsub::register]
static HEATING: Subscription<Envelope> = Subscription::new(&TELEMETRY, "heating-rules", consume)
    .ack_deadline(Duration::from_secs(60))
    .max_concurrency(1)
    .max_retries(-1)
    .min_backoff(Duration::from_secs(1))
    .max_backoff(Duration::from_secs(1));
#[derive(Deserialize, ConfigType)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[config(min = 5, max = 30)]
    target_temperature_c: f64,
    #[config(min = 0, max = 5)]
    deadband_c: f64,
}
#[derive(Labels)]
struct Action {
    action: String,
}
/// Heating decisions by outcome.
static DECISIONS: CounterGroup<Action> = CounterGroup::new("home_heating_decisions_total");
/// Previously handled event IDs received again.
static DEDUPLICATED: Counter = Counter::new("home_events_deduplicated_total");
/// Time spent evaluating one event.
static DURATION: Histogram = Histogram::new("home_rule_duration_seconds").unit("s");
#[derive(Debug, Serialize, Deserialize)]
struct Decision {
    event_id: uuid::Uuid,
    sequence: i64,
    device_id: String,
    room: String,
    temperature_c: f64,
    action: String,
    decided_at: chrono::DateTime<chrono::Utc>,
}
fn decision(row: &Row) -> Result<Decision, encore::Error> {
    Ok(Decision {
        event_id: row.try_get("event_id")?,
        sequence: row.try_get("sequence")?,
        device_id: row.try_get("device_id")?,
        room: row.try_get("room")?,
        temperature_c: row.try_get("temperature_c")?,
        action: row.try_get("action")?,
        decided_at: row.try_get("decided_at")?,
    })
}
async fn decisions(headers: HeaderMap) -> Result<Json<Vec<Decision>>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    let rows = DB
        .query(
            "SELECT * FROM decisions ORDER BY sequence DESC LIMIT 100",
            &[],
        )
        .await?;
    Ok(Json(rows.iter().map(decision).collect::<Result<_, _>>()?))
}
async fn metadata(headers: HeaderMap) -> Result<Json<runtime::Metadata>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    Ok(Json(runtime::metadata("automations")))
}
#[tracing::instrument(name = "automations.evaluate_rule", skip_all, fields(event_id = %event.reading.event_id, sequence = event.reading.sequence))]
async fn evaluate(event: &Envelope) -> anyhow::Result<()> {
    event.verify(SIGNING_KEY.value()?.expose())?;
    let reading = &event.reading;
    let settings = SETTINGS.get();
    let action = serde_json::to_value(heating_action(
        reading.temperature_c,
        settings.target_temperature_c,
        settings.deadband_c,
    ))?
    .as_str()
    .expect("action string")
    .to_owned();
    let tx = DB.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock(2001)", &[])
        .await?;
    let inserted = tx.execute("INSERT INTO decisions(event_id,sequence,device_id,room,temperature_c,action) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(event_id) DO NOTHING",
        &[&reading.event_id, &reading.sequence, &reading.device_id, &reading.room, &reading.temperature_c, &action]).await?;
    if inserted > 0 {
        tx.execute("INSERT INTO room_state(room,sequence,action) VALUES($1,$2,$3) ON CONFLICT(room) DO UPDATE SET sequence=EXCLUDED.sequence, action=EXCLUDED.action WHERE room_state.sequence < EXCLUDED.sequence",
            &[&reading.room, &reading.sequence, &action]).await?;
    }
    tx.commit().await?;
    if inserted > 0 {
        DECISIONS
            .with(&Action {
                action: action.clone(),
            })
            .increment();
        tracing::info!(
            room = reading.room,
            action,
            sequence = reading.sequence,
            "simulated heating decision"
        );
    } else {
        DEDUPLICATED.increment();
    }
    Ok(())
}
async fn consume(message: Message<Envelope>) -> Result<(), encore::Error> {
    let start = Instant::now();
    let span = tracing::info_span!(
        "automations.consume",
        sequence = message.data.reading.sequence
    );
    runtime::parent_current(&span);
    let result = runtime::in_span(span, evaluate(&message.data)).await;
    DURATION.record(start.elapsed().as_secs_f64());
    result.map_err(|error| {
        tracing::error!(error = %error, "rule failed; ordered delivery will retry");
        encore::Error::unavailable(error.to_string())
    })
}
fn router() -> Router {
    Router::new()
        .route("/decisions", get(decisions))
        .route("/meta", get(metadata))
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    runtime::initialize("automations")?;
    INTERNAL_TOKEN.value()?;
    SIGNING_KEY.value()?;
    SETTINGS.get();
    runtime::serve(router(), tokio_util::sync::CancellationToken::new(), vec![]).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use home_core::{Reading, SecretString};
    fn event(sequence: i64, temperature: f64) -> Envelope {
        Envelope::sign(
            Reading {
                event_id: uuid::Uuid::new_v4(),
                sequence,
                device_id: "thermostat".into(),
                room: "living-room".into(),
                temperature_c: temperature,
                observed_at: chrono::Utc::now(),
            },
            String::new(),
            &SecretString::from("signing-test"),
        )
        .unwrap()
    }
    #[encore::test]
    async fn replay_and_late_delivery_cannot_reverse_room_state() -> anyhow::Result<()> {
        encore::testing::set_secret(&SIGNING_KEY, "signing-test")?;
        let first = event(1, 18.0);
        let second = event(2, 23.0);
        evaluate(&second).await?;
        evaluate(&first).await?;
        evaluate(&first).await?;
        assert_eq!(
            DB.query_one("SELECT count(*) FROM decisions", &[])
                .await?
                .get::<_, i64>(0),
            2
        );
        assert_eq!(
            DB.query_one(
                "SELECT action FROM room_state WHERE room='living-room'",
                &[]
            )
            .await?
            .get::<_, String>(0),
            "idle"
        );
        let mut tampered = event(3, 18.0);
        tampered.reading.temperature_c = 99.0;
        assert!(evaluate(&tampered).await.is_err());
        assert_eq!(
            DB.query_one("SELECT count(*) FROM decisions", &[])
                .await?
                .get::<_, i64>(0),
            2
        );
        Ok(())
    }
    #[encore::test]
    async fn configuration_snapshot_changes_rule_result() -> anyhow::Result<()> {
        encore::testing::set_secret(&SIGNING_KEY, "signing-test")?;
        encore::testing::set_config(
            &SETTINGS,
            serde_json::json!({"target_temperature_c": 25.0, "deadband_c": 0.5}),
        )?;
        evaluate(&event(1, 23.0)).await?;
        assert_eq!(
            DB.query_one("SELECT action FROM decisions", &[])
                .await?
                .get::<_, String>(0),
            "heat"
        );
        Ok(())
    }
}
