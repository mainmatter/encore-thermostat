use home_core::{Secret, ServiceConfig, config, required, runtime};
use serde::Deserialize;
use std::str::FromStr;
use tokio_util::sync::CancellationToken;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    snapshot_schedule: String,
}

async fn schedule(config: Config, stop: CancellationToken) -> anyhow::Result<()> {
    let schedule = cron::Schedule::from_str(&config.snapshot_schedule)?;
    let token = Secret::load("HOUSE_INTERNAL_TOKEN")?;
    let archive_url = required("ARCHIVE_URL")?;
    let http = runtime::client();
    loop {
        let next = schedule
            .upcoming(chrono::Utc)
            .next()
            .ok_or_else(|| anyhow::anyhow!("schedule has no future occurrences"))?;
        let wait = (next - chrono::Utc::now()).to_std().unwrap_or_default();
        tokio::select! { _ = stop.cancelled() => break, _ = tokio::time::sleep(wait) => {} }
        use tracing::Instrument;
        async {
            let outcome = runtime::traced(http.post(format!("{archive_url}/internal/jobs/snapshot")))
                .bearer_auth(token.expose()).send().await.and_then(|response| response.error_for_status());
            match outcome {
                Ok(_) => { metrics::counter!("home_cron_runs_total", "result" => "success").increment(1); log::info!("scheduled snapshot completed"); }
                Err(error) => { metrics::counter!("home_cron_runs_total", "result" => "error").increment(1); log::error!(error:% = error; "scheduled snapshot failed; next scheduled run will retry"); }
            }
        }.instrument(tracing::info_span!("scheduler.snapshot", scheduled_at = %next)).await;
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let service: ServiceConfig = config(include_str!("../service.toml"), "SCHEDULER_SERVICE_FILE")?;
    let telemetry = runtime::observability(&service.name)?;
    let settings: Config = config(include_str!("../config.toml"), "SCHEDULER_CONFIG_FILE")?;
    cron::Schedule::from_str(&settings.snapshot_schedule)?;
    let stop = CancellationToken::new();
    let worker = tokio::spawn(schedule(settings, stop.clone()));
    let result = runtime::serve(service, axum::Router::new(), stop, vec![worker]).await;
    telemetry.shutdown().await;
    result
}
