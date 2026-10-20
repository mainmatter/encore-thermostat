use home_core::{ExposeSecret, ServiceConfig, config, load_secret, required, runtime};
use serde::Deserialize;
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};
use tokio_cron_scheduler::{Job, JobScheduler};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    snapshot_schedule: String,
}

async fn schedule(config: Config, stop: CancellationToken) -> anyhow::Result<()> {
    let token = load_secret("HOUSE_INTERNAL_TOKEN")?;
    let archive_url = required("ARCHIVE_URL")?;
    let http = runtime::client();
    let mut scheduler = JobScheduler::new().await?;
    let (ticks, mut pending) = mpsc::channel(1);
    let available = Arc::new(Semaphore::new(1));
    let job_stop = stop.clone();
    // Job::new uses UTC. Keep a permit until the HTTP request finishes so ticks
    // during a running request are skipped instead of overlapping or piling up.
    let job = Job::new(config.snapshot_schedule.as_str(), move |_, _| {
        if !job_stop.is_cancelled()
            && let Ok(permit) = available.clone().try_acquire_owned()
        {
            let _ = ticks.try_send((chrono::Utc::now(), permit));
        }
    })?;
    scheduler.add(job).await?;
    scheduler.start().await?;
    loop {
        let (scheduled_at, _permit) = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            tick = pending.recv() => tick.ok_or_else(|| anyhow::anyhow!("scheduler stopped"))?,
        };
        async {
            let outcome = runtime::traced(http.post(format!("{archive_url}/internal/jobs/snapshot")))
                .bearer_auth(token.expose_secret()).send().await.and_then(|response| response.error_for_status());
            match outcome {
                Ok(_) => { metrics::counter!("home_cron_runs_total", "result" => "success").increment(1); tracing::info!("scheduled snapshot completed"); }
                Err(error) => { metrics::counter!("home_cron_runs_total", "result" => "error").increment(1); tracing::error!(error = %error, "scheduled snapshot failed; next scheduled run will retry"); }
            }
        }.instrument(tracing::info_span!("scheduler.snapshot", %scheduled_at)).await;
    }
    // In-flight HTTP work completes before reaching shutdown here.
    scheduler.shutdown().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let service: ServiceConfig = config(include_str!("../service.toml"), "SCHEDULER_SERVICE_FILE")?;
    let telemetry = runtime::observability(&service.name)?;
    let settings: Config = config(include_str!("../config.toml"), "SCHEDULER_CONFIG_FILE")?;
    Job::new(settings.snapshot_schedule.as_str(), |_, _| {})?;
    let stop = CancellationToken::new();
    let worker = tokio::spawn(schedule(settings, stop.clone()));
    let result = runtime::serve(service, axum::Router::new(), stop, vec![worker]).await;
    telemetry.shutdown().await;
    result
}
