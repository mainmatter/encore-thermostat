use axum::{
    Json, Router,
    extract::Path,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use encore::{
    config::{Config, ConfigType},
    cron::{Job, Schedule},
    metrics::Counter,
    objects::{Bucket, ListOptions, UploadOptions, UploadPreconditions},
};
use home_core::INTERNAL_TOKEN;
use home_core::{ApiError, ExposeSecret, Reading, authorize, runtime};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

static SNAPSHOTS: Bucket = Bucket::new("home-snapshots");

static SETTINGS: Config<Settings> = Config::new("archive");
/// Capture readings every five minutes in UTC. Not scheduled by encore run/test.
static CAPTURE: Job = Job::new(
    "capture-snapshot",
    "/internal/cron/snapshot",
    Schedule::Every("5m"),
)
.title("Archive current readings");
/// New snapshots persisted to object storage.
static CREATED: Counter = Counter::new("home_snapshots_created_total");
#[derive(Deserialize, ConfigType)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[config(min_len = 1, pattern = "^[A-Za-z0-9_-]+$")]
    object_prefix: String,
}
#[derive(Debug, Serialize, Deserialize)]
struct Snapshot {
    id: Uuid,
    created_at: chrono::DateTime<chrono::Utc>,
    readings: Vec<Reading>,
}
#[derive(Serialize)]
struct ObjectInfo {
    id: String,
    bytes: u64,
}
fn path(id: Uuid) -> String {
    format!("{}/{}.json", SETTINGS.get().object_prefix, id)
}
fn storage_error(error: encore::Error) -> ApiError {
    if error.code == encore::ErrCode::NotFound {
        ApiError::new(StatusCode::NOT_FOUND, "snapshot not found")
    } else {
        error.into()
    }
}
async fn fetch_readings() -> Result<Vec<Reading>, ApiError> {
    let devices = encore::services::base_url("devices");
    let token = INTERNAL_TOKEN.value()?;
    Ok(
        runtime::traced(runtime::client().get(format!("{devices}/readings")))
            .bearer_auth(token.expose().expose_secret())
            .send()
            .await
            .map_err(anyhow::Error::from)?
            .error_for_status()
            .map_err(anyhow::Error::from)?
            .json()
            .await
            .map_err(anyhow::Error::from)?,
    )
}
async fn store(readings: Vec<Reading>, id: Uuid, if_absent: bool) -> Result<Snapshot, ApiError> {
    let snapshot = Snapshot {
        id,
        created_at: chrono::Utc::now(),
        readings,
    };
    let bytes = serde_json::to_vec(&snapshot).map_err(anyhow::Error::from)?;
    let result = SNAPSHOTS
        .upload_with(
            &path(id),
            bytes,
            UploadOptions {
                content_type: Some("application/json".into()),
                preconditions: if if_absent {
                    Some(UploadPreconditions {
                        not_exists: Some(true),
                    })
                } else {
                    None
                },
            },
        )
        .await;
    match result {
        Ok(_) => {
            CREATED.increment();
            tracing::info!(snapshot_id = %id, readings = snapshot.readings.len(), "snapshot archived");
            Ok(snapshot)
        }
        Err(error) if if_absent && error.code == encore::ErrCode::FailedPrecondition => {
            load(id).await
        }
        Err(error) => Err(storage_error(error)),
    }
}
async fn load(id: Uuid) -> Result<Snapshot, ApiError> {
    let bytes = SNAPSHOTS.download(&path(id)).await.map_err(storage_error)?;
    Ok(serde_json::from_slice(&bytes).map_err(anyhow::Error::from)?)
}
#[tracing::instrument(name = "archive.capture_snapshot", skip_all)]
async fn capture(headers: HeaderMap) -> Result<(StatusCode, Json<Snapshot>), ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    Ok((
        StatusCode::CREATED,
        Json(store(fetch_readings().await?, Uuid::new_v4(), false).await?),
    ))
}
fn scheduled_id(now: chrono::DateTime<chrono::Utc>) -> Uuid {
    // Coalesce duplicate dispatches within the same five-minute UTC window.
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("hearth:capture:{}", now.timestamp().div_euclid(300)).as_bytes(),
    )
}
async fn scheduled_capture() -> Result<Json<Snapshot>, ApiError> {
    // Only this route is registered as a private Encore HTTP entry. Public and
    // manual endpoints retain bearer auth; the API gateway never exposes this path.
    let id = scheduled_id(chrono::Utc::now());
    if SNAPSHOTS.exists(&path(id)).await? {
        return Ok(Json(load(id).await?));
    }
    Ok(Json(store(fetch_readings().await?, id, true).await?))
}
async fn list(headers: HeaderMap) -> Result<Json<Vec<ObjectInfo>>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    let mut entries = SNAPSHOTS
        .list(ListOptions {
            prefix: Some(format!("{}/", SETTINGS.get().object_prefix)),
            ..Default::default()
        })
        .await?;
    let mut objects = Vec::new();
    while let Some(entry) = entries.next().await {
        let entry = entry?;
        objects.push(ObjectInfo {
            id: entry
                .name
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .trim_end_matches(".json")
                .into(),
            bytes: entry.size,
        });
    }
    Ok(Json(objects))
}
async fn read(headers: HeaderMap, Path(id): Path<Uuid>) -> Result<Json<Snapshot>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    Ok(Json(load(id).await?))
}
async fn delete(headers: HeaderMap, Path(id): Path<Uuid>) -> Result<StatusCode, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    SNAPSHOTS.remove(&path(id)).await.map_err(storage_error)?;
    Ok(StatusCode::NO_CONTENT)
}
async fn metadata(headers: HeaderMap) -> Result<Json<runtime::Metadata>, ApiError> {
    authorize(&headers, INTERNAL_TOKEN.value()?.expose())?;
    Ok(Json(runtime::metadata("archive")))
}
fn router() -> Router {
    Router::new()
        .route("/snapshots", get(list).post(capture))
        .route("/snapshots/{id}", get(read).delete(delete))
        .route("/internal/jobs/snapshot", post(capture))
        .route(CAPTURE.path(), post(scheduled_capture))
        .route("/meta", get(metadata))
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    runtime::initialize("archive")?;
    INTERNAL_TOKEN.value()?;
    SETTINGS.get();
    runtime::serve(router(), tokio_util::sync::CancellationToken::new(), vec![]).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    fn fixture() -> Vec<Reading> {
        vec![Reading {
            event_id: Uuid::new_v4(),
            sequence: 1,
            device_id: "sensor".into(),
            room: "living-room".into(),
            temperature_c: 18.0,
            observed_at: chrono::Utc::now(),
        }]
    }
    #[encore::test]
    async fn snapshot_roundtrip_conditional_upload_and_auth() -> anyhow::Result<()> {
        encore::testing::set_secret(&INTERNAL_TOKEN, "internal-test")?;
        let id = Uuid::new_v4();
        let original = store(fixture(), id, true).await?;
        let duplicate = store(vec![], id, true).await?;
        assert_eq!(
            serde_json::to_value(&original)?,
            serde_json::to_value(duplicate)?
        );
        let request = |token: &str| {
            Request::builder()
                .uri(format!("/snapshots/{id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap()
        };
        assert_eq!(
            router().oneshot(request("wrong")).await?.status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            router().oneshot(request("internal-test")).await?.status(),
            StatusCode::OK
        );
        SNAPSHOTS.remove(&path(id)).await?;
        assert_eq!(
            router().oneshot(request("internal-test")).await?.status(),
            StatusCode::NOT_FOUND
        );
        Ok(())
    }
    #[encore::test]
    async fn snapshots_start_empty_for_each_test() -> anyhow::Result<()> {
        let mut objects = SNAPSHOTS.list(ListOptions::default()).await?;
        assert!(objects.next().await.is_none());
        Ok(())
    }
    #[test]
    fn cron_schedule_is_utc_and_duplicate_windows_share_an_id() {
        assert_eq!(CAPTURE.path(), "/internal/cron/snapshot");
        let first = chrono::DateTime::from_timestamp(1800000000, 0).unwrap();
        assert_eq!(
            scheduled_id(first),
            scheduled_id(first + chrono::Duration::seconds(1))
        );
        assert_ne!(
            scheduled_id(first),
            scheduled_id(first + chrono::Duration::minutes(5))
        );
    }
}
