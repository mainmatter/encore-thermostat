use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use futures_util::TryStreamExt;
use home_core::{
    ApiError, ExposeSecret, Reading, SecretString, ServiceConfig, authorize, config, load_secret,
    required, runtime,
};
use object_store::{ObjectStore, aws::AmazonS3Builder, path::Path as ObjectPath};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    bucket: String,
    object_prefix: String,
    region: String,
}
#[derive(Clone)]
struct App {
    store: Arc<dyn ObjectStore>,
    token: SecretString,
    devices_url: String,
    http: reqwest::Client,
    config: Config,
}
#[derive(Serialize, Deserialize)]
struct Snapshot {
    id: Uuid,
    created_at: chrono::DateTime<chrono::Utc>,
    readings: Vec<Reading>,
}
#[derive(Serialize)]
struct ObjectInfo {
    id: String,
    bytes: usize,
}

fn path(app: &App, id: Uuid) -> ObjectPath {
    ObjectPath::from(format!("{}/{}.json", app.config.object_prefix, id))
}
fn storage_error(error: object_store::Error) -> ApiError {
    match error {
        object_store::Error::NotFound { .. } => {
            ApiError::new(StatusCode::NOT_FOUND, "snapshot not found")
        }
        other => anyhow::Error::from(other).into(),
    }
}
#[tracing::instrument(name = "archive.capture_snapshot", skip_all)]
async fn capture(
    State(app): State<App>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<Snapshot>), ApiError> {
    authorize(&headers, &app.token)?;
    let readings = runtime::traced(app.http.get(format!("{}/readings", app.devices_url)))
        .bearer_auth(app.token.expose_secret())
        .send()
        .await
        .map_err(anyhow::Error::from)?
        .error_for_status()
        .map_err(anyhow::Error::from)?
        .json::<Vec<Reading>>()
        .await
        .map_err(anyhow::Error::from)?;
    let snapshot = Snapshot {
        id: Uuid::new_v4(),
        created_at: chrono::Utc::now(),
        readings,
    };
    let bytes = serde_json::to_vec(&snapshot).map_err(anyhow::Error::from)?;
    app.store
        .put(&path(&app, snapshot.id), bytes.into())
        .await
        .map_err(storage_error)?;
    metrics::counter!("home_snapshots_created_total").increment(1);
    tracing::info!(snapshot_id = %snapshot.id, readings = snapshot.readings.len(), "snapshot archived");
    Ok((StatusCode::CREATED, Json(snapshot)))
}
async fn list(
    State(app): State<App>,
    headers: HeaderMap,
) -> Result<Json<Vec<ObjectInfo>>, ApiError> {
    authorize(&headers, &app.token)?;
    let objects = app
        .store
        .list(Some(&ObjectPath::from(app.config.object_prefix.clone())))
        .try_collect::<Vec<_>>()
        .await
        .map_err(storage_error)?;
    Ok(Json(
        objects
            .into_iter()
            .map(|object| ObjectInfo {
                id: object
                    .location
                    .filename()
                    .unwrap_or_default()
                    .trim_end_matches(".json")
                    .into(),
                bytes: object.size as usize,
            })
            .collect(),
    ))
}
async fn read(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<Json<Snapshot>, ApiError> {
    authorize(&headers, &app.token)?;
    let bytes = app
        .store
        .get(&path(&app, id))
        .await
        .map_err(storage_error)?
        .bytes()
        .await
        .map_err(storage_error)?;
    Ok(Json(
        serde_json::from_slice(&bytes).map_err(anyhow::Error::from)?,
    ))
}
async fn delete(
    State(app): State<App>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    authorize(&headers, &app.token)?;
    app.store
        .delete(&path(&app, id))
        .await
        .map_err(storage_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let service: ServiceConfig = config(include_str!("../service.toml"), "ARCHIVE_SERVICE_FILE")?;
    let telemetry = runtime::observability(&service.name)?;
    let settings: Config = config(include_str!("../config.toml"), "ARCHIVE_CONFIG_FILE")?;
    anyhow::ensure!(
        home_core::valid_id(&settings.object_prefix) && !settings.bucket.is_empty(),
        "invalid archive config"
    );
    let endpoint = required("S3_ENDPOINT")?;
    let store = AmazonS3Builder::new()
        .with_bucket_name(&settings.bucket)
        .with_region(&settings.region)
        .with_endpoint(&endpoint)
        .with_allow_http(endpoint.starts_with("http://"))
        .with_access_key_id(load_secret("ARCHIVE_S3_ACCESS_KEY")?.expose_secret())
        .with_secret_access_key(load_secret("ARCHIVE_S3_SECRET_KEY")?.expose_secret())
        .with_virtual_hosted_style_request(false)
        .build()?;
    let app = App {
        store: Arc::new(store),
        token: load_secret("HOUSE_INTERNAL_TOKEN")?,
        devices_url: required("DEVICES_URL")?,
        http: runtime::client(),
        config: settings,
    };
    // Fail startup if the configured bucket is inaccessible.
    app.store
        .list(Some(&ObjectPath::from("startup-probe")))
        .try_next()
        .await?;
    let router = Router::new()
        .route("/snapshots", get(list).post(capture))
        .route("/snapshots/{id}", get(read).delete(delete))
        .route("/internal/jobs/snapshot", post(capture))
        .with_state(app);
    let result = runtime::serve(service, router, CancellationToken::new(), vec![]).await;
    telemetry.shutdown().await;
    result
}
