pub mod bus;
pub mod runtime;

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

/// These service files are part of the sample's runtime, not framework magic.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceConfig {
    pub name: String,
    pub bind: String,
    pub public_url: String,
    pub shutdown_seconds: u64,
}

pub fn config<T: serde::de::DeserializeOwned>(
    source: &str,
    override_env: &str,
) -> anyhow::Result<T> {
    let text = match std::env::var(override_env) {
        Ok(path) => std::fs::read_to_string(path)?,
        Err(_) => source.to_owned(),
    };
    Ok(toml::from_str(&text)?)
}

pub fn required(name: &str) -> anyhow::Result<String> {
    let value =
        std::env::var(name).map_err(|_| anyhow::anyhow!("missing environment variable {name}"))?;
    anyhow::ensure!(!value.trim().is_empty(), "{name} must not be empty");
    Ok(value)
}

/// Deliberately has no Debug or Serialize implementation.
#[derive(Clone)]
pub struct Secret(String);
impl Secret {
    pub fn load(name: &str) -> anyhow::Result<Self> {
        Ok(Self(required(name)?))
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}

pub fn authorize(headers: &axum::http::HeaderMap, secret: &Secret) -> Result<(), ApiError> {
    let expected = format!("Bearer {}", secret.expose());
    let supplied = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    // Compare fixed-length MACs instead of branching on secret characters.
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.expose().as_bytes()).expect("HMAC key");
    mac.update(expected.as_bytes());
    let digest = mac.finalize().into_bytes();
    let mut check = Hmac::<Sha256>::new_from_slice(secret.expose().as_bytes()).expect("HMAC key");
    check.update(supplied.as_bytes());
    check
        .verify_slice(&digest)
        .map_err(|_| ApiError::new(StatusCode::UNAUTHORIZED, "invalid bearer token"))
}

pub struct ApiError(StatusCode, String);
impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self(status, message.into())
    }
    pub fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }
}
impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        log::error!(error:% = error; "request failed");
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
    }
}
impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        anyhow::Error::from(error).into()
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({"error": self.1}))).into_response()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow)]
pub struct Reading {
    pub event_id: Uuid,
    pub sequence: i64,
    pub device_id: String,
    pub room: String,
    pub temperature_c: f64,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Telemetry {
    pub event_id: Uuid,
    pub device_id: String,
    pub room: String,
    pub temperature_c: f64,
}
impl Telemetry {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            valid_id(&self.device_id) && valid_id(&self.room),
            "device_id and room must be 1–64 ASCII letters, digits, hyphens or underscores"
        );
        anyhow::ensure!(
            self.temperature_c.is_finite() && (-40.0..=85.0).contains(&self.temperature_c),
            "temperature_c must be between -40 and 85"
        );
        Ok(())
    }
}
pub fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum HeatingAction {
    Heat,
    Idle,
}
pub fn heating_action(temperature: f64, target: f64, deadband: f64) -> HeatingAction {
    if temperature < target - deadband {
        HeatingAction::Heat
    } else {
        HeatingAction::Idle
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn thermostat_boundary_and_input_validation() {
        assert_eq!(heating_action(18.0, 21.0, 0.5), HeatingAction::Heat);
        assert_eq!(heating_action(20.5, 21.0, 0.5), HeatingAction::Idle);
        assert!(!valid_id("../../living-room"));
        let reading = Telemetry {
            event_id: Uuid::new_v4(),
            device_id: "thermostat-1".into(),
            room: "living-room".into(),
            temperature_c: f64::NAN,
        };
        assert!(reading.validate().is_err());
    }
    #[test]
    fn malformed_config_is_rejected() {
        assert!(toml::from_str::<ServiceConfig>("name = 42").is_err());
    }
}
