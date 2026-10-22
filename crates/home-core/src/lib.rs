pub mod bus;
pub mod runtime;

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
pub use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

/// Secret storage whose bytes are cleared when the final snapshot is dropped.
#[derive(Clone)]
pub struct ProtectedSecret(SecretString);
impl encore::secrets::SecretValue for ProtectedSecret {
    fn from_bytes(bytes: &[u8]) -> Result<Self, encore::Error> {
        let value = std::str::from_utf8(bytes)
            .map_err(|_| encore::Error::internal("secret is not UTF-8"))?;
        if value.trim().is_empty() {
            return Err(encore::Error::internal("secret must not be empty"));
        }
        Ok(Self(SecretString::from(value)))
    }
}
impl ProtectedSecret {
    pub fn expose(&self) -> &SecretString {
        &self.0
    }
}

/// Shared credentials are declared once; service-local reads record each consumer.
pub static INTERNAL_TOKEN: encore::secrets::SharedSecret<ProtectedSecret> =
    encore::secrets::SharedSecret::new("HouseInternalToken");
pub static SIGNING_KEY: encore::secrets::SharedSecret<ProtectedSecret> =
    encore::secrets::SharedSecret::new("HouseEventSigningKey");

pub fn authorize(headers: &axum::http::HeaderMap, secret: &SecretString) -> Result<(), ApiError> {
    let expected = format!("Bearer {}", secret.expose_secret());
    let supplied = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    // Compare fixed-length MACs instead of branching on secret characters.
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.expose_secret().as_bytes()).expect("HMAC key");
    mac.update(expected.as_bytes());
    let digest = mac.finalize().into_bytes();
    let mut check =
        Hmac::<Sha256>::new_from_slice(secret.expose_secret().as_bytes()).expect("HMAC key");
    check.update(supplied.as_bytes());
    check
        .verify_slice(&digest)
        .map_err(|_| ApiError::new(StatusCode::UNAUTHORIZED, "invalid bearer token"))
}

#[derive(Debug)]
pub struct ApiError(StatusCode, String);
impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.0, self.1)
    }
}
impl std::error::Error for ApiError {}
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
        tracing::error!(error = %error, "request failed");
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
    }
}
impl From<encore::Error> for ApiError {
    fn from(error: encore::Error) -> Self {
        anyhow::Error::from(error).into()
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({"error": self.1}))).into_response()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
}
