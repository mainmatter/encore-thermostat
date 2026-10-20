use crate::{ExposeSecret, Reading, SecretString, load_secret};
use anyhow::Context;
use async_nats::jetstream::{self, consumer, stream};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

pub const STREAM: &str = "HOME_TELEMETRY";
pub const TOPIC: &str = "home.telemetry";
pub const SUBSCRIPTION: &str = "heating-rules";

#[derive(Serialize, Deserialize)]
pub struct Envelope {
    pub reading: Reading,
    pub traceparent: String,
    pub signature: String,
}
impl Envelope {
    fn bytes(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(&(&self.reading, &self.traceparent))?)
    }
    pub fn sign(reading: Reading, traceparent: String, key: &SecretString) -> anyhow::Result<Self> {
        let mut result = Self {
            reading,
            traceparent,
            signature: String::new(),
        };
        let mut mac = Hmac::<Sha256>::new_from_slice(key.expose_secret().as_bytes())?;
        mac.update(&result.bytes()?);
        result.signature = hex::encode(mac.finalize().into_bytes());
        Ok(result)
    }
    pub fn verify(&self, key: &SecretString) -> anyhow::Result<()> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key.expose_secret().as_bytes())?;
        mac.update(&self.bytes()?);
        mac.verify_slice(&hex::decode(&self.signature)?)
            .context("invalid event signature")
    }
}

pub async fn connect() -> anyhow::Result<(async_nats::Client, jetstream::Context)> {
    let client = async_nats::ConnectOptions::with_user_and_password(
        crate::required("NATS_USERNAME")?,
        load_secret("NATS_PASSWORD")?.expose_secret().to_owned(),
    )
    .connect(crate::required("NATS_URL")?)
    .await?;
    let js = jetstream::new(client.clone());
    js.get_or_create_stream(stream::Config {
        name: STREAM.into(),
        subjects: vec![TOPIC.into()],
        max_age: std::time::Duration::from_secs(7 * 86400),
        ..Default::default()
    })
    .await?;
    Ok((client, js))
}

pub async fn subscription(js: &jetstream::Context) -> anyhow::Result<consumer::PullConsumer> {
    Ok(js
        .get_stream(STREAM)
        .await?
        .get_or_create_consumer(
            SUBSCRIPTION,
            consumer::pull::Config {
                durable_name: Some(SUBSCRIPTION.into()),
                filter_subject: TOPIC.into(),
                ack_policy: consumer::AckPolicy::Explicit,
                max_ack_pending: 1,
                ack_wait: std::time::Duration::from_secs(60),
                ..Default::default()
            },
        )
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signed_events_detect_tampering_and_key_mismatch() {
        // A test-only key, never an application default.
        let key = SecretString::from("test-signing-key");
        let reading = Reading {
            event_id: uuid::Uuid::new_v4(),
            sequence: 1,
            device_id: "sensor".into(),
            room: "kitchen".into(),
            temperature_c: 18.0,
            observed_at: chrono::Utc::now(),
        };
        let mut event = Envelope::sign(reading, String::new(), &key).unwrap();
        event.verify(&key).unwrap();
        assert!(event.verify(&SecretString::from("different")).is_err());
        event.reading.temperature_c = 99.0;
        assert!(event.verify(&key).is_err());
    }
}
