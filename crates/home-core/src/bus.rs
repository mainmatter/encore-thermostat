use crate::{ExposeSecret, Reading, SecretString};
use anyhow::Context;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

#[derive(Debug, Clone, Serialize, Deserialize)]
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
