use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use rand::rngs::OsRng;
use reqwest::Method;
use rsa::RsaPrivateKey;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey;
use serde::Deserialize;
use serde_json::Value;
use sha2::Sha256;
use signature::{RandomizedSigner, SignatureEncoding};
use thiserror::Error;

#[derive(Debug, Clone)]
pub struct CredentialConfig {
    pub credential_dir: PathBuf,
    pub key_id: Option<String>,
    pub private_key_path: Option<PathBuf>,
}

#[derive(Debug, Error)]
pub enum CredentialError {
    #[error("credential file is not readable")]
    Io(#[from] std::io::Error),
    #[error("credential metadata is invalid")]
    Metadata,
    #[error("private key is not a supported PEM RSA key")]
    PrivateKey,
    #[error("system time is before the Unix epoch")]
    Clock,
}

pub struct CredentialMaterial {
    pub key_id: String,
    private_key: RsaPrivateKey,
}

impl std::fmt::Debug for CredentialMaterial {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CredentialMaterial")
            .field("key_id", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl CredentialConfig {
    #[must_use]
    pub fn for_profile_dir(credential_dir: impl Into<PathBuf>) -> Self {
        Self {
            credential_dir: credential_dir.into(),
            key_id: None,
            private_key_path: None,
        }
    }

    #[must_use]
    pub fn with_environment_overrides(mut self) -> Self {
        if let Ok(value) = std::env::var("KALSHI_API_KEY_ID") {
            self.key_id = Some(value);
        }
        if let Ok(value) = std::env::var("KALSHI_PRIVATE_KEY_PATH") {
            self.private_key_path = Some(PathBuf::from(value));
        }
        self
    }

    #[must_use]
    pub fn resolved_private_key_path(&self) -> PathBuf {
        self.private_key_path.clone().unwrap_or_else(|| {
            self.credential_dir
                .join("kalshi-production-write-private-key.pem")
        })
    }

    #[must_use]
    pub fn resolved_metadata_path(&self) -> PathBuf {
        self.credential_dir
            .join("kalshi-production-write-credential.json")
    }
}

impl CredentialMaterial {
    pub fn load(config: &CredentialConfig) -> Result<Self, CredentialError> {
        let metadata_path = config.resolved_metadata_path();
        let metadata = std::fs::read_to_string(&metadata_path)?;
        let metadata_value: Value =
            serde_json::from_str(&metadata).map_err(|_| CredentialError::Metadata)?;
        let key_id = config
            .key_id
            .clone()
            .or_else(|| metadata_key_id(&metadata_value))
            .ok_or(CredentialError::Metadata)?;
        let key_bytes = std::fs::read(config.resolved_private_key_path())?;
        let key_text = std::str::from_utf8(&key_bytes).map_err(|_| CredentialError::PrivateKey)?;
        let private_key = RsaPrivateKey::from_pkcs8_pem(key_text)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(key_text))
            .map_err(|_| CredentialError::PrivateKey)?;
        Ok(Self {
            key_id,
            private_key,
        })
    }

    pub fn sign(
        &self,
        method: &Method,
        path: &str,
        timestamp_ms: i64,
    ) -> Result<SignedHeaders, CredentialError> {
        let timestamp = timestamp_ms.to_string();
        let message = signing_message(&timestamp, method.as_str(), path);
        let signing_key = SigningKey::<Sha256>::new_with_salt_len(self.private_key.clone(), 32);
        let signature = signing_key.sign_with_rng(&mut OsRng, message.as_bytes());
        Ok(SignedHeaders {
            key_id: self.key_id.clone(),
            timestamp,
            signature: BASE64.encode(signature.to_bytes()),
        })
    }

    pub fn sign_now(&self, method: &Method, path: &str) -> Result<SignedHeaders, CredentialError> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| CredentialError::Clock)?
            .as_millis();
        let timestamp_ms = i64::try_from(timestamp).map_err(|_| CredentialError::Clock)?;
        self.sign(method, path, timestamp_ms)
    }
}

fn metadata_key_id(value: &Value) -> Option<String> {
    #[derive(Deserialize)]
    struct Metadata {
        #[serde(alias = "key_id", alias = "api_key_id", alias = "apiKeyId")]
        id: Option<String>,
    }
    serde_json::from_value::<Metadata>(value.clone())
        .ok()
        .and_then(|metadata| metadata.id)
        .or_else(|| {
            value
                .get("key_id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
        .or_else(|| {
            value
                .get("api_key_id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedHeaders {
    pub key_id: String,
    pub timestamp: String,
    pub signature: String,
}

impl SignedHeaders {
    #[must_use]
    pub fn as_map(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("KALSHI-ACCESS-KEY".to_owned(), self.key_id.clone()),
            ("KALSHI-ACCESS-SIGNATURE".to_owned(), self.signature.clone()),
            ("KALSHI-ACCESS-TIMESTAMP".to_owned(), self.timestamp.clone()),
        ])
    }
}

#[must_use]
pub fn signing_message(timestamp: &str, method: &str, path: &str) -> String {
    let path_without_query = path.split('?').next().unwrap_or(path);
    format!("{timestamp}{method}{path_without_query}")
}

#[allow(dead_code)]
fn _path_is_absolute(path: &Path) -> bool {
    path.is_absolute()
}

#[cfg(test)]
mod tests {
    use super::signing_message;

    #[test]
    fn signature_material_strips_query_without_separators() {
        assert_eq!(
            signing_message("1700", "GET", "/trade-api/v2/markets?status=open"),
            "1700GET/trade-api/v2/markets"
        );
    }
}
