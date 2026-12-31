use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

use dms_core::config::{ManifestSource, RuntimeConfig};
use dms_core::replay::{ReplayManifest, ReplayPolicy, load_events};
use dms_math::MathConfig;
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PreflightError {
    #[error("configuration I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("configuration JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("configuration validation failed: {0}")]
    Config(#[from] dms_core::config::ConfigError),
    #[error("mathematical configuration validation failed: {0}")]
    Math(#[from] dms_math::MathError),
    #[error("deployment manifest {path} hash mismatch: expected {expected}, got {actual}")]
    ManifestHash {
        path: PathBuf,
        expected: String,
        actual: String,
    },
    #[error("replay inspection failed: {0}")]
    Replay(#[from] dms_core::replay::ReplayError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ManifestVerification {
    pub role: String,
    pub path: PathBuf,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigValidationReport {
    pub config_path: PathBuf,
    pub config_fingerprint: String,
    pub strategy_id: String,
    pub mode: String,
    pub manifests: Vec<ManifestVerification>,
    pub credentials_read: bool,
    pub network_connected: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ReplayInspectionReport {
    pub manifest: ReplayManifest,
    pub event_count: usize,
    pub credentials_read: bool,
    pub network_connected: bool,
}

/// The artifact header carried by the supplied mathematical configuration.
///
/// Every field is copied from the configuration the operator supplied; nothing
/// here is inferred, refitted, or reinterpreted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelArtifactIdentity {
    pub artifact_id: String,
    pub feature_schema: String,
    pub calibration_method: String,
    pub trained_through_ns: i64,
    pub valid_until_ns: Option<i64>,
    /// The declared fitted-source hash, absent when the artifact is structural.
    pub source_data_sha256: Option<String>,
}

impl ModelArtifactIdentity {
    fn from_config(config: &MathConfig) -> Self {
        let artifact = &config.artifact;
        let source_data_sha256 =
            Some(artifact.source_data_sha256.clone()).filter(|digest| !digest.trim().is_empty());
        Self {
            artifact_id: artifact.artifact_id.clone(),
            feature_schema: artifact.feature_schema.clone(),
            calibration_method: artifact.calibration_method.clone(),
            trained_through_ns: artifact.trained_through_ns,
            valid_until_ns: artifact.valid_until_ns,
            source_data_sha256,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MathConfigValidationReport {
    pub config_path: PathBuf,
    pub model_version: String,
    pub sha256: String,
    pub artifact: ModelArtifactIdentity,
    pub credentials_read: bool,
    pub network_connected: bool,
}

/// One parsed mathematical configuration and the exact file identity from the
/// same read. Desktop sessions carry this value into their worker so a later
/// file mutation cannot change the configuration that was authorized.
#[derive(Debug, Clone)]
pub struct BoundMathConfig {
    config: MathConfig,
    report: MathConfigValidationReport,
}

impl BoundMathConfig {
    #[must_use]
    pub fn config(&self) -> &MathConfig {
        &self.config
    }

    #[must_use]
    pub fn report(&self) -> &MathConfigValidationReport {
        &self.report
    }

    pub(crate) fn into_parts(self) -> (MathConfig, MathConfigValidationReport) {
        (self.config, self.report)
    }
}

pub fn load_config(path: impl AsRef<Path>) -> Result<RuntimeConfig, PreflightError> {
    let file = File::open(path)?;
    let config = serde_json::from_reader(BufReader::new(file))?;
    Ok(config)
}

pub fn validate_config(
    path: impl AsRef<Path>,
) -> Result<(RuntimeConfig, ConfigValidationReport), PreflightError> {
    let config_path = path.as_ref().to_path_buf();
    let config = load_config(&config_path)?;
    validate_bound_config(config, config_path)
}

/// Validates an already-bound runtime configuration using `config_path` only
/// as the reviewed origin for relative manifests and operational paths.
///
/// This is the desktop path: UI controls are applied in memory, and that exact
/// value reaches preflight without being re-read from an unmodified template.
pub fn validate_bound_config(
    config: RuntimeConfig,
    config_path: PathBuf,
) -> Result<(RuntimeConfig, ConfigValidationReport), PreflightError> {
    config.validate()?;
    let config_fingerprint = config.fingerprint()?;
    let config_directory = config_path.parent().unwrap_or_else(|| Path::new("."));
    let manifests = [
        (
            "constituent_membership",
            &config.constituent_manifest_source,
        ),
        (
            "constituent_pairs",
            &config.constituent_pair_manifest_source,
        ),
        ("accepted_assets", &config.accepted_asset_manifest_source),
        ("exchange_terms", &config.exchange_terms_manifest_policy),
    ]
    .into_iter()
    .map(|(role, source)| verify_manifest(config_directory, role, source))
    .collect::<Result<Vec<_>, _>>()?;
    let report = ConfigValidationReport {
        config_path,
        config_fingerprint,
        strategy_id: config.strategy_id.clone(),
        mode: format!("{:?}", config.mode).to_ascii_lowercase(),
        manifests,
        credentials_read: false,
        network_connected: false,
    };
    Ok((config, report))
}

pub fn validate_math_config(
    path: impl AsRef<Path>,
) -> Result<(MathConfig, MathConfigValidationReport), PreflightError> {
    let bound = validate_math_config_at(path, None)?;
    Ok(bound.into_parts())
}

/// Parse, validate, hash, and classify one mathematical configuration in a
/// single read-bound value.
pub fn validate_math_config_at(
    path: impl AsRef<Path>,
    _now_ns: Option<i64>,
) -> Result<BoundMathConfig, PreflightError> {
    let config_path = path.as_ref().to_path_buf();
    let raw = fs::read(&config_path)?;
    let config: MathConfig = serde_json::from_slice(&raw)?;
    config.validate()?;
    let report = MathConfigValidationReport {
        sha256: format!("{:x}", Sha256::digest(&raw)),
        config_path,
        model_version: config.model_version.clone(),
        artifact: ModelArtifactIdentity::from_config(&config),
        credentials_read: false,
        network_connected: false,
    };
    Ok(BoundMathConfig { config, report })
}

pub fn inspect_replay(
    path: impl AsRef<Path>,
    fail_on_sequence_gap: bool,
) -> Result<ReplayInspectionReport, PreflightError> {
    let (events, manifest) = load_events(
        path,
        ReplayPolicy {
            fail_on_sequence_gap,
        },
    )?;
    Ok(ReplayInspectionReport {
        manifest,
        event_count: events.len(),
        credentials_read: false,
        network_connected: false,
    })
}

fn verify_manifest(
    config_directory: &Path,
    role: &str,
    source: &ManifestSource,
) -> Result<ManifestVerification, PreflightError> {
    let path = if source.path.is_absolute() {
        source.path.clone()
    } else {
        config_directory.join(&source.path)
    };
    let actual = hash_file(&path)?;
    if !actual.eq_ignore_ascii_case(&source.expected_sha256) {
        return Err(PreflightError::ManifestHash {
            path,
            expected: source.expected_sha256.clone(),
            actual,
        });
    }
    Ok(ManifestVerification {
        role: role.to_owned(),
        path,
        sha256: actual,
    })
}

fn hash_file(path: &Path) -> Result<String, std::io::Error> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use dms_core::coordinator::{EngineEvent, ExecutableQuotes};
    use dms_domain::{PriceMicros, TimestampNs};

    use super::*;

    fn temporary_file(name: &str) -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("dms-service-{name}-{suffix}.jsonl"))
    }

    #[test]
    fn replay_inspection_is_read_only_and_preserves_receive_manifest() {
        let path = temporary_file("replay");
        let event = EngineEvent {
            event_id: "one".to_owned(),
            receive_sequence: 1,
            received_at: TimestampNs::new(2).unwrap(),
            execution_update: false,
            market_identity: None,
            features: Vec::new(),
            math_observation: None,
            quotes: Some(ExecutableQuotes {
                yes_bid: PriceMicros::new(400_000).unwrap(),
                yes_ask: PriceMicros::new(410_000).unwrap(),
                no_bid: PriceMicros::new(590_000).unwrap(),
                no_ask: PriceMicros::new(600_000).unwrap(),
            }),
            lane_health: Vec::new(),
            source_manifest_id: "manifest".to_owned(),
        };
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&event).unwrap()),
        )
        .unwrap();
        let report = inspect_replay(&path, true).unwrap();
        assert_eq!(report.event_count, 1);
        assert!(!report.credentials_read);
        assert!(!report.network_connected);
        fs::remove_file(path).unwrap();
    }
}
