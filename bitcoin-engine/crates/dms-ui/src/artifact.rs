//! Non-secret math-config / model-artifact metadata projection.
//!
//! Loads and validates the configured `MathConfig` through the Rust boundary only.
//! Never exposes secrets, credentials, private keys, or fitted coefficient bodies to
//! the webview — only identity, provenance, and recorded-window facts.

use std::fs;
use std::path::{Path, PathBuf};

use dms_math::{MathConfig, ModelArtifact};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Compatibility presentation fields for the operator artifact-metadata pane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactReadinessPane {
    pub ready: bool,
    pub status_label: String,
    pub failure_code: Option<String>,
    pub failure_message: String,
    pub recovery_condition: String,
    pub math_config_path: Option<String>,
    pub math_config_sha256: Option<String>,
    pub calibrated_payload_sha256: Option<String>,
    pub artifact_id: Option<String>,
    pub feature_schema: Option<String>,
    pub calibration_method: Option<String>,
    pub provenance_label: Option<String>,
    pub trained_through_ns: Option<i64>,
    pub training_window_label: String,
    pub valid_until_ns: Option<i64>,
    pub valid_until_label: String,
    pub source_data_sha256: Option<String>,
    pub source_config_identity: Option<String>,
    pub model_version: Option<String>,
    pub note: String,
}

impl ArtifactReadinessPane {
    #[must_use]
    pub fn not_loaded(path: Option<&Path>) -> Self {
        Self {
            ready: false,
            status_label: "NOT_LOADED".to_owned(),
            failure_code: Some("ARTIFACT_NOT_LOADED".to_owned()),
            failure_message: "No math configuration has been inspected yet.".to_owned(),
            recovery_condition: "Save an operator profile with an absolute math_config_path, then inspect the artifact.".to_owned(),
            math_config_path: path.map(|value| value.display().to_string()),
            math_config_sha256: None,
            calibrated_payload_sha256: None,
            artifact_id: None,
            feature_schema: None,
            calibration_method: None,
            provenance_label: None,
            trained_through_ns: None,
            training_window_label: "UNAVAILABLE".to_owned(),
            valid_until_ns: None,
            valid_until_label: "UNAVAILABLE".to_owned(),
            source_data_sha256: None,
            source_config_identity: None,
            model_version: None,
            note: "Artifact metadata is Rust-owned; the webview never invents readiness.".to_owned(),
        }
    }
}

#[derive(Debug, Error)]
pub enum ArtifactError {
    #[error("math config path is invalid: {0}")]
    InvalidPath(String),
    #[error("math config I/O failed at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("math config JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("math config validation failed: {0}")]
    Validation(String),
}

/// Load and validate a math config, projecting only non-secret metadata facts.
pub fn inspect_math_artifact(
    path: &Path,
    _now_ns: Option<i64>,
) -> Result<ArtifactReadinessPane, ArtifactError> {
    if !path.is_absolute() {
        return Err(ArtifactError::InvalidPath(
            "math_config_path must be an absolute local path".to_owned(),
        ));
    }
    if path.as_os_str().is_empty() {
        return Err(ArtifactError::InvalidPath(
            "math_config_path must not be empty".to_owned(),
        ));
    }

    let raw = fs::read(path).map_err(|source| ArtifactError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let config: MathConfig = serde_json::from_slice(&raw)?;
    config
        .validate()
        .map_err(|error| ArtifactError::Validation(error.to_string()))?;
    let mut pane = project_ready_config(path, &config);
    pane.math_config_sha256 = Some(format!("{:x}", Sha256::digest(&raw)));
    Ok(pane)
}

/// Convert load/validate outcomes into a pane that always serializes, including failures.
#[must_use]
pub fn artifact_pane_from_result(
    path: Option<&Path>,
    result: Result<ArtifactReadinessPane, ArtifactError>,
) -> ArtifactReadinessPane {
    match result {
        Ok(pane) => pane,
        Err(error) => failure_pane(path, &error),
    }
}

/// Project a pre-validated config (tests and callers that already hold `MathConfig`).
#[must_use]
pub fn project_math_config(
    path: &Path,
    config: &MathConfig,
    _now_ns: Option<i64>,
) -> ArtifactReadinessPane {
    project_ready_config(path, config)
}

/// Project identity/window/expiry facts from already-parsed non-secret fields.
///
/// Used by tests and by callers that do not want to re-serialize a full `MathConfig`.
#[must_use]
pub fn project_artifact_facts(
    path: &Path,
    model_version: &str,
    artifact: &ModelArtifact,
    constituent_manifest_id: &str,
    pair_manifest_id: &str,
    _now_ns: Option<i64>,
) -> ArtifactReadinessPane {
    if let Some((code, message, recovery)) = identity_issue(artifact, model_version) {
        let mut pane = base_from_facts(
            path,
            model_version,
            artifact,
            constituent_manifest_id,
            pair_manifest_id,
        );
        pane.ready = false;
        "IDENTITY_FAILED".clone_into(&mut pane.status_label);
        pane.failure_code = Some(code.to_owned());
        message.clone_into(&mut pane.failure_message);
        recovery.clone_into(&mut pane.recovery_condition);
        "Identity failures are specific; they do not invent exchange or live readiness."
            .clone_into(&mut pane.note);
        return pane;
    }
    let mut pane = base_from_facts(
        path,
        model_version,
        artifact,
        constituent_manifest_id,
        pair_manifest_id,
    );
    pane.ready = false;
    "INSPECTED".clone_into(&mut pane.status_label);
    pane.failure_code = None;
    pane.failure_message.clear();
    "none".clone_into(&mut pane.recovery_condition);
    "Non-secret artifact metadata projected from the validated MathConfig; no entry-readiness decision is made."
        .clone_into(&mut pane.note);
    pane
}

fn project_ready_config(path: &Path, config: &MathConfig) -> ArtifactReadinessPane {
    project_artifact_facts(
        path,
        &config.model_version,
        &config.artifact,
        &config.constituent_manifest_id,
        &config.pair_manifest_id,
        None,
    )
}

fn base_from_facts(
    path: &Path,
    model_version: &str,
    artifact: &ModelArtifact,
    constituent_manifest_id: &str,
    pair_manifest_id: &str,
) -> ArtifactReadinessPane {
    ArtifactReadinessPane {
        ready: false,
        status_label: "UNKNOWN".to_owned(),
        failure_code: None,
        failure_message: String::new(),
        recovery_condition: String::new(),
        math_config_path: Some(path.display().to_string()),
        math_config_sha256: None,
        calibrated_payload_sha256: artifact
            .entry_calibration
            .as_ref()
            .map(|evidence| evidence.calibrated_math_payload_sha256.clone()),
        artifact_id: non_empty(&artifact.artifact_id),
        feature_schema: non_empty(&artifact.feature_schema),
        calibration_method: non_empty(&artifact.calibration_method),
        provenance_label: Some(provenance_label(artifact)),
        trained_through_ns: Some(artifact.trained_through_ns),
        training_window_label: training_window_label(artifact),
        valid_until_ns: artifact.valid_until_ns,
        valid_until_label: valid_until_label(artifact.valid_until_ns),
        source_data_sha256: Some(artifact.source_data_sha256.clone()),
        source_config_identity: Some(format!(
            "model_version={model_version} constituent_manifest={constituent_manifest_id} pair_manifest={pair_manifest_id} source_sha={}",
            if artifact.source_data_sha256.trim().is_empty() {
                "EMPTY_STRUCTURAL"
            } else {
                artifact.source_data_sha256.as_str()
            }
        )),
        model_version: non_empty(model_version),
        note: String::new(),
    }
}

fn identity_issue(
    artifact: &ModelArtifact,
    model_version: &str,
) -> Option<(&'static str, &'static str, &'static str)> {
    if artifact.artifact_id.trim().is_empty() {
        return Some((
            "ARTIFACT_IDENTITY_INVALID",
            "artifact_id is empty after MathConfig validation envelope.",
            "Supply a non-empty artifact_id that identifies the calibrated or structural bundle.",
        ));
    }
    if artifact.feature_schema.trim().is_empty() {
        return Some((
            "ARTIFACT_FEATURE_SCHEMA_INVALID",
            "feature_schema is empty.",
            "Set feature_schema to the reviewed schema identity (for example flagship-features-v3).",
        ));
    }
    if artifact.calibration_method.trim().is_empty() {
        return Some((
            "ARTIFACT_PROVENANCE_INVALID",
            "calibration_method (provenance) is empty.",
            "Record the calibration method that produced this artifact.",
        ));
    }
    if model_version.trim().is_empty() {
        return Some((
            "ARTIFACT_MODEL_VERSION_INVALID",
            "model_version is empty.",
            "Set model_version to the reviewed forward-calibrated or structural model identity.",
        ));
    }
    None
}

fn failure_pane(path: Option<&Path>, error: &ArtifactError) -> ArtifactReadinessPane {
    let (code, status, recovery) = match error {
        ArtifactError::InvalidPath(_) => (
            "ARTIFACT_PATH_INVALID",
            "PATH_INVALID",
            "Provide an absolute local math_config_path that exists on this machine.",
        ),
        ArtifactError::Io { .. } => (
            "ARTIFACT_IO_FAILED",
            "IO_FAILED",
            "Repair the math config path and ensure the operator can read the file.",
        ),
        ArtifactError::Json(_) => (
            "ARTIFACT_JSON_INVALID",
            "JSON_INVALID",
            "Repair MathConfig JSON so it deserializes to the reviewed schema.",
        ),
        ArtifactError::Validation(_) => (
            "ARTIFACT_VALIDATION_FAILED",
            "VALIDATION_FAILED",
            "Fix MathConfig validation errors (identity, weights, windows, provenance) without inventing readiness.",
        ),
    };
    ArtifactReadinessPane {
        ready: false,
        status_label: status.to_owned(),
        failure_code: Some(code.to_owned()),
        failure_message: error.to_string(),
        recovery_condition: recovery.to_owned(),
        math_config_path: path.map(|value| value.display().to_string()),
        math_config_sha256: None,
        calibrated_payload_sha256: None,
        artifact_id: None,
        feature_schema: None,
        calibration_method: None,
        provenance_label: None,
        trained_through_ns: None,
        training_window_label: "UNAVAILABLE".to_owned(),
        valid_until_ns: None,
        valid_until_label: "UNAVAILABLE".to_owned(),
        source_data_sha256: None,
        source_config_identity: None,
        model_version: None,
        note: "Specific readiness failures are projected for the operator; secrets are never loaded here.".to_owned(),
    }
}

fn provenance_label(artifact: &ModelArtifact) -> String {
    if artifact.source_data_sha256.trim().is_empty() {
        format!(
            "method={} source_sha=EMPTY_STRUCTURAL",
            artifact.calibration_method
        )
    } else {
        format!(
            "method={} source_sha={}",
            artifact.calibration_method, artifact.source_data_sha256
        )
    }
}

fn training_window_label(artifact: &ModelArtifact) -> String {
    match artifact.valid_until_ns {
        Some(until) => format!(
            "trained_through_ns={} .. valid_until_ns={}",
            artifact.trained_through_ns, until
        ),
        None => format!(
            "trained_through_ns={} .. valid_until_ns=NONE",
            artifact.trained_through_ns
        ),
    }
}

fn valid_until_label(value: Option<i64>) -> String {
    value.map_or_else(|| "NONE".to_owned(), |ns| format!("{ns} ns"))
}

fn non_empty(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn write_temp(name: &str, body: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        path.push(format!("dms-ui-artifact-{name}-{stamp}.json"));
        let mut file = fs::File::create(&path).expect("create temp");
        file.write_all(body.as_bytes()).expect("write temp");
        path
    }

    #[test]
    fn invalid_relative_path_is_specific() {
        let result = inspect_math_artifact(Path::new("relative/math.json"), None);
        let pane = artifact_pane_from_result(Some(Path::new("relative/math.json")), result);
        assert!(!pane.ready);
        assert_eq!(pane.failure_code.as_deref(), Some("ARTIFACT_PATH_INVALID"));
        assert_eq!(pane.status_label, "PATH_INVALID");
    }

    #[test]
    fn missing_file_is_specific_io_failure() {
        let path = std::env::temp_dir().join(format!(
            "dms-ui-missing-artifact-{}.json",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos())
        ));
        let result = inspect_math_artifact(&path, None);
        let pane = artifact_pane_from_result(Some(&path), result);
        assert!(!pane.ready);
        assert_eq!(pane.failure_code.as_deref(), Some("ARTIFACT_IO_FAILED"));
    }

    #[test]
    fn invalid_json_is_specific() {
        let path = write_temp("bad-json", "{not-json");
        let result = inspect_math_artifact(&path, None);
        let pane = artifact_pane_from_result(Some(&path), result);
        let _ = fs::remove_file(&path);
        assert!(!pane.ready);
        assert_eq!(pane.failure_code.as_deref(), Some("ARTIFACT_JSON_INVALID"));
    }

    #[test]
    fn not_loaded_pane_serializes() {
        let pane = ArtifactReadinessPane::not_loaded(None);
        let json = serde_json::to_value(&pane).expect("json");
        assert_eq!(json["status_label"], "NOT_LOADED");
        assert_eq!(json["ready"], false);
    }

    fn sample_artifact(valid_until_ns: Option<i64>) -> ModelArtifact {
        ModelArtifact {
            artifact_id: "art-1".to_owned(),
            feature_schema: "flagship-features-v3".to_owned(),
            calibration_method: "test-replay-fit-v1".to_owned(),
            trained_through_ns: 10,
            valid_until_ns,
            source_data_sha256: "c".repeat(64),
            entry_calibration: None,
        }
    }

    #[test]
    fn recorded_window_is_metadata_not_a_readiness_decision() {
        let path = Path::new("C:\\tmp\\math.json");
        let pane = project_artifact_facts(
            path,
            "test-model",
            &sample_artifact(Some(100)),
            "constituents",
            "pairs",
            Some(200),
        );
        assert!(!pane.ready);
        assert_eq!(pane.failure_code, None);
        assert_eq!(pane.status_label, "INSPECTED");
        assert_eq!(pane.artifact_id.as_deref(), Some("art-1"));
        assert_eq!(pane.valid_until_ns, Some(100));
        assert!(
            pane.provenance_label
                .as_ref()
                .is_some_and(|p| p.contains("test-replay-fit-v1"))
        );
        assert!(
            pane.source_config_identity
                .as_ref()
                .is_some_and(|s| s.contains("constituents"))
        );
        let json = serde_json::to_value(&pane).expect("json");
        assert_eq!(json["status_label"], "INSPECTED");
    }

    #[test]
    fn structural_artifact_metadata_is_visible_without_a_readiness_decision() {
        let path = Path::new("C:\\tmp\\math.json");
        let mut artifact = sample_artifact(None);
        artifact.calibration_method = "structural-uncalibrated".to_owned();
        artifact.trained_through_ns = 0;
        artifact.source_data_sha256.clear();
        let pane =
            project_artifact_facts(path, "test-model", &artifact, "constituents", "pairs", None);
        assert!(!pane.ready);
        assert_eq!(pane.status_label, "INSPECTED");
        assert_eq!(pane.failure_code, None);
        assert_eq!(pane.artifact_id.as_deref(), Some("art-1"));
    }

    #[test]
    fn identity_failure_is_specific_for_empty_artifact_id() {
        let path = Path::new("C:\\tmp\\math.json");
        let mut artifact = sample_artifact(None);
        artifact.artifact_id.clear();
        let pane =
            project_artifact_facts(path, "test-model", &artifact, "constituents", "pairs", None);
        assert!(!pane.ready);
        assert_eq!(
            pane.failure_code.as_deref(),
            Some("ARTIFACT_IDENTITY_INVALID")
        );
        assert_eq!(pane.status_label, "IDENTITY_FAILED");
    }

    #[test]
    fn inspected_artifact_projects_identity_fields() {
        let path = Path::new("C:\\tmp\\math.json");
        let pane = project_artifact_facts(
            path,
            "test-model",
            &sample_artifact(Some(9_999)),
            "constituents",
            "pairs",
            Some(100),
        );
        assert!(!pane.ready);
        assert_eq!(pane.status_label, "INSPECTED");
        assert_eq!(pane.model_version.as_deref(), Some("test-model"));
        assert_eq!(pane.feature_schema.as_deref(), Some("flagship-features-v3"));
        assert!(pane.training_window_label.contains("trained_through_ns=10"));
    }
}
