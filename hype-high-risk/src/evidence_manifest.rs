use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetInterval {
    pub start: String,
    pub end: String,
    pub market_generations: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceCommand {
    pub command: String,
    pub result: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceManifest {
    pub manifest_schema_version: u16,
    pub phase: String,
    pub code_revision: String,
    pub source_schema_versions: BTreeMap<String, String>,
    pub configuration_sha256: String,
    pub dataset_interval: DatasetInterval,
    pub label_version: String,
    pub model_versions: BTreeMap<String, String>,
    pub commands: Vec<EvidenceCommand>,
    pub artifact_sha256: BTreeMap<String, String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum EvidenceManifestError {
    #[error("{0} must not be empty")]
    EmptyField(&'static str),
    #[error("{0} must be a lowercase 64-character SHA-256 value")]
    InvalidSha256(&'static str),
    #[error("at least one verification command is required")]
    MissingCommands,
    #[error("at least one checksummed artifact is required")]
    MissingArtifacts,
}

impl EvidenceManifest {
    pub fn validate(&self) -> Result<(), EvidenceManifestError> {
        require_text(&self.phase, "phase")?;
        require_text(&self.code_revision, "code_revision")?;
        require_text(&self.dataset_interval.start, "dataset_interval.start")?;
        require_text(&self.dataset_interval.end, "dataset_interval.end")?;
        require_text(&self.label_version, "label_version")?;
        validate_sha256(&self.configuration_sha256, "configuration_sha256")?;
        if self.commands.is_empty() {
            return Err(EvidenceManifestError::MissingCommands);
        }
        if self.artifact_sha256.is_empty() {
            return Err(EvidenceManifestError::MissingArtifacts);
        }
        for command in &self.commands {
            require_text(&command.command, "commands.command")?;
            require_text(&command.result, "commands.result")?;
        }
        for hash in self.artifact_sha256.values() {
            validate_sha256(hash, "artifact_sha256")?;
        }
        Ok(())
    }
}

fn require_text(value: &str, field: &'static str) -> Result<(), EvidenceManifestError> {
    if value.trim().is_empty() {
        return Err(EvidenceManifestError::EmptyField(field));
    }
    Ok(())
}

fn validate_sha256(value: &str, field: &'static str) -> Result<(), EvidenceManifestError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(EvidenceManifestError::InvalidSha256(field));
    }
    Ok(())
}
