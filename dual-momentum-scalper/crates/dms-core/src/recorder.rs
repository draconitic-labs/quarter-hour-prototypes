//! Append-only critical evidence journal with a hash chain.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use dms_domain::{DecisionRecord, TimestampNs};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const GENESIS_HASH: &str = "GENESIS";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum JournalPayload {
    RawFrame(RawFrameRecord),
    OversizedRawFrame(OversizedRawFrameRecord),
    NormalizedEvent(NormalizedEventRecord),
    Decision(Box<DecisionRecord>),
    Lifecycle(serde_json::Value),
    Order(serde_json::Value),
    Reconciliation(serde_json::Value),
    HealthChange(serde_json::Value),
    ObservationSuppression(crate::state_assembler::ObservationSuppressionFact),
    OfficialRelayFrontier(crate::state_assembler::OfficialRelayFrontier),
    Manifest(serde_json::Value),
    CriticalGap(CriticalGap),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawFrameRecord {
    pub source_id: String,
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub wire_encoding: WireEncoding,
    pub payload_base64: String,
}

/// A decoded, schema-validated event with enough provenance to reconnect it to
/// the exact raw wire record that produced it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedEventRecord {
    pub schema_version: u16,
    pub global_receive_sequence: u64,
    pub source_id: String,
    pub connection_id: String,
    pub source_receive_sequence: u64,
    pub received_at: TimestampNs,
    pub event_type: String,
    pub payload: serde_json::Value,
}

/// Bounded forensic evidence for a wire frame that exceeded the configured
/// in-memory/raw-journal payload limit. The full payload is deliberately not
/// copied into the journal, but its exact length and SHA-256 preserve identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OversizedRawFrameRecord {
    pub source_id: String,
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub wire_encoding: WireEncoding,
    pub payload_bytes: usize,
    pub payload_sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireEncoding {
    TextUtf8,
    Binary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CriticalGap {
    pub start_sequence: u64,
    pub end_sequence: u64,
    pub started_at: TimestampNs,
    pub ended_at: TimestampNs,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalEnvelope {
    pub journal_sequence: u64,
    pub recorded_at: TimestampNs,
    pub previous_hash: String,
    pub payload_hash: String,
    pub payload: JournalPayload,
}

#[derive(Debug, Error)]
pub enum RecorderError {
    #[error("critical journal I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("critical journal serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("critical journal is corrupt at line {line}: {reason}")]
    Corrupt { line: usize, reason: String },
    #[error("critical journal parent does not exist: {0}")]
    MissingParent(PathBuf),
}

pub trait CriticalRecorder {
    fn append(
        &mut self,
        recorded_at: TimestampNs,
        payload: JournalPayload,
    ) -> Result<JournalEnvelope, RecorderError>;
}

#[derive(Debug)]
pub struct FileCriticalRecorder {
    path: PathBuf,
    file: File,
    next_sequence: u64,
    previous_hash: String,
    sync_each_record: bool,
}

impl FileCriticalRecorder {
    pub fn open(path: impl AsRef<Path>, sync_each_record: bool) -> Result<Self, RecorderError> {
        let path = path.as_ref().to_path_buf();
        let parent = path
            .parent()
            .filter(|value| !value.as_os_str().is_empty())
            .ok_or_else(|| RecorderError::MissingParent(path.clone()))?;
        fs::create_dir_all(parent)?;
        let (next_sequence, previous_hash) = verify_file(&path)?;
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            file,
            next_sequence,
            previous_hash,
            sync_each_record,
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub const fn next_sequence(&self) -> u64 {
        self.next_sequence
    }
}

impl CriticalRecorder for FileCriticalRecorder {
    fn append(
        &mut self,
        recorded_at: TimestampNs,
        payload: JournalPayload,
    ) -> Result<JournalEnvelope, RecorderError> {
        let payload_bytes = serde_json::to_vec(&payload)?;
        let payload_hash = format!("{:x}", Sha256::digest(payload_bytes));
        let envelope = JournalEnvelope {
            journal_sequence: self.next_sequence,
            recorded_at,
            previous_hash: self.previous_hash.clone(),
            payload_hash,
            payload,
        };
        let encoded = serde_json::to_vec(&envelope)?;
        self.file.write_all(&encoded)?;
        self.file.write_all(b"\n")?;
        self.file.flush()?;
        if self.sync_each_record {
            self.file.sync_data()?;
        }
        self.previous_hash = envelope_hash(&envelope)?;
        self.next_sequence = self.next_sequence.saturating_add(1);
        Ok(envelope)
    }
}

pub fn read_verified(path: impl AsRef<Path>) -> Result<Vec<JournalEnvelope>, RecorderError> {
    if !path.as_ref().exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let mut previous_hash = GENESIS_HASH.to_owned();
    let mut expected_sequence = 0_u64;
    let mut records = Vec::new();
    for (index, line) in BufReader::new(file).lines().enumerate() {
        let line = line?;
        let envelope: JournalEnvelope =
            serde_json::from_str(&line).map_err(|error| RecorderError::Corrupt {
                line: index + 1,
                reason: error.to_string(),
            })?;
        verify_envelope(&envelope, expected_sequence, &previous_hash, index + 1)?;
        previous_hash = envelope_hash(&envelope)?;
        expected_sequence = expected_sequence.saturating_add(1);
        records.push(envelope);
    }
    Ok(records)
}

fn verify_file(path: &Path) -> Result<(u64, String), RecorderError> {
    let records = read_verified(path)?;
    let next_sequence = records
        .last()
        .map_or(0, |record| record.journal_sequence.saturating_add(1));
    let previous_hash = records
        .last()
        .map(envelope_hash)
        .transpose()?
        .unwrap_or_else(|| GENESIS_HASH.to_owned());
    Ok((next_sequence, previous_hash))
}

fn verify_envelope(
    envelope: &JournalEnvelope,
    expected_sequence: u64,
    previous_hash: &str,
    line: usize,
) -> Result<(), RecorderError> {
    if envelope.journal_sequence != expected_sequence {
        return Err(RecorderError::Corrupt {
            line,
            reason: format!(
                "expected sequence {expected_sequence}, got {}",
                envelope.journal_sequence
            ),
        });
    }
    if envelope.previous_hash != previous_hash {
        return Err(RecorderError::Corrupt {
            line,
            reason: "previous hash does not match".to_owned(),
        });
    }
    let payload_hash = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&envelope.payload)?)
    );
    if envelope.payload_hash != payload_hash {
        return Err(RecorderError::Corrupt {
            line,
            reason: "payload hash does not match".to_owned(),
        });
    }
    Ok(())
}

fn envelope_hash(envelope: &JournalEnvelope) -> Result<String, RecorderError> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(envelope)?)
    ))
}

#[derive(Debug)]
pub struct NoncriticalTelemetry<T> {
    values: VecDeque<T>,
    capacity: usize,
    dropped: u64,
}

impl<T> NoncriticalTelemetry<T> {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            values: VecDeque::with_capacity(capacity),
            capacity,
            dropped: 0,
        }
    }

    pub fn push(&mut self, value: T) {
        if self.capacity == 0 {
            self.dropped = self.dropped.saturating_add(1);
            return;
        }
        if self.values.len() == self.capacity {
            self.values.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
        self.values.push_back(value);
    }

    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.values.iter()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn temporary_journal() -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("dms-journal-{unique}.jsonl"))
    }

    #[test]
    fn critical_journal_reopens_with_a_verified_hash_chain() {
        let path = temporary_journal();
        {
            let mut recorder = FileCriticalRecorder::open(&path, true).unwrap();
            recorder
                .append(
                    TimestampNs::new(10).unwrap(),
                    JournalPayload::Manifest(serde_json::json!({"id": "source-v1"})),
                )
                .unwrap();
            recorder
                .append(
                    TimestampNs::new(20).unwrap(),
                    JournalPayload::HealthChange(serde_json::json!({"status": "degraded"})),
                )
                .unwrap();
        }
        let mut reopened = FileCriticalRecorder::open(&path, true).unwrap();
        let record = reopened
            .append(
                TimestampNs::new(30).unwrap(),
                JournalPayload::HealthChange(serde_json::json!({"status": "recovered"})),
            )
            .unwrap();
        assert_eq!(record.journal_sequence, 2);
        assert_eq!(read_verified(&path).unwrap().len(), 3);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn critical_gap_is_an_explicit_unusable_interval() {
        let gap = CriticalGap {
            start_sequence: 10,
            end_sequence: 12,
            started_at: TimestampNs::new(100).unwrap(),
            ended_at: TimestampNs::new(120).unwrap(),
            reason: "storage unavailable".to_owned(),
        };
        assert_eq!(gap.end_sequence - gap.start_sequence + 1, 3);
    }

    #[test]
    fn noncritical_overflow_is_counted() {
        let mut telemetry = NoncriticalTelemetry::new(2);
        telemetry.push(1);
        telemetry.push(2);
        telemetry.push(3);
        assert_eq!(telemetry.iter().copied().collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(telemetry.dropped(), 1);
    }
}
