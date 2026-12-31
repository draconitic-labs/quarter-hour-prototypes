//! Append-only critical evidence journal with a hash chain.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use dms_domain::{DecisionRecord, TimestampNs};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const GENESIS_HASH: &str = "GENESIS";
const COMPRESSED_JSON_SCHEMA_VERSION: u16 = 1;
const DERIVED_ZSTD_LEVEL: i32 = -3;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum JournalPayload {
    RawFrame(RawFrameRecord),
    OversizedRawFrame(OversizedRawFrameRecord),
    NormalizedEvent(NormalizedEventRecord),
    Decision(Box<DecisionRecord>),
    CompressedDecision(CompressedJsonRecord),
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalTerminalEvidence {
    pub record_count: u64,
    pub terminal_hash: String,
}

/// A lossless, independently decodable JSON record used for deterministic
/// derivatives whose expanded representation is too large for the live hot path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompressedJsonRecord {
    pub schema_version: u16,
    pub record_type: String,
    pub codec: String,
    pub uncompressed_bytes: u64,
    pub uncompressed_sha256: String,
    pub payload_base64: String,
}

impl CompressedJsonRecord {
    pub fn compressor() -> Result<zstd::bulk::Compressor<'static>, RecorderError> {
        Ok(zstd::bulk::Compressor::new(DERIVED_ZSTD_LEVEL)?)
    }

    pub fn encode<T: Serialize>(
        compressor: &mut zstd::bulk::Compressor<'static>,
        record_type: &str,
        value: &T,
    ) -> Result<Self, RecorderError> {
        let uncompressed = serde_json::to_vec(value)?;
        let uncompressed_sha256 = format!("{:x}", Sha256::digest(&uncompressed));
        let compressed = compressor.compress(&uncompressed)?;
        Ok(Self {
            schema_version: COMPRESSED_JSON_SCHEMA_VERSION,
            record_type: record_type.to_owned(),
            codec: "zstd".to_owned(),
            uncompressed_bytes: u64::try_from(uncompressed.len()).unwrap_or(u64::MAX),
            uncompressed_sha256,
            payload_base64: BASE64.encode(compressed),
        })
    }

    pub fn decode<T: DeserializeOwned>(&self, expected_type: &str) -> Result<T, RecorderError> {
        if self.schema_version != COMPRESSED_JSON_SCHEMA_VERSION {
            return Err(RecorderError::Compressed(format!(
                "unsupported compressed JSON schema version {}",
                self.schema_version
            )));
        }
        if self.record_type != expected_type {
            return Err(RecorderError::Compressed(format!(
                "expected compressed record type {expected_type}, got {}",
                self.record_type
            )));
        }
        if self.codec != "zstd" {
            return Err(RecorderError::Compressed(format!(
                "unsupported compressed JSON codec {}",
                self.codec
            )));
        }
        let expected_bytes = usize::try_from(self.uncompressed_bytes).map_err(|_| {
            RecorderError::Compressed("uncompressed byte count exceeds usize".to_owned())
        })?;
        let compressed = BASE64.decode(&self.payload_base64).map_err(|error| {
            RecorderError::Compressed(format!("compressed payload is not valid base64: {error}"))
        })?;
        let uncompressed = zstd::bulk::decompress(&compressed, expected_bytes)?;
        if uncompressed.len() != expected_bytes {
            return Err(RecorderError::Compressed(format!(
                "expected {expected_bytes} uncompressed bytes, got {}",
                uncompressed.len()
            )));
        }
        let actual_sha256 = format!("{:x}", Sha256::digest(&uncompressed));
        if actual_sha256 != self.uncompressed_sha256 {
            return Err(RecorderError::Compressed(
                "uncompressed payload SHA-256 mismatch".to_owned(),
            ));
        }
        Ok(serde_json::from_slice(&uncompressed)?)
    }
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
    #[error("compressed critical journal payload is invalid: {0}")]
    Compressed(String),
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
    sync_interval: Option<Duration>,
    last_sync: Instant,
}

pub struct CompressedDecisionRecorder {
    inner: FileCriticalRecorder,
    compressor: zstd::bulk::Compressor<'static>,
}

impl CompressedDecisionRecorder {
    pub fn open(path: impl AsRef<Path>, sync_each_record: bool) -> Result<Self, RecorderError> {
        Ok(Self {
            inner: FileCriticalRecorder::open(path, sync_each_record)?,
            compressor: CompressedJsonRecord::compressor()?,
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        self.inner.path()
    }
}

impl CriticalRecorder for CompressedDecisionRecorder {
    fn append(
        &mut self,
        recorded_at: TimestampNs,
        payload: JournalPayload,
    ) -> Result<JournalEnvelope, RecorderError> {
        let payload = match payload {
            JournalPayload::Decision(decision) => JournalPayload::CompressedDecision(
                CompressedJsonRecord::encode(&mut self.compressor, "decision", decision.as_ref())?,
            ),
            other => other,
        };
        self.inner.append(recorded_at, payload)
    }
}

impl FileCriticalRecorder {
    pub fn open(path: impl AsRef<Path>, sync_each_record: bool) -> Result<Self, RecorderError> {
        Self::open_with_sync_policy(path, sync_each_record, None)
    }

    pub fn open_periodic(
        path: impl AsRef<Path>,
        sync_interval: Duration,
    ) -> Result<Self, RecorderError> {
        Self::open_with_sync_policy(path, false, Some(sync_interval))
    }

    fn open_with_sync_policy(
        path: impl AsRef<Path>,
        sync_each_record: bool,
        sync_interval: Option<Duration>,
    ) -> Result<Self, RecorderError> {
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
            sync_interval,
            last_sync: Instant::now(),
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
        let payload_hash = format!("{:x}", Sha256::digest(&payload_bytes));
        let previous_hash = self.previous_hash.clone();
        let envelope = JournalEnvelope {
            journal_sequence: self.next_sequence,
            recorded_at,
            previous_hash: previous_hash.clone(),
            payload_hash,
            payload,
        };
        #[derive(Serialize)]
        struct EnvelopePrefix<'a> {
            journal_sequence: u64,
            recorded_at: TimestampNs,
            previous_hash: &'a str,
            payload_hash: &'a str,
        }
        let mut encoded = serde_json::to_vec(&EnvelopePrefix {
            journal_sequence: envelope.journal_sequence,
            recorded_at: envelope.recorded_at,
            previous_hash: &previous_hash,
            payload_hash: &envelope.payload_hash,
        })?;
        debug_assert_eq!(encoded.last(), Some(&b'}'));
        encoded.pop();
        encoded.extend_from_slice(b",\"payload\":");
        encoded.extend_from_slice(&payload_bytes);
        encoded.push(b'}');
        let next_hash = format!("{:x}", Sha256::digest(&encoded));
        self.file.write_all(&encoded)?;
        self.file.write_all(b"\n")?;
        self.file.flush()?;
        if self.sync_each_record
            || self
                .sync_interval
                .is_some_and(|interval| self.last_sync.elapsed() >= interval)
        {
            self.file.sync_data()?;
            self.last_sync = Instant::now();
        }
        self.previous_hash = next_hash;
        self.next_sequence = self.next_sequence.saturating_add(1);
        Ok(envelope)
    }
}

impl Drop for FileCriticalRecorder {
    fn drop(&mut self) {
        if self.sync_interval.is_some() {
            let _ = self.file.flush();
            let _ = self.file.sync_data();
        }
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

pub fn read_terminal_evidence(
    path: impl AsRef<Path>,
) -> Result<JournalTerminalEvidence, RecorderError> {
    if !path.as_ref().exists() {
        return Ok(JournalTerminalEvidence {
            record_count: 0,
            terminal_hash: GENESIS_HASH.to_owned(),
        });
    }
    let mut file = File::open(path)?;
    let Some(line) = read_last_nonempty_line(&mut file)? else {
        return Ok(JournalTerminalEvidence {
            record_count: 0,
            terminal_hash: GENESIS_HASH.to_owned(),
        });
    };
    let envelope: JournalEnvelope =
        serde_json::from_slice(&line).map_err(|error| RecorderError::Corrupt {
            line: 0,
            reason: format!("terminal record is not a journal envelope: {error}"),
        })?;
    let payload_hash = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&envelope.payload)?)
    );
    if envelope.payload_hash != payload_hash {
        return Err(RecorderError::Corrupt {
            line: 0,
            reason: "terminal record payload hash mismatch".to_owned(),
        });
    }
    Ok(JournalTerminalEvidence {
        record_count: envelope.journal_sequence.saturating_add(1),
        terminal_hash: envelope_hash(&envelope)?,
    })
}

fn read_last_nonempty_line(file: &mut File) -> std::io::Result<Option<Vec<u8>>> {
    const BLOCK_BYTES: usize = 64 * 1024;
    let mut position = file.seek(SeekFrom::End(0))?;
    let mut reversed = Vec::new();
    let mut found_content = false;
    let mut block = vec![0_u8; BLOCK_BYTES];
    while position > 0 {
        let read_size = usize::try_from(position.min(BLOCK_BYTES as u64)).unwrap_or(BLOCK_BYTES);
        position -= read_size as u64;
        file.seek(SeekFrom::Start(position))?;
        file.read_exact(&mut block[..read_size])?;
        for byte in block[..read_size].iter().rev().copied() {
            if !found_content && matches!(byte, b'\n' | b'\r') {
                continue;
            }
            if found_content && byte == b'\n' {
                reversed.reverse();
                if reversed.last() == Some(&b'\r') {
                    reversed.pop();
                }
                return Ok(Some(reversed));
            }
            found_content = true;
            reversed.push(byte);
        }
    }
    if !found_content {
        return Ok(None);
    }
    reversed.reverse();
    if reversed.last() == Some(&b'\r') {
        reversed.pop();
    }
    Ok(Some(reversed))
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
        let verified = read_verified(&path).unwrap();
        assert_eq!(verified.len(), 3);
        let terminal = read_terminal_evidence(&path).unwrap();
        assert_eq!(terminal.record_count, 3);
        assert_eq!(
            terminal.terminal_hash,
            envelope_hash(verified.last().unwrap()).unwrap()
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn compressed_decisions_round_trip_inside_the_verified_hash_chain() {
        let path = temporary_journal();
        let decision = DecisionRecord {
            decision_id: "one".to_owned(),
            strategy_id: "flagship".to_owned(),
            mode: dms_domain::EngineMode::Live,
            decided_at: TimestampNs::new(1).unwrap(),
            input_sequence: 1,
            config_fingerprint: "config".to_owned(),
            source_manifest_id: "source".to_owned(),
            model_version: "model".to_owned(),
            lane_health: Vec::new(),
            evidence: Vec::new(),
            strategic_target: None,
            proposals: Vec::new(),
            selected: dms_domain::ActionProposal {
                action: dms_domain::ActionKind::NoAction,
                side: None,
                quantity: dms_domain::CountMicros::ZERO,
                limit_price: None,
                expected_net_value_micros: 0,
                expected_shortfall_micros: 0,
                impulse_ids: Vec::new(),
                reason_codes: vec!["fixture".to_owned()],
            },
            declines: Vec::new(),
        };
        let mut recorder = CompressedDecisionRecorder::open(&path, false).unwrap();
        recorder
            .append(
                TimestampNs::new(1).unwrap(),
                JournalPayload::Decision(Box::new(decision.clone())),
            )
            .unwrap();
        recorder
            .append(
                TimestampNs::new(2).unwrap(),
                JournalPayload::Decision(Box::new(decision.clone())),
            )
            .unwrap();
        drop(recorder);

        let records = read_verified(&path).unwrap();
        assert_eq!(records.len(), 2);
        for record in records {
            let JournalPayload::CompressedDecision(compressed) = record.payload else {
                panic!("expected compressed decision");
            };
            assert_eq!(
                compressed.decode::<DecisionRecord>("decision").unwrap(),
                decision
            );
        }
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
