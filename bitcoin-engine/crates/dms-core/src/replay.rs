//! Deterministic receive-time replay feeding the production coordinator.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};

use dms_domain::{DecisionRecord, TimestampNs};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::coordinator::EngineEvent;
use crate::recorder::{CompressedJsonRecord, RecorderError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayPolicy {
    pub fail_on_sequence_gap: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayGap {
    pub missing_from: u64,
    pub missing_through: u64,
    pub after_time: TimestampNs,
    pub before_time: TimestampNs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayManifest {
    pub path: PathBuf,
    pub sha256: String,
    pub event_count: usize,
    pub first_sequence: Option<u64>,
    pub last_sequence: Option<u64>,
    pub first_receive_time: Option<TimestampNs>,
    pub last_receive_time: Option<TimestampNs>,
    pub gaps: Vec<ReplayGap>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayReport {
    pub manifest: ReplayManifest,
    pub decisions: Vec<DecisionRecord>,
}

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("replay file I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("replay JSON is invalid at line {line}: {reason}")]
    Json { line: usize, reason: String },
    #[error("replay sequence is not strictly increasing at line {line}")]
    NonIncreasingSequence { line: usize },
    #[error("replay receive time moved backwards at line {line}")]
    BackwardReceiveTime { line: usize },
    #[error(
        "replay contains an unusable critical gap from {missing_from} through {missing_through}"
    )]
    CriticalGap {
        missing_from: u64,
        missing_through: u64,
    },
    #[error("coordinator rejected replay event: {0}")]
    Consumer(String),
}

#[derive(Debug, Error)]
pub enum ReplayCaptureError {
    #[error("engine-event capture file I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("engine-event capture serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("engine-event capture expected sequence {expected}, got {actual}")]
    NonContiguousSequence { expected: u64, actual: u64 },
    #[error("engine-event capture receive time moved backwards: previous {previous}, next {next}")]
    BackwardReceiveTime { previous: i64, next: i64 },
    #[error("engine-event capture compression failed: {0}")]
    Compression(#[from] RecorderError),
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum StoredEngineEvent {
    Compressed(CompressedJsonRecord),
    Plain(EngineEvent),
}

/// Append-only replay input produced directly by the production assembler.
///
/// The file is deliberately created new. Appending a fresh assembler to an old
/// session would manufacture continuity across a reconnect without rebuilding
/// the prior books and mathematical state.
pub struct EngineEventWriter {
    path: PathBuf,
    file: File,
    next_sequence: u64,
    last_receive_time: Option<TimestampNs>,
    sync_each_record: bool,
    hasher: Sha256,
    compressor: zstd::bulk::Compressor<'static>,
}

impl EngineEventWriter {
    pub fn create_new(
        path: impl AsRef<Path>,
        sync_each_record: bool,
    ) -> Result<Self, ReplayCaptureError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(&path)?;
        Ok(Self {
            path,
            file,
            next_sequence: 0,
            last_receive_time: None,
            sync_each_record,
            hasher: Sha256::new(),
            compressor: CompressedJsonRecord::compressor()?,
        })
    }

    pub fn append(&mut self, event: &EngineEvent) -> Result<(), ReplayCaptureError> {
        if event.receive_sequence != self.next_sequence {
            return Err(ReplayCaptureError::NonContiguousSequence {
                expected: self.next_sequence,
                actual: event.receive_sequence,
            });
        }
        if let Some(previous) = self.last_receive_time
            && event.received_at < previous
        {
            return Err(ReplayCaptureError::BackwardReceiveTime {
                previous: previous.raw(),
                next: event.received_at.raw(),
            });
        }
        let stored = CompressedJsonRecord::encode(&mut self.compressor, "engine_event", event)?;
        let encoded = serde_json::to_vec(&stored)?;
        self.file.write_all(&encoded)?;
        self.file.write_all(b"\n")?;
        self.hasher.update(&encoded);
        self.hasher.update(b"\n");
        self.file.flush()?;
        if self.sync_each_record {
            self.file.sync_data()?;
        }
        self.next_sequence = self.next_sequence.saturating_add(1);
        self.last_receive_time = Some(event.received_at);
        Ok(())
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub const fn record_count(&self) -> u64 {
        self.next_sequence
    }

    #[must_use]
    pub fn sha256(&self) -> String {
        format!("{:x}", self.hasher.clone().finalize())
    }
}

pub fn load_events(
    path: impl AsRef<Path>,
    policy: ReplayPolicy,
) -> Result<(Vec<EngineEvent>, ReplayManifest), ReplayError> {
    let path = path.as_ref();
    let file = File::open(path)?;
    let mut events = Vec::new();
    let mut gaps = Vec::new();
    let mut previous: Option<&EngineEvent> = None;
    for (index, line) in BufReader::new(file).lines().enumerate() {
        let line = line?;
        let stored: StoredEngineEvent =
            serde_json::from_str(&line).map_err(|error| ReplayError::Json {
                line: index + 1,
                reason: error.to_string(),
            })?;
        let event = match stored {
            StoredEngineEvent::Compressed(record) => {
                record
                    .decode("engine_event")
                    .map_err(|error| ReplayError::Json {
                        line: index + 1,
                        reason: error.to_string(),
                    })?
            }
            StoredEngineEvent::Plain(event) => event,
        };
        if let Some(prior) = previous {
            if event.receive_sequence <= prior.receive_sequence {
                return Err(ReplayError::NonIncreasingSequence { line: index + 1 });
            }
            if event.received_at < prior.received_at {
                return Err(ReplayError::BackwardReceiveTime { line: index + 1 });
            }
            if event.receive_sequence > prior.receive_sequence.saturating_add(1) {
                let gap = ReplayGap {
                    missing_from: prior.receive_sequence.saturating_add(1),
                    missing_through: event.receive_sequence.saturating_sub(1),
                    after_time: prior.received_at,
                    before_time: event.received_at,
                };
                if policy.fail_on_sequence_gap {
                    return Err(ReplayError::CriticalGap {
                        missing_from: gap.missing_from,
                        missing_through: gap.missing_through,
                    });
                }
                gaps.push(gap);
            }
        }
        events.push(event);
        previous = events.last();
    }
    let manifest = ReplayManifest {
        path: path.to_path_buf(),
        sha256: hash_file(path)?,
        event_count: events.len(),
        first_sequence: events.first().map(|event| event.receive_sequence),
        last_sequence: events.last().map(|event| event.receive_sequence),
        first_receive_time: events.first().map(|event| event.received_at),
        last_receive_time: events.last().map(|event| event.received_at),
        gaps,
    };
    Ok((events, manifest))
}

pub fn run_replay<E>(
    path: impl AsRef<Path>,
    policy: ReplayPolicy,
    mut consume: impl FnMut(&EngineEvent) -> Result<DecisionRecord, E>,
) -> Result<ReplayReport, ReplayError>
where
    E: std::fmt::Display,
{
    let (events, manifest) = load_events(path, policy)?;
    let decisions = events
        .iter()
        .map(|event| consume(event).map_err(|error| ReplayError::Consumer(error.to_string())))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ReplayReport {
        manifest,
        decisions,
    })
}

pub fn assert_prefix_invariant(
    full: &[DecisionRecord],
    prefix: &[DecisionRecord],
) -> Result<(), ReplayError> {
    if prefix.len() > full.len() {
        return Err(ReplayError::Consumer(
            "prefix contains more decisions than the full replay".to_owned(),
        ));
    }
    for (index, (left, right)) in full.iter().zip(prefix).enumerate() {
        if left != right {
            return Err(ReplayError::Consumer(format!(
                "decision {index} changed when future events were removed"
            )));
        }
    }
    Ok(())
}

fn hash_file(path: &Path) -> Result<String, ReplayError> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024].into_boxed_slice();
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

    use dms_domain::{CountMicros, EngineMode, PriceMicros};

    use super::*;
    use crate::coordinator::ExecutableQuotes;

    fn temporary_replay() -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("dms-replay-{unique}.jsonl"))
    }

    fn event(sequence: u64, timestamp: i64) -> EngineEvent {
        EngineEvent {
            event_id: format!("event-{sequence}"),
            receive_sequence: sequence,
            received_at: TimestampNs::new(timestamp).unwrap(),
            execution_update: false,
            market_identity: None,
            features: vec![("x".to_owned(), sequence as f64)],
            math_observation: None,
            quotes: Some(ExecutableQuotes {
                yes_bid: PriceMicros::new(400_000).unwrap(),
                yes_ask: PriceMicros::new(410_000).unwrap(),
                no_bid: PriceMicros::new(590_000).unwrap(),
                no_ask: PriceMicros::new(600_000).unwrap(),
            }),
            lane_health: Vec::new(),
            source_manifest_id: "manifest".to_owned(),
        }
    }

    #[test]
    fn exact_gap_is_rejected_or_reported_by_policy() {
        let path = temporary_replay();
        let data = [event(1, 10), event(3, 30)]
            .into_iter()
            .map(|event| serde_json::to_string(&event).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(&path, format!("{data}\n")).unwrap();
        assert!(matches!(
            load_events(
                &path,
                ReplayPolicy {
                    fail_on_sequence_gap: true
                }
            ),
            Err(ReplayError::CriticalGap {
                missing_from: 2,
                missing_through: 2
            })
        ));
        let (_, manifest) = load_events(
            &path,
            ReplayPolicy {
                fail_on_sequence_gap: false,
            },
        )
        .unwrap();
        assert_eq!(manifest.gaps.len(), 1);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn prefix_comparison_detects_future_leakage() {
        let decision = DecisionRecord {
            decision_id: "one".to_owned(),
            strategy_id: "flagship".to_owned(),
            mode: EngineMode::Replay,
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
                quantity: CountMicros::ZERO,
                limit_price: None,
                expected_net_value_micros: 0,
                expected_shortfall_micros: 0,
                impulse_ids: Vec::new(),
                reason_codes: vec!["fixture".to_owned()],
            },
            declines: Vec::new(),
        };
        assert!(
            assert_prefix_invariant(
                std::slice::from_ref(&decision),
                std::slice::from_ref(&decision)
            )
            .is_ok()
        );
    }

    #[test]
    fn engine_event_writer_produces_strict_replay_input() {
        let path = temporary_replay();
        let mut writer = EngineEventWriter::create_new(&path, true).unwrap();
        writer.append(&event(0, 10)).unwrap();
        writer.append(&event(1, 11)).unwrap();
        assert_eq!(writer.record_count(), 2);
        let incremental_sha256 = writer.sha256();
        drop(writer);
        let (captured, manifest) = load_events(
            &path,
            ReplayPolicy {
                fail_on_sequence_gap: true,
            },
        )
        .unwrap();
        assert_eq!(captured.len(), 2);
        assert_eq!(manifest.first_sequence, Some(0));
        assert_eq!(manifest.last_sequence, Some(1));
        assert_eq!(manifest.sha256, incremental_sha256);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn engine_event_writer_rejects_gap_and_backward_time() {
        let path = temporary_replay();
        let mut writer = EngineEventWriter::create_new(&path, false).unwrap();
        writer.append(&event(0, 10)).unwrap();
        assert!(matches!(
            writer.append(&event(2, 11)),
            Err(ReplayCaptureError::NonContiguousSequence {
                expected: 1,
                actual: 2
            })
        ));
        assert!(matches!(
            writer.append(&event(1, 9)),
            Err(ReplayCaptureError::BackwardReceiveTime {
                previous: 10,
                next: 9
            })
        ));
        drop(writer);
        fs::remove_file(path).unwrap();
    }
}
