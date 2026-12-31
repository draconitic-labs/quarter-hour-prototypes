use anyhow::Result;
use recorder::{RecordingEnvelope, RECORDING_SCHEMA_VERSION};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    cmp::Ordering,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    fs::File,
    io::{AsyncBufReadExt, BufReader},
    sync::mpsc,
};

#[derive(Debug, Clone, Copy)]
pub enum ReplaySpeed {
    RealTime,
    Multiplier(f64),
    EventStep,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimedRecord<T> {
    pub monotonic_ns: u64,
    pub value: T,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("recording must be a JSONL filename from the recordings directory")]
    InvalidFilename,
    #[error("recording {0} was not found")]
    NotFound(String),
    #[error("unsupported recording schema version {found} (supported {RECORDING_SCHEMA_VERSION})")]
    UnsupportedVersion { found: u32 },
    #[error("recording is not a versioned observer session: {0}")]
    Incompatible(String),
    #[error("unsupported replay speed {0}")]
    UnsupportedSpeed(f64),
    #[error("recording path escaped the recordings directory")]
    PathEscape,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordingListItem {
    pub filename: String,
    pub ticker: Option<String>,
    pub started_at: Option<String>,
    pub duration_ms: Option<u64>,
    pub schema_version: Option<u32>,
    pub complete: bool,
    pub event_count: u64,
}

pub fn validate_speed(speed: f64) -> Result<ReplaySpeed, ReplayError> {
    if speed == 0.0 {
        return Ok(ReplaySpeed::EventStep);
    }
    if speed.is_finite() && (0.0 < speed && speed <= 32.0) {
        return Ok(ReplaySpeed::Multiplier(speed));
    }
    Err(ReplayError::UnsupportedSpeed(speed))
}

pub fn resolve_recording_path(dir: &Path, name: &str) -> Result<PathBuf, ReplayError> {
    if name.is_empty()
        || name.contains('\0')
        || name.contains('/')
        || name.contains('\\')
        || name.contains("..")
        || name.contains('%')
        || Path::new(name).is_absolute()
        || Path::new(name).file_name().and_then(|n| n.to_str()) != Some(name)
        || Path::new(name).extension().and_then(|e| e.to_str()) != Some("jsonl")
    {
        return Err(ReplayError::InvalidFilename);
    }
    let base = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let candidate = dir.join(name);
    if let Ok(canon) = std::fs::canonicalize(&candidate) {
        if !canon.starts_with(&base) {
            return Err(ReplayError::PathEscape);
        }
        return Ok(canon);
    }
    if candidate.exists() {
        return Err(ReplayError::PathEscape);
    }
    Err(ReplayError::NotFound(name.into()))
}

pub async fn read_jsonl<T: DeserializeOwned>(
    path: impl AsRef<Path>,
) -> Result<Vec<TimedRecord<T>>> {
    let file = File::open(path).await?;
    let mut lines = BufReader::new(file).lines();
    let mut rows: Vec<TimedRecord<T>> = Vec::new();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        rows.push(serde_json::from_str(&line)?);
    }
    rows.sort_by_key(|x| x.monotonic_ns);
    Ok(rows)
}

pub async fn load_recording(path: impl AsRef<Path>) -> Result<Vec<RecordingEnvelope>, ReplayError> {
    let path = path.as_ref();
    let file = File::open(path)
        .await
        .map_err(|_| ReplayError::NotFound(path.display().to_string()))?;
    let mut lines = BufReader::new(file).lines();
    let mut rows = Vec::new();
    let mut index = 0usize;
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| ReplayError::Incompatible(format!("truncated or unreadable last line: {e}")))?
    {
        index += 1;
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(&line).map_err(|e| {
            ReplayError::Incompatible(format!("malformed JSONL at line {index}: {e}"))
        })?;
        if value.get("record_type").and_then(|v| v.as_str()) == Some("recovery")
            && value.get("schema_version").is_none()
        {
            return Err(ReplayError::Incompatible(
                "legacy recovery-only recording cannot be replayed; record a new session".into(),
            ));
        }
        if let Some(version) = value.get("schema_version").and_then(|v| v.as_u64()) {
            if version != u64::from(RECORDING_SCHEMA_VERSION) {
                return Err(ReplayError::UnsupportedVersion {
                    found: version as u32,
                });
            }
        } else {
            return Err(ReplayError::Incompatible(
                "missing schema_version; this is not a versioned observer recording".into(),
            ));
        }
        let row: RecordingEnvelope = serde_json::from_value(value).map_err(|e| {
            ReplayError::Incompatible(format!(
                "unsupported recording envelope at line {index}: {e}"
            ))
        })?;
        rows.push(row);
    }
    rows.sort_by_key(|row| row.receipt_time_ns);
    Ok(rows)
}

pub fn summarize_recording(filename: &str, rows: &[RecordingEnvelope]) -> RecordingListItem {
    let ticker = rows.first().map(|r| r.ticker.clone());
    let start = rows.iter().find_map(|r| {
        r.source_event_time
            .clone()
            .or_else(|| Some(r.receipt_time_ns.to_string()))
    });
    let duration_ms = rows.first().and_then(|first| {
        rows.last()
            .map(|last| last.receipt_time_ns.saturating_sub(first.receipt_time_ns) / 1_000_000)
    });
    let complete = rows
        .iter()
        .any(|r| matches!(r.payload, recorder::RecordingPayload::SessionMeta { .. }))
        && rows
            .iter()
            .any(|r| matches!(r.payload, recorder::RecordingPayload::Event { .. }));
    RecordingListItem {
        filename: filename.into(),
        ticker,
        started_at: start,
        duration_ms,
        schema_version: rows.first().map(|r| r.schema_version),
        complete,
        event_count: rows.len() as u64,
    }
}

pub async fn replay<T: Clone + Send + 'static>(
    records: Vec<TimedRecord<T>>,
    speed: ReplaySpeed,
    sender: mpsc::Sender<T>,
) -> Result<()> {
    let mut prior = None;
    for record in records {
        if let Some(previous) = prior {
            let delta = record.monotonic_ns.saturating_sub(previous);
            match speed {
                ReplaySpeed::RealTime => tokio::time::sleep(Duration::from_nanos(delta)).await,
                ReplaySpeed::Multiplier(multiplier) => {
                    tokio::time::sleep(Duration::from_nanos(
                        (delta as f64 / multiplier.max(0.01)) as u64,
                    ))
                    .await
                }
                ReplaySpeed::EventStep => {}
            }
        }
        if sender.send(record.value).await.is_err() {
            break;
        }
        prior = Some(record.monotonic_ns);
    }
    Ok(())
}

pub async fn pace_envelopes(
    records: Vec<RecordingEnvelope>,
    speed: ReplaySpeed,
    sender: mpsc::Sender<RecordingEnvelope>,
) -> Result<()> {
    let timed = records
        .into_iter()
        .map(|value| TimedRecord {
            monotonic_ns: value.receipt_time_ns,
            value,
        })
        .collect();
    replay(timed, speed, sender).await
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EvaluationSummary {
    pub meaningful_turns: u64,
    pub turns_signaled: u64,
    pub false_turns: u64,
    pub mean_entry_delay_ms: f64,
    pub mean_exit_delay_ms: f64,
    pub alternating_path_capture: rust_decimal::Decimal,
    pub missed_turn_regret: rust_decimal::Decimal,
}

pub fn ordered_f64(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or(Ordering::Equal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use observer_domain::SequenceState;
    use recorder::{RecordingPayload, RECORDING_SCHEMA_VERSION};

    #[test]
    fn rejects_traversal_and_windows_separators() {
        let dir = std::env::temp_dir();
        for name in [
            "../Cargo.toml",
            "..\\Cargo.toml",
            "/tmp/x.jsonl",
            "%2e%2e.jsonl",
            "foo.txt",
            "",
        ] {
            assert!(resolve_recording_path(&dir, name).is_err(), "{name}");
        }
    }

    #[test]
    fn unsupported_speed_is_rejected() {
        assert!(validate_speed(-1.0).is_err());
        assert!(validate_speed(64.0).is_err());
        assert!(validate_speed(1.0).is_ok());
        assert!(validate_speed(0.25).is_ok());
        assert!(validate_speed(8.0).is_ok());
        assert!(validate_speed(0.0).is_ok());
    }

    #[tokio::test]
    async fn unsupported_version_and_legacy_recovery_are_incompatible() {
        let dir = std::env::temp_dir().join(format!("replay-bad-{}", now_id()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let legacy = dir.join("legacy.jsonl");
        tokio::fs::write(
            &legacy,
            r#"{"record_type":"recovery","source_id":"session","detail":"selected X","monotonic_ns":0}
"#,
        )
        .await
        .unwrap();
        match load_recording(&legacy).await {
            Err(ReplayError::Incompatible(msg)) => assert!(msg.contains("legacy")),
            other => panic!("expected incompatible, got {other:?}"),
        }
        let versioned = dir.join("v9.jsonl");
        tokio::fs::write(
            &versioned,
            r#"{"schema_version":9,"ticker":"X","generation":1,"source_id":"s","receipt_time_ns":1,"sequence":"unsequenced","event_kind":"x","payload":{"record_type":"recovery","detail":"x"}}
"#,
        )
        .await
        .unwrap();
        match load_recording(&versioned).await {
            Err(ReplayError::UnsupportedVersion { found: 9 }) => {}
            other => panic!("expected unsupported version, got {other:?}"),
        }
        let good = dir.join("good.jsonl");
        let envelope = RecordingEnvelope {
            schema_version: RECORDING_SCHEMA_VERSION,
            ticker: "X".into(),
            generation: 1,
            source_id: "session".into(),
            source_event_time: None,
            exchange_time: None,
            receipt_time_ns: 1,
            sequence: SequenceState::Unsequenced,
            event_kind: "recovery".into(),
            payload: RecordingPayload::Recovery {
                detail: "ok".into(),
            },
        };
        tokio::fs::write(&good, serde_json::to_string(&envelope).unwrap() + "\n")
            .await
            .unwrap();
        let loaded = load_recording(&good).await.unwrap();
        assert_eq!(loaded.len(), 1);
        let _ = tokio::fs::remove_dir_all(dir).await;
    }

    fn now_id() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1)
    }
}
