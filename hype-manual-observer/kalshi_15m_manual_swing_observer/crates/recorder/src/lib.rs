use anyhow::Result;
use observer_domain::{
    AdvisorySnapshot, ExactMarketIdentity, ManualActionRecord, MicroThesis, SequenceState,
    SourceHealth,
};
use serde::{Deserialize, Serialize};
use source_adapters::NormalizedPayload;
use std::path::{Path, PathBuf};
use tokio::{
    fs::{File, OpenOptions},
    io::AsyncWriteExt,
    sync::mpsc,
};
use tracing::warn;

pub const RECORDING_SCHEMA_VERSION: u32 = 1;
pub const MAX_RECORDING_BYTES: u64 = 32 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordingEnvelope {
    pub schema_version: u32,
    pub ticker: String,
    pub generation: u64,
    pub source_id: String,
    pub source_event_time: Option<String>,
    pub exchange_time: Option<String>,
    pub receipt_time_ns: u64,
    pub sequence: SequenceState,
    pub event_kind: String,
    pub payload: RecordingPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
pub enum RecordingPayload {
    SessionMeta {
        identity: ExactMarketIdentity,
        evaluation_quantity: String,
    },
    Event {
        payload: NormalizedPayload,
    },
    Advisory {
        action: String,
        thesis_id: String,
        snapshot: AdvisorySnapshot,
    },
    ThesisCompleted {
        thesis: MicroThesis,
    },
    Health {
        sources: Vec<SourceHealth>,
    },
    ManualAction {
        record: ManualActionRecord,
    },
    Recovery {
        detail: String,
    },
}

impl RecordingEnvelope {
    pub fn kind_name(&self) -> &'static str {
        match self.payload {
            RecordingPayload::SessionMeta { .. } => "session_meta",
            RecordingPayload::Event { .. } => "event",
            RecordingPayload::Advisory { .. } => "advisory",
            RecordingPayload::ThesisCompleted { .. } => "thesis_completed",
            RecordingPayload::Health { .. } => "health",
            RecordingPayload::ManualAction { .. } => "manual_action",
            RecordingPayload::Recovery { .. } => "recovery",
        }
    }
}

#[derive(Clone)]
pub struct JsonlRecorder {
    sender: mpsc::Sender<RecordingEnvelope>,
    path: PathBuf,
}

impl JsonlRecorder {
    pub async fn start(
        path: impl AsRef<Path>,
        capacity: usize,
        flush_every_records: usize,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        let (sender, receiver) = mpsc::channel(capacity);
        tokio::spawn(writer(file, receiver, flush_every_records.max(1)));
        Ok(Self { sender, path })
    }

    pub async fn append(&self, record: RecordingEnvelope) -> Result<()> {
        self.sender.send(record).await.map_err(Into::into)
    }

    pub fn try_append(&self, record: RecordingEnvelope) {
        let _ = self.sender.try_send(record);
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

async fn writer(
    mut file: File,
    mut receiver: mpsc::Receiver<RecordingEnvelope>,
    flush_every: usize,
) {
    let mut buffered = 0usize;
    while let Some(record) = receiver.recv().await {
        match serde_json::to_vec(&record) {
            Ok(mut row) => {
                row.push(b'\n');
                if let Err(error) = file.write_all(&row).await {
                    warn!(?error, "recorder write failed");
                    break;
                }
                buffered += 1;
            }
            Err(error) => warn!(?error, "record serialization failed"),
        }
        if buffered >= flush_every {
            let _ = file.flush().await;
            buffered = 0;
        }
    }
    let _ = file.flush().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use source_adapters::Level;

    #[tokio::test]
    async fn records_more_than_a_recovery_line_and_round_trips() {
        let dir = std::env::temp_dir().join(format!("observer-rec-{}", uuid_like()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let path = dir.join("1-TAPE.jsonl");
        let recorder = JsonlRecorder::start(&path, 32, 64).await.unwrap();
        recorder
            .append(RecordingEnvelope {
                schema_version: RECORDING_SCHEMA_VERSION,
                ticker: "TAPE".into(),
                generation: 1,
                source_id: "session".into(),
                source_event_time: None,
                exchange_time: None,
                receipt_time_ns: 10,
                sequence: SequenceState::Unsequenced,
                event_kind: "session_meta".into(),
                payload: RecordingPayload::SessionMeta {
                    identity: observer_runtime_identity(),
                    evaluation_quantity: "10".into(),
                },
            })
            .await
            .unwrap();
        recorder
            .append(RecordingEnvelope {
                schema_version: RECORDING_SCHEMA_VERSION,
                ticker: "TAPE".into(),
                generation: 1,
                source_id: "kalshi.orderbook".into(),
                source_event_time: None,
                exchange_time: None,
                receipt_time_ns: 20,
                sequence: SequenceState::Snapshot { sequence: 1 },
                event_kind: "event".into(),
                payload: RecordingPayload::Event {
                    payload: NormalizedPayload::OrderBookSnapshot {
                        yes_bids: vec![Level {
                            price: Decimal::new(50, 2),
                            quantity: Decimal::TEN,
                        }],
                        no_bids: vec![Level {
                            price: Decimal::new(49, 2),
                            quantity: Decimal::TEN,
                        }],
                    },
                },
            })
            .await
            .unwrap();
        drop(recorder);
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        let raw = tokio::fs::read_to_string(&path).await.unwrap();
        let lines: Vec<_> = raw.lines().filter(|l| !l.is_empty()).collect();
        assert!(lines.len() >= 2, "only recovery-like content: {raw}");
        for line in &lines {
            let parsed: RecordingEnvelope = serde_json::from_str(line).unwrap();
            assert_eq!(parsed.schema_version, RECORDING_SCHEMA_VERSION);
        }
        let _ = tokio::fs::remove_dir_all(dir).await;
    }

    fn uuid_like() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1)
    }

    fn observer_runtime_identity() -> ExactMarketIdentity {
        ExactMarketIdentity {
            ticker: "TAPE".into(),
            event_ticker: None,
            series_ticker: "TAPE".into(),
            asset: observer_domain::Asset::Hype,
            title: "tape".into(),
            subtitle: None,
            status: observer_domain::MarketStatus::Open,
            open_time: None,
            close_time: time::OffsetDateTime::from_unix_timestamp(1_786_600_000).unwrap(),
            expected_expiration_time: None,
            settlement_source_id: None,
            benchmark_id: None,
            opening_reference: Some(Decimal::new(50, 0)),
            yes_predicate: None,
            rules_primary: None,
            rules_secondary: None,
            fee_type: None,
            fee_multiplier: None,
            price_ranges: Vec::new(),
            raw_rule_hash: None,
            category: None,
            frequency: None,
            price_level_structure: None,
        }
    }
}
