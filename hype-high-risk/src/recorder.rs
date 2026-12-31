use std::{path::Path, time::Duration};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncWriteExt, BufWriter},
    sync::mpsc,
};
use tracing::{error, warn};

use crate::{
    domain::{NormalizedEvent, TargetIntent},
    execution::TransitionPlan,
    features::FeatureFrame,
    specialists::core::SpecialistSignal,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordEnvelope {
    pub recorded_at: DateTime<Utc>,
    pub record: RecordKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record_type", content = "value", rename_all = "snake_case")]
pub enum RecordKind {
    Event(NormalizedEvent),
    FeatureFrame(FeatureFrame),
    SpecialistSignals(Vec<SpecialistSignal>),
    Target(TargetIntent),
    Transition(TransitionPlan),
    Diagnostic(serde_json::Value),
}

#[derive(Clone)]
pub struct RecorderHandle {
    sender: mpsc::Sender<RecordEnvelope>,
}

impl RecorderHandle {
    pub fn try_record_required(&self, record: RecordKind) -> Result<()> {
        self.sender
            .try_send(RecordEnvelope { recorded_at: Utc::now(), record })
            .context("protected recorder capacity exceeded; recovery or an explicit incomplete interval is required")
    }

    pub async fn record_required(&self, record: RecordKind) -> Result<()> {
        self.sender
            .send(RecordEnvelope {
                recorded_at: Utc::now(),
                record,
            })
            .await
            .context("recorder channel closed")
    }

    /// Intended only for explicitly replaceable diagnostics. Orders, fills,
    /// benchmark observations, continuity failures, targets, and transitions
    /// should use `record_required`.
    pub fn record_replaceable(&self, record: RecordKind) {
        if self
            .sender
            .try_send(RecordEnvelope {
                recorded_at: Utc::now(),
                record,
            })
            .is_err()
        {
            warn!("replaceable recorder item dropped under persistence pressure");
        }
    }
}

pub async fn spawn_recorder(
    path: impl AsRef<Path>,
    capacity: usize,
    flush_interval: Duration,
) -> Result<RecorderHandle> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path.as_ref())
        .await
        .with_context(|| format!("failed to open recorder at {}", path.as_ref().display()))?;
    let (sender, receiver) = mpsc::channel(capacity);
    tokio::spawn(writer_task(file, receiver, flush_interval));
    Ok(RecorderHandle { sender })
}

async fn writer_task(
    file: File,
    mut receiver: mpsc::Receiver<RecordEnvelope>,
    flush_interval: Duration,
) {
    let mut writer = BufWriter::new(file);
    let mut interval = tokio::time::interval(flush_interval);
    loop {
        tokio::select! {
            message = receiver.recv() => {
                let Some(message) = message else {
                    let _ = writer.flush().await;
                    break;
                };
                match serde_json::to_vec(&message) {
                    Ok(mut bytes) => {
                        bytes.push(b'\n');
                        if let Err(error) = writer.write_all(&bytes).await {
                            error!(%error, "append-only recorder write failed");
                        }
                    }
                    Err(error) => error!(%error, "recorder serialization failed"),
                }
            }
            _ = interval.tick() => {
                if let Err(error) = writer.flush().await {
                    error!(%error, "recorder flush failed");
                }
            }
        }
    }
}
