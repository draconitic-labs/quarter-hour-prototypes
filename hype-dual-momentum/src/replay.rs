use std::path::Path;

use anyhow::{Context, Result};
use tokio::{
    fs::File,
    io::{AsyncBufReadExt, BufReader},
};

use crate::recorder::{RecordEnvelope, RecordKind};

pub struct ReplayReader {
    lines: tokio::io::Lines<BufReader<File>>,
}

impl ReplayReader {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let file = File::open(path.as_ref())
            .await
            .with_context(|| format!("failed to open replay file {}", path.as_ref().display()))?;
        Ok(Self {
            lines: BufReader::new(file).lines(),
        })
    }

    pub async fn next(&mut self) -> Result<Option<RecordEnvelope>> {
        let Some(line) = self.lines.next_line().await? else {
            return Ok(None);
        };
        let record = serde_json::from_str(&line).context("invalid replay record")?;
        Ok(Some(record))
    }

    pub async fn next_event(&mut self) -> Result<Option<crate::domain::NormalizedEvent>> {
        while let Some(envelope) = self.next().await? {
            if let RecordKind::Event(event) = envelope.record {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }
}
