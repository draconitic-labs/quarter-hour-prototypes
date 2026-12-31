use std::{fs, path::Path};

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    domain::{Asset, EventPriority, SourceRole},
    source_catalog,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotConfig {
    pub identity: IdentityConfig,
    pub operation: OperationConfig,
    pub control: ControlConfig,
    pub execution: ExecutionConfig,
    pub recorder: RecorderConfig,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
}

impl BotConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("failed to read configuration at {}", path.display()))?;
        toml::from_str(&text)
            .with_context(|| format!("failed to parse configuration at {}", path.display()))
    }

    pub fn validate(&self) -> Result<()> {
        let expected = source_catalog::expected_asset();
        anyhow::ensure!(
            self.identity.asset == expected,
            "configuration asset {} does not match this bot's compiled asset {}",
            self.identity.asset,
            expected
        );
        anyhow::ensure!(
            self.identity.series_ticker == source_catalog::expected_series_ticker(),
            "configuration series {} does not match compiled series {}",
            self.identity.series_ticker,
            source_catalog::expected_series_ticker()
        );
        anyhow::ensure!(
            self.operation.central_event_capacity > 0,
            "central event capacity must be positive"
        );
        for source in &self.sources {
            source.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdentityConfig {
    pub bot_id: String,
    pub asset: Asset,
    pub series_ticker: String,
    pub expected_benchmark_product: String,
    pub blueprint_path: String,
    pub source_atlas_path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationConfig {
    pub central_event_capacity: usize,
    pub decision_interval_ms: u64,
    pub market_discovery_interval_ms: u64,
    pub reconnect_min_ms: u64,
    pub reconnect_max_ms: u64,
    pub reconcile_interval_ms: u64,
    pub kill_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlConfig {
    pub baseline_urgency: Decimal,
    pub evidence_slope: Decimal,
    pub turn_urgency_weight: Decimal,
    pub resumed_continuation_weight: Decimal,
    pub remaining_runway_weight: Decimal,
    pub friction_weight: Decimal,
    pub stop_flip_rate: Decimal,
    pub scale_windows_ms: Vec<u64>,
    pub scale_weights: Vec<Decimal>,
    pub specialist_weight_scale: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionConfig {
    pub paper_mode: bool,
    pub default_limit_offset_dollars: Decimal,
    pub taker_urgency_threshold: Decimal,
    pub cancel_after_ms: u64,
    pub order_ack_timeout_ms: u64,
    pub position_unknown_timeout_ms: u64,
    pub quantity_increment: Decimal,
    pub price_increment_dollars: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecorderConfig {
    pub enabled: bool,
    pub path: String,
    pub channel_capacity: usize,
    pub flush_interval_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    pub id: String,
    pub enabled: bool,
    pub transport: TransportConfig,
    pub priority: EventPriority,
    #[serde(default)]
    pub roles: Vec<SourceRole>,
    pub queue: QueueConfig,
    pub normalization_profile: String,
    pub continuity: ContinuityContract,
    #[serde(default)]
    pub headers_from_environment: Vec<EnvironmentHeader>,
}

impl SourceConfig {
    fn validate(&self) -> Result<()> {
        anyhow::ensure!(!self.id.trim().is_empty(), "source id cannot be empty");
        anyhow::ensure!(
            self.queue.max_events > 0,
            "source {} max_events must be positive",
            self.id
        );
        anyhow::ensure!(
            self.queue.max_causal_age_ms > 0,
            "source {} max_causal_age_ms must be positive",
            self.id
        );
        if self.priority != EventPriority::Replaceable {
            anyhow::ensure!(
                !self.queue.coalesce_latest,
                "source {} is protected or critical and cannot enable coalescing",
                self.id
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TransportConfig {
    WebSocket {
        url: String,
        #[serde(default)]
        subscribe_messages: Vec<serde_json::Value>,
        heartbeat_interval_ms: Option<u64>,
    },
    RestPoll {
        url: String,
        interval_ms: u64,
    },
    JsonRpcPoll {
        url: String,
        method: String,
        #[serde(default)]
        params: serde_json::Value,
        interval_ms: u64,
    },
    DisabledPlaceholder {
        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueConfig {
    pub max_events: usize,
    pub max_causal_age_ms: u64,
    pub warn_fraction: Decimal,
    pub coalesce_latest: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContinuityContract {
    pub sequence_field: Option<String>,
    pub source_timestamp_field: Option<String>,
    pub exchange_timestamp_field: Option<String>,
    pub checksum_field: Option<String>,
    pub snapshot_recovery_supported: bool,
    pub snapshot_url: Option<String>,
    pub gap_policy: GapPolicy,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GapPolicy {
    Reconnect,
    FetchSnapshotThenResume,
    MarkLaneUnavailable,
    ObserveOnly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvironmentHeader {
    pub header: String,
    pub environment_variable: String,
}
