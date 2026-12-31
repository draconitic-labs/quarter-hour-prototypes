//! Strict, typed runtime configuration.
//!
//! Every production limit is required in the serialized document. Optional alpha
//! sources are represented explicitly and never become implicit startup prerequisites.

use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::path::PathBuf;

use dms_domain::{CountMicros, EngineMode, OperatorLimits};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use url::Url;

use crate::adapters::VenueProtocol;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("configuration field {0} must not be empty")]
    Empty(&'static str),
    #[error("configuration field {field} is invalid: {reason}")]
    Invalid { field: &'static str, reason: String },
    #[error("configuration cannot be fingerprinted: {0}")]
    Fingerprint(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointConfig {
    pub url: Url,
    pub schema_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CredentialsSource {
    Environment {
        key_id_variable: String,
        private_key_path_variable: String,
    },
    OperatorFile {
        descriptor_path: PathBuf,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestSource {
    pub path: PathBuf,
    pub expected_sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BookUpdateMode {
    SnapshotEachMessage,
    SnapshotThenDelta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenueAdapterConfig {
    pub protocol: VenueProtocol,
    pub websocket: Url,
    pub subscription_messages: Vec<serde_json::Value>,
    pub pairs: Vec<String>,
    pub update_mode: BookUpdateMode,
    pub checksum_required: bool,
    pub sequence_required: bool,
    pub maximum_frame_bytes: NonZeroU32,
    pub reconnect_backoff_ns: NonZeroU64,
    pub recovery_valid_frames: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicTradeProtocol {
    Bitstamp,
    Coinbase,
    Paxos,
    Kraken,
    Gemini,
    Bullish,
    CryptoCom,
    LmaxDigital,
    BinanceUs,
}

impl PublicTradeProtocol {
    pub const ALL: [Self; 9] = [
        Self::Bitstamp,
        Self::Coinbase,
        Self::Paxos,
        Self::Kraken,
        Self::Gemini,
        Self::Bullish,
        Self::CryptoCom,
        Self::LmaxDigital,
        Self::BinanceUs,
    ];

    pub const fn canonical_source_id(self) -> &'static str {
        match self {
            Self::Bitstamp => "bitstamp-btcusd-trades",
            Self::Coinbase => "coinbase-btcusd-trades",
            Self::Paxos => "paxos-btcusd-trades",
            Self::Kraken => "kraken-btcusd-trades",
            Self::Gemini => "gemini-btcusd-trades",
            Self::Bullish => "bullish-btcusd-trades",
            Self::CryptoCom => "crypto-com-btcusd-trades",
            Self::LmaxDigital => "lmax-digital-btcusd-trades",
            Self::BinanceUs => "binance-us-btcusdt-trades",
        }
    }

    /// Protocol-level aggressor-side truth. Artifact files may fit influence,
    /// but cannot relabel a signed venue as unsigned (or vice versa).
    pub const fn is_directional(self) -> bool {
        !matches!(self, Self::Paxos | Self::LmaxDigital)
    }

    /// Only enable exact `previous + 1` checks where the subscribed trade feed
    /// documents a contiguous per-market sequence. Coinbase uses its distinct
    /// heartbeat/REST recovery contract instead.
    pub const fn requires_contiguous_sequence(self) -> bool {
        matches!(self, Self::Bullish | Self::BinanceUs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicTradeAdapterConfig {
    pub protocol: PublicTradeProtocol,
    pub websocket: Url,
    pub subscription_messages: Vec<serde_json::Value>,
    pub pair: String,
    pub maximum_frame_bytes: NonZeroU32,
    pub reconnect_backoff_ns: NonZeroU64,
    pub recovery_valid_frames: NonZeroU32,
    pub maximum_transport_age_ns: NonZeroU64,
    pub sequence_required: bool,
    /// Some venues send a historical trade snapshot immediately after
    /// subscription. Those records remain captured but are labeled so they
    /// cannot be mistaken for newly received flow.
    pub initial_snapshot_is_historical: bool,
    /// Required only for Coinbase Exchange `matches`, whose official contract
    /// permits dropped messages and prescribes heartbeat trade IDs plus REST
    /// recovery.
    pub coinbase_recovery_rest_url: Option<Url>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaderProtocol {
    PythPro,
    AllTick,
    BinanceSpot,
    GeminiSpot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LeaderAuthentication {
    None,
    BearerTokenFile { path: PathBuf },
    QueryTokenFile { parameter: String, path: PathBuf },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaderAdapterConfig {
    pub protocol: LeaderProtocol,
    /// Logical provenance family; redundant transports and delivery routes for
    /// the same underlying source must share this tag.
    pub correlation_tag: String,
    pub websocket_urls: Vec<Url>,
    pub subscription_messages: Vec<serde_json::Value>,
    pub pair: String,
    pub authentication: LeaderAuthentication,
    pub pyth_price_feed_id: Option<u64>,
    pub pyth_price_exponent: Option<i8>,
    pub maximum_frame_bytes: NonZeroU32,
    pub reconnect_backoff_ns: NonZeroU64,
    pub recovery_valid_frames: NonZeroU32,
    pub maximum_age_ns: NonZeroU64,
    /// Temporary trials are admitted only until this epoch-nanosecond boundary.
    /// Removing the map entry cleanly removes the lane.
    pub access_expires_at_ns: Option<i64>,
}

/// Public Gemini prediction-market data is normalized as probability evidence.
///
/// Its prices are event probabilities, not BTC/USD prices, so this configuration
/// is intentionally separate from both benchmark constituents and price leaders.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeminiPredictionReferenceConfig {
    pub correlation_tag: String,
    pub discovery_url: Url,
    pub websocket: Url,
    pub instrument_symbol_prefixes: Vec<String>,
    pub stream_suffix: String,
    pub maximum_contracts: NonZeroU16,
    pub maximum_discovery_bytes: NonZeroU32,
    pub maximum_frame_bytes: NonZeroU32,
    pub discovery_refresh_ns: NonZeroU64,
    pub request_timeout_ns: NonZeroU64,
    pub reconnect_backoff_ns: NonZeroU64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebSocketTransportPolicy {
    pub maximum_frame_bytes: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelfTradePreventionPolicy {
    TakerAtCross,
    Maker,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KalshiExecutionPolicy {
    pub approved_rest_host: String,
    pub expected_fee_type: String,
    pub expected_fee_multiplier: i64,
    pub reviewed_fee_schedule_id: String,
    pub fee_schedule_effective_at_ns: i64,
    pub fee_schedule_expires_at_ns: Option<i64>,
    pub resolved_maker_rate_ppm: u32,
    pub resolved_taker_rate_ppm: u32,
    pub trade_fee_rounding_increment_micros: i64,
    pub maximum_per_fill_rounding_reserve_micros: i64,
    pub rest_timeout_ns: NonZeroU64,
    pub writer_lease_path: PathBuf,
    pub subaccount: Option<u32>,
    pub exchange_index: i32,
    pub self_trade_prevention: SelfTradePreventionPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorAcknowledgements {
    pub arm: String,
    pub start: String,
    pub engage_kill: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeshNowcast {
    pub minimum_healthy_constituents: NonZeroU16,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayAlignment {
    pub maximum_age_ns: NonZeroU64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConnectionCounts {
    pub by_source: BTreeMap<String, NonZeroU16>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDurationLimits {
    pub nanoseconds_by_source: BTreeMap<String, NonZeroU64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClockDiscipline {
    pub maximum_offset_ns: NonZeroU64,
    pub maximum_uncertainty_ns: NonZeroU64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CriticalJournal {
    pub directory: PathBuf,
    pub sync_each_record: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndependentEvidencePolicy {
    pub minimum_families_for_moderate_signal: NonZeroU16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MakerQuoteLifecycle {
    pub maximum_rest_ns: NonZeroU64,
    pub cancel_before_valid_until_ns: NonZeroU64,
    pub cancel_on_impulse_change: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedShortfall {
    pub penalty_ppm: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UncertaintyReserve {
    pub model_penalty_micros_per_unit: i64,
    pub fill_penalty_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryValueThresholds {
    pub maker_micros: i64,
    pub taker_micros: i64,
    pub single_strong_lane_micros: i64,
    pub flip_micros: i64,
    /// Required ratio of expected net value to conditional Expected Shortfall,
    /// parts per million. Zero disables the materiality gate.
    pub minimum_edge_to_shortfall_ratio_ppm: u32,
    /// Required path probability of reaching the engine's favorable barrier,
    /// parts per million. Zero disables the materiality gate.
    pub minimum_barrier_probability_ppm: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExitContinuation {
    pub minimum_continuation_micros: i64,
    pub maximum_holding_ns: NonZeroU64,
    /// Fraction of the held position retained as a runner on a partial
    /// reduction, parts per million of the held quantity. Zero disables
    /// runner retention (partial reductions never trigger).
    pub runner_fraction_ppm: u32,
    /// Allowed giveback from the peak executable exit value, as a fraction of
    /// the peak move since the holding began, parts per million.
    pub giveback_fraction_ppm: u32,
    /// Absolute giveback allowance floor, micro-dollars per contract.
    pub giveback_floor_micros: i64,
    /// Multiplier on the allowed giveback while the thesis is decaying,
    /// parts per million.
    pub decayed_giveback_scale_ppm: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettlementCarry {
    pub final_window_entry_enabled: bool,
    pub force_reduce_before_close_ns: NonZeroU64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionLimits {
    pub maximum_yes: CountMicros,
    pub maximum_no: CountMicros,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateExposureLimits {
    pub maximum_open_and_pending: CountMicros,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossAndDrawdownLimits {
    pub maximum_loss_micros: i64,
    pub maximum_drawdown_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderSizePolicy {
    pub minimum: CountMicros,
    pub maximum: CountMicros,
    pub increment: CountMicros,
    /// Operator-selected cash represented by a unit-magnitude strategic target.
    /// This is a scale dial, not an order or strategy ceiling.
    #[serde(alias = "maximum_fee_inclusive_funds_micros")]
    pub preferred_full_scale_funds_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderRatePolicy {
    pub write_tokens_per_second: NonZeroU32,
    pub burst_tokens: NonZeroU32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelReservePolicy {
    pub reserved_write_tokens: NonZeroU32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KillSwitch {
    pub file_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
pub struct RuntimeConfig {
    pub mode: EngineMode,
    pub strategy_id: String,
    pub market_series_filters: Vec<String>,
    pub kalshi_rest_endpoint: EndpointConfig,
    pub kalshi_ws_endpoint: EndpointConfig,
    pub kalshi_ws_transport_policy: WebSocketTransportPolicy,
    pub kalshi_credentials_source: CredentialsSource,
    pub kalshi_execution_policy: KalshiExecutionPolicy,
    pub operator_acknowledgements: OperatorAcknowledgements,
    pub constituent_manifest_source: ManifestSource,
    pub constituent_pair_manifest_source: ManifestSource,
    pub accepted_asset_manifest_source: ManifestSource,
    pub venue_adapter_config_by_constituent: BTreeMap<String, VenueAdapterConfig>,
    #[serde(default)]
    pub public_trade_adapter_config_by_source: BTreeMap<String, PublicTradeAdapterConfig>,
    #[serde(default)]
    pub optional_leader_adapter_config_by_source: BTreeMap<String, LeaderAdapterConfig>,
    #[serde(default)]
    pub gemini_prediction_reference_config: Option<GeminiPredictionReferenceConfig>,
    pub exchange_terms_manifest_policy: ManifestSource,
    pub mesh_nowcast_config: MeshNowcast,
    pub relay_alignment_config: RelayAlignment,
    pub source_connection_counts: SourceConnectionCounts,
    pub source_age_limits: SourceDurationLimits,
    pub clock_discipline_config: ClockDiscipline,
    pub critical_journal_config: CriticalJournal,
    pub minimum_independent_evidence_policy: IndependentEvidencePolicy,
    pub maker_enabled: bool,
    pub taker_enabled: bool,
    pub maker_quote_lifecycle_config: MakerQuoteLifecycle,
    pub expected_shortfall_config: ExpectedShortfall,
    pub uncertainty_reserve_config: UncertaintyReserve,
    pub entry_value_thresholds: EntryValueThresholds,
    pub exit_continuation_config: ExitContinuation,
    pub settlement_carry_config: SettlementCarry,
    pub capital_allocation_micros: i64,
    pub position_limits: PositionLimits,
    pub aggregate_exposure_limits: AggregateExposureLimits,
    pub loss_and_drawdown_limits: LossAndDrawdownLimits,
    pub order_size_policy: OrderSizePolicy,
    pub order_rate_policy: OrderRatePolicy,
    pub cancel_reserve_policy: CancelReservePolicy,
    pub kill_switch_config: KillSwitch,
}

impl RuntimeConfig {
    /// Stable source identities registered in the flagship fuser before the
    /// first network frame. A missing or never-connected source therefore
    /// remains visible with a positive reliability floor and contributes to
    /// uncertainty instead of disappearing from the denominator.
    #[must_use]
    pub fn flagship_source_ids(&self) -> Vec<String> {
        let mut ids = vec![
            "official:brti".to_owned(),
            "kalshi:belief".to_owned(),
            "model:settlement-fair".to_owned(),
            "model:turning".to_owned(),
            "model:flow:kalshi-public".to_owned(),
            "trade:kalshi-public".to_owned(),
            "leader:kalshi-pyth:Crypto.BTC/USD".to_owned(),
        ];
        ids.extend(
            self.venue_adapter_config_by_constituent
                .keys()
                .map(|source| format!("mesh:{source}")),
        );
        ids.extend(
            self.public_trade_adapter_config_by_source
                .keys()
                .map(|source| format!("trade:{source}")),
        );
        ids.extend(
            self.public_trade_adapter_config_by_source
                .keys()
                .map(|source| format!("model:flow:{source}")),
        );
        ids.extend(
            self.optional_leader_adapter_config_by_source
                .keys()
                .map(|source| format!("leader:{source}")),
        );
        if let Some(prediction) = self.gemini_prediction_reference_config.as_ref() {
            ids.push(format!(
                "prediction:{}:configured-family",
                prediction.correlation_tag
            ));
        }
        ids.sort();
        ids.dedup();
        ids
    }

    #[allow(clippy::too_many_lines)]
    pub fn validate(&self) -> Result<(), ConfigError> {
        nonempty(&self.strategy_id, "strategy_id")?;
        nonempty_vec(&self.market_series_filters, "market_series_filters")?;
        validate_endpoint(&self.kalshi_rest_endpoint, "kalshi_rest_endpoint", "https")?;
        validate_endpoint(&self.kalshi_ws_endpoint, "kalshi_ws_endpoint", "wss")?;
        if self.kalshi_rest_endpoint.url.host_str()
            != Some(self.kalshi_execution_policy.approved_rest_host.as_str())
        {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.approved_rest_host",
                reason: "must exactly match the configured Kalshi REST endpoint host".to_owned(),
            });
        }
        if !self
            .source_age_limits
            .nanoseconds_by_source
            .contains_key("kalshi")
        {
            return Err(ConfigError::Invalid {
                field: "source_age_limits.nanoseconds_by_source.kalshi",
                reason: "selected Kalshi book freshness requires a positive age limit".to_owned(),
            });
        }
        nonempty(
            &self.kalshi_execution_policy.expected_fee_type,
            "kalshi_execution_policy.expected_fee_type",
        )?;
        if !matches!(
            self.kalshi_execution_policy.expected_fee_type.as_str(),
            "quadratic" | "quadratic_with_maker_fees"
        ) {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.expected_fee_type",
                reason: "only reviewed quadratic fee schedules are supported".to_owned(),
            });
        }
        if self.kalshi_execution_policy.expected_fee_multiplier < 0 {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.expected_fee_multiplier",
                reason: "must be non-negative".to_owned(),
            });
        }
        nonempty(
            &self.kalshi_execution_policy.reviewed_fee_schedule_id,
            "kalshi_execution_policy.reviewed_fee_schedule_id",
        )?;
        if self.kalshi_execution_policy.fee_schedule_effective_at_ns <= 0
            || self
                .kalshi_execution_policy
                .fee_schedule_expires_at_ns
                .is_some_and(|expires| {
                    expires <= self.kalshi_execution_policy.fee_schedule_effective_at_ns
                })
        {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.fee_schedule_effective_at_ns",
                reason: "the reviewed fee schedule needs a positive, ordered validity window"
                    .to_owned(),
            });
        }
        if self
            .kalshi_execution_policy
            .trade_fee_rounding_increment_micros
            <= 0
            || self
                .kalshi_execution_policy
                .maximum_per_fill_rounding_reserve_micros
                < 0
        {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.trade_fee_rounding_increment_micros",
                reason: "fee rounding increment must be positive and reserve non-negative"
                    .to_owned(),
            });
        }
        if self.kalshi_execution_policy.expected_fee_type == "quadratic"
            && self.kalshi_execution_policy.resolved_maker_rate_ppm != 0
        {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.resolved_maker_rate_ppm",
                reason: "quadratic without maker fees requires a zero resolved maker rate"
                    .to_owned(),
            });
        }
        if self.kalshi_execution_policy.resolved_maker_rate_ppm > dms_domain::PPM_ONE
            || self.kalshi_execution_policy.resolved_taker_rate_ppm > dms_domain::PPM_ONE
        {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.resolved_taker_rate_ppm",
                reason: "resolved fee rates must be between zero and one million ppm".to_owned(),
            });
        }
        nonempty(
            &self.operator_acknowledgements.arm,
            "operator_acknowledgements.arm",
        )?;
        nonempty(
            &self.operator_acknowledgements.start,
            "operator_acknowledgements.start",
        )?;
        nonempty(
            &self.operator_acknowledgements.engage_kill,
            "operator_acknowledgements.engage_kill",
        )?;
        if self.operator_acknowledgements.arm == self.operator_acknowledgements.start
            || self.operator_acknowledgements.arm == self.operator_acknowledgements.engage_kill
            || self.operator_acknowledgements.start == self.operator_acknowledgements.engage_kill
        {
            return Err(ConfigError::Invalid {
                field: "operator_acknowledgements",
                reason: "ARM, START, and kill acknowledgements must be distinct".to_owned(),
            });
        }
        if self
            .maker_quote_lifecycle_config
            .cancel_before_valid_until_ns
            >= self.maker_quote_lifecycle_config.maximum_rest_ns
        {
            return Err(ConfigError::Invalid {
                field: "maker_quote_lifecycle_config.cancel_before_valid_until_ns",
                reason: "maker cancellation lead must be shorter than maximum rest time".to_owned(),
            });
        }
        if !self.maker_enabled && !self.taker_enabled {
            return Err(ConfigError::Invalid {
                field: "maker_enabled/taker_enabled",
                reason: "at least one execution expression must be enabled".to_owned(),
            });
        }
        for (source, adapter) in &self.venue_adapter_config_by_constituent {
            if adapter.websocket.scheme() != "wss" || adapter.websocket.host_str().is_none() {
                return Err(ConfigError::Invalid {
                    field: "venue_adapter_config_by_constituent",
                    reason: format!("{source} websocket must be an absolute wss URL"),
                });
            }
            if (adapter.subscription_messages.is_empty()
                && adapter.protocol != VenueProtocol::Paxos)
                || adapter.pairs.is_empty()
            {
                return Err(ConfigError::Invalid {
                    field: "venue_adapter_config_by_constituent",
                    reason: format!(
                        "{source} requires pairs and, except for path-subscribed Paxos, subscription messages"
                    ),
                });
            }
            if !self.source_connection_counts.by_source.contains_key(source)
                || !self
                    .source_age_limits
                    .nanoseconds_by_source
                    .contains_key(source)
            {
                return Err(ConfigError::Invalid {
                    field: "source_connection_counts/source_age_limits",
                    reason: format!("{source} is missing a required per-source operational limit"),
                });
            }
        }
        for (source, adapter) in &self.public_trade_adapter_config_by_source {
            if source.trim().is_empty()
                || adapter.pair.trim().is_empty()
                || adapter.websocket.scheme() != "wss"
                || adapter.websocket.host_str().is_none()
                || adapter.maximum_frame_bytes.get() == 0
            {
                return Err(ConfigError::Invalid {
                    field: "public_trade_adapter_config_by_source",
                    reason: format!(
                        "{source} requires a nonempty source/pair, absolute wss URL, and positive frame limit"
                    ),
                });
            }
            if source != adapter.protocol.canonical_source_id() {
                return Err(ConfigError::Invalid {
                    field: "public_trade_adapter_config_by_source",
                    reason: format!(
                        "{source} is not the canonical source identity for {:?}",
                        adapter.protocol
                    ),
                });
            }
            if adapter.subscription_messages.is_empty()
                && !matches!(
                    adapter.protocol,
                    PublicTradeProtocol::Paxos | PublicTradeProtocol::BinanceUs
                )
            {
                return Err(ConfigError::Invalid {
                    field: "public_trade_adapter_config_by_source",
                    reason: format!(
                        "{source} requires at least one subscription message for its protocol"
                    ),
                });
            }
            if adapter.sequence_required != adapter.protocol.requires_contiguous_sequence() {
                return Err(ConfigError::Invalid {
                    field: "public_trade_adapter_config_by_source.sequence_required",
                    reason: format!(
                        "{source} sequence policy must match the protocol-specific continuity contract"
                    ),
                });
            }
            match (
                adapter.protocol,
                adapter.coinbase_recovery_rest_url.as_ref(),
            ) {
                (PublicTradeProtocol::Coinbase, Some(url))
                    if url.scheme() == "https" && url.host_str().is_some() => {}
                (PublicTradeProtocol::Coinbase, _) => {
                    return Err(ConfigError::Invalid {
                        field: "public_trade_adapter_config_by_source",
                        reason: format!(
                            "{source} requires an absolute https Coinbase REST recovery URL"
                        ),
                    });
                }
                (_, None) => {}
                (_, Some(_)) => {
                    return Err(ConfigError::Invalid {
                        field: "public_trade_adapter_config_by_source",
                        reason: format!(
                            "{source} configures Coinbase recovery for a non-Coinbase protocol"
                        ),
                    });
                }
            }
            if adapter.protocol == PublicTradeProtocol::Coinbase
                && !adapter.subscription_messages.iter().any(|message| {
                    message
                        .get("channels")
                        .and_then(serde_json::Value::as_array)
                        .is_some_and(|channels| {
                            channels.iter().any(|channel| {
                                channel.as_str() == Some("heartbeat")
                                    || channel.get("name").and_then(serde_json::Value::as_str)
                                        == Some("heartbeat")
                            })
                        })
                })
            {
                return Err(ConfigError::Invalid {
                    field: "public_trade_adapter_config_by_source",
                    reason: format!(
                        "{source} must subscribe to the Coinbase heartbeat channel for gap recovery"
                    ),
                });
            }
        }
        // Live source inventory is intentionally open-ended. Every configured
        // tape is validated above, but absence or temporary loss changes its
        // positive-floor reliability instead of becoming a strategy gate.
        for (source, adapter) in &self.optional_leader_adapter_config_by_source {
            nonempty(source, "optional_leader_adapter_config_by_source.source")?;
            nonempty(
                &adapter.correlation_tag,
                "optional_leader_adapter_config_by_source.correlation_tag",
            )?;
            nonempty(
                &adapter.pair,
                "optional_leader_adapter_config_by_source.pair",
            )?;
            if adapter.websocket_urls.is_empty()
                || adapter.subscription_messages.is_empty()
                || adapter
                    .websocket_urls
                    .iter()
                    .any(|url| url.scheme() != "wss" || url.host_str().is_none())
            {
                return Err(ConfigError::Invalid {
                    field: "optional_leader_adapter_config_by_source",
                    reason: format!(
                        "{source} requires secure WebSocket URLs and subscription messages"
                    ),
                });
            }
            if adapter
                .access_expires_at_ns
                .is_some_and(|expires_at_ns| expires_at_ns <= 0)
            {
                return Err(ConfigError::Invalid {
                    field: "optional_leader_adapter_config_by_source.access_expires_at_ns",
                    reason: format!("{source} expiry must be a positive epoch nanosecond"),
                });
            }
            match (&adapter.protocol, &adapter.authentication) {
                (LeaderProtocol::PythPro, LeaderAuthentication::BearerTokenFile { path })
                    if adapter.pyth_price_feed_id.is_some()
                        && adapter
                            .pyth_price_exponent
                            .is_some_and(|exponent| (-44..=32).contains(&exponent))
                        && !path.as_os_str().is_empty() => {}
                (
                    LeaderProtocol::AllTick,
                    LeaderAuthentication::QueryTokenFile { parameter, path },
                ) if !parameter.trim().is_empty() && !path.as_os_str().is_empty() => {}
                (
                    LeaderProtocol::BinanceSpot | LeaderProtocol::GeminiSpot,
                    LeaderAuthentication::None,
                ) if adapter.pyth_price_feed_id.is_none()
                    && adapter.pyth_price_exponent.is_none() => {}
                _ => {
                    return Err(ConfigError::Invalid {
                        field: "optional_leader_adapter_config_by_source",
                        reason: format!("{source} authentication/protocol fields are inconsistent"),
                    });
                }
            }
        }
        if let Some(reference) = &self.gemini_prediction_reference_config {
            nonempty(
                &reference.correlation_tag,
                "gemini_prediction_reference_config.correlation_tag",
            )?;
            if reference.discovery_url.scheme() != "https"
                || reference.discovery_url.host_str().is_none()
                || reference.websocket.scheme() != "wss"
                || reference.websocket.host_str().is_none()
            {
                return Err(ConfigError::Invalid {
                    field: "gemini_prediction_reference_config",
                    reason: "discovery must be absolute HTTPS and the stream must be absolute WSS"
                        .to_owned(),
                });
            }
            nonempty(
                &reference.stream_suffix,
                "gemini_prediction_reference_config.stream_suffix",
            )?;
            if reference.stream_suffix != "bookTicker" {
                return Err(ConfigError::Invalid {
                    field: "gemini_prediction_reference_config.stream_suffix",
                    reason:
                        "prediction normalization requires the symbol-bearing bookTicker stream"
                            .to_owned(),
                });
            }
            if reference.instrument_symbol_prefixes.is_empty()
                || reference
                    .instrument_symbol_prefixes
                    .iter()
                    .any(|prefix| prefix.trim().is_empty())
            {
                return Err(ConfigError::Invalid {
                    field: "gemini_prediction_reference_config.instrument_symbol_prefixes",
                    reason: "at least one non-empty instrument prefix is required".to_owned(),
                });
            }
        }
        if usize::from(self.mesh_nowcast_config.minimum_healthy_constituents.get())
            > self.venue_adapter_config_by_constituent.len()
        {
            return Err(ConfigError::Invalid {
                field: "mesh_nowcast_config.minimum_healthy_constituents",
                reason: "cannot exceed the configured constituent adapter count".to_owned(),
            });
        }
        if self.order_size_policy.minimum.raw() <= 0
            || self.order_size_policy.increment.raw() <= 0
            || self.order_size_policy.maximum < self.order_size_policy.minimum
            || self.order_size_policy.minimum.raw() % self.order_size_policy.increment.raw() != 0
            || self.order_size_policy.maximum.raw() % self.order_size_policy.increment.raw() != 0
            || self.order_size_policy.preferred_full_scale_funds_micros <= 0
            || self.order_size_policy.minimum.raw()
                < crate::kalshi::KALSHI_CONTRACT_GRANULARITY_MICROS
            || [
                self.order_size_policy.minimum,
                self.order_size_policy.maximum,
                self.order_size_policy.increment,
                self.position_limits.maximum_yes,
                self.position_limits.maximum_no,
                self.aggregate_exposure_limits.maximum_open_and_pending,
            ]
            .iter()
            .any(|value| value.raw() % crate::kalshi::KALSHI_CONTRACT_GRANULARITY_MICROS != 0)
        {
            return Err(ConfigError::Invalid {
                field: "order_size_policy",
                reason: "sizes and exposure bounds must align to Kalshi's documented 0.01-contract granularity, minimum and maximum order must align to the operator increment, maximum must cover minimum, and the preferred full-scale funds dial must be positive".to_owned(),
            });
        }
        if self.cancel_reserve_policy.reserved_write_tokens.get()
            >= self.order_rate_policy.burst_tokens.get()
        {
            return Err(ConfigError::Invalid {
                field: "cancel_reserve_policy",
                reason: "cancel reserve must be smaller than the write burst budget".to_owned(),
            });
        }
        if self.capital_allocation_micros <= 0
            || self.loss_and_drawdown_limits.maximum_loss_micros <= 0
            || self.loss_and_drawdown_limits.maximum_drawdown_micros <= 0
            || self.loss_and_drawdown_limits.maximum_loss_micros > self.capital_allocation_micros
            || self.loss_and_drawdown_limits.maximum_drawdown_micros
                > self.capital_allocation_micros
        {
            return Err(ConfigError::Invalid {
                field: "capital_allocation_micros/loss_and_drawdown_limits",
                reason: "capital, loss, and drawdown limits must be positive and neither loss limit may exceed allocated capital".to_owned(),
            });
        }
        let maximum_side = self
            .position_limits
            .maximum_yes
            .max(self.position_limits.maximum_no);
        if maximum_side.is_zero()
            || self.aggregate_exposure_limits.maximum_open_and_pending < maximum_side
            || self.order_size_policy.maximum > maximum_side
        {
            return Err(ConfigError::Invalid {
                field: "position_limits/aggregate_exposure_limits/order_size_policy",
                reason: "side limits must be positive, aggregate exposure must cover each side, and maximum order size must fit a side limit".to_owned(),
            });
        }
        if self.entry_value_thresholds.maker_micros < 0
            || self.entry_value_thresholds.taker_micros < 0
            || self.entry_value_thresholds.single_strong_lane_micros < 0
            || self.entry_value_thresholds.flip_micros < 0
        {
            return Err(ConfigError::Invalid {
                field: "entry_value_thresholds",
                reason: "new-risk value thresholds must be non-negative; zero leaves the signed target active without a permission threshold".to_owned(),
            });
        }
        if self.entry_value_thresholds.minimum_barrier_probability_ppm > dms_domain::PPM_ONE {
            return Err(ConfigError::Invalid {
                field: "entry_value_thresholds.minimum_barrier_probability_ppm",
                reason: "a probability gate cannot exceed one million ppm".to_owned(),
            });
        }
        if self.exit_continuation_config.runner_fraction_ppm >= dms_domain::PPM_ONE {
            return Err(ConfigError::Invalid {
                field: "exit_continuation_config.runner_fraction_ppm",
                reason:
                    "the runner must be a strict fraction of the position (below one million ppm)"
                        .to_owned(),
            });
        }
        if self.exit_continuation_config.giveback_fraction_ppm == 0
            || self.exit_continuation_config.giveback_fraction_ppm > dms_domain::PPM_ONE
        {
            return Err(ConfigError::Invalid {
                field: "exit_continuation_config.giveback_fraction_ppm",
                reason: "the giveback fraction must lie in (0, 1] in parts per million".to_owned(),
            });
        }
        if self.exit_continuation_config.giveback_floor_micros < 0 {
            return Err(ConfigError::Invalid {
                field: "exit_continuation_config.giveback_floor_micros",
                reason: "the giveback floor must be non-negative".to_owned(),
            });
        }
        if self.exit_continuation_config.decayed_giveback_scale_ppm == 0
            || self.exit_continuation_config.decayed_giveback_scale_ppm > dms_domain::PPM_ONE
        {
            return Err(ConfigError::Invalid {
                field: "exit_continuation_config.decayed_giveback_scale_ppm",
                reason: "the decayed giveback scale must lie in (0, 1] in parts per million"
                    .to_owned(),
            });
        }
        if self.kalshi_execution_policy.writer_lease_path == self.kill_switch_config.file_path {
            return Err(ConfigError::Invalid {
                field: "kalshi_execution_policy.writer_lease_path",
                reason: "writer lease and kill switch must use distinct paths".to_owned(),
            });
        }
        for (role, manifest) in [
            (
                "constituent_manifest_source",
                &self.constituent_manifest_source,
            ),
            (
                "constituent_pair_manifest_source",
                &self.constituent_pair_manifest_source,
            ),
            (
                "accepted_asset_manifest_source",
                &self.accepted_asset_manifest_source,
            ),
            (
                "exchange_terms_manifest_policy",
                &self.exchange_terms_manifest_policy,
            ),
        ] {
            if manifest.expected_sha256.len() != 64
                || !manifest
                    .expected_sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(ConfigError::Invalid {
                    field: "manifest.expected_sha256",
                    reason: format!("{role} must contain a 64-character SHA-256"),
                });
            }
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> Result<String, ConfigError> {
        self.validate()?;
        let encoded = serde_json::to_vec(self)?;
        Ok(format!("{:x}", Sha256::digest(encoded)))
    }

    /// Fingerprint only the causal source topology that can change the
    /// calibrated mathematical inputs. Operational risk overlays (capital,
    /// order ceilings, loss/rate limits, acknowledgements, and file paths) are
    /// deliberately excluded so tightening them never invalidates a sound
    /// model artifact.
    pub fn calibration_topology_fingerprint(
        &self,
        admitted_optional_leader_ids: &[String],
    ) -> Result<String, ConfigError> {
        self.validate()?;
        let mut leaders = BTreeMap::new();
        for source in admitted_optional_leader_ids {
            let adapter = self
                .optional_leader_adapter_config_by_source
                .get(source)
                .ok_or_else(|| ConfigError::Invalid {
                    field: "optional_leader_adapter_config_by_source",
                    reason: format!("calibration topology admits missing optional leader {source}"),
                })?;
            leaders.insert(source, adapter);
        }
        let mut causal_sources = self
            .venue_adapter_config_by_constituent
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        causal_sources.push("kalshi".to_owned());
        causal_sources.extend(self.public_trade_adapter_config_by_source.keys().cloned());
        if self.gemini_prediction_reference_config.is_some() {
            causal_sources.push("gemini-predictions-btc-public".to_owned());
        }
        causal_sources.extend(admitted_optional_leader_ids.iter().cloned());
        causal_sources.sort();
        causal_sources.dedup();
        let connection_counts = causal_sources
            .iter()
            .filter_map(|source| {
                self.source_connection_counts
                    .by_source
                    .get(source)
                    .map(|count| (source, count))
            })
            .collect::<BTreeMap<_, _>>();
        let age_limits = causal_sources
            .iter()
            .filter_map(|source| {
                self.source_age_limits
                    .nanoseconds_by_source
                    .get(source)
                    .map(|limit| (source, limit))
            })
            .collect::<BTreeMap<_, _>>();
        let material = serde_json::json!({
            "schema": "calibration-source-topology-v3",
            "kalshi_ws_endpoint": &self.kalshi_ws_endpoint,
            "kalshi_ws_transport_policy": &self.kalshi_ws_transport_policy,
            "constituent_adapters": &self.venue_adapter_config_by_constituent,
            "mesh_nowcast": &self.mesh_nowcast_config,
            "relay_alignment": &self.relay_alignment_config,
            "clock_discipline": &self.clock_discipline_config,
            "connection_counts": connection_counts,
            "age_limits": age_limits,
            "public_trade_adapters": &self.public_trade_adapter_config_by_source,
            "gemini_prediction_reference": &self.gemini_prediction_reference_config,
            "admitted_optional_leaders": leaders,
        });
        Ok(format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&material)?)
        ))
    }

    pub fn operator_limits(&self) -> OperatorLimits {
        OperatorLimits {
            capital_allocation_micros: self.capital_allocation_micros,
            maximum_loss_micros: self.loss_and_drawdown_limits.maximum_loss_micros,
            maximum_drawdown_micros: self.loss_and_drawdown_limits.maximum_drawdown_micros,
            maximum_position: self
                .position_limits
                .maximum_yes
                .max(self.position_limits.maximum_no),
            maximum_aggregate_exposure: self.aggregate_exposure_limits.maximum_open_and_pending,
            maximum_order_rate: self.order_rate_policy.write_tokens_per_second.get(),
            cancel_reserve_tokens: self.cancel_reserve_policy.reserved_write_tokens.get(),
        }
    }
}

fn nonempty(value: &str, field: &'static str) -> Result<(), ConfigError> {
    if value.trim().is_empty() {
        return Err(ConfigError::Empty(field));
    }
    Ok(())
}

fn nonempty_vec<T>(values: &[T], field: &'static str) -> Result<(), ConfigError> {
    if values.is_empty() {
        return Err(ConfigError::Empty(field));
    }
    Ok(())
}

fn validate_endpoint(
    endpoint: &EndpointConfig,
    field: &'static str,
    scheme: &str,
) -> Result<(), ConfigError> {
    if endpoint.url.scheme() != scheme || endpoint.url.host_str().is_none() {
        return Err(ConfigError::Invalid {
            field,
            reason: format!("must be an absolute {scheme} URL"),
        });
    }
    nonempty(&endpoint.schema_version, field)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_secure_absolute_endpoints_pass() {
        let endpoint = EndpointConfig {
            url: Url::parse("https://example.invalid/trade-api/v2").unwrap(),
            schema_version: "v2".to_owned(),
        };
        assert!(validate_endpoint(&endpoint, "endpoint", "https").is_ok());
        assert!(validate_endpoint(&endpoint, "endpoint", "wss").is_err());
    }
}
