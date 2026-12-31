//! Shared, serializable domain types for the manual swing observer.
//! This crate intentionally contains no exchange order-routing concepts.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use time::OffsetDateTime;
use uuid::Uuid;

pub type MonotonicNanos = u64;
pub type MarketGeneration = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Ord, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Asset {
    Bitcoin,
    Ether,
    Solana,
    Xrp,
    Dogecoin,
    Bnb,
    Hype,
    Near,
    Zcash,
    Ton,
    Cardano,
    BitcoinCash,
    Composite,
    Unknown,
}

impl Asset {
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Bitcoin => "BTC",
            Self::Ether => "ETH",
            Self::Solana => "SOL",
            Self::Xrp => "XRP",
            Self::Dogecoin => "DOGE",
            Self::Bnb => "BNB",
            Self::Hype => "HYPE",
            Self::Near => "NEAR",
            Self::Zcash => "ZEC",
            Self::Ton => "TON",
            Self::Cardano => "ADA",
            Self::BitcoinCash => "BCH",
            Self::Composite => "CRYPTO",
            Self::Unknown => "UNKNOWN",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutcomeSide {
    Yes,
    No,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketStatus {
    Unopened,
    Open,
    Paused,
    Closed,
    Determined,
    Settled,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
pub struct SourceId(pub String);

impl SourceId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExactMarketIdentity {
    pub ticker: String,
    pub event_ticker: Option<String>,
    pub series_ticker: String,
    pub asset: Asset,
    pub title: String,
    pub subtitle: Option<String>,
    pub status: MarketStatus,
    pub open_time: Option<OffsetDateTime>,
    pub close_time: OffsetDateTime,
    pub expected_expiration_time: Option<OffsetDateTime>,
    pub settlement_source_id: Option<String>,
    pub benchmark_id: Option<String>,
    pub opening_reference: Option<Decimal>,
    pub yes_predicate: Option<String>,
    pub rules_primary: Option<String>,
    pub rules_secondary: Option<String>,
    pub fee_type: Option<String>,
    pub fee_multiplier: Option<Decimal>,
    pub price_ranges: Vec<PriceRange>,
    pub raw_rule_hash: Option<String>,
    pub category: Option<String>,
    pub frequency: Option<String>,
    pub price_level_structure: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceRange {
    pub start: Decimal,
    pub end: Decimal,
    pub step: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SequenceState {
    Unsequenced,
    Snapshot {
        sequence: u64,
    },
    Delta {
        sequence: u64,
        previous: Option<u64>,
    },
    Gap {
        expected: u64,
        observed: u64,
    },
    Recovered {
        snapshot_sequence: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope<T> {
    pub source_id: SourceId,
    pub market_generation: MarketGeneration,
    pub source_event_time: Option<OffsetDateTime>,
    pub exchange_time: Option<OffsetDateTime>,
    pub local_receive_monotonic_ns: MonotonicNanos,
    pub normalized_monotonic_ns: MonotonicNanos,
    pub sequence: SequenceState,
    pub payload: T,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    Starting,
    Healthy,
    Degraded,
    Stale,
    GapDetected,
    Recovering,
    EntitlementMissing,
    Disabled,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceHealth {
    pub source_id: SourceId,
    pub state: HealthState,
    pub last_event_monotonic_ns: Option<MonotonicNanos>,
    pub event_age_ms: Option<u64>,
    pub backlog_age_ms: Option<u64>,
    pub last_sequence: Option<u64>,
    pub reconnect_count: u64,
    pub detail: Option<String>,
    #[serde(default)]
    pub transport: Option<String>,
    #[serde(default)]
    pub time_basis: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutableQuote {
    pub quantity: Decimal,
    pub average_price: Option<Decimal>,
    pub worst_price: Option<Decimal>,
    pub available_quantity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutableSurface {
    pub evaluation_quantity: Decimal,
    pub yes_buy: ExecutableQuote,
    pub yes_sell: ExecutableQuote,
    pub no_buy: ExecutableQuote,
    pub no_sell: ExecutableQuote,
    pub yes_best_bid: Option<Decimal>,
    pub yes_best_ask: Option<Decimal>,
    pub no_best_bid: Option<Decimal>,
    pub no_best_ask: Option<Decimal>,
    pub updated_monotonic_ns: MonotonicNanos,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SettlementState {
    pub opening_reference: Option<Decimal>,
    pub official_instantaneous: Option<Decimal>,
    pub public_replica: Option<Decimal>,
    pub projected_closing_average: Option<Decimal>,
    pub final_minute_sum: Decimal,
    pub final_minute_count: u32,
    pub required_remaining_mean: Option<Decimal>,
    pub distance_from_reference: Option<Decimal>,
    pub distance_percent: Option<Decimal>,
    pub time_remaining_ms: u64,
    pub exact_window_start_exclusive: Option<OffsetDateTime>,
    pub exact_window_end_inclusive: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectionalState {
    Rising,
    Falling,
    Rotational,
    Indeterminate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegState {
    RisingImpulse,
    MatureRise,
    RiseExhaustion,
    TurnDownForming,
    FallingImpulse,
    MatureFall,
    FallExhaustion,
    TurnUpForming,
    Pause,
    Overshoot,
    FalseTurn,
    ResumedRise,
    ResumedFall,
    RotationalChop,
    InsufficientEvidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdvisoryAction {
    YesLegForming,
    YesEntryFavorable,
    RideYes,
    TakeYesProfit,
    PrepareFlipToNo,
    NoLegForming,
    NoEntryFavorable,
    RideNo,
    TakeNoProfit,
    PrepareFlipToYes,
    ReversalDeveloping,
    HoldCurrentThesis,
    SourceRecovery,
    InsufficientEvidence,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScaleContribution {
    pub name: String,
    pub horizon_ms: u64,
    pub direction: DirectionalState,
    pub leg_state: LegState,
    pub continuation: f64,
    pub exhaustion: f64,
    pub turn_up: f64,
    pub turn_down: f64,
    pub source_quality: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThesisResult {
    Open,
    TookProfit,
    Flipped,
    Invalidated,
    FailedToEnter,
    WindowEnded,
    Ignored,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MicroThesis {
    pub id: Uuid,
    pub side: Option<OutcomeSide>,
    pub state: String,
    pub started_monotonic_ns: MonotonicNanos,
    pub last_changed_monotonic_ns: MonotonicNanos,
    pub entry_region_low: Option<Decimal>,
    pub entry_region_high: Option<Decimal>,
    pub current_yes_buy: Option<Decimal>,
    pub current_yes_sell: Option<Decimal>,
    pub current_no_buy: Option<Decimal>,
    pub current_no_sell: Option<Decimal>,
    pub expected_move_cents: Option<Decimal>,
    pub expected_move_available: bool,
    pub reason: String,
    pub invalidation_reasons: Vec<String>,
    pub exit_evidence: Vec<String>,
    pub completion_time_ns: Option<MonotonicNanos>,
    pub result: ThesisResult,
    pub attribution: String,
    pub recommended_entry: Option<Decimal>,
    pub operator_action: Option<String>,
    pub max_favorable: Option<Decimal>,
    pub max_adverse: Option<Decimal>,
}

impl Default for MicroThesis {
    fn default() -> Self {
        Self {
            id: Uuid::new_v4(),
            side: None,
            state: "forming".into(),
            started_monotonic_ns: 0,
            last_changed_monotonic_ns: 0,
            entry_region_low: None,
            entry_region_high: None,
            current_yes_buy: None,
            current_yes_sell: None,
            current_no_buy: None,
            current_no_sell: None,
            expected_move_cents: None,
            expected_move_available: false,
            reason: String::new(),
            invalidation_reasons: Vec::new(),
            exit_evidence: Vec::new(),
            completion_time_ns: None,
            result: ThesisResult::Open,
            attribution: "local executable contract path".into(),
            recommended_entry: None,
            operator_action: None,
            max_favorable: None,
            max_adverse: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowInterpretation {
    pub bias: DirectionalState,
    pub now_value: Option<Decimal>,
    pub target: Option<Decimal>,
    pub delta: Option<Decimal>,
    pub time_remaining_ms: u64,
    pub accumulated_path_points: u64,
    pub settlement_sensitivity: Option<Decimal>,
    pub source_provenance: String,
    pub final_minute_available: bool,
    pub final_minute_count: Option<u32>,
}

impl Default for WindowInterpretation {
    fn default() -> Self {
        Self {
            bias: DirectionalState::Indeterminate,
            now_value: None,
            target: None,
            delta: None,
            time_remaining_ms: 0,
            accumulated_path_points: 0,
            settlement_sensitivity: None,
            source_provenance: "unavailable".into(),
            final_minute_available: false,
            final_minute_count: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionReadiness {
    pub ready: bool,
    pub identity_ok: bool,
    pub book_ok: bool,
    pub essential_stream_ok: bool,
    pub between_windows: bool,
    pub label: String,
}

impl Default for SessionReadiness {
    fn default() -> Self {
        Self {
            ready: false,
            identity_ok: false,
            book_ok: false,
            essential_stream_ok: false,
            between_windows: false,
            label: "waiting for selected-market identity".into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallMarker {
    pub time_unix: i64,
    pub label: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThesisEvaluation {
    pub thesis_id: Uuid,
    pub recommended_side: Option<OutcomeSide>,
    pub entry_region_low: Option<Decimal>,
    pub entry_region_high: Option<Decimal>,
    pub operator_action: Option<String>,
    pub max_favorable: Option<Decimal>,
    pub max_adverse: Option<Decimal>,
    pub result: ThesisResult,
    pub attribution: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdvisorySnapshot {
    pub market_generation: MarketGeneration,
    pub market_ticker: String,
    pub issued_at_monotonic_ns: MonotonicNanos,
    pub action: AdvisoryAction,
    pub favorable_side: Option<OutcomeSide>,
    pub leg_state: LegState,
    pub broad_window_bias: DirectionalState,
    pub local_micro_thesis: MicroThesis,
    pub strength: f64,
    pub urgency: f64,
    pub signal_age_ms: u64,
    pub scale_contributions: Vec<ScaleContribution>,
    pub executable: ExecutableSurface,
    pub settlement: SettlementState,
    pub source_quality: f64,
    pub reason_codes: Vec<String>,
    pub plain_language_reasons: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChartPoint {
    pub monotonic_ns: MonotonicNanos,
    pub wall_time: Option<OffsetDateTime>,
    pub value: Decimal,
    pub source_id: SourceId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObserverSnapshot {
    pub generation: MarketGeneration,
    pub market: ExactMarketIdentity,
    pub advisory: AdvisorySnapshot,
    pub source_health: Vec<SourceHealth>,
    pub paths: Arc<BTreeMap<String, Vec<ChartPoint>>>,
    #[serde(default)]
    pub window: WindowInterpretation,
    #[serde(default)]
    pub completed_theses: Vec<MicroThesis>,
    #[serde(default)]
    pub readiness: SessionReadiness,
    #[serde(default)]
    pub call_markers: Vec<CallMarker>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManualActionKind {
    EnteredYes,
    ExitedYes,
    EnteredNo,
    ExitedNo,
    IgnoredSignal,
    ChangedThesis,
    Note,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManualActionRecord {
    pub id: Uuid,
    pub market_generation: MarketGeneration,
    pub market_ticker: String,
    pub recorded_at: OffsetDateTime,
    pub monotonic_ns: MonotonicNanos,
    pub kind: ManualActionKind,
    pub price: Option<Decimal>,
    pub quantity: Option<Decimal>,
    pub note: Option<String>,
    pub advisory_at_action: AdvisorySnapshot,
}
