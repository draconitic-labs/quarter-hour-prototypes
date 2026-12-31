//! Stable, I/O-free contracts shared by the mathematical engine, coordinator, and UI.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MICROS_PER_DOLLAR: i64 = 1_000_000;
pub const MICROS_PER_CONTRACT: i64 = 1_000_000;
pub const PPM_ONE: u32 = 1_000_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DomainError {
    #[error("{0} must be non-negative")]
    Negative(&'static str),
    #[error("{0} exceeds its allowed range")]
    OutOfRange(&'static str),
    #[error("{0} overflow")]
    Overflow(&'static str),
    #[error("{0} must not be empty")]
    Empty(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimestampNs(i64);

impl TimestampNs {
    pub fn new(value: i64) -> Result<Self, DomainError> {
        if value < 0 {
            return Err(DomainError::Negative("timestamp"));
        }
        Ok(Self(value))
    }

    pub const fn raw(self) -> i64 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PriceMicros(i64);

impl PriceMicros {
    pub fn new(value: i64) -> Result<Self, DomainError> {
        if !(0..=MICROS_PER_DOLLAR).contains(&value) {
            return Err(DomainError::OutOfRange("price"));
        }
        Ok(Self(value))
    }

    pub const fn raw(self) -> i64 {
        self.0
    }

    pub fn complement(self) -> Result<Self, DomainError> {
        Self::new(
            MICROS_PER_DOLLAR
                .checked_sub(self.0)
                .ok_or(DomainError::Overflow("price complement"))?,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CountMicros(i64);

impl CountMicros {
    pub const ZERO: Self = Self(0);

    pub fn new(value: i64) -> Result<Self, DomainError> {
        if value < 0 {
            return Err(DomainError::Negative("count"));
        }
        Ok(Self(value))
    }

    pub const fn raw(self) -> i64 {
        self.0
    }

    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    pub fn checked_add(self, other: Self) -> Result<Self, DomainError> {
        Self::new(
            self.0
                .checked_add(other.0)
                .ok_or(DomainError::Overflow("count addition"))?,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProbabilityPpm(u32);

impl ProbabilityPpm {
    pub fn new(value: u32) -> Result<Self, DomainError> {
        if value > PPM_ONE {
            return Err(DomainError::OutOfRange("probability"));
        }
        Ok(Self(value))
    }

    pub const fn raw(self) -> u32 {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Yes,
    No,
}

impl Side {
    #[must_use]
    pub const fn opposite(self) -> Self {
        match self {
            Self::Yes => Self::No,
            Self::No => Self::Yes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EngineMode {
    Replay,
    Shadow,
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayState {
    Dormant,
    PrerequisitesReady,
    Armed,
    Starting,
    Live,
    Stopping,
    Faulted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaneKind {
    KalshiBook,
    OfficialRelay,
    ConstituentMesh,
    ConstituentVenue,
    Leader,
    PredictedOfficial,
    PredictionMarket,
    PublicTrade,
    OptionalDirectCf,
    OptionalContext,
    BaselineExtremum,
    ResponseKernel,
    Phase,
    Signature,
    Execution,
    Recorder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Healthy,
    Degraded,
    Excluded,
    Recovering,
    HardFault,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ReasonScope {
    Global,
    Lane(LaneKind),
    Source(String),
    Model(String),
    Action,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReasonFact {
    pub code: String,
    pub scope: ReasonScope,
    pub observed_at: TimestampNs,
    pub measured_value: Option<f64>,
    pub threshold_or_margin: Option<f64>,
    pub recovery_condition: String,
    pub pass_count: u64,
    pub fail_count: u64,
    pub recent_pass_rate: ProbabilityPpm,
}

impl ReasonFact {
    pub fn validate(&self) -> Result<(), DomainError> {
        if self.code.trim().is_empty() {
            return Err(DomainError::Empty("reason code"));
        }
        if self.recovery_condition.trim().is_empty() {
            return Err(DomainError::Empty("recovery condition"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LaneHealth {
    pub lane: LaneKind,
    pub source_id: Option<String>,
    pub status: HealthStatus,
    pub age_ns: Option<i64>,
    pub uncertainty: f64,
    pub reasons: Vec<ReasonFact>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, Default)]
pub struct UncertaintyBudget {
    pub feed: f64,
    pub retrieval: f64,
    pub pair: f64,
    pub spacing: f64,
    pub active_set: f64,
    pub forecast: f64,
}

impl UncertaintyBudget {
    pub fn total_variance(self) -> f64 {
        self.feed + self.retrieval + self.pair + self.spacing + self.active_set + self.forecast
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DistributionSummary {
    pub mean: f64,
    pub variance: f64,
    pub p05: f64,
    pub p50: f64,
    pub p95: f64,
}

/// Serde default for optional probability fields on extended contracts.
fn zero_probability() -> ProbabilityPpm {
    ProbabilityPpm::new(0).expect("zero is a valid probability")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceSignal {
    pub signal_id: String,
    pub information_impulse_id: String,
    pub family: String,
    pub side: Side,
    pub horizon_ns: i64,
    pub quantity: CountMicros,
    pub predicted_future_bid: DistributionSummary,
    pub expected_net_value_micros: i64,
    pub expected_shortfall_micros: i64,
    /// Probability that an immediate/taker entry still fills after the
    /// configured order-path latency.
    pub fill_probability: ProbabilityPpm,
    /// Probability that a resting maker entry fills before its quote is lost.
    ///
    /// Older replay records predate this field and deserialize to zero, which
    /// is the only fail-closed compatibility value for a maker proposal.
    #[serde(default = "zero_probability")]
    pub maker_fill_probability: ProbabilityPpm,
    pub quote_survival_probability: ProbabilityPpm,
    /// Probability that the executable exit path reaches the configured
    /// favorable barrier above the entry ask within this signal's horizon,
    /// before an adverse or thesis-break event resolves the race. Zero when
    /// the publisher does not model barriers.
    #[serde(default = "zero_probability")]
    pub favorable_barrier_probability: ProbabilityPpm,
    pub model_uncertainty: f64,
    pub valid_until: TimestampNs,
    pub attribution: Vec<String>,
}

/// Lifecycle of a directional larger-move thesis, published by the
/// mathematical engine per side and consumed by the canonical action selector.
///
/// `Forming`: one qualifying information impulse supports the side.
/// `Confirmed`: the configured number of independent same-direction impulses
/// have arrived. `Decaying`: the side-signed fair state has retraced from its
/// thesis peak beyond the decay threshold (in fair-uncertainty units).
/// `Broken`: retracement beyond the break threshold, or the competing
/// explanations that argue the remaining move is gone dominate. `Absent`: no
/// thesis supports this side (including when the active thesis supports the
/// opposite side).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThesisState {
    Absent,
    Forming,
    Confirmed,
    Decaying,
    Broken,
}

/// Executable valuation of one side's held inventory, published by the
/// mathematical engine and consumed by the one canonical action selector.
///
/// Units: micro-dollars per contract. `continuation_value_micros` is the
/// risk-adjusted continuation value (expected future executable exit value
/// minus the configured risk charge on its uncertainty), maximized over the
/// engine's horizon surface; `immediate_exit_value_micros` is the current
/// executable exit value. Fees are applied by the selector, which owns the
/// reviewed fee schedule, so all values here are fee-free.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SideValuation {
    pub side: Side,
    /// Risk-adjusted continuation value per contract at the best horizon on
    /// the surface, micro-dollars.
    pub continuation_value_micros: i64,
    /// Risk-adjusted continuation value per contract at the shortest
    /// configured horizon, micro-dollars. When this has converged to the
    /// immediate exit while the best-horizon value remains favorable, the
    /// short-term move has arrived but longer-horizon value survives — the
    /// partial-reduction/runner condition.
    pub short_horizon_continuation_micros: i64,
    /// Current executable exit value per contract, micro-dollars.
    pub immediate_exit_value_micros: i64,
    /// Horizon of the best continuation forecast on the receive clock.
    pub horizon_ns: i64,
    /// Standard deviation of the best-horizon continuation forecast,
    /// micro-dollars.
    pub continuation_uncertainty_micros: f64,
    /// Exact terminal CARA indifference bound for resting maker bids on this
    /// side, when inventory risk aversion is configured. The selector must not
    /// post a maker bid above this bound.
    pub maker_price_bound: Option<PriceMicros>,
    /// Executable exit value per contract when the current holding began,
    /// micro-dollars. Present only while inventory is held.
    pub hold_start_exit_value_micros: Option<i64>,
    /// Running peak of the executable exit value since the holding began,
    /// micro-dollars. Present only while inventory is held.
    pub peak_exit_value_micros: Option<i64>,
    /// Larger-move thesis lifecycle for this side.
    pub thesis: ThesisState,
    /// Whether adding to an existing same-side position is currently
    /// justified: a genuinely new independent information impulse has arrived
    /// since the last addition and the thesis is not decaying or broken.
    /// Always true when flat.
    pub scale_in_allowed: bool,
}

/// Both sides' inventory valuation from one decision snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct InventoryValuation {
    pub yes: SideValuation,
    pub no: SideValuation,
}

impl InventoryValuation {
    pub const fn for_side(&self, side: Side) -> &SideValuation {
        match side {
            Side::Yes => &self.yes,
            Side::No => &self.no,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionKind {
    BuyYesTaker,
    BuyNoTaker,
    PostYesMaker,
    PostNoMaker,
    Hold,
    ReduceYes,
    ReduceNo,
    ExitYes,
    ExitNo,
    FlipYesToNo,
    FlipNoToYes,
    NoAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActionProposal {
    pub action: ActionKind,
    pub side: Option<Side>,
    pub quantity: CountMicros,
    pub limit_price: Option<PriceMicros>,
    pub expected_net_value_micros: i64,
    pub expected_shortfall_micros: i64,
    pub impulse_ids: Vec<String>,
    pub reason_codes: Vec<String>,
}

/// One source's live contribution to the continuously signed flagship target.
/// Reliability is always positive: age, gaps, and weak geometry reduce a
/// source's influence but never silently delete it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HorizonVoice {
    pub horizon_ns: i64,
    pub direct_score: f64,
    pub inverse_score: f64,
    pub direct_weight: f64,
    pub inverse_weight: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceVoice {
    pub source_id: String,
    pub direct_score: f64,
    pub inverse_score: f64,
    pub direct_weight: f64,
    pub inverse_weight: f64,
    pub reliability: f64,
    pub age_ns: i64,
    /// Width of the bounded value/probability interval supplied by a one- or
    /// two-sided source. Zero is point-like; one is maximally one-sided.
    pub interval_width: f64,
    pub burst_10ms: f64,
    pub same_receive_10ms: f64,
    pub intensity_10ms: f64,
    pub horizon_voices: Vec<HorizonVoice>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionPreference {
    Maker,
    Taker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractPhase {
    PreOpen,
    OpeningReference,
    Path,
    PreCloseAverage,
    ClosingAverage,
    AwaitingResult,
    Resolved,
    FormallyExpired,
}

/// Explicit exchange lifecycle clock. These fields are descriptive geometry,
/// never entry permissions: the target remains signed through every phase.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContractClock {
    /// Opening-reference window start. This is also the trade start for the
    /// current 15-minute Bitcoin contract family.
    pub start_ns: Option<i64>,
    pub opening_average_start_ns: Option<i64>,
    pub opening_average_end_ns: Option<i64>,
    pub closing_average_start_ns: i64,
    pub closing_average_end_ns: i64,
    pub trade_close_ns: i64,
    pub expected_determination_ns: Option<i64>,
    pub latest_determination_ns: Option<i64>,
    pub formal_expiration_ns: Option<i64>,
    pub settlement_timer_ns: Option<i64>,
    pub result_received_ns: Option<i64>,
    pub phase: ContractPhase,
    /// Signed nanoseconds until trade close, so post-close states remain
    /// distinguishable instead of all collapsing to zero.
    pub tau_trade_ns: i64,
    /// Signed nanoseconds until the closing-average boundaries.
    pub tau_average_start_ns: i64,
    pub tau_average_end_ns: i64,
    pub tau_determine_ns: Option<i64>,
    pub tau_expire_ns: Option<i64>,
    pub elapsed_ns: i64,
    pub elapsed_fraction: f64,
    pub remaining_to_close_ns: i64,
    pub final_open_observation_count: u32,
    pub observed_open_observation_count: u32,
    pub open_observations_left: u32,
    pub final_close_observation_count: u32,
    pub observed_close_observation_count: u32,
    pub close_observations_left: u32,
}

/// Strategy intent before exchange constraints are applied.
///
/// `signed_scale` multiplies the operator's cash-scale dial. It is not an
/// order-funds ceiling. The signed desired position can therefore remain live
/// while a temporarily missing book, pending transition, or exchange limit
/// leaves an executable residual.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategicTarget {
    pub signed_scale: f64,
    pub side: Side,
    pub desired_signed_count_micros: i64,
    pub actual_signed_count_micros: i64,
    pub residual_signed_count_micros: i64,
    pub turn_probability: f64,
    pub uncertainty: f64,
    pub expression: ExecutionPreference,
    #[serde(default)]
    pub contract_clock: Option<ContractClock>,
    pub active_source_count: u32,
    pub source_voices: Vec<SourceVoice>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionRecord {
    pub decision_id: String,
    pub strategy_id: String,
    pub mode: EngineMode,
    pub decided_at: TimestampNs,
    pub input_sequence: u64,
    pub config_fingerprint: String,
    pub source_manifest_id: String,
    pub model_version: String,
    pub lane_health: Vec<LaneHealth>,
    pub evidence: Vec<EvidenceSignal>,
    #[serde(default)]
    pub strategic_target: Option<StrategicTarget>,
    pub proposals: Vec<ActionProposal>,
    pub selected: ActionProposal,
    pub declines: Vec<ReasonFact>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorLimits {
    pub capital_allocation_micros: i64,
    pub maximum_loss_micros: i64,
    pub maximum_drawdown_micros: i64,
    pub maximum_position: CountMicros,
    pub maximum_aggregate_exposure: CountMicros,
    pub maximum_order_rate: u32,
    pub cancel_reserve_tokens: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum OperatorCommand {
    Arm { acknowledgement: String },
    Start { acknowledgement: String },
    Stop,
    EngageKill { confirmation: String },
    RequestRecovery { code: String },
    ExportEvidence,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_complement_is_exact() {
        let yes = PriceMicros::new(370_000).unwrap();
        assert_eq!(yes.complement().unwrap().raw(), 630_000);
    }

    #[test]
    fn probability_is_bounded() {
        assert!(ProbabilityPpm::new(PPM_ONE).is_ok());
        assert!(ProbabilityPpm::new(PPM_ONE + 1).is_err());
    }

    #[test]
    fn uncertainty_components_sum_as_variances() {
        let budget = UncertaintyBudget {
            feed: 1.0,
            retrieval: 2.0,
            pair: 3.0,
            spacing: 4.0,
            active_set: 5.0,
            forecast: 6.0,
        };
        assert!((budget.total_variance() - 21.0).abs() < f64::EPSILON);
    }
}
