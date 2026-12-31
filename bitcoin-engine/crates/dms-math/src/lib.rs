//! The flagship causal mathematical engine.
//!
//! Implementations publish evidence distributions and never create orders.
//!
//! # What this crate is
//!
//! The observation-to-evidence engine of the flagship BTC universal dual-momentum
//! local-extremum trader. It owns settlement-aware fair state with the exact
//! authoritative final-window accumulator ([`settlement`]), the public-mesh
//! benchmark functional with screen hysteresis ([`brti`]) and its
//! timestamp-aligned fidelity/prediction status ([`mesh`]), strictly causal
//! one-sided jets ([`jets`]), the two latent log-odds states with the
//! time-gridded response kernel, causal phase bank, and decayed signed area
//! ([`transport`]), the runtime competing-explanation extremum classifier and
//! competing-risk first passage ([`extremum`]), the bounded executable-value
//! evidence contract with actual conditional Expected Shortfall ([`evidence`]),
//! and lane-local validity envelopes ([`validity`]).
//!
//! # What this crate is not
//!
//! There is no order sink, no network client, no credential path, and no second
//! decision path. [`MathematicalEngine::evaluate`] returns evidence signals, an
//! inventory valuation, lane health, and decline facts; the coordinator's
//! `select_action` is the one canonical selector for replay, shadow, and live.
//!
//! # Causal discipline
//!
//! Every estimator is a fold over events ordered by the local monotonic receive
//! clock. Nothing is centred, nothing is retrospective, and every filter
//! publishes its own delay. [`FlagshipMathEngine::evaluate`] rejects an input
//! whose sequence or receive time moves backwards, so a replay that reproduces
//! the input order reproduces the output exactly.
//!
//! # Units
//!
//! Benchmark levels are USD ("level units"), `MICROS_PER_LEVEL` micro-units per
//! level on the wire. Contract prices are micro-dollars in `[0, 1e6]`.
//! Log-odds and Fisher coordinates are dimensionless; their time derivatives are
//! per second. Drift is level units per second; volatility is level units per
//! square-root second; hazards and intensities are per second. Timestamps are
//! nanoseconds on the local receive clock unless a field name says otherwise.

pub mod brti;
pub mod dynamics;
pub mod evidence;
pub mod extremum;
pub mod jets;
pub mod mesh;
pub mod numeric;
pub mod settlement;
pub mod transport;
pub mod validity;

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};

use dms_domain::{
    CountMicros, EvidenceSignal, InventoryValuation, LaneHealth, LaneKind, PPM_ONE, PriceMicros,
    ProbabilityPpm, ReasonFact, ReasonScope, Side, SideValuation, ThesisState, TimestampNs,
    UncertaintyBudget,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::brti::{MethodologyParameters, ScreenMemory, VenueBook};
use crate::dynamics::{
    DynamicsConfig, DynamicsSummary, DynamicsTracker, SequentialConfig, SequentialStatistics,
    SequentialSummary, StandardizedStep,
};
use crate::evidence::{
    CostModel, EvidenceItem, InventoryState, MixtureComponent, Opportunity,
    combine_common_evidence, evidence_signal, information_impulse_id, mixture_expected_shortfall,
};
use crate::extremum::{
    CompetingHazards, ExplanationFeatures, ExplanationModel, ExplanationPosterior, HawkesConfig,
    HawkesState, TurningFeatures, TurningModel, fill_before_quote_loss, first_passage,
    modulate_hazards,
};
use crate::jets::{CausalJet, CausalJetWindow, JetConfig, JetSample};
use crate::mesh::{
    FidelityStatus, HypothesisEnsemble, MeshResiduals, NowcastAligner, RetainedNowcast,
    SpacingStatus, UncertaintyInputs, mesh_nowcast, mesh_uncertainty, next_official_forecast,
};
use crate::numeric::{finite, logistic};
use crate::settlement::{
    DiffusionState, NANOS_PER_SECOND, SettlementAccumulator, SettlementComparison, SettlementModel,
    SettlementPhase, SettlementWindow, transport_jacobian,
};
use crate::transport::{
    LatentOdds, LatentOddsConfig, LatentOddsFilter, PhaseBand, ResponseKernel,
    ResponseKernelConfig, SignedAreaState, fisher_acceleration, fisher_velocity,
};
use crate::validity::{EnvelopeObservation, EnvelopeVerdict, LaneRegistry, ValidityEnvelope};

/// Micro-units per benchmark level unit (USD).
pub const MICROS_PER_LEVEL: f64 = 1e6;

fn fisher_velocity_latency_cost_micros(
    fisher_velocity: f64,
    probability: f64,
    latency_reserve_seconds: f64,
) -> f64 {
    let price_coordinate_jacobian = (probability * (1.0 - probability)).max(0.0).sqrt();
    fisher_velocity.abs() * price_coordinate_jacobian * latency_reserve_seconds * f64::from(PPM_ONE)
}

/// The relay's authoritative final-window accumulator fields, passed through
/// typed rather than collapsed into a Boolean.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthoritativeAccumulator {
    /// Running windowed average in level micro-units.
    pub average_micros: i64,
    /// Number of observations the average covers.
    pub count: u32,
    /// Window boundaries on the relay clock, when published.
    pub window_start_ns: Option<i64>,
    pub window_end_ns: Option<i64>,
}

/// One aggregated executable book level on the `YES`-leg price scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLadderLevel {
    pub price: PriceMicros,
    pub quantity: CountMicros,
}

/// Direction of the initiating order on one public trade tape.
///
/// `Unknown` is deliberately distinct from zero quantity: sources such as the
/// LMAX ticker can still contribute arrival/intensity facts without pretending
/// that their last-price update identifies the aggressor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicTradeDirection {
    Buy,
    Sell,
    Unknown,
}

/// One typed causal observation carried by a [`MathInput`].
///
/// The engine updates the smallest affected state per event rather than waiting
/// for a bar to close. Every observation names its source identity, units, and
/// timing; there is no untyped feature bag at this boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "observation", rename_all = "snake_case")]
pub enum Observation {
    /// Several receive-ordered observations that became available before one
    /// coordinator decision. The assembler uses this when queued control truth
    /// (for example inventory or the market window) and a source update must
    /// reach the engine atomically without dropping or delaying either one.
    Batch { observations: Vec<Observation> },
    /// The traded market's clock, target, final observation count, and verified
    /// comparison operator.
    MarketWindow {
        #[serde(default)]
        start_ns: Option<i64>,
        end_ns: i64,
        averaging_ns: i64,
        #[serde(default)]
        expected_determination_ns: Option<i64>,
        #[serde(default)]
        latest_determination_ns: Option<i64>,
        #[serde(default)]
        formal_expiration_ns: Option<i64>,
        #[serde(default)]
        settlement_timer_ns: Option<i64>,
        target_micros: i64,
        final_observation_count: u32,
        comparison: SettlementComparison,
    },
    /// Receipt of the exchange's authoritative result/lifecycle transition.
    /// This advances the strategy clock; it does not erase the signed target.
    MarketResult { result_received_ns: i64 },
    /// An official relayed benchmark observation. Settlement truth.
    OfficialRelay {
        value_micros: i64,
        /// The relay's own calculation/effective time when published; absent
        /// falls back to the receive time with widened uncertainty.
        effective_time_ns: Option<i64>,
        /// Authoritative final-window accumulator state, when present.
        accumulator: Option<AuthoritativeAccumulator>,
    },
    /// Reconstructed public constituent books on the local receive clock.
    ConstituentMesh { books: Vec<VenueBook> },
    /// Executable Kalshi ladders: `YES` bids and `NO` bids on the `YES`-leg
    /// scale, best price first. Depth is preserved so opportunities can be
    /// quantity-specific.
    KalshiBook {
        yes_bids: Vec<BookLadderLevel>,
        no_bids: Vec<BookLadderLevel>,
        #[serde(default)]
        received_at_ns: Option<i64>,
        #[serde(default)]
        source_time_ns: Option<i64>,
    },
    /// A fast external leader quote (spot/perpetual/futures mid), used for
    /// drift fusion in the next-official forecast. Never inserted into the
    /// methodology mesh.
    LeaderQuote {
        source: String,
        /// Original local receive-clock time. Delayed publication after a
        /// Kalshi recovery cannot make an old leader quote look fresh.
        received_at_ns: i64,
        source_time_ns: Option<i64>,
        bid_price_micros: Option<i64>,
        ask_price_micros: Option<i64>,
        bid_quantity_micros: Option<i64>,
        ask_quantity_micros: Option<i64>,
        mid_price_micros: i64,
    },
    /// A model prediction of a future official benchmark state. This is
    /// deliberately distinct from [`Observation::OfficialRelay`]: predictions
    /// may influence a forecast only through artifact-fitted reliability and
    /// never update official truth, the accumulator, or fidelity residuals.
    PredictedOfficialState {
        source: String,
        predicted_value_micros: i64,
        target_effective_time_ns: i64,
        prediction_variance_micros2: f64,
        source_time_ns: Option<i64>,
    },
    /// A normalized external prediction-market book. Contract semantics remain
    /// attached to the quote so unlike horizons/directions cannot be confused
    /// with official observations or the executable Kalshi market.
    PredictionMarketBook {
        source: String,
        /// Shared-cause family used to prevent several contracts or mirrors of
        /// one information source from receiving several full votes.
        #[serde(default)]
        correlation_tag: String,
        instrument: String,
        received_at_ns: i64,
        direction: PredictionDirection,
        horizon_ns: i64,
        expiry_ns: i64,
        strike_micros: Option<i64>,
        bid_probability_micros: Option<i64>,
        ask_probability_micros: Option<i64>,
        bid_quantity_micros: Option<i64>,
        ask_quantity_micros: Option<i64>,
        source_time_ns: Option<i64>,
    },
    /// One normalized, non-historical public trade. Rolling features are built
    /// independently per source inside the engine; this lane never enters the
    /// benchmark methodology mesh.
    PublicTrade {
        source: String,
        trade_id: String,
        /// Original local receive-clock time. This remains authoritative when
        /// a Kalshi desynchronization delays delivery to the engine.
        received_at_ns: i64,
        price_micros: i64,
        quantity_micros: i64,
        direction: PublicTradeDirection,
        source_time_ns: Option<i64>,
    },
    /// Transport/recovery completeness for one trade tape. A connected socket
    /// alone is not completeness; supervisors publish `true` only after their
    /// configured recovery gate and any source-specific reconciliation pass.
    PublicTradeStatus { source: String, complete: bool },
    /// Authoritative inventory published by the coordinator.
    Inventory { inventory: InventoryState },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MathInput {
    pub receive_sequence: u64,
    pub receive_time_ns: i64,
    /// Optional typed observation. Absent inputs are heartbeats that advance the
    /// transport clock and re-publish current state without new information.
    #[serde(default)]
    pub observation: Option<Observation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredictionDirection {
    Up,
    Down,
}

impl MathInput {
    pub fn heartbeat(receive_sequence: u64, receive_time_ns: i64) -> Self {
        Self {
            receive_sequence,
            receive_time_ns,
            observation: None,
        }
    }

    #[must_use]
    pub fn with_observation(mut self, observation: Observation) -> Self {
        self.observation = Some(observation);
        self
    }
}

/// The published fair state, in both coordinate systems the engine maintains.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FairStateSummary {
    pub phase: SettlementPhase,
    pub fair_probability: f64,
    pub fair_log_odds: f64,
    pub kalshi_log_odds: f64,
    pub gap: f64,
    pub fisher_gap: f64,
    /// Variance of the fair log-odds transported from benchmark uncertainty.
    pub fair_log_odds_variance: f64,
    /// Whether the current benchmark path is entitled to an exact-functional claim.
    pub exact_functional_entitled: bool,
    /// Required remaining accumulator mean, when the final window is open.
    pub required_remaining_mean_micros: Option<f64>,
    /// True once only the final observation is outstanding, where the recursion
    /// must not be stepped.
    pub final_observation_pending: bool,
    /// Official observations reconciled into the accumulator so far.
    pub accumulator_observed_count: Option<u32>,
}

/// The competing-explanation verdict for one side's candidate extremum.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SideAssessment {
    pub side: Side,
    /// Posterior mass on the genuine-reversal explanation.
    pub genuine: f64,
    /// Code of the dominant explanation.
    pub dominant_code: String,
    pub dominant_mass: f64,
    /// Posterior mass on explanations that argue for the opposite side.
    pub opposite_side_mass: f64,
}

/// The exact causal vectors consumed by the live turning and explanation
/// models for one side at one receive-clock decision point.
///
/// Publishing these vectors makes calibration and operator diagnostics inspect
/// the production quantities themselves instead of a separately reimplemented
/// feature path.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SideFeatureSnapshot {
    pub side: Side,
    pub turning: TurningFeatures,
    pub explanation: ExplanationFeatures,
}

/// Current causal rolling trade-flow features for one physical source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicTradeFeatureSnapshot {
    pub source: String,
    pub correlation_tag: String,
    pub directional: bool,
    pub age_ns: i64,
    /// Signed quantity divided by total directional quantity, in `[-1, 1]`.
    pub signed_imbalance: f64,
    /// Directional trades per second inside the artifact window.
    pub intensity_per_second: f64,
    /// Recent-half minus prior-half directional intensity, per second.
    pub acceleration_per_second2: f64,
    /// Signed share of window quantity belonging to the latest same-side run.
    pub sweep: f64,
    /// Signed arrival precedence against other correlation groups, in `[-1, 1]`.
    pub cross_venue_arrival_order: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MathOutput {
    pub evidence: Vec<EvidenceSignal>,
    pub model_version: String,
    #[serde(default)]
    pub lane_health: Vec<LaneHealth>,
    #[serde(default)]
    pub declines: Vec<ReasonFact>,
    #[serde(default)]
    pub uncertainty: UncertaintyBudget,
    #[serde(default)]
    pub fair_state: Option<FairStateSummary>,
    /// Executable valuation of held inventory for the canonical selector.
    #[serde(default)]
    pub valuation: Option<InventoryValuation>,
    /// Competing-explanation assessments per side, when computable.
    #[serde(default)]
    pub assessments: Vec<SideAssessment>,
    /// Runtime volatility, jump-share, innovation-health, and sequential
    /// thesis evidence facts. Absent only in records that predate the field.
    #[serde(default)]
    pub dynamics: Option<DynamicsSummary>,
    /// Exact model inputs used at this decision point, when fair and book truth
    /// are available.
    #[serde(default)]
    pub model_features: Vec<SideFeatureSnapshot>,
    /// Source-local public trade features used by the admitted trade-flow
    /// family. Empty when no trade artifact is configured or no source spoke.
    #[serde(default)]
    pub public_trade_features: Vec<PublicTradeFeatureSnapshot>,
}

impl MathOutput {
    /// Reject any non-finite published float before it reaches a journal.
    ///
    /// A JSON encoder cannot represent `NaN` or an infinity, so a state that would
    /// silently corrupt the decision record is caught here instead.
    pub fn validate_publishable(&self) -> Result<(), MathError> {
        finite("uncertainty", self.uncertainty.total_variance())?;
        for signal in &self.evidence {
            finite("evidence mean", signal.predicted_future_bid.mean)?;
            finite("evidence variance", signal.predicted_future_bid.variance)?;
            finite("evidence p05", signal.predicted_future_bid.p05)?;
            finite("evidence p95", signal.predicted_future_bid.p95)?;
            finite("model uncertainty", signal.model_uncertainty)?;
        }
        for lane in &self.lane_health {
            finite("lane uncertainty", lane.uncertainty)?;
        }
        for fact in self
            .declines
            .iter()
            .chain(self.lane_health.iter().flat_map(|lane| lane.reasons.iter()))
        {
            if let Some(value) = fact.measured_value {
                finite("reason measurement", value)?;
            }
            if let Some(value) = fact.threshold_or_margin {
                finite("reason threshold", value)?;
            }
        }
        if let Some(state) = &self.fair_state {
            finite("fair probability", state.fair_probability)?;
            finite("fair log odds", state.fair_log_odds)?;
            finite("Kalshi log odds", state.kalshi_log_odds)?;
            finite("Fisher gap", state.fisher_gap)?;
            finite("fair log-odds variance", state.fair_log_odds_variance)?;
        }
        if let Some(valuation) = &self.valuation {
            for side in [&valuation.yes, &valuation.no] {
                finite(
                    "continuation uncertainty",
                    side.continuation_uncertainty_micros,
                )?;
            }
        }
        for assessment in &self.assessments {
            finite("assessment genuine", assessment.genuine)?;
            finite("assessment opposite mass", assessment.opposite_side_mass)?;
        }
        for snapshot in &self.model_features {
            for value in snapshot.turning.vector() {
                finite("turning feature", value)?;
            }
            for value in snapshot.explanation.vector() {
                finite("explanation feature", value)?;
            }
        }
        for snapshot in &self.public_trade_features {
            for value in [
                snapshot.signed_imbalance,
                snapshot.intensity_per_second,
                snapshot.acceleration_per_second2,
                snapshot.sweep,
                snapshot.cross_venue_arrival_order,
            ] {
                finite("public trade feature", value)?;
            }
        }
        if let Some(dynamics) = &self.dynamics {
            finite(
                "effective volatility",
                dynamics.effective_volatility_per_root_second,
            )?;
            finite("jump share", dynamics.jump_share)?;
            finite("innovation mean", dynamics.innovation_mean)?;
            finite("innovation variance", dynamics.innovation_variance)?;
            finite("innovation lag-1", dynamics.innovation_lag1)?;
            if let Some(sequential) = &dynamics.sequential {
                finite("direction llr", sequential.direction_llr)?;
                finite("stall cusum", sequential.stall_cusum)?;
                finite("reversal cusum", sequential.reversal_cusum)?;
            }
        }
        Ok(())
    }
}

pub trait MathematicalEngine: Send + Sync {
    fn evaluate(&mut self, input: &MathInput) -> Result<MathOutput, MathError>;
}

#[derive(Debug, thiserror::Error)]
pub enum MathError {
    #[error("invalid causal input: {0}")]
    InvalidInput(String),
    #[error("model is outside its validity envelope: {0}")]
    OutsideEnvelope(String),
    /// A stable domain type rejected a value the engine tried to publish.
    #[error(transparent)]
    Domain(#[from] dms_domain::DomainError),
}

impl MathError {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidInput(message.into())
    }

    pub fn envelope(message: impl Into<String>) -> Self {
        Self::OutsideEnvelope(message.into())
    }
}

/// Causal band configuration for one phase lane.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BandConfig {
    pub angular_frequency: f64,
    pub decay: f64,
    pub smoothing: f64,
}

/// Versioned identity of the calibration artifact this configuration came from.
///
/// The engine does not invent coefficients: every fitted value in [`MathConfig`]
/// is traceable to an artifact. `calibration_method = "structural-uncalibrated"`
/// is the honest label for the transparent baseline before replay fitting; an
/// expired artifact suppresses new entries with a repairable reason and never
/// removes exit authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct EntryCalibrationEvidence {
    /// SHA-256 of the successful capture manifest that authorized calibration.
    pub capture_manifest_sha256: String,
    /// SHA-256 of the canonical, disjoint training event block.
    pub training_data_sha256: String,
    /// SHA-256 of the canonical, disjoint out-of-time evaluation event block.
    pub evaluation_data_sha256: String,
    pub training_started_at_ns: i64,
    pub evaluation_started_at_ns: i64,
    pub evaluation_ended_at_ns: i64,
    pub training_event_count: u64,
    pub evaluation_event_count: u64,
    /// Exact reviewed runtime manifest identity used by the capture.
    pub source_manifest_id: String,
    /// SHA-256 of the causal source topology (adapter protocols, pairs,
    /// scaling, endpoints, and source timing rules) admitted to the math.
    /// Operational risk overlays are intentionally outside this identity.
    pub causal_source_topology_sha256: String,
    /// SHA-256 of the entire fitted `MathConfig`, including calibration
    /// provenance and gate outcomes. Only this self-referential field is blanked
    /// while hashing. Any post-fit coefficient, dynamics, sequential, gate, or
    /// provenance edit therefore invalidates entry readiness without making the
    /// file unreadable.
    pub calibrated_math_payload_sha256: String,
    pub capture_market_ticker: String,
    pub capture_series_ticker: String,
    /// Sorted optional lane identifiers admitted to the fitted math. Capture-
    /// only lanes are intentionally absent.
    pub admitted_optional_lane_ids: Vec<String>,
    /// Dependence-aware estimator-matched null trials used by the calibration
    /// harness. Entry readiness requires a nontrivial bank, not a single toy
    /// path.
    pub estimator_matched_null_trials: u32,
    /// A capture fraction above one in a known world is evidence of leakage.
    pub maximum_known_world_capture_fraction_ppm: u32,
    /// Largest fee-net entry edge emitted in estimator-matched
    /// no-information worlds. Readiness requires this to be non-positive.
    pub no_information_maximum_edge_micros: i64,
    pub leakage_detected: bool,
    pub no_information_gate_passed: bool,
    pub dynamics_gate_passed: bool,
    pub sequential_gate_passed: bool,
    pub feature_v2_ablation_passed: bool,
    pub admitted_lane_ablation_passed: bool,
}

impl EntryCalibrationEvidence {
    fn hash_is_valid(value: &str) -> bool {
        value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
    }

    pub fn validate(
        &self,
        trained_through_ns: i64,
        valid_until_ns: Option<i64>,
    ) -> Result<(), MathError> {
        for (label, value) in [
            ("capture manifest", self.capture_manifest_sha256.as_str()),
            (
                "causal source topology",
                self.causal_source_topology_sha256.as_str(),
            ),
            (
                "calibrated math payload",
                self.calibrated_math_payload_sha256.as_str(),
            ),
            ("training data", self.training_data_sha256.as_str()),
            ("evaluation data", self.evaluation_data_sha256.as_str()),
        ] {
            if !Self::hash_is_valid(value) {
                return Err(MathError::invalid(format!(
                    "{label} identity must be an exact 64-hex SHA-256"
                )));
            }
        }
        if self.training_started_at_ns < 0
            || self.training_started_at_ns > trained_through_ns
            || self.evaluation_started_at_ns <= trained_through_ns
            || self.evaluation_ended_at_ns < self.evaluation_started_at_ns
        {
            return Err(MathError::invalid(
                "calibration training and evaluation windows must be ordered and disjoint",
            ));
        }
        if valid_until_ns.is_some_and(|valid_until| valid_until <= self.evaluation_ended_at_ns) {
            return Err(MathError::invalid(
                "artifact validity must extend beyond its out-of-time evaluation window",
            ));
        }
        if self.training_event_count == 0 || self.evaluation_event_count == 0 {
            return Err(MathError::invalid(
                "calibration training and evaluation blocks must both be non-empty",
            ));
        }
        if self.source_manifest_id.trim().is_empty()
            || self.capture_market_ticker.trim().is_empty()
            || self.capture_series_ticker.trim().is_empty()
            || self
                .admitted_optional_lane_ids
                .iter()
                .any(|lane| lane.trim().is_empty())
            || self
                .admitted_optional_lane_ids
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
        {
            return Err(MathError::invalid(
                "calibration source manifest and sorted unique admitted-lane identities are required",
            ));
        }
        Ok(())
    }

    fn all_entry_gates_pass(&self) -> bool {
        self.estimator_matched_null_trials >= 128
            && self.maximum_known_world_capture_fraction_ppm <= 1_000_000
            && self.no_information_maximum_edge_micros <= 0
            && !self.leakage_detected
            && self.no_information_gate_passed
            && self.dynamics_gate_passed
            && self.sequential_gate_passed
            && self.feature_v2_ablation_passed
            && self.admitted_lane_ablation_passed
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelArtifact {
    pub artifact_id: String,
    /// Feature schema the coefficients were fitted against.
    pub feature_schema: String,
    /// How the values were produced: `structural-uncalibrated` or a fitting
    /// pipeline identifier such as `replay-fit-v1`.
    pub calibration_method: String,
    /// Receive-clock end of the training data; zero for structural values.
    pub trained_through_ns: i64,
    /// Hard expiry for new entries; `None` means no expiry is configured.
    pub valid_until_ns: Option<i64>,
    /// SHA-256 of the complete immutable source capture; empty for structural
    /// values. The disjoint training/evaluation identities live in
    /// [`EntryCalibrationEvidence`].
    pub source_data_sha256: String,
    /// Machine-readable proof that every gate needed for new-entry use passed.
    /// Missing evidence keeps a fitted/partial artifact available for replay,
    /// valuation, and risk reduction, but never for new entries.
    #[serde(default)]
    pub entry_calibration: Option<EntryCalibrationEvidence>,
}

/// Whether an artifact may support new-entry evidence at a receive clock.
///
/// Structural and incomplete artifacts remain valid configuration objects so
/// replay, valuation, and risk reduction can inspect them. They are not
/// deployment-ready entry artifacts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryArtifactReadiness {
    Ready,
    StructuralOnly,
    TrainingDataMissing,
    TrainingDataSha256Invalid,
    TrainingBoundaryMissing,
    ValidityBoundMissing,
    FeatureSchemaMismatch,
    CalibrationEvidenceMissing,
    CalibrationEvidenceInvalid,
    CalibratedPayloadMismatch,
    CalibrationGateFailed,
    TrainingWindowOverlap,
    EvaluationWindowOverlap,
    Expired,
}

impl EntryArtifactReadiness {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ready => "READY",
            Self::StructuralOnly => "STRUCTURAL_ONLY",
            Self::TrainingDataMissing => "TRAINING_DATA_MISSING",
            Self::TrainingDataSha256Invalid => "TRAINING_DATA_SHA256_INVALID",
            Self::TrainingBoundaryMissing => "TRAINING_BOUNDARY_MISSING",
            Self::ValidityBoundMissing => "VALIDITY_BOUND_MISSING",
            Self::FeatureSchemaMismatch => "FEATURE_SCHEMA_MISMATCH",
            Self::CalibrationEvidenceMissing => "CALIBRATION_EVIDENCE_MISSING",
            Self::CalibrationEvidenceInvalid => "CALIBRATION_EVIDENCE_INVALID",
            Self::CalibratedPayloadMismatch => "CALIBRATED_PAYLOAD_MISMATCH",
            Self::CalibrationGateFailed => "CALIBRATION_GATE_FAILED",
            Self::TrainingWindowOverlap => "TRAINING_WINDOW_OVERLAP",
            Self::EvaluationWindowOverlap => "EVALUATION_WINDOW_OVERLAP",
            Self::Expired => "EXPIRED",
        }
    }

    pub const fn reason_code(self) -> Option<&'static str> {
        match self {
            Self::Ready => None,
            Self::StructuralOnly => Some("ENTRY_MODEL_ARTIFACT_STRUCTURAL_ONLY"),
            Self::TrainingDataMissing => Some("ENTRY_MODEL_ARTIFACT_TRAINING_DATA_MISSING"),
            Self::TrainingDataSha256Invalid => {
                Some("ENTRY_MODEL_ARTIFACT_TRAINING_DATA_SHA256_INVALID")
            }
            Self::TrainingBoundaryMissing => Some("ENTRY_MODEL_ARTIFACT_TRAINING_BOUNDARY_MISSING"),
            Self::ValidityBoundMissing => Some("ENTRY_MODEL_ARTIFACT_VALIDITY_BOUND_MISSING"),
            Self::FeatureSchemaMismatch => Some("ENTRY_MODEL_ARTIFACT_FEATURE_SCHEMA_MISMATCH"),
            Self::CalibrationEvidenceMissing => {
                Some("ENTRY_MODEL_ARTIFACT_CALIBRATION_EVIDENCE_MISSING")
            }
            Self::CalibrationEvidenceInvalid => {
                Some("ENTRY_MODEL_ARTIFACT_CALIBRATION_EVIDENCE_INVALID")
            }
            Self::CalibratedPayloadMismatch => {
                Some("ENTRY_MODEL_ARTIFACT_CALIBRATED_PAYLOAD_MISMATCH")
            }
            Self::CalibrationGateFailed => Some("ENTRY_MODEL_ARTIFACT_CALIBRATION_GATE_FAILED"),
            Self::TrainingWindowOverlap => Some("ENTRY_MODEL_ARTIFACT_TRAINING_WINDOW_OVERLAP"),
            Self::EvaluationWindowOverlap => Some("ENTRY_MODEL_ARTIFACT_EVALUATION_WINDOW_OVERLAP"),
            Self::Expired => Some("ENTRY_MODEL_ARTIFACT_EXPIRED"),
        }
    }

    pub const fn recovery_condition(self) -> &'static str {
        match self {
            Self::Ready => "none",
            Self::StructuralOnly => {
                "fit and load a non-structural model artifact before enabling new entries"
            }
            Self::TrainingDataMissing => {
                "load an artifact carrying the SHA-256 of its frozen training data"
            }
            Self::TrainingDataSha256Invalid => {
                "replace the training-data identity with an exact 64-hex SHA-256"
            }
            Self::TrainingBoundaryMissing => {
                "load an artifact with a positive receive-clock training boundary"
            }
            Self::ValidityBoundMissing => {
                "load an artifact with a hard receive-clock validity bound"
            }
            Self::FeatureSchemaMismatch => {
                "fit and load an artifact for the exact flagship-features-v3 schema"
            }
            Self::CalibrationEvidenceMissing => {
                "run the complete manifest-bound chronological calibration harness"
            }
            Self::CalibrationEvidenceInvalid => {
                "replace the artifact with valid disjoint training/evaluation provenance"
            }
            Self::CalibratedPayloadMismatch => {
                "restore the exact fitted mathematical payload or rerun full calibration"
            }
            Self::CalibrationGateFailed => {
                "repair and rerun every dynamics, sequential, ablation, and leak gate"
            }
            Self::TrainingWindowOverlap => {
                "evaluate only events strictly after the artifact training boundary"
            }
            Self::EvaluationWindowOverlap => {
                "evaluate only events strictly after the artifact out-of-time evaluation window"
            }
            Self::Expired => "recalibrate and load a current model artifact",
        }
    }
}

impl ModelArtifact {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.artifact_id.trim().is_empty()
            || self.feature_schema.trim().is_empty()
            || self.calibration_method.trim().is_empty()
        {
            return Err(MathError::invalid(
                "artifact id, feature schema, and calibration method must be set",
            ));
        }
        if self.trained_through_ns < 0 {
            return Err(MathError::invalid(
                "artifact training boundary must be non-negative",
            ));
        }
        if let Some(valid_until) = self.valid_until_ns
            && valid_until <= self.trained_through_ns
        {
            return Err(MathError::invalid(
                "artifact expiry must postdate its training boundary",
            ));
        }
        if let Some(evidence) = &self.entry_calibration {
            evidence.validate(self.trained_through_ns, self.valid_until_ns)?;
        }
        Ok(())
    }

    pub fn expired_at(&self, now_ns: i64) -> bool {
        self.valid_until_ns.is_some_and(|until| now_ns > until)
    }

    /// Classify entry readiness without turning incomplete calibration into a
    /// global construction failure.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    pub fn entry_readiness_at(&self, now_ns: Option<i64>) -> EntryArtifactReadiness {
        if self
            .calibration_method
            .trim()
            .eq_ignore_ascii_case("structural-uncalibrated")
        {
            return EntryArtifactReadiness::StructuralOnly;
        }
        let source_hash = self.source_data_sha256.trim();
        if source_hash.is_empty() {
            return EntryArtifactReadiness::TrainingDataMissing;
        }
        if source_hash.len() != 64 || !source_hash.bytes().all(|value| value.is_ascii_hexdigit()) {
            return EntryArtifactReadiness::TrainingDataSha256Invalid;
        }
        if self.trained_through_ns <= 0 {
            return EntryArtifactReadiness::TrainingBoundaryMissing;
        }
        if self.valid_until_ns.is_none() {
            return EntryArtifactReadiness::ValidityBoundMissing;
        }
        if self.feature_schema.trim() != "flagship-features-v3" {
            return EntryArtifactReadiness::FeatureSchemaMismatch;
        }
        let Some(evidence) = self.entry_calibration.as_ref() else {
            return EntryArtifactReadiness::CalibrationEvidenceMissing;
        };
        if evidence
            .validate(self.trained_through_ns, self.valid_until_ns)
            .is_err()
        {
            return EntryArtifactReadiness::CalibrationEvidenceInvalid;
        }
        if !evidence.all_entry_gates_pass() {
            return EntryArtifactReadiness::CalibrationGateFailed;
        }
        if now_ns.is_some_and(|now| now <= self.trained_through_ns) {
            return EntryArtifactReadiness::TrainingWindowOverlap;
        }
        if now_ns.is_some_and(|now| now <= evidence.evaluation_ended_at_ns) {
            return EntryArtifactReadiness::EvaluationWindowOverlap;
        }
        if now_ns.is_some_and(|now| self.expired_at(now)) {
            return EntryArtifactReadiness::Expired;
        }
        EntryArtifactReadiness::Ready
    }
}

/// External leader fusion configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeaderConfig {
    /// Artifact-fitted coefficient on leader versus official drift. It is
    /// non-negative but intentionally uncapped: held-out evidence, not a
    /// structural ceiling, determines whether a leader may dominate.
    pub drift_weight: f64,
    /// A leader older than this contributes nothing.
    pub maximum_age_ns: i64,
    pub jet: JetConfig,
    /// Artifact-fitted source reliability and logical provenance grouping.
    /// When non-empty, unlisted leader observations remain recorded but cannot
    /// influence the forecast.
    #[serde(default)]
    pub sources: BTreeMap<String, LeaderSourceConfig>,
    /// Causal EWMA gain for the official-minus-leader basis state.
    #[serde(default = "default_leader_basis_smoothing")]
    pub basis_smoothing: f64,
    /// Irreducible basis-state variance in benchmark level squared.
    #[serde(default = "default_leader_basis_variance_floor")]
    pub basis_variance_floor_levels2: f64,
}

fn default_leader_basis_smoothing() -> f64 {
    0.1
}

fn default_leader_basis_variance_floor() -> f64 {
    1.0
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LeaderSourceConfig {
    pub correlation_tag: String,
    /// Chronologically fitted relative reliability. It is a weight, not a cap.
    pub reliability: f64,
}

impl LeaderConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        finite("leader drift weight", self.drift_weight)?;
        if self.drift_weight < 0.0 {
            return Err(MathError::invalid(
                "leader drift weight must be non-negative",
            ));
        }
        if self.maximum_age_ns <= 0 {
            return Err(MathError::invalid("leader maximum age must be positive"));
        }
        if !(0.0..=1.0).contains(&self.basis_smoothing) || self.basis_smoothing == 0.0 {
            return Err(MathError::invalid(
                "leader basis smoothing must lie in (0, 1]",
            ));
        }
        finite(
            "leader basis variance floor",
            self.basis_variance_floor_levels2,
        )?;
        if self.basis_variance_floor_levels2 <= 0.0 {
            return Err(MathError::invalid(
                "leader basis variance floor must be positive",
            ));
        }
        for (source, config) in &self.sources {
            if source.trim().is_empty() || config.correlation_tag.trim().is_empty() {
                return Err(MathError::invalid(
                    "leader source and correlation tag must be non-empty",
                ));
            }
            finite("leader source reliability", config.reliability)?;
            if config.reliability <= 0.0 {
                return Err(MathError::invalid(
                    "leader source reliability must be positive",
                ));
            }
        }
        self.jet.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictedOfficialSourceConfig {
    pub correlation_tag: String,
    pub reliability: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictedOfficialConfig {
    pub maximum_age_ns: i64,
    pub sources: BTreeMap<String, PredictedOfficialSourceConfig>,
}

impl PredictedOfficialConfig {
    fn validate(&self) -> Result<(), MathError> {
        if self.maximum_age_ns <= 0 || self.sources.is_empty() {
            return Err(MathError::invalid(
                "predicted-official sources and a positive maximum age are required",
            ));
        }
        for (source, config) in &self.sources {
            if source.trim().is_empty() || config.correlation_tag.trim().is_empty() {
                return Err(MathError::invalid(
                    "predicted-official source identities must be non-empty",
                ));
            }
            finite("predicted-official reliability", config.reliability)?;
            if config.reliability <= 0.0 {
                return Err(MathError::invalid(
                    "predicted-official reliability must be positive",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionMarketSourceConfig {
    pub correlation_tag: String,
    pub reliability: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PredictionMarketEvidenceConfig {
    pub maximum_age_ns: i64,
    pub sources: BTreeMap<String, PredictionMarketSourceConfig>,
}

impl PredictionMarketEvidenceConfig {
    fn validate(&self) -> Result<(), MathError> {
        if self.maximum_age_ns <= 0 || self.sources.is_empty() {
            return Err(MathError::invalid(
                "prediction-market sources and a positive maximum age are required",
            ));
        }
        for (source, config) in &self.sources {
            if source.trim().is_empty() || config.correlation_tag.trim().is_empty() {
                return Err(MathError::invalid(
                    "prediction-market source identities must be non-empty",
                ));
            }
            finite("prediction-market reliability", config.reliability)?;
            if config.reliability <= 0.0 {
                return Err(MathError::invalid(
                    "prediction-market reliability must be positive",
                ));
            }
        }
        Ok(())
    }
}

/// Artifact-fitted treatment of one normalized public trade source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicTradeSourceConfig {
    /// Sources with the same tag are one logical evidence source. This prevents
    /// multiple modalities from one venue, or an aggregator plus its upstream,
    /// from being counted as independent votes.
    pub correlation_tag: String,
    /// Whether the protocol identifies the aggressor side. Unsigned ticker
    /// lanes may remain observable but cannot satisfy directional readiness.
    pub directional: bool,
    /// Chronologically fitted within-group/source reliability.
    pub reliability: f64,
}

/// Calibrated public-trade-flow feature and forecast configuration.
///
/// There is no `Default`: every coefficient, freshness boundary, and support
/// requirement is an artifact input. Runtime code supplies no hidden dominance
/// or fallback weight.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicTradeEvidenceConfig {
    pub sources: BTreeMap<String, PublicTradeSourceConfig>,
    pub feature_window_ns: i64,
    pub maximum_age_ns: i64,
    pub minimum_directional_sources: usize,
    pub minimum_correlation_groups: usize,
    pub imbalance_coefficient: f64,
    pub intensity_coefficient: f64,
    pub acceleration_coefficient: f64,
    pub sweep_coefficient: f64,
    pub arrival_order_coefficient: f64,
    pub forecast_variance_micros2: f64,
}

impl PublicTradeEvidenceConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.sources.is_empty() {
            return Err(MathError::invalid(
                "public trade evidence requires at least one configured source",
            ));
        }
        if self.feature_window_ns <= 0
            || self.maximum_age_ns <= 0
            || self.minimum_directional_sources == 0
            || self.minimum_correlation_groups == 0
        {
            return Err(MathError::invalid(
                "public trade windows and minimum support must be positive",
            ));
        }
        let directional_sources = self
            .sources
            .values()
            .filter(|source| source.directional)
            .count();
        let directional_groups = self
            .sources
            .values()
            .filter(|source| source.directional)
            .map(|source| source.correlation_tag.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        if self.minimum_directional_sources > directional_sources
            || self.minimum_correlation_groups > directional_groups
        {
            return Err(MathError::invalid(
                "public trade minimum support exceeds configured directional topology",
            ));
        }
        for (source_id, source) in &self.sources {
            if source_id.trim().is_empty() || source.correlation_tag.trim().is_empty() {
                return Err(MathError::invalid(
                    "public trade source identities and correlation tags must not be empty",
                ));
            }
            finite("public trade source reliability", source.reliability)?;
            if source.reliability <= 0.0 {
                return Err(MathError::invalid(
                    "public trade source reliability must be positive",
                ));
            }
        }
        for (label, value) in [
            (
                "public trade imbalance coefficient",
                self.imbalance_coefficient,
            ),
            (
                "public trade intensity coefficient",
                self.intensity_coefficient,
            ),
            (
                "public trade acceleration coefficient",
                self.acceleration_coefficient,
            ),
            ("public trade sweep coefficient", self.sweep_coefficient),
            (
                "public trade arrival-order coefficient",
                self.arrival_order_coefficient,
            ),
            (
                "public trade forecast variance",
                self.forecast_variance_micros2,
            ),
        ] {
            finite(label, value)?;
        }
        if self.forecast_variance_micros2 <= 0.0 {
            return Err(MathError::invalid(
                "public trade forecast variance must be positive",
            ));
        }
        Ok(())
    }
}

/// Relative reliability of each evidence family in the correlated combination.
///
/// Calibration artifact inputs: weights are positive and only their ratios
/// matter. Equal weights reproduce the plain correlated average; a fitted
/// artifact expresses which family has forecast the executable exit best.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FamilyReliability {
    pub settlement_fair: f64,
    pub dual_momentum: f64,
    pub timing_transport: f64,
    pub extremum: f64,
    pub public_trade_flow: f64,
}

impl FamilyReliability {
    pub fn validate(&self) -> Result<(), MathError> {
        for (label, value) in [
            ("settlement-fair reliability", self.settlement_fair),
            ("dual-momentum reliability", self.dual_momentum),
            ("timing-transport reliability", self.timing_transport),
            ("extremum reliability", self.extremum),
            ("public-trade-flow reliability", self.public_trade_flow),
        ] {
            finite(label, value)?;
            if value <= 0.0 {
                return Err(MathError::invalid(
                    "family reliability weights must be positive",
                ));
            }
        }
        Ok(())
    }

    fn for_family(&self, family: &str) -> f64 {
        match family {
            "settlement-fair" => self.settlement_fair,
            "dual-momentum" => self.dual_momentum,
            "timing-transport" => self.timing_transport,
            "public-trade-flow" => self.public_trade_flow,
            _ => self.extremum,
        }
    }
}

/// Configuration of the larger-move thesis lifecycle.
///
/// Retracement thresholds are in units of the transported fair log-odds
/// standard deviation, so "decay" and "break" scale with how well the fair
/// state is currently known instead of being fixed cent levels.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ThesisConfig {
    /// Independent same-direction information impulses required before the
    /// thesis is `Confirmed`.
    pub confirmations_required: u32,
    /// Side-signed fair retracement from the thesis peak, in fair-sd units,
    /// beyond which the thesis is `Decaying`.
    pub decay_retracement_sigma: f64,
    /// Retracement in fair-sd units beyond which the thesis is `Broken`.
    pub break_retracement_sigma: f64,
    /// Posterior mass on the explanations that argue the remaining move is
    /// gone (driver fade, already incorporated, repeated failed convergence)
    /// that alone breaks the thesis.
    pub opposing_mass_threshold: f64,
    /// Cap on the projected fair drift over a holding horizon, in log-odds.
    /// Zero disables drift projection entirely: continuation then never
    /// forecasts beyond convergence to the current fair state.
    pub maximum_drift_projection_log_odds: f64,
}

impl ThesisConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.confirmations_required == 0 {
            return Err(MathError::invalid(
                "thesis confirmation count must be positive",
            ));
        }
        if !(self.decay_retracement_sigma > 0.0 && self.decay_retracement_sigma.is_finite()) {
            return Err(MathError::invalid(
                "thesis decay retracement must be finite and positive",
            ));
        }
        if !(self.break_retracement_sigma > self.decay_retracement_sigma
            && self.break_retracement_sigma.is_finite())
        {
            return Err(MathError::invalid(
                "thesis break retracement must exceed the decay retracement",
            ));
        }
        if !(self.opposing_mass_threshold > 0.0 && self.opposing_mass_threshold <= 1.0) {
            return Err(MathError::invalid(
                "opposing mass threshold must lie in (0, 1]",
            ));
        }
        if self.maximum_drift_projection_log_odds < 0.0
            || !self.maximum_drift_projection_log_odds.is_finite()
        {
            return Err(MathError::invalid(
                "drift projection cap must be finite and non-negative",
            ));
        }
        Ok(())
    }
}

/// Complete typed configuration. There is no `Default`: every operational value
/// is operator or artifact supplied, and a missing one is a construction error
/// rather than a silent production default.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MathConfig {
    pub model_version: String,
    pub artifact: ModelArtifact,
    pub methodology: MethodologyParameters,
    pub spacing: SpacingStatus,
    pub spacing_hypotheses: Vec<f64>,
    pub ensemble_learning_rate: f64,
    /// Whether the spacing posterior keeps learning online from aligned official
    /// residuals, or stays frozen at the artifact weights.
    pub ensemble_online_learning: bool,
    pub constituent_manifest_id: String,
    pub pair_manifest_id: String,
    /// Jet over official benchmark levels (level units): drift estimation.
    pub official_jet: JetConfig,
    /// Jet over fair log-odds: fair-side dual momentum.
    pub fair_jet: JetConfig,
    /// Jet over market log-odds: market-side dual momentum.
    pub market_jet: JetConfig,
    pub latent: LatentOddsConfig,
    pub kernel: ResponseKernelConfig,
    /// Physical time per kernel/phase/area transport step.
    pub kernel_step_ns: i64,
    /// Causal band bank; one entry is legal, several make it multiscale.
    pub bands: Vec<BandConfig>,
    /// A band below this coherence is unhealthy and its features are withheld.
    pub minimum_coherence: f64,
    /// A band with fewer samples than this has no verdict yet.
    pub minimum_band_samples: u64,
    /// Half-life of the rolling signed-area statistics, in transport steps.
    pub area_half_life_steps: f64,
    pub turning: TurningModel,
    pub explanation: ExplanationModel,
    /// Hazard modulation floor and cap for the explanation posterior.
    pub explanation_floor: f64,
    pub explanation_cap: f64,
    pub book_hawkes: HawkesConfig,
    pub benchmark_hawkes: HawkesConfig,
    /// Benchmark move (level units) that counts as one innovation event.
    pub benchmark_innovation_threshold: f64,
    /// Fair log-odds move that re-keys the information impulse.
    pub impulse_log_odds_threshold: f64,
    pub envelope: ValidityEnvelope,
    pub lane_window: usize,
    pub horizons_ns: Vec<i64>,
    pub quantities: Vec<CountMicros>,
    pub impulse_window_ns: i64,
    /// Base additive round-trip costs; live validation requires zero fees here
    /// because the reviewed runtime fee schedule is authoritative.
    pub costs: CostModel,
    /// Declared conditional Expected Shortfall level, parts per million.
    pub expected_shortfall_alpha_ppm: u32,
    pub signal_validity_ns: i64,
    /// Calibrated prior benchmark volatility, level units per square-root
    /// second. The runtime tracker moves the effective volatility inside the
    /// configured band around this anchor.
    pub volatility_per_root_second: f64,
    /// Runtime realized/bipower volatility tracking. Every field defaults, so
    /// existing configurations remain valid.
    #[serde(default)]
    pub dynamics: DynamicsConfig,
    /// Sequential thesis evidence (direction SPRT, stall and reversal CUSUMs).
    #[serde(default)]
    pub sequential: SequentialConfig,
    /// Order-path latency charged to taker fills, seconds.
    pub latency_reserve_seconds: f64,
    /// Floor on the adverse executable excursion allowance, price
    /// micro-dollars. The effective excursion at each horizon is the larger of
    /// this floor and `adverse_sigma_multiplier` transported sigmas, so long
    /// horizons carry proportionally larger adverse branches instead of a
    /// fixed scalp-sized one.
    pub adverse_excursion_micros: i64,
    /// Adverse excursion in units of the horizon's transported price sigma.
    /// Zero keeps the fixed floor alone.
    pub adverse_sigma_multiplier: f64,
    /// Relative family reliabilities for the correlated combination.
    pub family_reliability: FamilyReliability,
    /// Risk charge on continuation uncertainty, in standard deviations: the
    /// continuation surface maximizes `mean - lambda * sd`. Zero maximizes the
    /// raw mean.
    pub continuation_risk_lambda: f64,
    /// Favorable barrier above the entry ask whose path-hit probability is
    /// published on every signal, price micro-dollars.
    pub favorable_barrier_offset_micros: i64,
    /// Larger-move thesis lifecycle configuration.
    pub thesis: ThesisConfig,
    pub uncertainty: UncertaintyInputs,
    /// Floor on the log-odds forecast variance, so a perfectly fitting jet never
    /// publishes zero uncertainty.
    pub log_odds_variance_floor: f64,
    /// Frozen mesh-to-official bias fitted on the training block. `None`
    /// denotes a structural/unfitted start that must warm online.
    #[serde(default)]
    pub alignment_initial_bias_levels: Option<f64>,
    /// Frozen training residual variance paired with
    /// `alignment_initial_bias_levels`.
    #[serde(default)]
    pub alignment_initial_residual_variance_levels: Option<f64>,
    /// EWMA smoothing for the mesh-to-official alignment bias, in `(0, 1]`.
    pub alignment_smoothing: f64,
    /// Aligned observations required before the fidelity verdict speaks.
    pub fidelity_minimum_observations: u64,
    /// Root-mean-square alignment residual (level units) above which the mesh
    /// lane is treated as drifting.
    pub fidelity_tolerance_levels: f64,
    /// EWMA smoothing for spread and touch-depth microstructure baselines.
    pub microstructure_smoothing: f64,
    /// Entry evidence requires a book no older than this.
    pub quote_maximum_age_ns: i64,
    /// Entry evidence requires a benchmark input no older than this.
    pub benchmark_maximum_age_ns: i64,
    /// Optional external leader fusion; absent leaders never block.
    pub leader: Option<LeaderConfig>,
    /// Optional first-class model forecasts of future official states.
    #[serde(default)]
    pub predicted_official: Option<PredictedOfficialConfig>,
    /// Optional normalized prediction-market turning evidence.
    #[serde(default)]
    pub prediction_market: Option<PredictionMarketEvidenceConfig>,
    /// Artifact-admitted public trade tapes. When present, their directional
    /// freshness and topology become an explicit entry prerequisite.
    #[serde(default)]
    pub public_trade: Option<PublicTradeEvidenceConfig>,
    /// Share of touch trade flow a resting maker order expects to capture,
    /// in `(0, 1]`. Calibration artifact input.
    pub maker_fill_share: f64,
    /// Share of book events that actually revise the touch quote, in `(0, 1]`.
    /// Calibration artifact input for the measured quote-survival estimate.
    pub touch_churn_share: f64,
    /// Terminal CARA risk aversion for the maker price bound; `None` disables
    /// the bound.
    pub inventory_risk_aversion: Option<f64>,
    /// Window for counting repeated failed gap convergences.
    pub convergence_window_ns: i64,
    /// Absolute gap (log-odds) below which the gap counts as converged.
    pub convergence_epsilon: f64,
}

impl MathConfig {
    /// Identity of every fitted mathematical parameter and every calibration
    /// provenance/gate fact. Only the evidence block's self-referential hash
    /// field is blanked.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    pub fn calibrated_payload_sha256(&self) -> Result<String, MathError> {
        let mut payload = self.clone();
        if let Some(evidence) = payload.artifact.entry_calibration.as_mut() {
            evidence.calibrated_math_payload_sha256.clear();
        }
        let encoded = serde_json::to_vec(&payload).map_err(|error| {
            MathError::invalid(format!(
                "calibrated mathematical payload could not be serialized: {error}"
            ))
        })?;
        // Hash the persisted representation, not an in-memory floating-point
        // spelling that can change on the exact JSON write/read boundary.
        // The typed round trip is deterministic and idempotent, so a seal made
        // before the artifact is written is identical after it is reloaded.
        let mut normalized: Self = serde_json::from_slice(&encoded).map_err(|error| {
            MathError::invalid(format!(
                "calibrated mathematical payload could not be normalized: {error}"
            ))
        })?;
        if let Some(evidence) = normalized.artifact.entry_calibration.as_mut() {
            evidence.calibrated_math_payload_sha256.clear();
        }
        let canonical = serde_json::to_vec(&normalized).map_err(|error| {
            MathError::invalid(format!(
                "normalized calibrated mathematical payload could not be serialized: {error}"
            ))
        })?;
        Ok(format!("{:x}", Sha256::digest(canonical)))
    }

    /// Seal an already-fitted entry artifact to the exact surrounding
    /// `MathConfig`. Calibration calls this only after every fitted value and
    /// artifact header field has reached its final value.
    #[allow(dead_code, deprecated)]
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    pub fn seal_entry_calibration_payload(&mut self) -> Result<(), MathError> {
        let identity = self.calibrated_payload_sha256()?;
        let evidence = self.artifact.entry_calibration.as_mut().ok_or_else(|| {
            MathError::invalid("entry-calibration evidence is missing from the fitted payload")
        })?;
        evidence.calibrated_math_payload_sha256 = identity;
        Ok(())
    }

    /// Entry readiness including integrity of the fitted mathematical payload.
    #[allow(deprecated)]
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    pub fn entry_readiness_at(&self, now_ns: Option<i64>) -> EntryArtifactReadiness {
        let header = self.artifact.entry_readiness_at(now_ns);
        if header != EntryArtifactReadiness::Ready {
            return header;
        }
        let Some(evidence) = self.artifact.entry_calibration.as_ref() else {
            return EntryArtifactReadiness::CalibrationEvidenceMissing;
        };
        if match self.calibrated_payload_sha256() {
            Ok(identity) => identity != evidence.calibrated_math_payload_sha256,
            Err(_) => true,
        } {
            return EntryArtifactReadiness::CalibratedPayloadMismatch;
        }
        EntryArtifactReadiness::Ready
    }

    #[allow(clippy::too_many_lines)]
    pub fn validate(&self) -> Result<(), MathError> {
        if self.model_version.trim().is_empty() {
            return Err(MathError::invalid("model version must be set"));
        }
        self.artifact.validate()?;
        if self.spacing_hypotheses.is_empty() {
            return Err(MathError::invalid(
                "at least one spacing hypothesis is required",
            ));
        }
        if let SpacingStatus::CalibratedEnsemble {
            posterior_weights, ..
        } = &self.spacing
            && posterior_weights.len() != self.spacing_hypotheses.len()
        {
            return Err(MathError::invalid(
                "spacing posterior weights must match the hypothesis grid",
            ));
        }
        if self.horizons_ns.is_empty() || self.quantities.is_empty() {
            return Err(MathError::invalid(
                "horizon and quantity grids must not be empty",
            ));
        }
        if self.horizons_ns.iter().any(|h| *h <= 0) {
            return Err(MathError::invalid("horizons must be positive"));
        }
        if self.kernel_step_ns <= 0 {
            return Err(MathError::invalid("kernel step must be positive"));
        }
        if self.lane_window == 0 {
            return Err(MathError::invalid("lane window must be positive"));
        }
        if self.impulse_window_ns <= 0 || self.signal_validity_ns <= 0 {
            return Err(MathError::invalid(
                "impulse window and signal validity must be positive",
            ));
        }
        if self.bands.is_empty() {
            return Err(MathError::invalid("at least one phase band is required"));
        }
        if !(0.0..=1.0).contains(&self.minimum_coherence) {
            return Err(MathError::invalid("minimum coherence must lie in [0, 1]"));
        }
        if self.area_half_life_steps <= 0.0 || !self.area_half_life_steps.is_finite() {
            return Err(MathError::invalid("area half-life must be positive"));
        }
        if self.volatility_per_root_second <= 0.0 || self.log_odds_variance_floor <= 0.0 {
            return Err(MathError::invalid(
                "volatility and the variance floor must be positive",
            ));
        }
        if self.latency_reserve_seconds < 0.0 || self.adverse_excursion_micros < 0 {
            return Err(MathError::invalid(
                "latency reserve and adverse allowance must be non-negative",
            ));
        }
        if self.expected_shortfall_alpha_ppm == 0 || self.expected_shortfall_alpha_ppm >= PPM_ONE {
            return Err(MathError::invalid(
                "the ES level must lie strictly inside (0, 1) in parts per million",
            ));
        }
        if self.alignment_smoothing <= 0.0
            || self.alignment_smoothing > 1.0
            || self.microstructure_smoothing <= 0.0
            || self.microstructure_smoothing > 1.0
        {
            return Err(MathError::invalid("smoothing factors must lie in (0, 1]"));
        }
        match (
            self.alignment_initial_bias_levels,
            self.alignment_initial_residual_variance_levels,
        ) {
            (Some(bias), Some(variance))
                if bias.is_finite() && variance.is_finite() && variance >= 0.0 => {}
            (None, None) => {}
            _ => {
                return Err(MathError::invalid(
                    "initial alignment bias and residual variance must be finite, non-negative, and supplied together",
                ));
            }
        }
        if self.fidelity_minimum_observations < 2 {
            return Err(MathError::invalid(
                "fidelity minimum observations must be at least two",
            ));
        }
        if self.fidelity_tolerance_levels <= 0.0 || !self.fidelity_tolerance_levels.is_finite() {
            return Err(MathError::invalid(
                "fidelity tolerance must be finite and positive",
            ));
        }
        self.dynamics.validate()?;
        self.sequential.validate()?;
        if self.quote_maximum_age_ns <= 0 || self.benchmark_maximum_age_ns <= 0 {
            return Err(MathError::invalid("freshness limits must be positive"));
        }
        if self.maker_fill_share <= 0.0
            || self.maker_fill_share > 1.0
            || self.touch_churn_share < 0.0
            || self.touch_churn_share > 1.0
        {
            return Err(MathError::invalid(
                "maker fill share must lie in (0, 1] and touch churn share in [0, 1]",
            ));
        }
        if let Some(gamma) = self.inventory_risk_aversion
            && (!gamma.is_finite() || gamma <= 0.0)
        {
            return Err(MathError::invalid(
                "inventory risk aversion must be finite and positive when set",
            ));
        }
        if self.convergence_window_ns <= 0 || self.convergence_epsilon <= 0.0 {
            return Err(MathError::invalid(
                "convergence window and epsilon must be positive",
            ));
        }
        if !(self.explanation_floor > 0.0 && self.explanation_floor <= 1.0)
            || self.explanation_cap < 1.0
        {
            return Err(MathError::invalid(
                "explanation modulation needs floor in (0, 1] and cap >= 1",
            ));
        }
        if self.impulse_log_odds_threshold < 0.0 || self.benchmark_innovation_threshold < 0.0 {
            return Err(MathError::invalid(
                "impulse and innovation thresholds must be non-negative",
            ));
        }
        if self.adverse_sigma_multiplier < 0.0 || !self.adverse_sigma_multiplier.is_finite() {
            return Err(MathError::invalid(
                "adverse sigma multiplier must be finite and non-negative",
            ));
        }
        if self.continuation_risk_lambda < 0.0 || !self.continuation_risk_lambda.is_finite() {
            return Err(MathError::invalid(
                "continuation risk lambda must be finite and non-negative",
            ));
        }
        if self.favorable_barrier_offset_micros <= 0 {
            return Err(MathError::invalid(
                "favorable barrier offset must be positive",
            ));
        }
        self.family_reliability.validate()?;
        self.thesis.validate()?;
        self.costs.validate()?;
        self.methodology.validate()?;
        self.spacing.validate()?;
        self.official_jet.validate()?;
        self.fair_jet.validate()?;
        self.market_jet.validate()?;
        self.latent.validate()?;
        self.kernel.validate()?;
        for band in &self.bands {
            let _ = PhaseBand::new(band.angular_frequency, band.decay, band.smoothing)?;
        }
        self.turning.validate()?;
        self.explanation.validate()?;
        self.envelope.validate()?;
        self.book_hawkes.build()?;
        self.benchmark_hawkes.build()?;
        if let Some(leader) = &self.leader {
            leader.validate()?;
        }
        if let Some(predicted) = &self.predicted_official {
            predicted.validate()?;
        }
        if let Some(prediction_market) = &self.prediction_market {
            prediction_market.validate()?;
        }
        if let Some(public_trade) = &self.public_trade {
            public_trade.validate()?;
        }
        match &self.spacing {
            SpacingStatus::CalibratedEnsemble {
                posterior_weights, ..
            } => {
                let _ = HypothesisEnsemble::from_weights(
                    posterior_weights,
                    self.ensemble_learning_rate,
                )?;
            }
            SpacingStatus::AuthorizedExact { .. } => {
                let _ = HypothesisEnsemble::uniform(
                    self.spacing_hypotheses.len(),
                    self.ensemble_learning_rate,
                )?;
            }
        }
        Ok(())
    }
}

/// Quantity-specific executable prices from a ladder walk.
#[derive(Debug, Clone, Copy, PartialEq)]
struct SidePrices {
    /// Volume-weighted executable ask for the full quantity, micro-dollars.
    ask_vwap: f64,
    /// Volume-weighted executable bid for the full quantity, micro-dollars.
    bid_vwap: f64,
    top_ask: PriceMicros,
    top_bid: PriceMicros,
    ask_depth_sufficient: bool,
    bid_depth_sufficient: bool,
}

/// The official anchor: the last relay value at its effective time.
#[derive(Debug, Clone, Copy, PartialEq)]
struct OfficialAnchor {
    value_levels: f64,
    effective_ns: i64,
    /// True when the effective time was the receive-clock fallback.
    effective_is_fallback: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct LeaderSourceState {
    received_at_ns: i64,
    source_time_ns: Option<i64>,
    mid_levels: f64,
    spread_levels: Option<f64>,
    depth_imbalance: Option<f64>,
    depth_flow: Option<f64>,
    basis_levels: f64,
    basis_variance_levels2: f64,
    basis_initialized: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct PredictedOfficialState {
    received_at_ns: i64,
    target_effective_time_ns: i64,
    value_levels: f64,
    variance_levels2: f64,
}

#[derive(Debug, Clone, PartialEq)]
struct PredictionMarketState {
    received_at_ns: i64,
    expiry_ns: i64,
    direction: PredictionDirection,
    center_probability: f64,
    interval_width: f64,
}

/// Persistent-thesis bookkeeping for the direction the fair state currently
/// favours.
///
/// One tracker serves both sides: the direction is the sign of the driving
/// impulses; the opposite side sees `Absent`. Confirmations count *distinct*
/// information impulses (distinct impulse keys, i.e. separated in time or by
/// direction re-keying) in the same direction — repeated observations of one
/// impulse never add confirmation. The peak is the side-signed fair log-odds
/// high-water mark since the thesis formed; retracement from it, in fair-sd
/// units, drives decay and break.
#[derive(Debug, Clone, Copy, PartialEq)]
struct ThesisTracker {
    direction: i8,
    /// Impulse key `(receive bucket, direction)` of the latest counted impulse.
    last_impulse_key: (i64, i8),
    confirmations: u32,
    /// Side-signed fair log-odds peak since the thesis formed. Ratcheted by
    /// the smaller of two consecutive prints, so a single transient spike
    /// (for example a one-sample saturation) cannot poison the peak that the
    /// decay/break retracement is measured from; a level sustained for two
    /// prints registers.
    peak_signed_fair: f64,
    /// Previous side-signed fair print, for the two-print ratchet.
    previous_signed_fair: f64,
    /// Frozen standardized effect size (per root second) the sequential tests
    /// are sized against: the measured drift at formation over the volatility,
    /// clamped to the configured floor/cap. Frozen so the hypotheses stay
    /// fixed for the life of the thesis.
    theta: f64,
    /// Direction, stall, and reversal folds shared exactly with calibration.
    statistics: SequentialStatistics,
}

/// Per-side holding bookkeeping for giveback protection and scale-in gating.
#[derive(Debug, Clone, PartialEq)]
struct HoldTracker {
    /// Executable exit value per contract when the holding began, micro-dollars.
    hold_start_exit_micros: f64,
    /// Running peak of the executable exit value since then, micro-dollars.
    peak_exit_micros: f64,
    /// Impulse key at the last inventory increase on this side.
    entry_impulse_key: (i64, i8),
}

/// Rolling window of failed gap convergences (converged, then reopened on the
/// same side), for the repeated-failed-convergence explanation feature.
#[derive(Debug, Clone, PartialEq, Default)]
struct ConvergenceTracker {
    failures: std::collections::VecDeque<i64>,
}

impl ConvergenceTracker {
    fn prune(&mut self, at_ns: i64, window_ns: i64) {
        while self
            .failures
            .front()
            .is_some_and(|&t| t < at_ns.saturating_sub(window_ns))
        {
            self.failures.pop_front();
        }
    }

    fn record_failure(&mut self, at_ns: i64) {
        self.failures.push_back(at_ns);
    }

    fn count(&self) -> usize {
        self.failures.len()
    }
}

#[derive(Debug, Clone, PartialEq)]
struct PublicTradeSample {
    at_ns: i64,
    quantity_micros: f64,
    direction: i8,
}

#[derive(Debug, Clone, PartialEq, Default)]
struct PublicTradeSourceState {
    samples: VecDeque<PublicTradeSample>,
    last_at_ns: Option<i64>,
    last_directional_at_ns: Option<i64>,
    last_direction: i8,
}

impl PublicTradeSourceState {
    fn observe(
        &mut self,
        at_ns: i64,
        quantity_micros: i64,
        direction: PublicTradeDirection,
        window_ns: i64,
    ) {
        let direction = match direction {
            PublicTradeDirection::Buy => 1,
            PublicTradeDirection::Sell => -1,
            PublicTradeDirection::Unknown => 0,
        };
        self.samples.push_back(PublicTradeSample {
            at_ns,
            quantity_micros: quantity_micros.max(0) as f64,
            direction,
        });
        self.last_at_ns = Some(at_ns);
        if direction != 0 {
            self.last_directional_at_ns = Some(at_ns);
            self.last_direction = direction;
        }
        self.prune(at_ns, window_ns);
    }

    fn prune(&mut self, at_ns: i64, window_ns: i64) {
        let cutoff = at_ns.saturating_sub(window_ns);
        while self
            .samples
            .front()
            .is_some_and(|sample| sample.at_ns < cutoff)
        {
            self.samples.pop_front();
        }
    }

    fn local_features(
        &self,
        at_ns: i64,
        window_ns: i64,
        _directional_source: bool,
    ) -> (f64, f64, f64, f64) {
        let cutoff = at_ns.saturating_sub(window_ns);
        let midpoint = at_ns.saturating_sub(window_ns / 2);
        let mut signed_quantity = 0.0;
        let mut directional_quantity = 0.0;
        let mut recent_count = 0_u64;
        let mut prior_count = 0_u64;
        for sample in self.samples.iter().filter(|sample| sample.at_ns >= cutoff) {
            if sample.direction != 0 {
                signed_quantity += f64::from(sample.direction) * sample.quantity_micros;
                directional_quantity += sample.quantity_micros;
            }
            // Arrival cadence is informative even when a venue omits the
            // aggressor direction. Only signed imbalance and sweep require a
            // known direction.
            if sample.at_ns >= midpoint {
                recent_count = recent_count.saturating_add(1);
            } else {
                prior_count = prior_count.saturating_add(1);
            }
        }
        let window_seconds = window_ns as f64 / NANOS_PER_SECOND;
        let half_seconds = window_seconds / 2.0;
        let total_count = recent_count.saturating_add(prior_count);
        let signed_imbalance = if directional_quantity > 0.0 {
            signed_quantity / directional_quantity
        } else {
            0.0
        };
        let intensity = total_count as f64 / window_seconds;
        let acceleration = if half_seconds > 0.0 {
            (recent_count as f64 / half_seconds - prior_count as f64 / half_seconds) / half_seconds
        } else {
            0.0
        };
        let mut run_quantity = 0.0;
        let mut run_direction = 0_i8;
        for sample in self
            .samples
            .iter()
            .rev()
            .filter(|sample| sample.at_ns >= cutoff && sample.direction != 0)
        {
            if run_direction == 0 {
                run_direction = sample.direction;
            }
            if sample.direction != run_direction {
                break;
            }
            run_quantity += sample.quantity_micros;
        }
        let sweep = if directional_quantity > 0.0 {
            f64::from(run_direction) * run_quantity / directional_quantity
        } else {
            0.0
        };
        (signed_imbalance, intensity, acceleration, sweep)
    }
}

/// Mutable market state carried between events.
///
/// The flags are independent orthogonal facts (fair availability, alignment
/// warm-up, microstructure warm-up, convergence touch), not an encoded state
/// machine, so a bool-set is the honest representation.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::struct_excessive_bools)]
struct EngineState {
    settlement: Option<SettlementModel>,
    accumulator: Option<SettlementAccumulator>,
    official: Option<OfficialAnchor>,
    latent: LatentOddsFilter,
    fair_available: bool,
    fair_log_odds_variance: f64,
    yes_bids: Vec<BookLadderLevel>,
    no_bids: Vec<BookLadderLevel>,
    book_at_ns: Option<i64>,
    benchmark_at_ns: Option<i64>,
    alignment_bias_levels: f64,
    alignment_bias_initialized: bool,
    alignment_variance_levels: f64,
    spread_ewma_micros: f64,
    touch_depth_ewma: f64,
    microstructure_initialized: bool,
    inventory: InventoryState,
    impulse_at_ns: i64,
    impulse_direction: i8,
    spacing_variance: f64,
    last_screen_dispersion: f64,
    /// Runtime volatility and innovation-health fold over the fused benchmark.
    dynamics: DynamicsTracker,
    /// Last receive time per leader source; freshness is judged per source.
    leader_at_ns_by_source: BTreeMap<String, i64>,
    leader_state_by_source: BTreeMap<String, LeaderSourceState>,
    predicted_official_by_source: BTreeMap<String, PredictedOfficialState>,
    prediction_market_by_instrument: BTreeMap<(String, String), PredictionMarketState>,
    /// Causal rolling trade tape state, isolated by physical source.
    public_trade_by_source: BTreeMap<String, PublicTradeSourceState>,
    public_trade_complete_by_source: BTreeMap<String, bool>,
    /// Transport grid bookkeeping.
    grid_next_ns: Option<i64>,
    bucket_fair: f64,
    bucket_market: f64,
    last_bucket_fair_level: Option<f64>,
    last_bucket_market_level: Option<f64>,
    /// Whether the gap touched convergence since the impulse opened.
    gap_touched_convergence: bool,
    last_gap_sign: i8,
    /// Persistent-thesis state for the currently favoured direction.
    thesis: Option<ThesisTracker>,
    /// Holding bookkeeping, indexed `[YES, NO]`.
    holds: [Option<HoldTracker>; 2],
}

/// The flagship causal mathematical engine.
///
/// One strategy identity: the public mesh, official relay, leader, dual-momentum,
/// timing, local-extremum, maker/taker, and final-minute lanes are coordinated
/// evidence inside this one engine rather than separate products.
#[derive(Debug, Clone, PartialEq)]
pub struct FlagshipMathEngine {
    config: MathConfig,
    lanes: LaneRegistry,
    ensemble: HypothesisEnsemble,
    residuals: MeshResiduals,
    aligner: NowcastAligner,
    screen_memory: ScreenMemory,
    official_jet: CausalJetWindow,
    fair_jet: CausalJetWindow,
    market_jet: CausalJetWindow,
    /// One jet per leader source. Leader instruments are heterogeneous
    /// (oracle BTC/USD, venue BTCUSDT, relay echoes) and differ by a venue and
    /// quote-asset basis, so their levels never share a window; only their
    /// velocities are fused.
    leader_jets: BTreeMap<String, CausalJetWindow>,
    kernel: ResponseKernel,
    bands: Vec<PhaseBand>,
    area: SignedAreaState,
    book_hawkes: HawkesState,
    benchmark_hawkes: HawkesState,
    convergence: ConvergenceTracker,
    state: EngineState,
    last_sequence: Option<u64>,
    last_time_ns: Option<i64>,
}

impl FlagshipMathEngine {
    pub fn new(config: MathConfig) -> Result<Self, MathError> {
        config.validate()?;
        // The calibrated posterior weights from the artifact are the ensemble;
        // an authorized-exact rule collapses to whatever hypotheses were given.
        let ensemble = match &config.spacing {
            SpacingStatus::CalibratedEnsemble {
                posterior_weights, ..
            } => {
                HypothesisEnsemble::from_weights(posterior_weights, config.ensemble_learning_rate)?
            }
            SpacingStatus::AuthorizedExact { .. } => HypothesisEnsemble::uniform(
                config.spacing_hypotheses.len(),
                config.ensemble_learning_rate,
            )?,
        };
        let bands = config
            .bands
            .iter()
            .map(|band| PhaseBand::new(band.angular_frequency, band.decay, band.smoothing))
            .collect::<Result<Vec<_>, _>>()?;
        let area_retention = (-std::f64::consts::LN_2 / config.area_half_life_steps).exp();
        Ok(Self {
            lanes: LaneRegistry::new(config.lane_window)?,
            ensemble,
            residuals: MeshResiduals::default(),
            aligner: NowcastAligner::new(
                config
                    .benchmark_maximum_age_ns
                    .max(10 * config.kernel_step_ns),
            )?,
            screen_memory: ScreenMemory::default(),
            official_jet: CausalJetWindow::new(config.official_jet)?,
            fair_jet: CausalJetWindow::new(config.fair_jet)?,
            market_jet: CausalJetWindow::new(config.market_jet)?,
            leader_jets: BTreeMap::new(),
            kernel: ResponseKernel::new(config.kernel)?,
            bands,
            area: SignedAreaState::new(area_retention)?,
            book_hawkes: config.book_hawkes.build()?,
            benchmark_hawkes: config.benchmark_hawkes.build()?,
            convergence: ConvergenceTracker::default(),
            state: EngineState {
                settlement: None,
                accumulator: None,
                official: None,
                latent: LatentOddsFilter::new(config.latent, LatentOdds::new(0.0, 0.0))?,
                fair_available: false,
                fair_log_odds_variance: 0.0,
                yes_bids: Vec::new(),
                no_bids: Vec::new(),
                book_at_ns: None,
                benchmark_at_ns: None,
                alignment_bias_levels: config.alignment_initial_bias_levels.unwrap_or(0.0),
                alignment_bias_initialized: config.alignment_initial_bias_levels.is_some(),
                alignment_variance_levels: config
                    .alignment_initial_residual_variance_levels
                    .unwrap_or(0.0),
                spread_ewma_micros: 0.0,
                touch_depth_ewma: 0.0,
                microstructure_initialized: false,
                inventory: InventoryState::FLAT,
                impulse_at_ns: 0,
                impulse_direction: 0,
                spacing_variance: 0.0,
                last_screen_dispersion: 0.0,
                dynamics: DynamicsTracker::default(),
                leader_at_ns_by_source: BTreeMap::new(),
                leader_state_by_source: BTreeMap::new(),
                predicted_official_by_source: BTreeMap::new(),
                prediction_market_by_instrument: BTreeMap::new(),
                public_trade_by_source: BTreeMap::new(),
                public_trade_complete_by_source: BTreeMap::new(),
                grid_next_ns: None,
                bucket_fair: 0.0,
                bucket_market: 0.0,
                last_bucket_fair_level: None,
                last_bucket_market_level: None,
                gap_touched_convergence: false,
                last_gap_sign: 0,
                thesis: None,
                holds: [None, None],
            },
            config,
            last_sequence: None,
            last_time_ns: None,
        })
    }

    pub const fn residuals(&self) -> &MeshResiduals {
        &self.residuals
    }

    pub const fn kernel(&self) -> &ResponseKernel {
        &self.kernel
    }

    pub fn phase_bands(&self) -> &[PhaseBand] {
        &self.bands
    }

    pub const fn signed_area(&self) -> &SignedAreaState {
        &self.area
    }

    pub fn ensemble_weights(&self) -> &[f64] {
        self.ensemble.weights()
    }

    fn check_causal_order(&self, input: &MathInput) -> Result<(), MathError> {
        if let Some(previous) = self.last_sequence
            && input.receive_sequence <= previous
        {
            return Err(MathError::invalid(format!(
                "receive sequence {} does not advance past {previous}",
                input.receive_sequence
            )));
        }
        if let Some(previous) = self.last_time_ns
            && input.receive_time_ns < previous
        {
            return Err(MathError::invalid(format!(
                "receive time {} precedes {previous}",
                input.receive_time_ns
            )));
        }
        if input.receive_time_ns < 0 {
            return Err(MathError::invalid("receive time must be non-negative"));
        }
        Ok(())
    }

    fn record_lane(&mut self, lane: LaneKind, source: Option<&str>, at_ns: i64, inside: bool) {
        let verdict = if inside {
            EnvelopeVerdict::Inside
        } else {
            EnvelopeVerdict::Outside {
                code: "LANE_INPUT_UNUSABLE".to_owned(),
                measured: 1.0,
                threshold: 0.0,
            }
        };
        // A lane observation can never fail the engine; recording is best effort
        // because a degraded lane is lane-local by construction.
        let envelope = self.config.envelope.clone();
        let _ = self
            .lanes
            .record(lane, source, at_ns.max(0), &verdict, &envelope);
    }

    fn record_envelope(&mut self, lane: LaneKind, at_ns: i64, observation: &EnvelopeObservation) {
        let verdict = self.config.envelope.evaluate(observation);
        let envelope = self.config.envelope.clone();
        let _ = self
            .lanes
            .record(lane, None, at_ns.max(0), &verdict, &envelope);
    }

    /// The fused benchmark estimate: mesh-anchored when fresh, official-anchored
    /// otherwise, with the mesh-to-official bias correction learned from
    /// timestamp-aligned residuals.
    ///
    /// The official-anchored branch is [`next_official_forecast`]: the anchor
    /// projected along the fused leader/official drift with variance growing at
    /// the configured volatility. Leaders enter this forecast; they never enter
    /// the methodology nowcast itself.
    fn benchmark_estimate(&self, at_ns: i64) -> Option<(f64, f64)> {
        let mesh = self.aligner.latest().and_then(|nowcast| {
            (at_ns - nowcast.receive_time_ns <= self.config.benchmark_maximum_age_ns)
                .then_some(nowcast.combined)
        });
        let official = self.state.official.as_ref();
        let mesh_variance =
            self.uncertainty_budget().total_variance() + self.state.alignment_variance_levels;
        match (mesh, official) {
            (Some(nowcast), _) => {
                let bias = if self.state.alignment_bias_initialized {
                    self.state.alignment_bias_levels
                } else {
                    0.0
                };
                Some((nowcast + bias, mesh_variance))
            }
            (None, Some(anchor)) => {
                let elapsed = (at_ns - anchor.effective_ns).max(0) as f64 / NANOS_PER_SECOND;
                let drift = self.benchmark_drift(at_ns);
                // A fallback effective time widens the projection further.
                let widen = if anchor.effective_is_fallback {
                    2.0
                } else {
                    1.0
                };
                let forecast = next_official_forecast(
                    anchor.value_levels,
                    drift,
                    self.effective_volatility().powi(2),
                    elapsed,
                )
                .ok()?;
                let (value, external_variance) = self
                    .predicted_official_estimate(at_ns, forecast.value)
                    .unwrap_or((forecast.value, 0.0));
                Some((
                    value,
                    widen
                        * (forecast.variance
                            + external_variance
                            + self.state.alignment_variance_levels),
                ))
            }
            (None, None) => None,
        }
    }

    /// Effective benchmark volatility, level units per square-root second:
    /// the runtime realized estimate band-clamped around the calibrated prior,
    /// or the prior alone until the tracker is warm. The single source every
    /// diffusion-law consumer draws from.
    fn effective_volatility(&self) -> f64 {
        self.state.dynamics.effective_volatility(
            self.config.volatility_per_root_second,
            &self.config.dynamics,
        )
    }

    /// Benchmark drift in level units per second: the official jet fused with
    /// the fresh leader jets when configured.
    ///
    /// Each leader source keeps its own jet because the sources differ by a
    /// venue and quote-asset basis: a shared window would differentiate that
    /// level offset into spurious velocity at source-alternation frequency.
    /// Velocities are basis-invariant, so the fused leader drift is the median
    /// of the fresh per-source velocities — robust to one venue dislocating.
    fn benchmark_drift(&self, at_ns: i64) -> f64 {
        let official = self
            .official_jet
            .latest_time_ns()
            .and_then(|t| self.official_jet.fit(t).ok())
            .map_or(0.0, |jet| jet.velocity());
        let Some(leader) = &self.config.leader else {
            return official;
        };
        let mut grouped = BTreeMap::<String, (f64, f64, f64)>::new();
        for (source, jet) in &self.leader_jets {
            let fresh = self
                .state
                .leader_at_ns_by_source
                .get(source)
                .is_some_and(|&seen_ns| at_ns - seen_ns <= leader.maximum_age_ns);
            if !fresh {
                continue;
            }
            if let Some(fitted) = jet.latest_time_ns().and_then(|t| jet.fit(t).ok()) {
                let source_config = leader.sources.get(source);
                if !leader.sources.is_empty() && source_config.is_none() {
                    continue;
                }
                let reliability = source_config.map_or(1.0, |config| config.reliability);
                let tag = source_config
                    .map_or_else(|| source.clone(), |config| config.correlation_tag.clone());
                let entry = grouped.entry(tag).or_default();
                entry.0 += reliability * fitted.velocity();
                entry.1 += reliability;
                entry.2 = entry.2.max(reliability);
            }
        }
        let mut weighted_velocity = 0.0;
        let mut total_reliability = 0.0;
        for (weighted_sum, source_weight, group_reliability) in grouped.values() {
            if *source_weight <= 0.0 {
                continue;
            }
            weighted_velocity += group_reliability * weighted_sum / source_weight;
            total_reliability += group_reliability;
        }
        if total_reliability <= 0.0 {
            return official;
        }
        let leader_velocity = weighted_velocity / total_reliability;
        leader
            .drift_weight
            .mul_add(leader_velocity - official, official)
    }

    /// Basis-adjusted leader states and explicit model predictions remain
    /// predictions. They can revise the official-anchored forecast, but never
    /// mutate official truth, the accumulator, or the fidelity atlases.
    fn predicted_official_estimate(
        &self,
        at_ns: i64,
        official_projection: f64,
    ) -> Option<(f64, f64)> {
        let mut groups = BTreeMap::<String, (f64, f64, f64, f64)>::new();
        if let Some(leader) = &self.config.leader {
            for (source, state) in &self.state.leader_state_by_source {
                let age_ns = at_ns.saturating_sub(state.received_at_ns);
                if age_ns < 0 || age_ns > leader.maximum_age_ns || !state.basis_initialized {
                    continue;
                }
                let source_config = leader.sources.get(source);
                if !leader.sources.is_empty() && source_config.is_none() {
                    continue;
                }
                let reliability = source_config.map_or(1.0, |config| config.reliability);
                if reliability <= 0.0 {
                    continue;
                }
                let tag = source_config
                    .map_or_else(|| source.clone(), |config| config.correlation_tag.clone());
                let variance = state
                    .basis_variance_levels2
                    .max(leader.basis_variance_floor_levels2);
                let basis_adjusted = state.mid_levels + state.basis_levels;
                let candidate = leader
                    .drift_weight
                    .mul_add(basis_adjusted - official_projection, official_projection);
                let entry = groups.entry(tag).or_default();
                entry.0 += reliability * candidate;
                entry.1 += reliability;
                entry.2 += reliability * leader.drift_weight.powi(2) * variance;
                entry.3 = entry.3.max(reliability);
            }
        }
        if let Some(config) = &self.config.predicted_official {
            for (source, state) in &self.state.predicted_official_by_source {
                let age_ns = at_ns.saturating_sub(state.received_at_ns);
                if age_ns < 0
                    || age_ns > config.maximum_age_ns
                    || state.target_effective_time_ns < at_ns
                {
                    continue;
                }
                let Some(source_config) = config.sources.get(source) else {
                    continue;
                };
                let reliability = source_config.reliability;
                let entry = groups
                    .entry(source_config.correlation_tag.clone())
                    .or_default();
                entry.0 += reliability * state.value_levels;
                entry.1 += reliability;
                entry.2 += reliability * state.variance_levels2;
                entry.3 = entry.3.max(reliability);
            }
        }
        let group_estimates = groups
            .values()
            .filter_map(
                |(weighted_value, weight, weighted_variance, group_reliability)| {
                    (*weight > 0.0 && *group_reliability > 0.0).then_some((
                        weighted_value / weight,
                        weighted_variance / weight,
                        *group_reliability,
                    ))
                },
            )
            .collect::<Vec<_>>();
        let total_reliability = group_estimates
            .iter()
            .map(|(_, _, reliability)| reliability)
            .sum::<f64>();
        if total_reliability <= 0.0 {
            return None;
        }
        let estimate = group_estimates
            .iter()
            .map(|(value, _, reliability)| reliability * value)
            .sum::<f64>()
            / total_reliability;
        let variance = group_estimates
            .iter()
            .map(|(value, within_variance, reliability)| {
                reliability * (within_variance + (value - estimate).powi(2))
            })
            .sum::<f64>()
            / total_reliability;
        Some((estimate, variance))
    }

    /// Remaining official observation times (seconds ahead) inside the window.
    fn remaining_observation_times(&self, at_ns: i64) -> Option<Vec<f64>> {
        let model = self.state.settlement.as_ref()?;
        let accumulator = self.state.accumulator.as_ref()?;
        let window_start = model.window.end_ns - model.window.averaging_ns;
        let spacing_ns = model.window.averaging_ns as f64 / f64::from(accumulator.final_count());
        let mut times = Vec::with_capacity(accumulator.remaining_count() as usize);
        let mut previous = 0.0f64;
        for j in (accumulator.observed_count() + 1)..=accumulator.final_count() {
            let scheduled = window_start as f64 + f64::from(j) * spacing_ns;
            let mut ahead = (scheduled - at_ns as f64) / NANOS_PER_SECOND;
            // A behind-schedule relay makes the next observations imminent, not
            // past: clamp onto a strictly increasing epsilon grid.
            if ahead <= previous {
                ahead = previous + 1e-3;
            }
            times.push(ahead);
            previous = ahead;
        }
        Some(times)
    }

    /// Recompute the fair state from the fused benchmark and push it through the
    /// latent filter, the fair jet, and the transport buckets.
    ///
    /// `sample_benchmark` is true only for a genuinely new mesh or official
    /// observation. Leader traffic may revise a forecast, but it must not
    /// manufacture repeated zero benchmark increments from an unchanged fresh
    /// mesh or refresh benchmark staleness.
    #[allow(deprecated)]
    fn refresh_fair(&mut self, at_ns: i64, sample_benchmark: bool) -> Result<(), MathError> {
        let Some(model) = self.state.settlement else {
            return Ok(());
        };
        let Some((level, level_variance)) = self.benchmark_estimate(at_ns) else {
            self.state.fair_available = false;
            return Ok(());
        };
        // Feed the runtime volatility fold before the diffusion state is
        // built, so this event's own increment already informs the effective
        // volatility it is priced with. The standardized step is held for the
        // thesis's sequential tests below.
        let standardized = sample_benchmark.then(|| {
            self.state.dynamics.observe_level(
                at_ns,
                level,
                self.config.volatility_per_root_second,
                &self.config.dynamics,
            )
        });
        let standardized = standardized.flatten();
        let drift = self.benchmark_drift(at_ns);
        let diffusion = DiffusionState {
            level,
            drift_per_second: drift,
            volatility_per_root_second: self.effective_volatility(),
        };
        let phase = model.window.phase(at_ns);
        let fair = if phase == SettlementPhase::BeforeWindow {
            model.fair_state(at_ns, &diffusion, None)
        } else {
            let Some(times) = self.remaining_observation_times(at_ns) else {
                self.state.fair_available = false;
                self.record_lane(LaneKind::OfficialRelay, None, at_ns, false);
                return Ok(());
            };
            let accumulator = self
                .state
                .accumulator
                .as_ref()
                .expect("times imply an accumulator");
            model.fair_state_discrete(&diffusion, accumulator, &times)
        };
        let Ok(fair) = fair else {
            self.state.fair_available = false;
            self.record_lane(LaneKind::BaselineExtremum, None, at_ns, false);
            return Ok(());
        };

        // Transport the benchmark variance into log-odds through the level
        // Jacobian; a collapsed settlement variance transports nothing.
        let jacobian_per_level = transport_jacobian(&fair, &diffusion, model.comparison)
            .map_or(0.0, |jacobian| jacobian.per_price_unit);
        self.state.fair_log_odds_variance =
            jacobian_per_level.powi(2) * level_variance + self.config.log_odds_variance_floor;

        let previous = self
            .state
            .fair_available
            .then_some(self.state.latent.state().fair);
        if let Some(previous) = previous {
            let innovation = fair.log_odds - previous;
            if innovation.abs() > self.config.impulse_log_odds_threshold {
                self.state.impulse_at_ns = at_ns;
                self.state.impulse_direction =
                    i8::from(innovation > 0.0) - i8::from(innovation < 0.0);
                self.state.gap_touched_convergence = false;
            }
        }
        // Fold the standardized level increment only into the thesis that was
        // fixed before this observation. The current increment may form,
        // re-key, or refreeze a thesis below, but it never receives evidence
        // credit from the same value that selected its direction/effect size.
        // This predictable-hypothesis order is required for the configured
        // sequential error bounds to mean what they claim.
        //
        // Orientation uses only the transport Jacobian's sign (its magnitude
        // never enters, so a saturated fair state cannot degrade the evidence
        // yardstick). A collapsed Jacobian orients nothing and the step is
        // skipped.
        if let Some(step) = standardized
            && jacobian_per_level != 0.0
            && let Some(tracker) = self.state.thesis.as_mut()
        {
            let oriented = StandardizedStep {
                z: jacobian_per_level.signum() * step.z,
                root_elapsed: step.root_elapsed,
            };
            tracker.statistics.observe(
                oriented,
                tracker.direction,
                tracker.theta,
                self.config.sequential.boundary(),
            );
        }
        // Formation/re-keying happens after the prior thesis consumed the
        // current step. A new tracker therefore starts at zero and can first
        // receive evidence on the next accepted benchmark increment.
        self.update_thesis(at_ns, fair.log_odds);
        self.state.latent.observe_fair(at_ns, fair.log_odds)?;
        self.state.fair_available = true;
        if sample_benchmark {
            self.state.benchmark_at_ns = Some(at_ns);
        }
        self.fair_jet.push(JetSample {
            receive_time_ns: at_ns,
            value: fair.log_odds,
        })?;
        self.track_convergence(at_ns);
        Ok(())
    }

    /// Track gap convergence attempts for the repeated-failure feature.
    fn track_convergence(&mut self, at_ns: i64) {
        let gap = self.state.latent.state().gap();
        let epsilon = self.config.convergence_epsilon;
        let sign = if gap > epsilon {
            1i8
        } else if gap < -epsilon {
            -1i8
        } else {
            0i8
        };
        if sign == 0 {
            self.state.gap_touched_convergence = true;
        } else if self.state.gap_touched_convergence && sign == self.state.last_gap_sign {
            // The gap converged and then reopened on the same side: one failed
            // convergence.
            self.convergence.record_failure(at_ns);
            self.state.gap_touched_convergence = false;
        }
        if sign != 0 {
            self.state.last_gap_sign = sign;
        }
        self.convergence
            .prune(at_ns, self.config.convergence_window_ns);
    }

    /// Current information-impulse key: `(receive bucket, direction)`.
    ///
    /// This is exactly the identity behind [`information_impulse_id`], so
    /// "distinct impulse" here and "distinct impulse" in the published evidence
    /// mean the same thing.
    fn impulse_key(&self) -> (i64, i8) {
        (
            self.state
                .impulse_at_ns
                .div_euclid(self.config.impulse_window_ns),
            self.state.impulse_direction,
        )
    }

    /// Maintain the persistent-thesis tracker on a fair-state refresh.
    ///
    /// Same-direction, genuinely new impulse keys add confirmations; a
    /// direction flip resets the thesis to `Forming` for the new direction; the
    /// side-signed fair peak ratchets while the thesis lives. A fresh tracker
    /// freezes the standardized effect size its sequential tests are sized
    /// against, from the drift measured at formation over the current
    /// effective volatility.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn update_thesis(&mut self, at_ns: i64, fair_log_odds: f64) {
        if self.state.impulse_direction == 0 {
            return;
        }
        let key = self.impulse_key();
        let direction = self.state.impulse_direction;
        let signed_fair = f64::from(direction) * fair_log_odds;
        let theta = self
            .config
            .sequential
            .frozen_theta(self.benchmark_drift(at_ns), self.effective_volatility());
        match self.state.thesis.as_mut() {
            Some(tracker) if tracker.direction == direction => {
                if tracker.last_impulse_key != key {
                    tracker.confirmations = tracker.confirmations.saturating_add(1);
                    tracker.last_impulse_key = key;
                    // A genuinely new independent impulse is a legitimate
                    // hypothesis-revision point: refreeze the tested effect
                    // size to the currently measured drift. Accumulated
                    // statistics carry across the revision.
                    tracker.theta = theta;
                }
                // Two-print ratchet: only a level seen on two consecutive
                // prints can raise the peak.
                let sustained = signed_fair.min(tracker.previous_signed_fair);
                tracker.peak_signed_fair = tracker.peak_signed_fair.max(sustained);
                tracker.previous_signed_fair = signed_fair;
            }
            _ => {
                self.state.thesis = Some(ThesisTracker {
                    direction,
                    last_impulse_key: key,
                    confirmations: 1,
                    peak_signed_fair: signed_fair,
                    previous_signed_fair: signed_fair,
                    theta,
                    statistics: SequentialStatistics::default(),
                });
            }
        }
    }

    /// Thesis lifecycle for one side, judged from the tracker, the current
    /// fair retracement in fair-sd units, and the competing-explanation
    /// posterior mass that argues the remaining move is gone.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn thesis_state(&self, side: Side, posterior: &ExplanationPosterior) -> ThesisState {
        let side_sign: i8 = match side {
            Side::Yes => 1,
            Side::No => -1,
        };
        let Some(tracker) = self.state.thesis else {
            return ThesisState::Absent;
        };
        if tracker.direction != side_sign {
            // A direction re-key is a causal driver reversal. It is merely
            // absent for the flat opposite side, but it explicitly breaks a
            // held old-side thesis so the canonical selector must reduce, exit,
            // or flip instead of silently relying on residual economics.
            return if self.state.inventory.held(side).is_zero() {
                ThesisState::Absent
            } else {
                ThesisState::Broken
            };
        }
        let opposing = posterior.weight(crate::extremum::ExtremumExplanation::DriverFade)
            + posterior.weight(crate::extremum::ExtremumExplanation::AlreadyIncorporated)
            + posterior.weight(crate::extremum::ExtremumExplanation::RepeatedFailedConvergence);
        if opposing >= self.config.thesis.opposing_mass_threshold {
            return ThesisState::Broken;
        }
        let boundary = self.config.sequential.boundary();
        // Sequential reversal alarm: accumulated evidence that the driving
        // drift has flipped. Its finite-horizon false-trigger rate is an
        // empirical calibration gate, not implied by the threshold alone.
        if tracker.statistics.reversal_cusum >= boundary {
            return ThesisState::Broken;
        }
        let signed_fair = f64::from(side_sign) * self.state.latent.state().fair;
        let retracement = (tracker.peak_signed_fair - signed_fair).max(0.0);
        let sd = self
            .state
            .fair_log_odds_variance
            .max(self.config.log_odds_variance_floor)
            .sqrt();
        if retracement > self.config.thesis.break_retracement_sigma * sd {
            return ThesisState::Broken;
        }
        // Sequential stall alarm: the move has stopped advancing at the tested
        // effect size — decay evidence even while the peak retracement is small.
        if tracker.statistics.stall_cusum >= boundary
            || retracement > self.config.thesis.decay_retracement_sigma * sd
        {
            return ThesisState::Decaying;
        }
        // Confirmation: either the configured count of independent impulses, or
        // sequential support — the direction SPRT crossing its Wald boundary on
        // accumulated path evidence. A clean move confirms as fast as the
        // evidence allows; a choppy fake never does.
        if tracker.confirmations >= self.config.thesis.confirmations_required
            || tracker.statistics.direction_llr >= boundary
        {
            ThesisState::Confirmed
        } else {
            ThesisState::Forming
        }
    }

    /// Maintain per-side holding bookkeeping: hold-start and peak executable
    /// exit values while inventory is held, and the impulse key of the last
    /// inventory increase for scale-in gating.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn update_hold_tracking(&mut self) {
        for (index, side) in [Side::Yes, Side::No].into_iter().enumerate() {
            let held = self.state.inventory.held(side);
            if held.is_zero() {
                self.state.holds[index] = None;
                continue;
            }
            let Some(prices) = self.side_prices(side, held) else {
                continue;
            };
            let immediate = prices.bid_vwap;
            match self.state.holds[index].as_mut() {
                Some(tracker) => {
                    tracker.peak_exit_micros = tracker.peak_exit_micros.max(immediate);
                }
                None => {
                    self.state.holds[index] = Some(HoldTracker {
                        hold_start_exit_micros: immediate,
                        peak_exit_micros: immediate,
                        entry_impulse_key: self.impulse_key(),
                    });
                }
            }
        }
    }

    /// Record the impulse responsible for an inventory increase, so scale-in
    /// can require a genuinely new impulse rather than re-buying one shock.
    fn note_inventory_change(&mut self, previous: InventoryState, current: InventoryState) {
        let key = self.impulse_key();
        for (index, side) in [Side::Yes, Side::No].into_iter().enumerate() {
            if current.held(side).raw() > previous.held(side).raw()
                && let Some(tracker) = self.state.holds[index].as_mut()
            {
                tracker.entry_impulse_key = key;
            }
        }
    }

    /// Capture latent changes since the previous observation into the pending
    /// physical-time bucket.
    fn capture_transport_changes(&mut self) {
        let latent = self.state.latent.state();
        if let Some(last_fair) = self.state.last_bucket_fair_level {
            self.state.bucket_fair += latent.fair - last_fair;
        }
        if let Some(last_market) = self.state.last_bucket_market_level {
            self.state.bucket_market += latent.kalshi - last_market;
        }
        self.state.last_bucket_fair_level = Some(latent.fair);
        self.state.last_bucket_market_level = Some(latent.kalshi);
    }

    /// Emit pending transport buckets through the requested physical time.
    fn emit_transport_until(&mut self, at_ns: i64, inclusive: bool) -> Result<(), MathError> {
        let step = self.config.kernel_step_ns;
        let Some(mut next) = self.state.grid_next_ns else {
            self.state.grid_next_ns = Some(at_ns + step);
            return Ok(());
        };
        let mut ticked = false;
        while at_ns > next || (inclusive && at_ns == next) {
            let fair_innovation = self.state.bucket_fair;
            let market_innovation = self.state.bucket_market;
            self.state.bucket_fair = 0.0;
            self.state.bucket_market = 0.0;
            self.kernel.observe(fair_innovation, market_innovation)?;
            for band in &mut self.bands {
                band.update(fair_innovation, market_innovation)?;
            }
            self.area.update(fair_innovation, market_innovation)?;
            next += step;
            ticked = true;
        }
        self.state.grid_next_ns = Some(next);
        if ticked {
            self.record_lane(LaneKind::ResponseKernel, None, at_ns, true);
            let healthy = self.best_band().is_some();
            self.record_lane(LaneKind::Phase, None, at_ns, healthy);
        }
        Ok(())
    }

    /// Advance grid boundaries strictly before the current observation.
    ///
    /// A sparse event at ten seconds must not be placed into the one-second
    /// bucket and masquerade as information available nine seconds earlier.
    fn advance_transport_before_observation(&mut self, at_ns: i64) -> Result<(), MathError> {
        self.capture_transport_changes();
        self.emit_transport_until(at_ns, false)
    }

    /// Capture the current observation and then emit an exactly coincident
    /// boundary. Events between boundaries remain pending for the next one.
    fn advance_transport_after_observation(&mut self, at_ns: i64) -> Result<(), MathError> {
        self.capture_transport_changes();
        self.emit_transport_until(at_ns, true)
    }

    /// The healthiest phase band, if any meets the coherence and sample gates.
    fn best_band(&self) -> Option<&PhaseBand> {
        self.bands
            .iter()
            .filter(|band| {
                band.samples() >= self.config.minimum_band_samples
                    && band.coherence() >= self.config.minimum_coherence
            })
            .max_by(|a, b| {
                a.coherence()
                    .partial_cmp(&b.coherence())
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
    }

    fn authoritative_window_matches(&self, accumulator: &AuthoritativeAccumulator) -> bool {
        match (accumulator.window_start_ns, accumulator.window_end_ns) {
            (Some(start), Some(end)) => {
                start < end
                    && self.state.settlement.is_some_and(|model| {
                        model.window.end_ns == end
                            && model.window.averaging_ns == end.saturating_sub(start)
                    })
            }
            (None, None) => true,
            _ => false,
        }
    }

    fn absorb_official(
        &mut self,
        at_ns: i64,
        value_micros: i64,
        effective_time_ns: Option<i64>,
        accumulator: Option<&AuthoritativeAccumulator>,
    ) -> Result<(), MathError> {
        let value_levels = value_micros as f64 / MICROS_PER_LEVEL;
        let effective_ns = effective_time_ns.unwrap_or(at_ns);
        self.record_lane(LaneKind::OfficialRelay, None, at_ns, true);

        // Timestamp-correct fidelity: pair this official value with the mesh
        // state at or before its calculation time, then learn the bias and
        // update the spacing posterior from per-hypothesis losses. The
        // bias-corrected aligned nowcast was this engine's *prediction* of the
        // official value, so its error goes to the prediction atlas — a
        // separate object from raw alignment fidelity.
        if let Some(aligned) = self.aligner.aligned_at(effective_ns) {
            let aligned_combined = aligned.combined;
            let hypothesis_values = aligned.hypothesis_values.clone();
            self.residuals
                .observe_alignment(value_levels, aligned_combined)?;
            if self.state.alignment_bias_initialized {
                self.residuals.observe_prediction(
                    value_levels,
                    aligned_combined + self.state.alignment_bias_levels,
                )?;
            }
            let residual = value_levels - aligned_combined;
            let smoothing = self.config.alignment_smoothing;
            if self.state.alignment_bias_initialized {
                self.state.alignment_bias_levels =
                    (1.0 - smoothing) * self.state.alignment_bias_levels + smoothing * residual;
                let centered = residual - self.state.alignment_bias_levels;
                self.state.alignment_variance_levels = (1.0 - smoothing)
                    * self.state.alignment_variance_levels
                    + smoothing * centered * centered;
            } else {
                self.state.alignment_bias_levels = residual;
                self.state.alignment_bias_initialized = true;
            }
            if self.config.ensemble_online_learning
                && hypothesis_values.len() == self.ensemble.weights().len()
            {
                let losses: Vec<f64> = hypothesis_values
                    .iter()
                    .map(|hypothesis| (value_levels - hypothesis).powi(2))
                    .collect();
                let _ = self.ensemble.update_exponentiated(&losses);
            }
            // Fidelity is a lane verdict: a drifting mesh degrades the mesh
            // lane (widening dependent uncertainty), never the whole engine.
            if matches!(
                self.residuals.fidelity(
                    self.config.fidelity_minimum_observations,
                    self.config.fidelity_tolerance_levels,
                ),
                FidelityStatus::Drifting { .. }
            ) {
                self.record_lane(LaneKind::ConstituentMesh, None, at_ns, false);
            }
        }

        // Authoritative accumulator reconciliation, keyed on the official count.
        if let Some(authoritative) = accumulator {
            if !self.authoritative_window_matches(authoritative) {
                self.state.fair_available = false;
                self.record_lane(LaneKind::OfficialRelay, None, at_ns, false);
                return Ok(());
            }
            if let Some(local) = self.state.accumulator.as_mut() {
                let average = authoritative.average_micros as f64;
                if local
                    .reconcile_authoritative(average, authoritative.count)
                    .is_err()
                {
                    self.record_lane(LaneKind::OfficialRelay, None, at_ns, false);
                }
            }
        } else if let Some(model) = self.state.settlement
            && model.window.phase(effective_ns) == SettlementPhase::InsideWindow
            && let Some(local) = self.state.accumulator.as_mut()
        {
            // Fallback: an in-window relay frame without authoritative fields
            // contributes one raw value. This path cannot double-count the
            // authoritative path because reconciliation is count-keyed and will
            // simply report `Duplicate` when the counts already cover it.
            if local.observe(value_micros).is_err() {
                self.record_lane(LaneKind::OfficialRelay, None, at_ns, false);
            }
        }

        // Benchmark-innovation event stream for the cascade/intensity features.
        if let Some(anchor) = self.state.official
            && (value_levels - anchor.value_levels).abs()
                > self.config.benchmark_innovation_threshold
        {
            self.benchmark_hawkes.observe(at_ns)?;
        }
        if let Some(leader) = &self.config.leader {
            for state in self.state.leader_state_by_source.values_mut() {
                let age_ns = at_ns.saturating_sub(state.received_at_ns);
                if age_ns < 0
                    || age_ns > leader.maximum_age_ns
                    || state
                        .source_time_ns
                        .is_some_and(|source_time_ns| source_time_ns > effective_ns)
                {
                    continue;
                }
                let observed_basis = value_levels - state.mid_levels;
                if state.basis_initialized {
                    let innovation = observed_basis - state.basis_levels;
                    state.basis_levels += leader.basis_smoothing * innovation;
                    state.basis_variance_levels2 = (1.0 - leader.basis_smoothing)
                        * state.basis_variance_levels2
                        + leader.basis_smoothing * innovation * innovation;
                } else {
                    state.basis_levels = observed_basis;
                    state.basis_variance_levels2 = leader.basis_variance_floor_levels2;
                    state.basis_initialized = true;
                }
            }
        }
        self.state.official = Some(OfficialAnchor {
            value_levels,
            effective_ns,
            effective_is_fallback: effective_time_ns.is_none(),
        });
        // The official jet lives on effective time. A relay clock that jumps
        // backwards is a lane fact, not an engine failure.
        if self
            .official_jet
            .push(JetSample {
                receive_time_ns: effective_ns.min(at_ns),
                value: value_levels,
            })
            .is_err()
        {
            self.record_lane(LaneKind::OfficialRelay, None, at_ns, false);
        }
        self.refresh_fair(at_ns, true)
    }

    fn absorb_mesh(&mut self, at_ns: i64, books: &[VenueBook]) -> Result<(), MathError> {
        let Ok(nowcast) = mesh_nowcast(
            books,
            &self.config.methodology,
            &self.config.spacing_hypotheses,
            &self.ensemble,
            &mut self.screen_memory,
        ) else {
            // No constituent survived the screens: the mesh lane degrades and
            // the official relay, response, and exit lanes carry on.
            self.record_lane(LaneKind::ConstituentMesh, None, at_ns, false);
            return Ok(());
        };
        for venue in nowcast.screens.included.clone() {
            self.record_lane(LaneKind::ConstituentVenue, Some(&venue), at_ns, true);
        }
        let mut dispersion = 0.0f64;
        for exclusion in nowcast.screens.excluded.clone() {
            self.record_lane(
                LaneKind::ConstituentVenue,
                Some(&exclusion.venue),
                at_ns,
                false,
            );
            if exclusion.threshold > 0.0 {
                dispersion = dispersion.max(exclusion.measured / exclusion.threshold);
            }
        }
        self.state.last_screen_dispersion = dispersion;
        self.state.spacing_variance = nowcast.spacing_variance;
        if let Some(previous) = self.aligner.latest()
            && (nowcast.value - previous.combined).abs()
                > self.config.benchmark_innovation_threshold
        {
            self.benchmark_hawkes.observe(at_ns)?;
        }
        self.aligner.push(RetainedNowcast {
            receive_time_ns: at_ns,
            hypothesis_values: nowcast.evaluations.iter().map(|e| e.value).collect(),
            combined: nowcast.value,
        })?;
        self.record_envelope(
            LaneKind::ConstituentMesh,
            at_ns,
            &EnvelopeObservation {
                age_ns: 0,
                effective_sample_size: nowcast.screens.included.len() as f64,
                condition_proxy: 1.0,
                features: vec![
                    ("screen_dispersion".to_owned(), dispersion),
                    ("spacing_variance".to_owned(), nowcast.spacing_variance),
                ],
            },
        );
        self.refresh_fair(at_ns, true)
    }

    fn absorb_book(
        &mut self,
        at_ns: i64,
        yes_bids: &[BookLadderLevel],
        no_bids: &[BookLadderLevel],
    ) -> Result<(), MathError> {
        let (best_yes, best_no) = (yes_bids.first(), no_bids.first());
        if let (Some(best_yes), Some(best_no)) = (best_yes, best_no) {
            let yes_ask = best_no.price.complement()?;
            if yes_ask < best_yes.price {
                self.record_lane(LaneKind::KalshiBook, None, at_ns, false);
                return Ok(());
            }
        }

        // A synchronized but one-sided book is still current executable exit
        // truth. Preserve its real ladders for held-side valuation, but do not
        // move the latent market state or microstructure estimates using the
        // conservative 0/$1 placeholders exposed at the boundary.
        self.state.yes_bids = yes_bids.to_vec();
        self.state.no_bids = no_bids.to_vec();
        self.state.book_at_ns = Some(at_ns);
        self.book_hawkes.observe(at_ns)?;
        let (Some(best_yes), Some(best_no)) = (best_yes, best_no) else {
            self.record_lane(LaneKind::KalshiBook, None, at_ns, false);
            self.track_convergence(at_ns);
            return Ok(());
        };
        let yes_bid = best_yes.price;
        let yes_ask = best_no.price.complement()?;

        let spread = (yes_ask.raw() - yes_bid.raw()) as f64;
        let touch_depth = f64::midpoint(
            best_yes.quantity.raw() as f64,
            best_no.quantity.raw() as f64,
        );
        let smoothing = self.config.microstructure_smoothing;
        if self.state.microstructure_initialized {
            self.state.spread_ewma_micros =
                (1.0 - smoothing) * self.state.spread_ewma_micros + smoothing * spread;
            self.state.touch_depth_ewma =
                (1.0 - smoothing) * self.state.touch_depth_ewma + smoothing * touch_depth;
        } else {
            self.state.spread_ewma_micros = spread;
            self.state.touch_depth_ewma = touch_depth;
            self.state.microstructure_initialized = true;
        }

        self.state.latent.observe_quotes(at_ns, yes_bid, yes_ask)?;
        self.market_jet.push(JetSample {
            receive_time_ns: at_ns,
            value: self.state.latent.state().kalshi,
        })?;
        self.record_lane(LaneKind::KalshiBook, None, at_ns, true);
        self.track_convergence(at_ns);
        Ok(())
    }

    fn absorb_leader(
        &mut self,
        at_ns: i64,
        received_at_ns: i64,
        source: &str,
        source_time_ns: Option<i64>,
        bid_micros: Option<i64>,
        ask_micros: Option<i64>,
        bid_quantity_micros: Option<i64>,
        ask_quantity_micros: Option<i64>,
        mid_micros: i64,
    ) -> Result<(), MathError> {
        let Some(leader) = self.config.leader.as_ref() else {
            // Leaders are optional context: without configuration the quote is
            // recorded as lane traffic and nothing else.
            self.record_lane(LaneKind::Leader, Some(source), received_at_ns, true);
            return Ok(());
        };
        let jet_config = leader.jet;
        let jet = match self.leader_jets.entry(source.to_owned()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(CausalJetWindow::new(jet_config)?),
        };
        jet.push(JetSample {
            receive_time_ns: received_at_ns,
            value: mid_micros as f64 / MICROS_PER_LEVEL,
        })?;
        self.state
            .leader_at_ns_by_source
            .insert(source.to_owned(), received_at_ns);
        let previous_state = self.state.leader_state_by_source.get(source);
        let spread_levels = bid_micros
            .zip(ask_micros)
            .and_then(|(bid, ask)| (bid <= ask).then_some((ask - bid) as f64 / MICROS_PER_LEVEL));
        let depth_imbalance =
            bid_quantity_micros
                .zip(ask_quantity_micros)
                .and_then(|(bid, ask)| {
                    let total = bid.saturating_add(ask);
                    (bid >= 0 && ask >= 0 && total > 0).then_some((bid - ask) as f64 / total as f64)
                });
        let depth_flow = depth_imbalance
            .zip(previous_state.and_then(|state| state.depth_imbalance))
            .map(|(current, previous)| current - previous);
        self.state.leader_state_by_source.insert(
            source.to_owned(),
            LeaderSourceState {
                received_at_ns,
                source_time_ns,
                mid_levels: mid_micros as f64 / MICROS_PER_LEVEL,
                spread_levels,
                depth_imbalance,
                depth_flow,
                basis_levels: previous_state.map_or(0.0, |state| state.basis_levels),
                basis_variance_levels2: previous_state
                    .map_or(leader.basis_variance_floor_levels2, |state| {
                        state.basis_variance_levels2
                    }),
                basis_initialized: previous_state.is_some_and(|state| state.basis_initialized),
            },
        );
        self.record_lane(LaneKind::Leader, Some(source), received_at_ns, true);
        self.refresh_fair(at_ns, false)
    }

    fn absorb_predicted_official(
        &mut self,
        at_ns: i64,
        source: &str,
        predicted_value_micros: i64,
        target_effective_time_ns: i64,
        prediction_variance_micros2: f64,
    ) -> Result<(), MathError> {
        let Some(config) = &self.config.predicted_official else {
            self.record_lane(LaneKind::PredictedOfficial, Some(source), at_ns, true);
            return Ok(());
        };
        let usable = config.sources.contains_key(source)
            && target_effective_time_ns >= at_ns
            && predicted_value_micros > 0
            && prediction_variance_micros2.is_finite()
            && prediction_variance_micros2 > 0.0;
        self.record_lane(LaneKind::PredictedOfficial, Some(source), at_ns, usable);
        if !usable {
            return Ok(());
        }
        self.state.predicted_official_by_source.insert(
            source.to_owned(),
            PredictedOfficialState {
                received_at_ns: at_ns,
                target_effective_time_ns,
                value_levels: predicted_value_micros as f64 / MICROS_PER_LEVEL,
                variance_levels2: prediction_variance_micros2 / MICROS_PER_LEVEL.powi(2),
            },
        );
        self.refresh_fair(at_ns, false)
    }

    #[allow(clippy::too_many_arguments)]
    fn absorb_prediction_market(
        &mut self,
        at_ns: i64,
        received_at_ns: i64,
        source: &str,
        instrument: &str,
        direction: PredictionDirection,
        expiry_ns: i64,
        bid_probability_micros: Option<i64>,
        ask_probability_micros: Option<i64>,
    ) {
        let Some(config) = &self.config.prediction_market else {
            self.record_lane(LaneKind::PredictionMarket, Some(source), at_ns, true);
            return;
        };
        let source_usable = config.sources.contains_key(source) && expiry_ns > at_ns;
        let bid = bid_probability_micros.map(|value| value as f64 / 1_000_000.0);
        let ask = ask_probability_micros.map(|value| value as f64 / 1_000_000.0);
        let bounds_usable = bid.is_none_or(|value| (0.0..=1.0).contains(&value))
            && ask.is_none_or(|value| (0.0..=1.0).contains(&value))
            && bid.zip(ask).is_none_or(|(bid, ask)| bid <= ask)
            && (bid.is_some() || ask.is_some());
        let usable = source_usable && bounds_usable;
        self.record_lane(
            LaneKind::PredictionMarket,
            Some(source),
            received_at_ns,
            usable,
        );
        if !usable {
            return;
        }
        let lower = bid.unwrap_or(0.0);
        let upper = ask.unwrap_or(1.0);
        self.state.prediction_market_by_instrument.insert(
            (source.to_owned(), instrument.to_owned()),
            PredictionMarketState {
                received_at_ns,
                expiry_ns,
                direction,
                center_probability: f64::midpoint(lower, upper),
                interval_width: upper - lower,
            },
        );
    }

    fn absorb_public_trade(
        &mut self,
        at_ns: i64,
        source: &str,
        quantity_micros: i64,
        direction: PublicTradeDirection,
    ) {
        let Some(config) = self.config.public_trade.as_ref() else {
            self.record_lane(LaneKind::PublicTrade, Some(source), at_ns, true);
            return;
        };
        let Some(source_config) = config.sources.get(source) else {
            self.record_lane(LaneKind::PublicTrade, Some(source), at_ns, false);
            return;
        };
        let direction_available = direction != PublicTradeDirection::Unknown;
        self.state
            .public_trade_by_source
            .entry(source.to_owned())
            .or_default()
            .observe(at_ns, quantity_micros, direction, config.feature_window_ns);
        self.record_lane(
            LaneKind::PublicTrade,
            Some(source),
            at_ns,
            !source_config.directional || direction_available,
        );
    }

    fn ingest_observation(
        &mut self,
        at_ns: i64,
        observation: &Observation,
    ) -> Result<(), MathError> {
        match observation {
            Observation::Batch { observations } => {
                for observation in observations {
                    self.ingest_observation(at_ns, observation)?;
                }
                Ok(())
            }
            Observation::MarketWindow {
                end_ns,
                averaging_ns,
                target_micros,
                final_observation_count,
                comparison,
                ..
            } => {
                let model = SettlementModel {
                    window: SettlementWindow {
                        end_ns: *end_ns,
                        averaging_ns: *averaging_ns,
                    },
                    target: *target_micros as f64 / MICROS_PER_LEVEL,
                    comparison: *comparison,
                };
                model.validate()?;
                self.state.settlement = Some(model);
                self.state.accumulator = Some(SettlementAccumulator::new(
                    *target_micros,
                    *final_observation_count,
                    *comparison,
                )?);
                Ok(())
            }
            Observation::MarketResult { .. } => Ok(()),
            Observation::OfficialRelay {
                value_micros,
                effective_time_ns,
                accumulator,
            } => self.absorb_official(
                at_ns,
                *value_micros,
                *effective_time_ns,
                accumulator.as_ref(),
            ),
            Observation::ConstituentMesh { books } => {
                let books = books.clone();
                self.absorb_mesh(at_ns, &books)
            }
            Observation::KalshiBook {
                yes_bids, no_bids, ..
            } => {
                let yes = yes_bids.clone();
                let no = no_bids.clone();
                self.absorb_book(at_ns, &yes, &no)
            }
            Observation::LeaderQuote {
                source,
                received_at_ns,
                source_time_ns,
                bid_price_micros,
                ask_price_micros,
                bid_quantity_micros,
                ask_quantity_micros,
                mid_price_micros,
            } => {
                let source = source.clone();
                self.absorb_leader(
                    at_ns,
                    *received_at_ns,
                    &source,
                    *source_time_ns,
                    *bid_price_micros,
                    *ask_price_micros,
                    *bid_quantity_micros,
                    *ask_quantity_micros,
                    *mid_price_micros,
                )
            }
            Observation::PredictedOfficialState {
                source,
                predicted_value_micros,
                target_effective_time_ns,
                prediction_variance_micros2,
                ..
            } => {
                let source = source.clone();
                self.absorb_predicted_official(
                    at_ns,
                    &source,
                    *predicted_value_micros,
                    *target_effective_time_ns,
                    *prediction_variance_micros2,
                )
            }
            Observation::PredictionMarketBook {
                source,
                instrument,
                received_at_ns,
                direction,
                expiry_ns,
                bid_probability_micros,
                ask_probability_micros,
                ..
            } => {
                self.absorb_prediction_market(
                    at_ns,
                    *received_at_ns,
                    source,
                    instrument,
                    *direction,
                    *expiry_ns,
                    *bid_probability_micros,
                    *ask_probability_micros,
                );
                Ok(())
            }
            Observation::PublicTrade {
                source,
                received_at_ns,
                quantity_micros,
                direction,
                ..
            } => {
                self.absorb_public_trade(*received_at_ns, source, *quantity_micros, *direction);
                Ok(())
            }
            Observation::PublicTradeStatus { source, complete } => {
                self.state
                    .public_trade_complete_by_source
                    .insert(source.clone(), *complete);
                self.record_lane(LaneKind::PublicTrade, Some(source), at_ns, *complete);
                Ok(())
            }
            Observation::Inventory { inventory } => {
                let previous = self.state.inventory;
                self.state.inventory = *inventory;
                self.note_inventory_change(previous, *inventory);
                Ok(())
            }
        }
    }

    fn ingest(&mut self, input: &MathInput) -> Result<(), MathError> {
        self.advance_transport_before_observation(input.receive_time_ns)?;
        if let Some(observation) = input.observation.as_ref() {
            self.ingest_observation(input.receive_time_ns, observation)?;
        }
        self.advance_transport_after_observation(input.receive_time_ns)
    }

    /// Walk the executable ladder for one side and quantity.
    ///
    /// The `YES` ask ladder is the complement of the `NO` bid ladder and vice
    /// versa; depth is preserved level by level so the returned prices are the
    /// volume-weighted executable prices for the full quantity, not the touch.
    fn side_prices(&self, side: Side, quantity: CountMicros) -> Option<SidePrices> {
        self.state.book_at_ns?;
        let (bid_ladder, ask_source): (&[BookLadderLevel], &[BookLadderLevel]) = match side {
            Side::Yes => (&self.state.yes_bids, &self.state.no_bids),
            Side::No => (&self.state.no_bids, &self.state.yes_bids),
        };
        // Thin books must not erase held-side valuation. A missing executable
        // exit is worth zero recovery; a missing entry is worst-cased at one
        // dollar. Entry generation still requires both depth flags below.
        let top_bid = bid_ladder.first().map_or_else(
            || PriceMicros::new(0).expect("zero is a valid contract price"),
            |level| level.price,
        );
        let top_ask = ask_source
            .first()
            .and_then(|level| level.price.complement().ok())
            .unwrap_or_else(|| {
                PriceMicros::new(dms_domain::MICROS_PER_DOLLAR)
                    .expect("one dollar is a valid contract price")
            });
        let walk =
            |levels: &[BookLadderLevel], complement: bool, uncovered_price: f64| -> (f64, bool) {
                let mut remaining = quantity.raw();
                let mut cost = 0.0f64;
                for level in levels {
                    if remaining <= 0 {
                        break;
                    }
                    let price = if complement {
                        (dms_domain::MICROS_PER_DOLLAR - level.price.raw()) as f64
                    } else {
                        level.price.raw() as f64
                    };
                    let take = remaining.min(level.quantity.raw());
                    cost += price * take as f64;
                    remaining -= take;
                }
                let sufficient = remaining == 0;
                cost += uncovered_price * remaining.max(0) as f64;
                (cost / quantity.raw() as f64, sufficient)
            };
        // Missing entry depth is worst-cased at one dollar; missing exit depth
        // is worst-cased at zero. Callers can still decline the quantity, while
        // held-inventory valuation remains conservative instead of silently
        // pricing uncovered contracts at the touch.
        let (ask_vwap, ask_ok) = walk(ask_source, true, dms_domain::MICROS_PER_DOLLAR as f64);
        let (bid_vwap, bid_ok) = walk(bid_ladder, false, 0.0);
        Some(SidePrices {
            ask_vwap,
            bid_vwap,
            top_ask,
            top_bid,
            ask_depth_sufficient: ask_ok,
            bid_depth_sufficient: bid_ok,
        })
    }

    /// Side-signed dual-momentum features in consistent log-odds/Fisher units.
    fn turning_features(&self, side: Side, at_ns: i64) -> TurningFeatures {
        let sign = match side {
            Side::Yes => 1.0,
            Side::No => -1.0,
        };
        let contract_sign = self.state.settlement.map_or(1.0, |settlement| {
            if settlement.comparison.yes_is_upside() {
                1.0
            } else {
                -1.0
            }
        });
        let latent = self.state.latent.state().for_side(side);
        let fair_jet = self
            .fair_jet
            .latest_time_ns()
            .and_then(|t| self.fair_jet.fit(t).ok());
        let market_jet = self
            .market_jet
            .latest_time_ns()
            .and_then(|t| self.market_jet.fit(t).ok());
        let fair_probability = self.state.latent.state().fair_probability();
        let fair_velocity_logodds = fair_jet.as_ref().map_or(0.0, CausalJet::velocity);
        let fair_accel_logodds = fair_jet.as_ref().map_or(0.0, CausalJet::acceleration);
        let market_velocity_logodds = market_jet.as_ref().map_or(0.0, CausalJet::velocity);
        // Chain rule from log-odds to probability to Fisher coordinates:
        // p_dot = p (1 - p) L_dot; p_ddot = p (1 - p) L_ddot + (1 - 2p) p (1 - p) L_dot^2.
        let variance = fair_probability * (1.0 - fair_probability);
        let probability_velocity = variance * fair_velocity_logodds;
        let probability_acceleration = variance * fair_accel_logodds
            + (1.0 - 2.0 * fair_probability) * variance * fair_velocity_logodds.powi(2);
        let market_probability = self.state.latent.state().kalshi_probability();
        let market_probability_velocity =
            market_probability * (1.0 - market_probability) * market_velocity_logodds;
        let elapsed_lags = self.elapsed_impulse_lags(at_ns);
        // Margin (estimate over its own published standard error) is invariant
        // to the coordinate Jacobian, so the log-odds jet's margin serves the
        // Fisher-coordinate features unchanged.
        let margin_velocity = fair_jet.as_ref().map_or(0.0, |jet| {
            let standard_error = jet.derivative_variance(1).sqrt();
            if standard_error > 0.0 {
                sign * jet.velocity() / standard_error
            } else {
                0.0
            }
        });
        let (leader_acceleration, leader_spread_ppm, leader_depth_imbalance, leader_depth_flow) =
            self.leader_turning_features(at_ns);
        TurningFeatures {
            gap: latent.gap(),
            fisher_gap: latent.fisher_gap(),
            fair_velocity: sign * fisher_velocity(fair_probability, probability_velocity),
            market_velocity: sign
                * fisher_velocity(market_probability, market_probability_velocity),
            fair_acceleration: sign
                * fisher_acceleration(
                    fair_probability,
                    probability_velocity,
                    probability_acceleration,
                ),
            incorporated_fraction: self.kernel.incorporated_fraction(elapsed_lags),
            coherence: self.best_band().map_or(0.0, PhaseBand::coherence),
            loop_score: sign * self.area.loop_score(),
            quote_survival: self
                .quote_survival_probability(at_ns, self.config.latency_reserve_seconds),
            margin_velocity,
            jump_share: self.state.dynamics.jump_share(&self.config.dynamics),
            volatility_log_ratio: (self.effective_volatility()
                / self.config.volatility_per_root_second)
                .ln(),
            prediction_market_turning: sign * contract_sign * self.prediction_market_turning(at_ns),
            leader_acceleration: sign * contract_sign * leader_acceleration,
            leader_spread_ppm,
            leader_depth_imbalance: sign * contract_sign * leader_depth_imbalance,
            leader_depth_flow: sign * contract_sign * leader_depth_flow,
        }
    }

    fn leader_turning_features(&self, at_ns: i64) -> (f64, f64, f64, f64) {
        #[derive(Default)]
        struct Group {
            acceleration_sum: f64,
            acceleration_weight: f64,
            spread_sum: f64,
            spread_weight: f64,
            depth_sum: f64,
            depth_weight: f64,
            flow_sum: f64,
            flow_weight: f64,
            reliability: f64,
        }

        let Some(config) = &self.config.leader else {
            return (0.0, 0.0, 0.0, 0.0);
        };
        let mut groups = BTreeMap::<String, Group>::new();
        for (source, state) in &self.state.leader_state_by_source {
            let age_ns = at_ns.saturating_sub(state.received_at_ns);
            if age_ns < 0 || age_ns > config.maximum_age_ns {
                continue;
            }
            let source_config = config.sources.get(source);
            if !config.sources.is_empty() && source_config.is_none() {
                continue;
            }
            let reliability = source_config.map_or(1.0, |source| source.reliability);
            let tag = source_config
                .map_or_else(|| source.clone(), |source| source.correlation_tag.clone());
            let group = groups.entry(tag).or_default();
            group.reliability = group.reliability.max(reliability);
            if let Some(acceleration) = self
                .leader_jets
                .get(source)
                .and_then(CausalJetWindow::latest_time_ns)
                .and_then(|time| self.leader_jets[source].fit(time).ok())
                .map(|jet| jet.acceleration())
            {
                group.acceleration_sum += reliability * acceleration;
                group.acceleration_weight += reliability;
            }
            if let Some(spread) = state.spread_levels
                && state.mid_levels > 0.0
            {
                group.spread_sum += reliability * spread / state.mid_levels * 1_000_000.0;
                group.spread_weight += reliability;
            }
            if let Some(depth) = state.depth_imbalance {
                group.depth_sum += reliability * depth;
                group.depth_weight += reliability;
            }
            if let Some(flow) = state.depth_flow {
                group.flow_sum += reliability * flow;
                group.flow_weight += reliability;
            }
        }
        let mut result = [0.0; 4];
        let mut weights = [0.0; 4];
        for group in groups.values() {
            for (index, (sum, weight)) in [
                (group.acceleration_sum, group.acceleration_weight),
                (group.spread_sum, group.spread_weight),
                (group.depth_sum, group.depth_weight),
                (group.flow_sum, group.flow_weight),
            ]
            .into_iter()
            .enumerate()
            {
                if weight > 0.0 {
                    result[index] += group.reliability * sum / weight;
                    weights[index] += group.reliability;
                }
            }
        }
        for (value, weight) in result.iter_mut().zip(weights) {
            if weight > 0.0 {
                *value /= weight;
            }
        }
        (result[0], result[1], result[2], result[3])
    }

    fn prediction_market_turning(&self, at_ns: i64) -> f64 {
        let Some(config) = &self.config.prediction_market else {
            return 0.0;
        };
        let mut groups = BTreeMap::<String, (f64, f64, f64)>::new();
        for ((source, _instrument), state) in &self.state.prediction_market_by_instrument {
            let age_ns = at_ns.saturating_sub(state.received_at_ns);
            if age_ns < 0 || age_ns > config.maximum_age_ns || state.expiry_ns <= at_ns {
                continue;
            }
            let Some(source_config) = config.sources.get(source) else {
                continue;
            };
            let up_probability = match state.direction {
                PredictionDirection::Up => state.center_probability,
                PredictionDirection::Down => 1.0 - state.center_probability,
            };
            let identified_share = (1.0 - state.interval_width).clamp(0.0, 1.0);
            let turning = 2.0 * (up_probability - 0.5) * identified_share;
            let reliability = source_config.reliability;
            let entry = groups
                .entry(source_config.correlation_tag.clone())
                .or_default();
            entry.0 += reliability * turning;
            entry.1 += reliability;
            entry.2 = entry.2.max(reliability);
        }
        let mut weighted = 0.0;
        let mut total = 0.0;
        for (sum, source_weight, group_reliability) in groups.values() {
            if *source_weight > 0.0 {
                weighted += group_reliability * sum / source_weight;
                total += group_reliability;
            }
        }
        if total > 0.0 { weighted / total } else { 0.0 }
    }

    /// Elapsed kernel lags since the current information impulse.
    fn elapsed_impulse_lags(&self, at_ns: i64) -> usize {
        if self.state.impulse_direction == 0 {
            return 0;
        }
        let elapsed = at_ns.saturating_sub(self.state.impulse_at_ns).max(0);
        (elapsed / self.config.kernel_step_ns) as usize
    }

    /// Measured quote survival over `horizon_seconds`: the probability that the
    /// current touch quote survives book-event arrivals at the measured Hawkes
    /// intensity, with the calibratable share of events that actually revise the
    /// touch. This is a survival estimate from the event stream, not a spread
    /// transformation.
    fn quote_survival_probability(&self, at_ns: i64, horizon_seconds: f64) -> f64 {
        if self.state.book_at_ns.is_none() {
            return 0.0;
        }
        let intensity = self.book_hawkes.intensity(at_ns);
        let churn = intensity * self.config.touch_churn_share;
        (-churn * horizon_seconds).exp().clamp(0.0, 1.0)
    }

    /// Explanation features for one side, all observable at decision time.
    fn explanation_features(&self, side: Side, at_ns: i64) -> ExplanationFeatures {
        let turning = self.turning_features(side, at_ns);
        let spread_ratio = if self.state.spread_ewma_micros > 0.0 {
            let current = self
                .side_prices(side, self.minimum_quantity())
                .map_or(self.state.spread_ewma_micros, |prices| {
                    (prices.top_ask.raw() - prices.top_bid.raw()) as f64
                });
            current / self.state.spread_ewma_micros
        } else {
            1.0
        };
        let depth_ratio = if self.state.touch_depth_ewma > 0.0 {
            let current = match side {
                Side::Yes => self.state.yes_bids.first(),
                Side::No => self.state.no_bids.first(),
            }
            .map_or(0.0, |level| level.quantity.raw() as f64);
            current / self.state.touch_depth_ewma
        } else {
            1.0
        };
        let book_intensity = {
            let stationary = self.book_hawkes.stationary_mean().max(f64::MIN_POSITIVE);
            self.book_hawkes.intensity(at_ns) / stationary
        };
        let benchmark_intensity = {
            let stationary = self
                .benchmark_hawkes
                .stationary_mean()
                .max(f64::MIN_POSITIVE);
            self.benchmark_hawkes.intensity(at_ns) / stationary
        };
        // Market moved without a matching fair move over the pending transport
        // bucket: the raw material of an uninformed inventory shock.
        let unexplained = self.state.bucket_market - self.state.bucket_fair;
        let sign = match side {
            Side::Yes => 1.0,
            Side::No => -1.0,
        };
        let (inside_window, pin_distance) = match (
            self.state.settlement.as_ref(),
            self.state.accumulator.as_ref(),
        ) {
            (Some(model), Some(accumulator))
                if model.window.phase(at_ns) == SettlementPhase::InsideWindow =>
            {
                let required = match accumulator.state() {
                    settlement::AccumulatorState::Open(required) => {
                        required.value_micros() / MICROS_PER_LEVEL
                    }
                    settlement::AccumulatorState::Resolved { .. } => model.target,
                };
                let level = self
                    .benchmark_estimate(at_ns)
                    .map_or(model.target, |(level, _)| level);
                let volatility = self.effective_volatility().max(f64::MIN_POSITIVE);
                (1.0, (required - level).abs() / volatility)
            }
            _ => (0.0, f64::from(PPM_ONE)),
        };
        let side_sign: i8 = match side {
            Side::Yes => 1,
            Side::No => -1,
        };
        let (thesis_direction_llr, thesis_reversal_cusum) = self
            .state
            .thesis
            .as_ref()
            .filter(|tracker| tracker.direction == side_sign)
            .map_or((0.0, 0.0), |tracker| {
                (
                    tracker.statistics.direction_llr,
                    tracker.statistics.reversal_cusum,
                )
            });
        ExplanationFeatures {
            fisher_gap: turning.fisher_gap,
            fair_velocity: turning.fair_velocity,
            fair_acceleration: turning.fair_acceleration,
            market_velocity: turning.market_velocity,
            incorporated_fraction: turning.incorporated_fraction,
            coherence: turning.coherence,
            venue_disagreement: self.state.last_screen_dispersion,
            spread_expansion: spread_ratio,
            touch_depth_ratio: depth_ratio,
            book_intensity_ratio: book_intensity,
            benchmark_intensity_ratio: benchmark_intensity,
            unexplained_market_move: sign * unexplained,
            failed_convergences: self.convergence.count() as f64,
            inside_final_window: inside_window,
            pin_distance: pin_distance.min(f64::from(PPM_ONE)),
            lane_degradation: self.lane_widening() - 1.0,
            margin_velocity: turning.margin_velocity,
            jump_share: turning.jump_share,
            volatility_log_ratio: turning.volatility_log_ratio,
            thesis_direction_llr,
            thesis_reversal_cusum,
        }
    }

    fn minimum_quantity(&self) -> CountMicros {
        self.config
            .quantities
            .iter()
            .copied()
            .min()
            .unwrap_or(CountMicros::ZERO)
    }

    /// Product of the degraded-lane variance multipliers currently in force.
    fn lane_widening(&self) -> f64 {
        [
            LaneKind::ConstituentMesh,
            LaneKind::OfficialRelay,
            LaneKind::KalshiBook,
            LaneKind::ResponseKernel,
            LaneKind::Phase,
        ]
        .iter()
        .map(|lane| self.lanes.uncertainty_multiplier(*lane, None))
        .product()
    }

    fn uncertainty_budget(&self) -> UncertaintyBudget {
        let widening = self.lane_widening();
        let mut budget = mesh_uncertainty(
            UncertaintyInputs {
                feed: self.config.uncertainty.feed * widening,
                retrieval: self.config.uncertainty.retrieval * widening,
                pair: self.config.uncertainty.pair * widening,
                active_set: self.config.uncertainty.active_set * widening,
                forecast: self.config.uncertainty.forecast * widening,
            },
            self.state.spacing_variance,
        );
        budget.spacing *= widening;
        budget
    }

    fn public_trade_feature_snapshots(&self, at_ns: i64) -> Vec<PublicTradeFeatureSnapshot> {
        let Some(config) = self.config.public_trade.as_ref() else {
            return Vec::new();
        };
        let mut group_arrivals: BTreeMap<&str, (f64, &str, i64, i8)> = BTreeMap::new();
        for (source_id, source_config) in &config.sources {
            let Some(state) = self.state.public_trade_by_source.get(source_id) else {
                continue;
            };
            let Some(last_directional_at_ns) = state.last_directional_at_ns else {
                continue;
            };
            if at_ns.saturating_sub(last_directional_at_ns) > config.feature_window_ns {
                continue;
            }
            group_arrivals
                .entry(&source_config.correlation_tag)
                .and_modify(|current| {
                    if source_config.reliability > current.0
                        || (source_config.reliability == current.0
                            && source_id.as_str() < current.1)
                    {
                        *current = (
                            source_config.reliability,
                            source_id,
                            last_directional_at_ns,
                            state.last_direction,
                        );
                    }
                })
                .or_insert((
                    source_config.reliability,
                    source_id,
                    last_directional_at_ns,
                    state.last_direction,
                ));
        }
        let mut ordered_groups = group_arrivals
            .iter()
            .map(|(tag, (_, _, time, direction))| (*tag, *time, *direction))
            .collect::<Vec<_>>();
        ordered_groups.sort_by_key(|(tag, time, _)| (*time, *tag));
        let arrival_by_group = ordered_groups
            .iter()
            .enumerate()
            .map(|(rank, (tag, _, direction))| {
                let precedence = (ordered_groups.len().saturating_sub(rank)) as f64
                    / ordered_groups.len() as f64;
                ((*tag).to_owned(), f64::from(*direction) * precedence)
            })
            .collect::<BTreeMap<_, _>>();

        config
            .sources
            .iter()
            .filter_map(|(source_id, source_config)| {
                let state = self.state.public_trade_by_source.get(source_id)?;
                let last_at_ns = if source_config.directional {
                    state.last_directional_at_ns?
                } else {
                    state.last_at_ns?
                };
                let (signed_imbalance, intensity, acceleration, sweep) = state.local_features(
                    at_ns,
                    config.feature_window_ns,
                    source_config.directional,
                );
                Some(PublicTradeFeatureSnapshot {
                    source: source_id.clone(),
                    correlation_tag: source_config.correlation_tag.clone(),
                    directional: source_config.directional,
                    age_ns: at_ns.saturating_sub(last_at_ns).max(0),
                    signed_imbalance,
                    intensity_per_second: intensity,
                    acceleration_per_second2: acceleration,
                    sweep,
                    cross_venue_arrival_order: arrival_by_group
                        .get(&source_config.correlation_tag)
                        .copied()
                        .unwrap_or(0.0),
                })
            })
            .collect()
    }

    fn public_trade_support(&self, at_ns: i64) -> (usize, usize) {
        let Some(config) = self.config.public_trade.as_ref() else {
            return (0, 0);
        };
        let fresh_sources = config
            .sources
            .iter()
            .filter(|(source_id, source_config)| {
                if !source_config.directional
                    || !self
                        .state
                        .public_trade_complete_by_source
                        .get(*source_id)
                        .copied()
                        .unwrap_or(false)
                {
                    return false;
                }
                self.state
                    .public_trade_by_source
                    .get(*source_id)
                    .and_then(|state| state.last_directional_at_ns)
                    .is_some_and(|last| at_ns.saturating_sub(last) <= config.maximum_age_ns)
            })
            .map(|(source_id, source_config)| (source_id, &source_config.correlation_tag))
            .collect::<Vec<_>>();
        let groups = fresh_sources
            .iter()
            .map(|(_, tag)| tag.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        (fresh_sources.len(), groups)
    }

    fn public_trade_adjustment(&self, at_ns: i64) -> Option<f64> {
        let config = self.config.public_trade.as_ref()?;
        let (source_count, group_count) = self.public_trade_support(at_ns);
        if source_count < config.minimum_directional_sources
            || group_count < config.minimum_correlation_groups
        {
            return None;
        }
        let snapshots = self.public_trade_feature_snapshots(at_ns);
        let mut representative_by_group: BTreeMap<&str, (&PublicTradeFeatureSnapshot, f64)> =
            BTreeMap::new();
        for snapshot in snapshots.iter().filter(|snapshot| {
            snapshot.directional
                && snapshot.age_ns <= config.maximum_age_ns
                && self
                    .state
                    .public_trade_complete_by_source
                    .get(&snapshot.source)
                    .copied()
                    .unwrap_or(false)
        }) {
            let reliability = config.sources[&snapshot.source].reliability;
            representative_by_group
                .entry(&snapshot.correlation_tag)
                .and_modify(|current| {
                    if reliability > current.1
                        || (reliability == current.1 && snapshot.source < current.0.source)
                    {
                        *current = (snapshot, reliability);
                    }
                })
                .or_insert((snapshot, reliability));
        }
        let mut weighted_score = 0.0;
        let mut total_reliability = 0.0;
        for (snapshot, reliability) in representative_by_group.values() {
            let score = config
                .imbalance_coefficient
                .mul_add(snapshot.signed_imbalance, 0.0)
                + config.intensity_coefficient
                    * snapshot.intensity_per_second
                    * snapshot.signed_imbalance.signum()
                + config.acceleration_coefficient
                    * snapshot.acceleration_per_second2
                    * snapshot.signed_imbalance.signum()
                + config.sweep_coefficient * snapshot.sweep
                + config.arrival_order_coefficient * snapshot.cross_venue_arrival_order;
            weighted_score += reliability * score;
            total_reliability += reliability;
        }
        (total_reliability > 0.0).then(|| weighted_score / total_reliability)
    }

    /// Concrete, repairable reasons why new entries are suppressed right now.
    /// An empty list means the engine is entitled to publish entry evidence.
    /// Exits and reductions never depend on this list.
    #[allow(deprecated)]
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    #[allow(dead_code)]
    fn entry_suppressions(&self, at_ns: i64) -> Vec<ReasonFact> {
        let mut reasons = Vec::new();
        let mut suppress =
            |code: &str, measured: Option<f64>, threshold: Option<f64>, recovery: &str| {
                reasons.push(ReasonFact {
                    code: code.to_owned(),
                    scope: ReasonScope::Global,
                    observed_at: TimestampNs::new(at_ns.max(0))
                        .unwrap_or(TimestampNs::new(0).expect("zero timestamp")),
                    measured_value: measured,
                    threshold_or_margin: threshold,
                    recovery_condition: recovery.to_owned(),
                    pass_count: 0,
                    fail_count: 1,
                    recent_pass_rate: ProbabilityPpm::new(0).expect("zero probability"),
                });
            };
        if self.state.settlement.is_none() {
            suppress(
                "ENTRY_NO_MARKET_WINDOW",
                None,
                None,
                "a MarketWindow observation must define the market's clock, target, and rule",
            );
        }
        if !self.state.fair_available {
            suppress(
                "ENTRY_NO_FAIR_STATE",
                None,
                None,
                "a benchmark observation must produce a valid fair settlement state",
            );
        }
        if let Some(t) = self.state.benchmark_at_ns
            && at_ns - t > self.config.benchmark_maximum_age_ns
        {
            suppress(
                "ENTRY_BENCHMARK_STALE",
                Some((at_ns - t) as f64),
                Some(self.config.benchmark_maximum_age_ns as f64),
                "a fresh official or mesh benchmark observation must arrive",
            );
        }
        match self.state.book_at_ns {
            None => suppress(
                "ENTRY_NO_EXECUTABLE_BOOK",
                None,
                None,
                "a synchronized Kalshi book observation must arrive",
            ),
            Some(t) if at_ns - t > self.config.quote_maximum_age_ns => suppress(
                "ENTRY_BOOK_STALE",
                Some((at_ns - t) as f64),
                Some(self.config.quote_maximum_age_ns as f64),
                "a fresh Kalshi book observation must arrive",
            ),
            Some(_) => {}
        }
        let artifact_readiness = self.config.entry_readiness_at(Some(at_ns));
        if let Some(code) = artifact_readiness.reason_code() {
            suppress(
                code,
                Some(at_ns as f64),
                self.config.artifact.valid_until_ns.map(|v| v as f64),
                artifact_readiness.recovery_condition(),
            );
        }
        for lane in [LaneKind::KalshiBook, LaneKind::OfficialRelay] {
            if self.lanes.is_excluded(lane, None) {
                suppress(
                    "ENTRY_REQUIRED_LANE_EXCLUDED",
                    None,
                    None,
                    "the excluded required lane must recover through its envelope",
                );
            }
        }
        if let Some(model) = self.state.settlement
            && model.window.phase(at_ns) == SettlementPhase::InsideWindow
            && self
                .state
                .accumulator
                .as_ref()
                .is_none_or(|a| a.observed_count() == 0)
        {
            suppress(
                "ENTRY_ACCUMULATOR_UNRECONCILED",
                None,
                None,
                "an authoritative final-window accumulator frame must be reconciled",
            );
        }
        if let Some(config) = self.config.public_trade.as_ref() {
            let (sources, groups) = self.public_trade_support(at_ns);
            if sources < config.minimum_directional_sources {
                suppress(
                    "ENTRY_PUBLIC_TRADE_INCOMPLETE_OR_STALE",
                    Some(sources as f64),
                    Some(config.minimum_directional_sources as f64),
                    "the configured number of complete, fresh directional trade tapes must recover",
                );
            }
            if groups < config.minimum_correlation_groups {
                suppress(
                    "ENTRY_PUBLIC_TRADE_CORRELATION_SUPPORT",
                    Some(groups as f64),
                    Some(config.minimum_correlation_groups as f64),
                    "fresh trade evidence must span the configured number of logical correlation groups",
                );
            }
        }
        reasons
    }

    /// Publish per-family evidence for both sides across the configured grids.
    ///
    /// A quantity whose displayed depth is insufficient is skipped with an
    /// explicit decline, never silently.
    #[allow(clippy::too_many_lines, clippy::type_complexity)]
    #[allow(deprecated)]
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn signals(
        &self,
        input: &MathInput,
    ) -> Result<(Vec<EvidenceSignal>, Vec<SideAssessment>, Vec<ReasonFact>), MathError> {
        let at_ns = input.receive_time_ns;
        // The level-space uncertainty budget enters log-odds space only through
        // the transport Jacobian inside `fair_log_odds_variance`; it must not
        // be added again here in level units.
        let base_uncertainty = (self.state.fair_log_odds_variance * self.lane_widening()).sqrt();
        let impulse = information_impulse_id(
            "benchmark",
            self.state.impulse_at_ns,
            self.state.impulse_direction,
            self.config.impulse_window_ns,
        )?;
        let alpha = f64::from(self.config.expected_shortfall_alpha_ppm) / f64::from(PPM_ONE);
        let mut signals = Vec::new();
        let mut assessments = Vec::new();
        let mut declines = Vec::new();
        for side in [Side::Yes, Side::No] {
            let features = self.turning_features(side, at_ns);
            let explanation_features = self.explanation_features(side, at_ns);
            let posterior = self.config.explanation.posterior(&explanation_features)?;
            let thesis = self.thesis_state(side, &posterior);
            let (dominant, dominant_mass) = posterior.dominant();
            assessments.push(SideAssessment {
                side,
                genuine: posterior.genuine(),
                dominant_code: dominant.code().to_owned(),
                dominant_mass,
                opposite_side_mass: posterior.opposite_side_mass(),
            });
            let base_hazards = self.config.turning.hazards(&features)?;
            let hazards = modulate_hazards(
                base_hazards,
                &posterior,
                self.config.explanation_floor,
                self.config.explanation_cap,
            )?;

            for horizon_ns in self.effective_horizons(at_ns) {
                let horizon_seconds = horizon_ns as f64 / NANOS_PER_SECOND;
                for &quantity in &self.config.quantities {
                    let Some(prices) = self.side_prices(side, quantity) else {
                        continue;
                    };
                    if !prices.ask_depth_sufficient {
                        // Quantity-specific: without displayed depth for the
                        // quantity there is no executable opportunity at it.
                        declines.push(ReasonFact {
                            code: "ENTRY_DEPTH_INSUFFICIENT".to_owned(),
                            scope: ReasonScope::Action,
                            observed_at: TimestampNs::new(at_ns.max(0))?,
                            measured_value: Some(quantity.raw() as f64),
                            threshold_or_margin: None,
                            recovery_condition:
                                "displayed ask-side depth must cover the configured quantity"
                                    .to_owned(),
                            pass_count: 0,
                            fail_count: 1,
                            recent_pass_rate: ProbabilityPpm::new(0)?,
                        });
                        continue;
                    }
                    if !prices.bid_depth_sufficient {
                        declines.push(ReasonFact {
                            code: "ENTRY_EXIT_DEPTH_INSUFFICIENT".to_owned(),
                            scope: ReasonScope::Action,
                            observed_at: TimestampNs::new(at_ns.max(0))?,
                            measured_value: Some(quantity.raw() as f64),
                            threshold_or_margin: None,
                            recovery_condition:
                                "displayed exit-side depth must cover the configured quantity"
                                    .to_owned(),
                            pass_count: 0,
                            fail_count: 1,
                            recent_pass_rate: ProbabilityPpm::new(0)?,
                        });
                        continue;
                    }
                    let family_set =
                        self.family_forecasts(side, horizon_seconds, &prices, hazards, thesis)?;
                    // Path materiality: the probability that the executable
                    // exit path reaches the configured favorable barrier above
                    // the entry ask within this horizon, and that no adverse or
                    // driver-break event resolves the race first. The drift is
                    // the combined families' expected move; the reflection
                    // principle gives the exact diffusion hit probability; the
                    // competing-hazard survival over the full horizon makes the
                    // race discount conservative.
                    let barrier_probability = {
                        let combined = self.combine_families(&family_set)?;
                        let drift_per_second = (combined.mean - prices.bid_vwap) / horizon_seconds;
                        let sigma_at_horizon = combined.variance.sqrt();
                        let sigma_per_root_second = sigma_at_horizon / horizon_seconds.sqrt();
                        let barrier = (prices.ask_vwap
                            + self.config.favorable_barrier_offset_micros as f64)
                            - prices.bid_vwap;
                        let hit = crate::evidence::drifted_barrier_hit_probability(
                            drift_per_second,
                            sigma_per_root_second,
                            barrier,
                            horizon_seconds,
                        )?;
                        let race_survival =
                            (-(hazards.adverse + hazards.driver_break) * horizon_seconds).exp();
                        ProbabilityPpm::new(
                            (hit * race_survival * f64::from(PPM_ONE))
                                .round()
                                .clamp(0.0, f64::from(PPM_ONE)) as u32,
                        )?
                    };
                    // Depth cost is already inside the quantity-specific VWAP
                    // ask; the latency value loss scales with how fast the
                    // market is moving over the order-path reserve.
                    let latency_cost = fisher_velocity_latency_cost_micros(
                        features.market_velocity,
                        self.state.latent.state().kalshi_probability(),
                        self.config.latency_reserve_seconds,
                    )
                    .min(f64::from(PPM_ONE));
                    let latency_reserve_micros = self
                        .config
                        .costs
                        .latency_reserve_micros
                        .checked_add(latency_cost.round() as i64)
                        .ok_or_else(|| MathError::invalid("dynamic latency cost overflow"))?;
                    let costs = CostModel {
                        entry_fee_micros: self.config.costs.entry_fee_micros,
                        exit_fee_micros: self.config.costs.exit_fee_micros,
                        slippage_micros: self.config.costs.slippage_micros,
                        latency_reserve_micros,
                    };
                    let taker_fill = {
                        let survival = self
                            .quote_survival_probability(at_ns, self.config.latency_reserve_seconds);
                        ProbabilityPpm::new(
                            (survival * f64::from(PPM_ONE))
                                .round()
                                .min(f64::from(PPM_ONE)) as u32,
                        )?
                    };
                    let survival_horizon = self.quote_survival_probability(
                        at_ns,
                        horizon_seconds
                            .min(self.config.signal_validity_ns as f64 / NANOS_PER_SECOND),
                    );
                    let quote_survival = ProbabilityPpm::new(
                        (survival_horizon * f64::from(PPM_ONE))
                            .round()
                            .min(f64::from(PPM_ONE)) as u32,
                    )?;
                    let maker_fill =
                        self.maker_fill_probability(side, hazards, at_ns, horizon_seconds)?;
                    let maker_fill_probability = ProbabilityPpm::new(
                        (maker_fill * f64::from(PPM_ONE))
                            .round()
                            .clamp(0.0, f64::from(PPM_ONE)) as u32,
                    )?;

                    for (family, mean, variance, components, sigma) in family_set {
                        let total_cost = costs.total_micros()? as f64;
                        let shifted: Vec<MixtureComponent> = components
                            .iter()
                            .map(|&(w, v)| (w, v - prices.ask_vwap - total_cost))
                            .collect();
                        let expected_shortfall =
                            mixture_expected_shortfall(&shifted, sigma, alpha)?;
                        signals.push(evidence_signal(&Opportunity {
                            signal_id: format!(
                                "{}:{}:{}:{side:?}:{horizon_ns}:{}",
                                self.config.model_version,
                                input.receive_sequence,
                                family,
                                quantity.raw()
                            ),
                            impulse_id: impulse.clone(),
                            family: family.to_owned(),
                            side,
                            horizon_ns,
                            quantity,
                            executable_ask: PriceMicros::new(
                                (prices.ask_vwap.round() as i64)
                                    .clamp(0, dms_domain::MICROS_PER_DOLLAR),
                            )?,
                            future_bid_mean: mean,
                            future_bid_variance: variance,
                            expected_shortfall_per_contract_micros: expected_shortfall,
                            costs,
                            fill_probability: taker_fill,
                            maker_fill_probability,
                            quote_survival_probability: quote_survival,
                            favorable_barrier_probability: barrier_probability,
                            model_uncertainty: base_uncertainty,
                            valid_until: TimestampNs::new(
                                input
                                    .receive_time_ns
                                    .checked_add(self.config.signal_validity_ns)
                                    .ok_or_else(|| {
                                        MathError::invalid("signal validity timestamp overflow")
                                    })?,
                            )?,
                            attribution: vec![
                                format!("gap={:.6}", features.gap),
                                format!("fisher_gap={:.6}", features.fisher_gap),
                                format!("coherence={:.6}", features.coherence),
                                format!("incorporated={:.6}", features.incorporated_fraction),
                                format!("kernel_delay_lags={:.3}", self.kernel.mean_delay_lags()),
                                format!("loop_score={:.6}", features.loop_score),
                                format!("genuine={:.6}", posterior.genuine()),
                                format!("dominant={}", dominant.code()),
                                format!("thesis={thesis:?}"),
                                format!("maker_fill={:.6}", maker_fill),
                            ],
                        })?);
                    }
                }
            }
        }
        Ok((signals, assessments, declines))
    }

    /// Maker fill-before-quote-loss over the resting horizon.
    ///
    /// The fill hazard is the *average* book-event arrival rate over the
    /// horizon from the Hawkes relaxation (`E[N_{t+h} - N_t] / h`, appendix
    /// C.6) — not the instantaneous intensity, which overstates fills right
    /// after a burst — scaled by the configured capture share and a queue
    /// position factor from displayed depth ahead. The loss hazard is the
    /// modulated quote-loss hazard, so maker fills and quote losses race with
    /// genuinely distinct conditional models.
    fn maker_fill_probability(
        &self,
        side: Side,
        hazards: CompetingHazards,
        at_ns: i64,
        horizon_seconds: f64,
    ) -> Result<f64, MathError> {
        if self.state.book_at_ns.is_none() {
            return Ok(0.0);
        }
        if horizon_seconds <= 0.0 {
            return Ok(0.0);
        }
        let average_rate =
            self.book_hawkes.expected_count(at_ns, horizon_seconds)? / horizon_seconds;
        let queue_ahead = match side {
            Side::Yes => self.state.yes_bids.first(),
            Side::No => self.state.no_bids.first(),
        }
        .map_or(0.0, |level| level.quantity.raw() as f64);
        let queue_factor = if self.state.touch_depth_ewma > 0.0 {
            1.0 / (1.0 + queue_ahead / self.state.touch_depth_ewma)
        } else {
            1.0
        };
        let fill_hazard = average_rate * self.config.maker_fill_share * queue_factor;
        fill_before_quote_loss(fill_hazard, hazards.quote_loss, horizon_seconds)
    }

    /// Projected fair log-odds target over one holding horizon, when the
    /// persistent thesis qualifies.
    ///
    /// Without a `Confirmed` thesis the target is the current fair state:
    /// continuation never forecasts beyond convergence. With one, the
    /// side-signed fair-jet drift is projected over the horizon — clamped to
    /// the configured cap and never negative, so an adverse drift is not
    /// projected as value — and the fair jet's own extrapolation variance is
    /// charged. This is the trend-continuation/persistent-displacement regime:
    /// larger moves become forecastable only after independent confirmation,
    /// and the projection dies with the thesis.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn fair_projection(&self, side: Side, horizon_seconds: f64, thesis: ThesisState) -> (f64, f64) {
        let latent = self.state.latent.state().for_side(side);
        let cap = self.config.thesis.maximum_drift_projection_log_odds;
        if thesis != ThesisState::Confirmed || cap <= 0.0 {
            return (latent.fair, 0.0);
        }
        let sign = match side {
            Side::Yes => 1.0,
            Side::No => -1.0,
        };
        let Some(jet) = self
            .fair_jet
            .latest_time_ns()
            .and_then(|t| self.fair_jet.fit(t).ok())
        else {
            return (latent.fair, 0.0);
        };
        let drift = (sign * jet.velocity() * horizon_seconds).clamp(0.0, cap);
        let projection_variance = jet.predict_variance((horizon_seconds * NANOS_PER_SECOND) as i64);
        (latent.fair + drift, projection_variance)
    }

    /// The calibrated family forecasts for one side/horizon at the given prices.
    ///
    /// Each family publishes a future executable-bid distribution from its own
    /// lens; they share the same information impulse so the selector combines
    /// them as correlated evidence, not as independent votes. The explanation
    /// posterior has already reshaped `hazards`, and the thesis state has been
    /// judged, before this point.
    #[allow(clippy::type_complexity)]
    #[allow(deprecated)]
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn family_forecasts(
        &self,
        side: Side,
        horizon_seconds: f64,
        prices: &SidePrices,
        hazards: CompetingHazards,
        thesis: ThesisState,
    ) -> Result<Vec<(&'static str, f64, f64, Vec<MixtureComponent>, f64)>, MathError> {
        let latent = self.state.latent.state().for_side(side);
        let depth_discount = (prices.top_bid.raw() as f64 - prices.bid_vwap).max(0.0);
        let half_spread = ((prices.top_ask.raw() - prices.top_bid.raw()) as f64 / 2.0).max(0.0);
        let sign = match side {
            Side::Yes => 1.0,
            Side::No => -1.0,
        };
        let bound = f64::from(PPM_ONE);
        let to_bid = |center_log_odds: f64| -> f64 {
            (logistic(center_log_odds) * bound - half_spread - depth_discount).clamp(0.0, bound)
        };
        let (fair_target, projection_variance) =
            self.fair_projection(side, horizon_seconds, thesis);
        let transport_sigma = {
            let probability = logistic(latent.kalshi);
            let slope = probability * (1.0 - probability) * bound;
            let market_variance = self
                .market_jet
                .latest_time_ns()
                .and_then(|t| self.market_jet.fit(t).ok())
                .map_or(0.0, |jet| {
                    jet.predict_variance((horizon_seconds * NANOS_PER_SECOND) as i64)
                });
            let log_odds_variance = (market_variance
                + self.state.fair_log_odds_variance
                + projection_variance
                + self.config.log_odds_variance_floor)
                * self.lane_widening();
            (slope * slope * log_odds_variance).sqrt()
        };

        let mut families = Vec::with_capacity(5);

        // Family 1 — settlement/fair value: convergence toward the (possibly
        // thesis-projected) fair target at the filter's exact exponential rate.
        let reversion = 1.0 - (-self.config.latent.reversion_per_second * horizon_seconds).exp();
        let converged = latent.kalshi + (fair_target - latent.kalshi) * reversion;
        let fair_bid = to_bid(converged);
        families.push((
            "settlement-fair",
            fair_bid,
            transport_sigma * transport_sigma,
            vec![(1.0, fair_bid)],
            transport_sigma,
        ));

        // Family 2 — dual momentum: the market jet's own extrapolation in
        // side-signed log-odds.
        if let Some(jet) = self
            .market_jet
            .latest_time_ns()
            .and_then(|t| self.market_jet.fit(t).ok())
        {
            let predicted = sign * jet.predict((horizon_seconds * NANOS_PER_SECOND) as i64);
            let momentum_bid = to_bid(predicted);
            families.push((
                "dual-momentum",
                momentum_bid,
                transport_sigma * transport_sigma,
                vec![(1.0, momentum_bid)],
                transport_sigma,
            ));
        }

        // Family 3 — timing/transport: the kernel's undelivered response, only
        // when a phase band is entitled to speak.
        if self.best_band().is_some() {
            let owed = sign * self.kernel.remaining_response();
            let timing_bid = to_bid(latent.kalshi + owed);
            families.push((
                "timing-transport",
                timing_bid,
                transport_sigma * transport_sigma,
                vec![(1.0, timing_bid)],
                transport_sigma,
            ));
        }

        // Family 4 — extremum explanation: the competing-risk mixture over the
        // modulated hazards, with branch values from the shared price state.
        // The adverse excursion scales with the horizon's transported sigma
        // (floored by the configured allowance), so a long horizon carries a
        // proportionally larger adverse branch instead of a scalp-sized one.
        // Public trade flow remains a correlated family: source reliability
        // selects one representative per provenance tag, but never creates
        // independent votes from related venue modalities.
        if let (Some(trade_config), Some(adjustment)) = (
            self.config.public_trade.as_ref(),
            self.last_time_ns
                .and_then(|at_ns| self.public_trade_adjustment(at_ns)),
        ) {
            let trade_bid = to_bid(latent.kalshi + sign * adjustment);
            let variance =
                trade_config.forecast_variance_micros2 + transport_sigma * transport_sigma;
            families.push((
                "public-trade-flow",
                trade_bid,
                variance,
                vec![(1.0, trade_bid)],
                variance.sqrt(),
            ));
        }

        let passage = first_passage(hazards, horizon_seconds)?;
        let adverse_excursion = (self.config.adverse_excursion_micros as f64)
            .max(self.config.adverse_sigma_multiplier * transport_sigma);
        let adverse_value =
            (prices.top_bid.raw() as f64 - adverse_excursion - depth_discount).clamp(0.0, bound);
        let unresolved_value = (prices.top_bid.raw() as f64 - depth_discount).clamp(0.0, bound);
        let components = vec![
            (passage.turn_probability, fair_bid),
            (
                passage.adverse_probability + passage.driver_break_probability,
                adverse_value,
            ),
            (
                passage.quote_loss_probability + passage.survival,
                unresolved_value,
            ),
        ];
        let mean: f64 = components.iter().map(|&(w, v)| w * v).sum();
        let mixture_variance: f64 = components
            .iter()
            .map(|&(w, v)| w * (v - mean).powi(2))
            .sum::<f64>()
            + transport_sigma * transport_sigma;
        families.push((
            "extremum-explanation",
            mean,
            mixture_variance,
            components,
            transport_sigma,
        ));

        Ok(families)
    }

    /// Reliability-weighted correlated combination of one horizon's families.
    ///
    /// The families observe the same information impulse, so they are combined
    /// as perfectly correlated observations of one event: the combined variance
    /// is the reliability-weighted variance of the group, never shrunk by the
    /// family count. The reliability weights are calibration artifacts, so a
    /// family with poor fitted skill stops diluting the others.
    #[allow(clippy::type_complexity)]
    fn combine_families(
        &self,
        families: &[(&'static str, f64, f64, Vec<MixtureComponent>, f64)],
    ) -> Result<crate::evidence::CombinedEvidence, MathError> {
        let items: Vec<EvidenceItem> = families
            .iter()
            .map(|(family, mean, variance, ..)| EvidenceItem {
                impulse_id: "benchmark-families".to_owned(),
                mean: *mean,
                variance: variance.max(self.config.log_odds_variance_floor),
                reliability: self.config.family_reliability.for_family(family),
            })
            .collect();
        combine_common_evidence(&items)
    }

    /// Executable valuation of held inventory for the canonical selector,
    /// maximized over the full horizon surface.
    ///
    /// For every configured horizon the combined family distribution yields a
    /// risk-adjusted continuation value `mean - lambda * sd`; the published
    /// continuation is the surface maximum, and the shortest horizon's value is
    /// published alongside so the selector can distinguish "the short move has
    /// arrived" from "the whole move is over". Entry horizon, best continuation
    /// horizon, and the reevaluation cadence therefore remain distinct objects.
    #[allow(deprecated)]
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn valuation(&self, at_ns: i64) -> Result<Option<InventoryValuation>, MathError> {
        if self.state.book_at_ns.is_none() || !self.state.fair_available {
            return Ok(None);
        }
        let mut sides = Vec::with_capacity(2);
        for (index, side) in [Side::Yes, Side::No].into_iter().enumerate() {
            let held = self.state.inventory.held(side);
            let quantity = if held.is_zero() {
                self.minimum_quantity()
            } else {
                held
            };
            let Some(prices) = self.side_prices(side, quantity) else {
                return Ok(None);
            };
            let features = self.turning_features(side, at_ns);
            let explanation_features = self.explanation_features(side, at_ns);
            let posterior = self.config.explanation.posterior(&explanation_features)?;
            let thesis = self.thesis_state(side, &posterior);
            let hazards = modulate_hazards(
                self.config.turning.hazards(&features)?,
                &posterior,
                self.config.explanation_floor,
                self.config.explanation_cap,
            )?;

            let lambda = self.config.continuation_risk_lambda;
            let mut best: Option<(i64, f64, f64)> = None;
            let mut shortest: Option<(i64, f64)> = None;
            for horizon_ns in self.effective_horizons(at_ns) {
                let horizon_seconds = horizon_ns as f64 / NANOS_PER_SECOND;
                let families =
                    self.family_forecasts(side, horizon_seconds, &prices, hazards, thesis)?;
                let combined = self.combine_families(&families)?;
                let sd = combined.variance.sqrt();
                let risk_adjusted = lambda.mul_add(-sd, combined.mean);
                if best.is_none_or(|(_, value, _)| risk_adjusted > value) {
                    best = Some((horizon_ns, risk_adjusted, sd));
                }
                if shortest.is_none_or(|(previous, _)| horizon_ns < previous) {
                    shortest = Some((horizon_ns, risk_adjusted));
                }
            }
            let Some((best_horizon, best_value, best_sd)) = best else {
                return Ok(None);
            };
            let short_value = shortest.map_or(best_value, |(_, value)| value);

            let maker_bound = self.maker_price_bound(side)?;
            let holding = self.state.holds[index].as_ref();
            sides.push(SideValuation {
                side,
                continuation_value_micros: best_value.round() as i64,
                short_horizon_continuation_micros: short_value.round() as i64,
                immediate_exit_value_micros: prices.bid_vwap.round() as i64,
                horizon_ns: best_horizon,
                continuation_uncertainty_micros: best_sd,
                maker_price_bound: maker_bound,
                hold_start_exit_value_micros: holding
                    .map(|tracker| tracker.hold_start_exit_micros.round() as i64),
                peak_exit_value_micros: holding
                    .map(|tracker| tracker.peak_exit_micros.round() as i64),
                thesis,
                scale_in_allowed: self.scale_in_allowed(side, index, thesis),
            });
        }
        let no = sides.pop().expect("two sides");
        let yes = sides.pop().expect("two sides");
        Ok(Some(InventoryValuation { yes, no }))
    }

    /// Configured horizons capped to the exact remaining settlement time.
    ///
    /// Several configured horizons may collapse to the same effective duration
    /// near settlement. They are sorted and deduplicated so published signals
    /// and valuations advertise the duration that was actually evaluated
    /// instead of duplicating one forecast under several longer labels.
    fn effective_horizons(&self, at_ns: i64) -> Vec<i64> {
        let cap_ns = self.state.settlement.map_or(i64::MAX, |model| {
            model.window.end_ns.saturating_sub(at_ns).max(0)
        });
        let mut horizons = self
            .config
            .horizons_ns
            .iter()
            .map(|horizon| (*horizon).min(cap_ns))
            .filter(|horizon| *horizon > 0)
            .collect::<Vec<_>>();
        horizons.sort_unstable();
        horizons.dedup();
        horizons
    }

    /// Whether adding to the side's position is currently justified: flat is
    /// always allowed; a held side requires a genuinely new impulse since the
    /// last addition and a thesis that is not decaying or broken.
    #[deprecated(note = "retired decision layer — not wired; see BLUEPRINT §5")]
    fn scale_in_allowed(&self, side: Side, index: usize, thesis: ThesisState) -> bool {
        if self.state.inventory.held(side).is_zero() {
            return true;
        }
        let Some(hold) = self.state.holds[index].as_ref() else {
            return true;
        };
        hold.entry_impulse_key != self.impulse_key()
            && !matches!(thesis, ThesisState::Decaying | ThesisState::Broken)
    }

    /// Exact terminal CARA indifference bound for resting maker bids.
    fn maker_price_bound(&self, side: Side) -> Result<Option<PriceMicros>, MathError> {
        let Some(gamma) = self.config.inventory_risk_aversion else {
            return Ok(None);
        };
        if !self.state.fair_available {
            return Ok(None);
        }
        let latent = self.state.latent.state().for_side(side);
        let probability = logistic(latent.fair);
        let inventory_contracts =
            self.state.inventory.held(side).raw() as f64 / dms_domain::MICROS_PER_CONTRACT as f64;
        let bound_dollars = crate::evidence::cara_bid(probability, inventory_contracts, gamma)?;
        let bound_micros = (bound_dollars * f64::from(PPM_ONE))
            .round()
            .clamp(0.0, f64::from(PPM_ONE)) as i64;
        Ok(Some(PriceMicros::new(bound_micros)?))
    }

    /// Published runtime dynamics facts, including the active thesis's
    /// sequential evidence when one exists.
    fn dynamics_summary(&self) -> DynamicsSummary {
        let mut summary = self.state.dynamics.summary(
            self.config.volatility_per_root_second,
            &self.config.dynamics,
        );
        summary.sequential = self.state.thesis.as_ref().map(|tracker| SequentialSummary {
            direction: tracker.direction,
            theta: tracker.theta,
            direction_llr: tracker.statistics.direction_llr,
            stall_cusum: tracker.statistics.stall_cusum,
            reversal_cusum: tracker.statistics.reversal_cusum,
            boundary: self.config.sequential.boundary(),
        });
        summary
    }

    fn model_feature_snapshots(&self, at_ns: i64) -> Vec<SideFeatureSnapshot> {
        if !self.state.fair_available || self.state.book_at_ns.is_none() {
            return Vec::new();
        }
        [Side::Yes, Side::No]
            .into_iter()
            .map(|side| SideFeatureSnapshot {
                side,
                turning: self.turning_features(side, at_ns),
                explanation: self.explanation_features(side, at_ns),
            })
            .collect()
    }

    fn fair_summary(&self, at_ns: i64) -> Option<FairStateSummary> {
        let model = self.state.settlement?;
        if !self.state.fair_available {
            return None;
        }
        let latent = self.state.latent.state();
        let (required, final_pending) = match self
            .state
            .accumulator
            .as_ref()
            .map(SettlementAccumulator::state)
        {
            Some(settlement::AccumulatorState::Open(required)) => (
                Some(required.value_micros()),
                required.is_final_observation(),
            ),
            _ => (None, false),
        };
        Some(FairStateSummary {
            phase: model.window.phase(at_ns),
            fair_probability: latent.fair_probability(),
            fair_log_odds: latent.fair,
            kalshi_log_odds: latent.kalshi,
            gap: latent.gap(),
            fisher_gap: latent.fisher_gap(),
            fair_log_odds_variance: self.state.fair_log_odds_variance,
            exact_functional_entitled: self.config.spacing.claims_exact_replication(),
            required_remaining_mean_micros: required,
            final_observation_pending: final_pending,
            accumulator_observed_count: self
                .state
                .accumulator
                .as_ref()
                .map(SettlementAccumulator::observed_count),
        })
    }
}

impl MathematicalEngine for FlagshipMathEngine {
    #[allow(deprecated)]
    fn evaluate(&mut self, input: &MathInput) -> Result<MathOutput, MathError> {
        self.check_causal_order(input)?;
        self.last_sequence = Some(input.receive_sequence);
        self.last_time_ns = Some(input.receive_time_ns);
        self.ingest(input)?;
        self.update_hold_tracking();

        // Legacy opportunity evidence is published whenever its minimum typed
        // geometry exists. Staleness, sparse sources, artifact labels, and
        // one-sided ancillary data no longer operate as permission gates; the
        // active signed target consumes their age/reliability continuously.
        let legacy_geometry_available = self.state.settlement.is_some()
            && self.state.fair_available
            && self.state.book_at_ns.is_some();
        let (evidence, assessments, signal_declines) = if legacy_geometry_available {
            self.signals(input)?
        } else {
            (Vec::new(), Vec::new(), Vec::new())
        };
        let valuation = self.valuation(input.receive_time_ns)?;
        let mut declines = self.lanes.declines();
        declines.extend(signal_declines);
        let output = MathOutput {
            evidence,
            model_version: self.config.model_version.clone(),
            lane_health: self.lanes.health(input.receive_time_ns),
            declines,
            uncertainty: self.uncertainty_budget(),
            fair_state: self.fair_summary(input.receive_time_ns),
            valuation,
            assessments,
            dynamics: Some(self.dynamics_summary()),
            model_features: self.model_feature_snapshots(input.receive_time_ns),
            public_trade_features: self.public_trade_feature_snapshots(input.receive_time_ns),
        };
        output.validate_publishable()?;
        Ok(output)
    }
}

#[cfg(test)]
mod tests;
