//! Shared production lifecycle ownership for frozen-runtime engines.
//!
//! Mathematical cores publish engine-specific terminal vectors.  This module
//! decodes those vectors into immutable CatchUp/Settle surfaces, performs the
//! common dollar comparison, and hands exactly one signed target to the
//! serial execution owner.  Forecasts never mutate account truth: only the
//! private primitives accepted by `BtcExecutionCore` can do that.

use std::collections::BTreeMap;

use market_data::Engine;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::production::btc_execution::{
    AccountSnapshotPrimitive, BtcExecutionCore, ExecutionBookPrimitive, ExecutionOutput,
    ExecutionPrimitives, FillMoment, LifecycleIdentity, PendingIntent, PriceBand, PrivateEventKind,
    PrivateEventPrimitive, Side, UpstreamCandidate, UpstreamTargetPrimitive,
};
use crate::production::{CausalCut, CoreError, logit, sigmoid};
use crate::shared_economics::{ECONOMIC_EPSILON_PICOS, PICOS_PER_MICRODOLLAR};
#[cfg(any())]
use crate::stream_adapters::selected_three::{
    SELECTED_THREE_SURFACE_MAGIC, SELECTED_THREE_SURFACE_VALUES, SELECTED_THREE_SURFACE_VERSION,
};
use crate::stream_adapters::{EngineEvaluation, IncreaseReadiness};

const MICROS_PER_DOLLAR: f64 = 1_000_000.0;
const MAX_FORECAST_CANDIDATES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LifecycleClass {
    CatchUp,
    Settle,
}

impl LifecycleClass {
    const fn label(self) -> &'static str {
        match self {
            Self::CatchUp => "CATCHUP",
            Self::Settle => "SETTLE",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SurfaceCandidate {
    pub lifecycle: LifecycleClass,
    pub side: Side,
    pub horizon_ns: u64,
    pub fixed_expiry_ns: Option<u64>,
    pub probability: f64,
    /// Strategy-selected acquisition limit. `None` preserves the historical
    /// marketable-ask behavior for the eleven unmodified engines.
    pub entry_limit_micros: Option<i64>,
    pub future_bid_micros: i64,
    pub uncertainty_per_contract_micros: i64,
    pub model_cost_per_contract_micros: i64,
    pub source_terminal_index: usize,
    pub provenance_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForecastSurface {
    pub engine: Engine,
    pub contract_generation: u64,
    pub forecast_revision: u64,
    pub cut_ns: u64,
    pub forecast_digest: [u8; 32],
    pub candidates: Vec<SurfaceCandidate>,
}

impl ForecastSurface {
    pub fn decode(
        evaluation: &EngineEvaluation,
        market: &LifecycleMarket,
    ) -> Result<Self, SurfaceError> {
        if evaluation.readiness != IncreaseReadiness::Ready {
            return Err(SurfaceError::MandatoryTruthInvalid);
        }
        if evaluation.contract_generation == 0
            || !(1..=999_999).contains(&evaluation.target_generation)
            || evaluation.cut_ns == 0
        {
            return Err(SurfaceError::InvalidIdentity);
        }
        market.validate(evaluation.cut_ns)?;
        let values = &evaluation.forecast_values;
        if values.is_empty() || values.iter().any(|value| !value.is_finite()) {
            return Err(SurfaceError::InvalidTerminal);
        }
        let mut candidates = Vec::new();
        match evaluation.engine {
            Engine::BtcLatencyRescue
            | Engine::DogeAggressiveExtremum
            | Engine::SolFlowExhaustion => return Err(SurfaceError::SelectedEngineOwned),
            Engine::BtcIncrementalState => decode_incremental(values, &mut candidates)?,
            Engine::BtcDualClock => decode_dual_clock(values, &mut candidates)?,
            Engine::BtcExecutionOwner => decode_execution(values, &mut candidates)?,
            Engine::BtcFamilyFusion => decode_fusion(values, &mut candidates)?,
            Engine::BtcOddsCatchup => decode_odds(values, &mut candidates)?,
            Engine::BtcReferenceDislocation => decode_reference(values, &mut candidates)?,
            Engine::DogeLeanForecaster => decode_doge_lean(values, &mut candidates)?,
            Engine::SolCorrectedTransfer => decode_sol_transfer(values, &mut candidates)?,
            Engine::SolHybridSlot => decode_sol_hybrid(values, &mut candidates)?,
            Engine::SolLiquidityGraph => decode_delta_tail(
                values,
                20,
                [200_000_000, 1_000_000_000, 5_000_000_000],
                market,
                &mut candidates,
            )?,
            Engine::SolOracleImitation => decode_sol_imitation(values, &mut candidates)?,
        }
        if candidates.is_empty() || candidates.len() > MAX_FORECAST_CANDIDATES {
            return Err(SurfaceError::InvalidTerminal);
        }
        Ok(Self {
            engine: evaluation.engine,
            contract_generation: evaluation.contract_generation,
            forecast_revision: evaluation.target_generation,
            cut_ns: evaluation.cut_ns,
            forecast_digest: evaluation.forecast_digest,
            candidates,
        })
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SurfaceError {
    #[error("selected executable-leg engines do not expose frozen forecast surfaces")]
    SelectedEngineOwned,
    #[error("mandatory public truth invalidated the forecast surface")]
    MandatoryTruthInvalid,
    #[error("forecast or market identity is outside the production domain")]
    InvalidIdentity,
    #[error("the frozen engine terminal vector has an invalid shape or value")]
    InvalidTerminal,
    #[error("the execution market is invalid or admitted after the decision cut")]
    InvalidMarket,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleMarket {
    pub version: u64,
    pub event_id: String,
    pub market_ticker: String,
    pub rule_digest: [u8; 32],
    pub operator_limit_digest: [u8; 32],
    pub admission_ns: u64,
    pub yes_ask_micros: i64,
    pub yes_bid_micros: i64,
    pub no_ask_micros: i64,
    pub no_bid_micros: i64,
    pub visible_depth_centis: i64,
    pub payout_micros: i64,
    pub entry_fee_micros: i64,
    pub future_exit_fee_micros: i64,
    pub unseen_slippage_per_contract_micros: i64,
    pub arrival_cost_per_contract_micros: i64,
    pub settlement_cost_micros: i64,
    pub cancel_remainder_per_contract_micros: i64,
    pub send_to_ack_q90_ns: u64,
    pub tif_timeout_ns: u64,
    pub measured_reconciliation_cost_micros: i64,
    pub measured_reconciliation_q90_ns: u64,
}

impl LifecycleMarket {
    fn validate(&self, cut_ns: u64) -> Result<(), SurfaceError> {
        let prices = [
            self.yes_ask_micros,
            self.yes_bid_micros,
            self.no_ask_micros,
            self.no_bid_micros,
        ];
        if !(1..=999_999).contains(&self.version)
            || self.event_id.is_empty()
            || self.market_ticker.is_empty()
            || self.rule_digest == [0; 32]
            || self.operator_limit_digest == [0; 32]
            || self.admission_ns > cut_ns
            || prices.iter().any(|price| !(1..1_000_000).contains(price))
            || self.yes_bid_micros > self.yes_ask_micros
            || self.no_bid_micros > self.no_ask_micros
            || self.visible_depth_centis <= 0
            || self.payout_micros <= 0
            || [
                self.entry_fee_micros,
                self.future_exit_fee_micros,
                self.unseen_slippage_per_contract_micros,
                self.arrival_cost_per_contract_micros,
                self.settlement_cost_micros,
                self.cancel_remainder_per_contract_micros,
                self.measured_reconciliation_cost_micros,
            ]
            .iter()
            .any(|cost| *cost < 0)
        {
            return Err(SurfaceError::InvalidMarket);
        }
        Ok(())
    }

    const fn ask(&self, side: Side) -> i64 {
        match side {
            Side::Yes => self.yes_ask_micros,
            Side::No => self.no_ask_micros,
        }
    }

    const fn bid(&self, side: Side) -> i64 {
        match side {
            Side::Yes => self.yes_bid_micros,
            Side::No => self.no_bid_micros,
        }
    }

    fn midpoint_yes(&self) -> f64 {
        f64::midpoint(self.yes_ask_micros as f64, self.yes_bid_micros as f64) / MICROS_PER_DOLLAR
    }

    fn execution_book(&self, quantity_centis: i64) -> ExecutionBookPrimitive {
        let band = |label: &str, price_micros: i64| PriceBand {
            band_id: format!("{label}:{}", self.version),
            price_micros,
            quantity_centis: self.visible_depth_centis,
        };
        let conditional_price_micros = self.yes_bid_micros.max(self.no_bid_micros);
        let moments = vec![FillMoment {
            filled_centis: quantity_centis,
            probability_millionths: 1_000_000,
            conditional_price_micros,
            conditional_fee_micros: 0,
        }];
        ExecutionBookPrimitive {
            version: self.version,
            event_id: self.event_id.clone(),
            market_ticker: self.market_ticker.clone(),
            rule_digest: self.rule_digest,
            operator_limit_digest: self.operator_limit_digest,
            admission_ns: self.admission_ns,
            yes_asks: vec![band("yes-ask", self.yes_ask_micros)],
            yes_bids: vec![band("yes-bid", self.yes_bid_micros)],
            no_asks: vec![band("no-ask", self.no_ask_micros)],
            no_bids: vec![band("no-bid", self.no_bid_micros)],
            fok_fill_moments: moments.clone(),
            ioc_fill_moments: moments,
            unseen_slippage_per_contract_micros: self.unseen_slippage_per_contract_micros,
            arrival_cost_per_contract_micros: self.arrival_cost_per_contract_micros,
            cancel_remainder_per_contract_micros: self.cancel_remainder_per_contract_micros,
            send_to_ack_q90_ns: self.send_to_ack_q90_ns,
            tif_timeout_ns: self.tif_timeout_ns,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OptionalSourceFreshness {
    pub age_ns: u64,
    pub half_life_ns: u64,
}

impl OptionalSourceFreshness {
    fn factor(self) -> Result<f64, SurfaceError> {
        if self.half_life_ns == 0 {
            return Err(SurfaceError::InvalidIdentity);
        }
        Ok(2.0_f64.powf(-(self.age_ns as f64 / self.half_life_ns as f64)))
    }
}

#[derive(Debug, Clone)]
pub struct LifecycleAdvanceInput {
    pub evaluation: EngineEvaluation,
    pub market: LifecycleMarket,
    pub snapshot: Option<AccountSnapshotPrimitive>,
    pub private_events: Vec<PrivateEventPrimitive>,
    pub optional_source: Option<OptionalSourceFreshness>,
    pub settlement_mode: SettlementMode,
    pub contract_state: ContractState,
    pub private_state: PrivateTruthState,
    pub implementation: ImplementationState,
}

#[derive(Debug, Clone)]
pub struct LifecycleTargetInput {
    pub evaluation: EngineEvaluation,
    pub market: LifecycleMarket,
    pub optional_source: Option<OptionalSourceFreshness>,
    pub settlement_mode: SettlementMode,
    pub contract_state: ContractState,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SettlementMode {
    CatchUpOnly,
    CatchUpAndSettle(SettlementValuation),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SettlementValuation {
    pub geometry_generation: u64,
    pub geometry_digest: [u8; 32],
    pub settlement_ns: u64,
    pub probability_yes: f64,
    pub uncertainty_probability: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractState {
    Open,
    RealizationDue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateTruthState {
    Ready,
    Invalid,
    Overflow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImplementationState {
    Active,
    Inactive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionReason {
    Candidate,
    CostsToFlat,
    OptionalDecayToFlat,
    MandatoryTruthInvalid,
    Expiry,
    Realization,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectedLifecycleCandidate {
    pub lifecycle: LifecycleClass,
    pub side: Side,
    pub horizon_ns: u64,
    pub fixed_expiry_ns: Option<u64>,
    pub probability: f64,
    pub entry_limit_micros: i64,
    pub future_value_micros: i64,
    pub uncertainty_per_contract_micros: i64,
    pub quantity_centis: i64,
    pub expected_net_picos: i128,
    pub expected_net_micros: i64,
    pub source_terminal_index: usize,
    pub provenance_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq)]
pub struct LifecycleDecision {
    pub reason: DecisionReason,
    pub selected_candidate: Option<SelectedLifecycleCandidate>,
    pub optional_decay_factor: f64,
    pub target: UpstreamTargetPrimitive,
    pub execution: ExecutionOutput,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LifecycleTargetDecision {
    pub reason: DecisionReason,
    pub selected_candidate: Option<SelectedLifecycleCandidate>,
    pub optional_decay_factor: f64,
    pub target: UpstreamTargetPrimitive,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LifecycleCandidatePreview {
    pub reason: DecisionReason,
    pub selected_candidate: Option<SelectedLifecycleCandidate>,
    /// Best mathematically ranked row even when its exact economics do not
    /// clear zero. This is diagnostic only and can never become an order unless
    /// `selected_candidate` contains the same positive row.
    pub best_candidate: Option<SelectedLifecycleCandidate>,
    pub optional_decay_factor: f64,
}

#[derive(Debug, Error)]
pub enum LifecycleError {
    #[error("lifecycle owner is bound to a different mathematical engine")]
    EngineMismatch,
    #[error("forecast surface failed: {0}")]
    Surface(#[from] SurfaceError),
    #[error("serial execution owner rejected the lifecycle transition: {0}")]
    Core(#[from] CoreError),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct LifecycleKey {
    generation: u64,
    lifecycle: LifecycleClass,
    side: Side,
    horizon_ns: u64,
    fixed_expiry_ns: Option<u64>,
    geometry_digest: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct ProductionLifecycleOwner {
    engine: Engine,
    engine_id: &'static str,
    account_id: String,
    subaccount_id: String,
    quantity_centis: i64,
    execution: BtcExecutionCore,
    generation: u64,
    lifecycle_births: BTreeMap<LifecycleKey, u64>,
    confirmed_lifecycle: Option<LifecycleIdentity>,
    last_pending: Option<PendingIntent>,
}

impl ProductionLifecycleOwner {
    pub fn new(
        engine: Engine,
        account_id: impl Into<String>,
        subaccount_id: impl Into<String>,
        quantity_centis: i64,
    ) -> Result<Self, LifecycleError> {
        let account_id = account_id.into();
        let subaccount_id = subaccount_id.into();
        if account_id.is_empty()
            || subaccount_id.is_empty()
            || !(1..=10_000).contains(&quantity_centis)
        {
            return Err(SurfaceError::InvalidIdentity.into());
        }
        Ok(Self {
            engine,
            engine_id: engine_id(engine),
            account_id,
            subaccount_id,
            quantity_centis,
            execution: BtcExecutionCore::default(),
            generation: 0,
            lifecycle_births: BTreeMap::new(),
            confirmed_lifecycle: None,
            last_pending: None,
        })
    }

    #[must_use]
    pub const fn engine(&self) -> Engine {
        self.engine
    }

    #[must_use]
    pub const fn confirmed_lifecycle(&self) -> Option<&LifecycleIdentity> {
        self.confirmed_lifecycle.as_ref()
    }

    #[must_use]
    pub fn state_digest(&self) -> [u8; 32] {
        Sha256::digest(format!(
            "{:?}:{:?}:{:?}:{:?}",
            self.execution, self.generation, self.confirmed_lifecycle, self.last_pending
        ))
        .into()
    }

    pub fn advance(
        &mut self,
        input: LifecycleAdvanceInput,
    ) -> Result<LifecycleDecision, LifecycleError> {
        if input.evaluation.engine != self.engine {
            return Err(LifecycleError::EngineMismatch);
        }
        let rollover = self.generation != 0
            && input.evaluation.contract_generation == self.generation.saturating_add(1);
        if rollover {
            let mut staged = self.clone();
            staged.lifecycle_births.clear();
            staged.generation = input.evaluation.contract_generation;
            staged.last_pending = None;
            let result = staged.advance_inner(input);
            match &result {
                Ok(_) | Err(LifecycleError::Core(CoreError::MissingMandatoryTruth)) => {
                    staged.lifecycle_births.clear();
                    staged.last_pending = None;
                    *self = staged;
                }
                Err(_) => {}
            }
            return result;
        }
        let mut staged = self.clone();
        let decision = staged.advance_inner(input)?;
        *self = staged;
        Ok(decision)
    }

    /// Select the mathematical outcome before the desktop runtime calculates
    /// an acquisition quantity. The preview is side/price causal and does not
    /// mutate lifecycle ownership or manufacture an order acknowledgement.
    pub fn preview_candidate(
        &self,
        input: &LifecycleTargetInput,
    ) -> Result<LifecycleCandidatePreview, LifecycleError> {
        if input.evaluation.engine != self.engine {
            return Err(LifecycleError::EngineMismatch);
        }
        let generation = input.evaluation.contract_generation;
        if self.generation != 0
            && generation != self.generation
            && generation != self.generation.saturating_add(1)
        {
            return Err(CoreError::InvalidGeneration.into());
        }
        let optional_decay_factor = input
            .optional_source
            .map_or(Ok(1.0), OptionalSourceFreshness::factor)?;
        let (reason, selected_candidate, best_candidate) =
            if input.contract_state == ContractState::RealizationDue {
                (DecisionReason::Realization, None, None)
            } else if input.evaluation.readiness != IncreaseReadiness::Ready {
                (DecisionReason::MandatoryTruthInvalid, None, None)
            } else {
                let mut surface = ForecastSurface::decode(&input.evaluation, &input.market)?;
                if let SettlementMode::CatchUpAndSettle(settlement) = &input.settlement_mode {
                    append_settlement(&mut surface, &input.market, settlement)?;
                }
                // Strategy selection is side/price causal and quantity-free. Rank
                // the forecast edge per contract first; exact quantity, fees and
                // whole-cent balance rounding are evaluated only after the runtime
                // sizes this selected outcome at its own ask.
                let best_candidate =
                    rank_signal_candidate(&surface, &input.market, optional_decay_factor)?;
                let selected_candidate = best_candidate
                    .clone()
                    .filter(|candidate| candidate.expected_net_picos > ECONOMIC_EPSILON_PICOS);
                let reason = if selected_candidate.is_some() {
                    DecisionReason::Candidate
                } else if optional_decay_factor < 1.0 {
                    DecisionReason::OptionalDecayToFlat
                } else {
                    DecisionReason::CostsToFlat
                };
                (reason, selected_candidate, best_candidate)
            };
        Ok(LifecycleCandidatePreview {
            reason,
            selected_candidate,
            best_candidate,
            optional_decay_factor,
        })
    }

    /// Persist the previewed outcome using the quantity calculated from that
    /// outcome's own selected price. A candidate cannot silently switch sides
    /// during exact fee/rounding evaluation.
    pub fn select_target_for_candidate(
        &mut self,
        input: &LifecycleTargetInput,
        preview: &LifecycleCandidatePreview,
        quantity_centis: i64,
    ) -> Result<LifecycleTargetDecision, LifecycleError> {
        if input.evaluation.engine != self.engine || quantity_centis <= 0 {
            return Err(LifecycleError::EngineMismatch);
        }
        let generation = input.evaluation.contract_generation;
        let rollover = self.generation != 0 && generation == self.generation.saturating_add(1);
        let mut staged = self.clone();
        if rollover {
            staged.lifecycle_births.clear();
            staged.generation = generation;
            staged.last_pending = None;
        }
        if staged.generation != 0 && generation != staged.generation {
            return Err(CoreError::InvalidGeneration.into());
        }
        let optional_decay_factor = input
            .optional_source
            .map_or(Ok(1.0), OptionalSourceFreshness::factor)?;
        if (optional_decay_factor - preview.optional_decay_factor).abs() > f64::EPSILON {
            return Err(SurfaceError::InvalidIdentity.into());
        }
        let (reason, selected_candidate) = match preview.selected_candidate.as_ref() {
            None => (preview.reason, None),
            Some(_)
                if input.contract_state == ContractState::RealizationDue
                    || input.evaluation.readiness != IncreaseReadiness::Ready =>
            {
                return Err(SurfaceError::InvalidIdentity.into());
            }
            Some(required) => {
                let mut surface = ForecastSurface::decode(&input.evaluation, &input.market)?;
                if let SettlementMode::CatchUpAndSettle(settlement) = &input.settlement_mode {
                    append_settlement(&mut surface, &input.market, settlement)?;
                }
                select_candidate_matching(
                    &surface,
                    &input.market,
                    quantity_centis,
                    optional_decay_factor,
                    required,
                )?
            }
        };
        let target = staged.build_target(
            &input.evaluation,
            &input.market,
            selected_candidate.as_ref(),
            reason,
        )?;
        staged.generation = generation;
        staged.last_pending = None;
        *self = staged;
        Ok(LifecycleTargetDecision {
            reason,
            selected_candidate,
            optional_decay_factor,
            target,
        })
    }

    fn advance_inner(
        &mut self,
        input: LifecycleAdvanceInput,
    ) -> Result<LifecycleDecision, LifecycleError> {
        let generation = input.evaluation.contract_generation;
        if self.generation != 0 && generation != self.generation {
            return Err(CoreError::InvalidGeneration.into());
        }
        let optional_decay_factor = input
            .optional_source
            .map_or(Ok(1.0), OptionalSourceFreshness::factor)?;
        let (reason, selected_candidate) = if input.contract_state == ContractState::RealizationDue
        {
            (DecisionReason::Realization, None)
        } else if self
            .confirmed_lifecycle
            .as_ref()
            .is_some_and(|lifecycle| input.evaluation.cut_ns >= lifecycle.expiry_ns)
        {
            (DecisionReason::Expiry, None)
        } else if input.evaluation.readiness != IncreaseReadiness::Ready {
            (DecisionReason::MandatoryTruthInvalid, None)
        } else {
            let mut surface = ForecastSurface::decode(&input.evaluation, &input.market)?;
            if let SettlementMode::CatchUpAndSettle(settlement) = &input.settlement_mode {
                append_settlement(&mut surface, &input.market, settlement)?;
            }
            select_candidate(
                &surface,
                &input.market,
                self.quantity_centis,
                optional_decay_factor,
            )?
        };
        let target = self.build_target(
            &input.evaluation,
            &input.market,
            selected_candidate.as_ref(),
            reason,
        )?;
        let execution_quantity = selected_candidate
            .as_ref()
            .map_or(self.quantity_centis, |candidate| candidate.quantity_centis);
        let book = input.market.execution_book(execution_quantity);
        let prior_pending = self.last_pending.clone();
        let snapshot_for_truth = input.snapshot.clone();
        let private_for_truth = input.private_events.clone();
        let execution = self.execution.advance(&ExecutionPrimitives {
            cut: CausalCut {
                generation,
                cut_ns: input.evaluation.cut_ns,
                mandatory_truth_valid: true,
                implementation_active: input.implementation == ImplementationState::Active,
            },
            account_id: self.account_id.clone(),
            subaccount_id: self.subaccount_id.clone(),
            target: Some(target.clone()),
            book,
            snapshot: input.snapshot,
            private_events: input.private_events,
            measured_reconciliation_cost_micros: input.market.measured_reconciliation_cost_micros,
            measured_reconciliation_q90_ns: input.market.measured_reconciliation_q90_ns,
            mandatory_private_valid: input.private_state == PrivateTruthState::Ready,
            private_overflow: input.private_state == PrivateTruthState::Overflow,
        })?;
        self.generation = generation;
        self.update_confirmed_truth(
            prior_pending.as_ref(),
            snapshot_for_truth.as_ref(),
            &private_for_truth,
            &execution,
        );
        self.last_pending.clone_from(&execution.pending);
        Ok(LifecycleDecision {
            reason,
            selected_candidate,
            optional_decay_factor,
            target,
            execution,
        })
    }

    fn build_target(
        &mut self,
        evaluation: &EngineEvaluation,
        market: &LifecycleMarket,
        selected: Option<&SelectedLifecycleCandidate>,
        reason: DecisionReason,
    ) -> Result<UpstreamTargetPrimitive, SurfaceError> {
        let (
            lifecycle_class,
            side,
            candidate_horizon_ns,
            fixed_expiry_ns,
            probability,
            desired_exposure_centis,
        ) = selected.map_or(
            (
                LifecycleClass::CatchUp,
                Side::Yes,
                1_000_000_000,
                None,
                0.5,
                0,
            ),
            |candidate| {
                (
                    candidate.lifecycle,
                    candidate.side,
                    candidate.horizon_ns,
                    candidate.fixed_expiry_ns,
                    candidate.probability,
                    match candidate.side {
                        Side::Yes => candidate.quantity_centis,
                        Side::No => -candidate.quantity_centis,
                    },
                )
            },
        );
        let key = LifecycleKey {
            generation: evaluation.contract_generation,
            lifecycle: lifecycle_class,
            side,
            horizon_ns: if fixed_expiry_ns.is_some() {
                0
            } else {
                candidate_horizon_ns
            },
            fixed_expiry_ns,
            geometry_digest: market.rule_digest,
        };
        let birth_ns = *self
            .lifecycle_births
            .entry(key)
            .or_insert(evaluation.cut_ns);
        let horizon_ns = fixed_expiry_ns.map_or(candidate_horizon_ns, |expiry_ns| {
            expiry_ns.saturating_sub(birth_ns)
        });
        if horizon_ns == 0 {
            return Err(SurfaceError::InvalidIdentity);
        }
        let reason_label = match reason {
            DecisionReason::Candidate => lifecycle_class.label(),
            DecisionReason::CostsToFlat => "FLAT:COST",
            DecisionReason::OptionalDecayToFlat => "FLAT:DECAY",
            DecisionReason::MandatoryTruthInvalid => "FLAT:TRUTH",
            DecisionReason::Expiry => "FLAT:EXPIRY",
            DecisionReason::Realization => "FLAT:REALIZATION",
        };
        let lifecycle_id = if selected.is_some() {
            format!(
                "{}:{}:{reason_label}:{side:?}:{horizon_ns}",
                self.engine_id, evaluation.contract_generation
            )
        } else {
            format!("{}:{}:FLAT", self.engine_id, evaluation.contract_generation)
        };
        let forecast_revision = evaluation.target_generation;
        if !(1..=999_999).contains(&forecast_revision) {
            return Err(SurfaceError::InvalidIdentity);
        }
        let provenance_digest = selected.map_or(evaluation.candidate_digest, |candidate| {
            candidate.provenance_digest
        });
        let digest_prefix = hex_prefix(&provenance_digest, 8);
        Ok(UpstreamTargetPrimitive {
            target_id: format!(
                "{}:{}:{}:{}",
                self.engine_id, evaluation.contract_generation, forecast_revision, market.version
            ),
            forecast_revision,
            book_version: market.version,
            slot_revision: 1_000_000_u64
                .saturating_mul(forecast_revision)
                .saturating_add(market.version),
            forecast_event_id: format!("forecast:{forecast_revision}:{digest_prefix}"),
            book_event_id: market.event_id.clone(),
            market_ticker: market.market_ticker.clone(),
            rule_digest: market.rule_digest,
            operator_limit_digest: market.operator_limit_digest,
            admission_ns: evaluation.cut_ns,
            candidate: UpstreamCandidate {
                candidate_id: format!(
                    "{}:{reason_label}:{side:?}:{horizon_ns}:{forecast_revision}:{digest_prefix}",
                    self.engine_id
                ),
                lifecycle: LifecycleIdentity {
                    engine_id: self.engine_id.to_owned(),
                    generation: evaluation.contract_generation,
                    lifecycle_id,
                    side,
                    birth_ns,
                    horizon_ns,
                    expiry_ns: birth_ns.saturating_add(horizon_ns),
                    geometry_digest: market.rule_digest,
                },
                desired_exposure_centis,
                probability,
                uncertainty_per_contract_micros: selected
                    .map_or(0, |candidate| candidate.uncertainty_per_contract_micros),
                economic_margin_per_contract_micros: 0,
            },
        })
    }

    fn update_confirmed_truth(
        &mut self,
        prior_pending: Option<&PendingIntent>,
        snapshot: Option<&AccountSnapshotPrimitive>,
        private_events: &[PrivateEventPrimitive],
        output: &ExecutionOutput,
    ) {
        if let Some(snapshot) = snapshot
            && snapshot.complete
            && snapshot.exposure_centis == output.actual_exposure_centis
        {
            self.confirmed_lifecycle.clone_from(&snapshot.lifecycle);
        }
        if let Some(pending) = prior_pending {
            for event in private_events.iter().filter(|event| {
                event.kind == PrivateEventKind::Fill
                    && event.intent_id == pending.intent_id
                    && event.truth_complete
                    && !event.ambiguous
            }) {
                if event.authoritative_exposure_centis == 0 {
                    self.confirmed_lifecycle = None;
                } else if pending.role == crate::production::btc_execution::OrderRole::Acquire
                    && event.filled_centis > 0
                {
                    self.confirmed_lifecycle = Some(pending.lifecycle.clone());
                }
            }
        }
        if output.actual_exposure_centis == 0 {
            self.confirmed_lifecycle = None;
        }
    }
}

fn select_candidate(
    surface: &ForecastSurface,
    market: &LifecycleMarket,
    quantity_centis: i64,
    optional_decay_factor: f64,
) -> Result<(DecisionReason, Option<SelectedLifecycleCandidate>), SurfaceError> {
    select_candidate_filtered(
        surface,
        market,
        quantity_centis,
        optional_decay_factor,
        None,
    )
}

fn select_candidate_matching(
    surface: &ForecastSurface,
    market: &LifecycleMarket,
    quantity_centis: i64,
    optional_decay_factor: f64,
    required: &SelectedLifecycleCandidate,
) -> Result<(DecisionReason, Option<SelectedLifecycleCandidate>), SurfaceError> {
    select_candidate_filtered(
        surface,
        market,
        quantity_centis,
        optional_decay_factor,
        Some(required),
    )
}

fn select_candidate_filtered(
    surface: &ForecastSurface,
    market: &LifecycleMarket,
    quantity_centis: i64,
    optional_decay_factor: f64,
    required: Option<&SelectedLifecycleCandidate>,
) -> Result<(DecisionReason, Option<SelectedLifecycleCandidate>), SurfaceError> {
    let selected = rank_candidate_filtered(
        surface,
        market,
        quantity_centis,
        optional_decay_factor,
        required,
    )?;
    let Some(selected) =
        selected.filter(|candidate| candidate.expected_net_picos > ECONOMIC_EPSILON_PICOS)
    else {
        return Ok((
            if optional_decay_factor < 1.0 {
                DecisionReason::OptionalDecayToFlat
            } else {
                DecisionReason::CostsToFlat
            },
            None,
        ));
    };
    Ok((DecisionReason::Candidate, Some(selected)))
}

fn rank_candidate_filtered(
    surface: &ForecastSurface,
    market: &LifecycleMarket,
    quantity_centis: i64,
    optional_decay_factor: f64,
    required: Option<&SelectedLifecycleCandidate>,
) -> Result<Option<SelectedLifecycleCandidate>, SurfaceError> {
    if !optional_decay_factor.is_finite() || !(0.0..=1.0).contains(&optional_decay_factor) {
        return Err(SurfaceError::InvalidTerminal);
    }
    if quantity_centis <= 0 {
        return Err(SurfaceError::InvalidIdentity);
    }
    let mut selected: Option<SelectedLifecycleCandidate> = None;
    for candidate in &surface.candidates {
        if required.is_some_and(|required| {
            candidate.lifecycle != required.lifecycle
                || candidate.side != required.side
                || candidate.horizon_ns != required.horizon_ns
                || candidate.fixed_expiry_ns != required.fixed_expiry_ns
                || candidate
                    .entry_limit_micros
                    .unwrap_or(market.ask(candidate.side))
                    != required.entry_limit_micros
                || candidate.source_terminal_index != required.source_terminal_index
                || candidate.provenance_digest != required.provenance_digest
        }) {
            continue;
        }
        let entry_limit_micros = candidate
            .entry_limit_micros
            .unwrap_or(market.ask(candidate.side));
        let current_anchor = market.bid(candidate.side);
        let future_value_micros = match candidate.lifecycle {
            LifecycleClass::CatchUp => {
                current_anchor
                    + ((candidate.future_bid_micros - current_anchor) as f64
                        * optional_decay_factor)
                        .round() as i64
            }
            LifecycleClass::Settle => {
                let side_mid = match candidate.side {
                    Side::Yes => market.midpoint_yes(),
                    Side::No => 1.0 - market.midpoint_yes(),
                };
                let probability =
                    side_mid + (candidate.probability - side_mid) * optional_decay_factor;
                (probability * market.payout_micros as f64).round() as i64
            }
        };
        let lifecycle_exit_cost = match candidate.lifecycle {
            LifecycleClass::CatchUp => market.future_exit_fee_micros,
            LifecycleClass::Settle => market.settlement_cost_micros,
        };
        let per_contract_micros = i128::from(future_value_micros)
            - i128::from(entry_limit_micros)
            - i128::from(candidate.uncertainty_per_contract_micros)
            - i128::from(candidate.model_cost_per_contract_micros)
            - i128::from(market.unseen_slippage_per_contract_micros)
            - i128::from(market.arrival_cost_per_contract_micros);
        let entry_notional_picos = i128::from(quantity_centis)
            .checked_mul(i128::from(entry_limit_micros))
            .and_then(|value| value.checked_mul(10_000))
            .ok_or(SurfaceError::InvalidTerminal)?;
        let entry_fee_picos = i128::from(market.entry_fee_micros)
            .checked_mul(PICOS_PER_MICRODOLLAR)
            .ok_or(SurfaceError::InvalidTerminal)?;
        let entry_rounding_picos =
            whole_cent_rounding_cost_picos(entry_notional_picos, entry_fee_picos)?;
        let exit_notional_picos = i128::from(quantity_centis)
            .checked_mul(i128::from(future_value_micros))
            .and_then(|value| value.checked_mul(10_000))
            .ok_or(SurfaceError::InvalidTerminal)?;
        let exit_fee_picos = i128::from(lifecycle_exit_cost)
            .checked_mul(PICOS_PER_MICRODOLLAR)
            .ok_or(SurfaceError::InvalidTerminal)?;
        let exit_rounding_picos =
            whole_cent_exit_rounding_cost_picos(exit_notional_picos, exit_fee_picos)?;
        let expected_net_picos = i128::from(quantity_centis)
            .checked_mul(per_contract_micros)
            .and_then(|value| value.checked_mul(10_000))
            .and_then(|value| {
                i128::from(market.entry_fee_micros)
                    .checked_add(i128::from(lifecycle_exit_cost))
                    .and_then(|fees| fees.checked_mul(PICOS_PER_MICRODOLLAR))
                    .and_then(|fees| value.checked_sub(fees))
                    .and_then(|value| value.checked_sub(entry_rounding_picos))
                    .and_then(|value| value.checked_sub(exit_rounding_picos))
            })
            .ok_or(SurfaceError::InvalidTerminal)?;
        let expected_net_micros = i64::try_from(expected_net_picos / PICOS_PER_MICRODOLLAR)
            .map_err(|_| SurfaceError::InvalidTerminal)?;
        let row = SelectedLifecycleCandidate {
            lifecycle: candidate.lifecycle,
            side: candidate.side,
            horizon_ns: candidate.horizon_ns,
            fixed_expiry_ns: candidate.fixed_expiry_ns,
            probability: candidate.probability,
            entry_limit_micros,
            future_value_micros,
            uncertainty_per_contract_micros: candidate.uncertainty_per_contract_micros,
            quantity_centis,
            expected_net_picos,
            expected_net_micros,
            source_terminal_index: candidate.source_terminal_index,
            provenance_digest: candidate.provenance_digest,
        };
        let replace = selected.as_ref().is_none_or(|current| {
            row.expected_net_picos > current.expected_net_picos + ECONOMIC_EPSILON_PICOS
                || ((row.expected_net_picos - current.expected_net_picos).abs()
                    <= ECONOMIC_EPSILON_PICOS
                    && candidate_tie_key(&row) < candidate_tie_key(current))
        });
        if replace {
            selected = Some(row);
        }
    }
    Ok(selected)
}

fn rank_signal_candidate(
    surface: &ForecastSurface,
    market: &LifecycleMarket,
    optional_decay_factor: f64,
) -> Result<Option<SelectedLifecycleCandidate>, SurfaceError> {
    if !optional_decay_factor.is_finite() || !(0.0..=1.0).contains(&optional_decay_factor) {
        return Err(SurfaceError::InvalidTerminal);
    }
    let mut selected: Option<SelectedLifecycleCandidate> = None;
    for candidate in &surface.candidates {
        let entry_limit_micros = candidate
            .entry_limit_micros
            .unwrap_or(market.ask(candidate.side));
        let current_anchor = market.bid(candidate.side);
        let future_value_micros = match candidate.lifecycle {
            LifecycleClass::CatchUp => {
                current_anchor
                    + ((candidate.future_bid_micros - current_anchor) as f64
                        * optional_decay_factor)
                        .round() as i64
            }
            LifecycleClass::Settle => {
                let side_mid = match candidate.side {
                    Side::Yes => market.midpoint_yes(),
                    Side::No => 1.0 - market.midpoint_yes(),
                };
                let probability =
                    side_mid + (candidate.probability - side_mid) * optional_decay_factor;
                (probability * market.payout_micros as f64).round() as i64
            }
        };
        let per_contract_micros = i128::from(future_value_micros)
            - i128::from(entry_limit_micros)
            - i128::from(candidate.uncertainty_per_contract_micros)
            - i128::from(candidate.model_cost_per_contract_micros)
            - i128::from(market.unseen_slippage_per_contract_micros)
            - i128::from(market.arrival_cost_per_contract_micros);
        let expected_net_picos = per_contract_micros
            .checked_mul(PICOS_PER_MICRODOLLAR)
            .ok_or(SurfaceError::InvalidTerminal)?;
        let expected_net_micros =
            i64::try_from(per_contract_micros).map_err(|_| SurfaceError::InvalidTerminal)?;
        let row = SelectedLifecycleCandidate {
            lifecycle: candidate.lifecycle,
            side: candidate.side,
            horizon_ns: candidate.horizon_ns,
            fixed_expiry_ns: candidate.fixed_expiry_ns,
            probability: candidate.probability,
            entry_limit_micros,
            future_value_micros,
            uncertainty_per_contract_micros: candidate.uncertainty_per_contract_micros,
            quantity_centis: 100,
            expected_net_picos,
            expected_net_micros,
            source_terminal_index: candidate.source_terminal_index,
            provenance_digest: candidate.provenance_digest,
        };
        let replace = selected.as_ref().is_none_or(|current| {
            row.expected_net_picos > current.expected_net_picos + ECONOMIC_EPSILON_PICOS
                || ((row.expected_net_picos - current.expected_net_picos).abs()
                    <= ECONOMIC_EPSILON_PICOS
                    && candidate_tie_key(&row) < candidate_tie_key(current))
        });
        if replace {
            selected = Some(row);
        }
    }
    Ok(selected)
}

fn whole_cent_rounding_cost_picos(
    entry_notional_picos: i128,
    entry_fee_picos: i128,
) -> Result<i128, SurfaceError> {
    let before_rounding = entry_notional_picos
        .checked_add(entry_fee_picos)
        .ok_or(SurfaceError::InvalidTerminal)?;
    let cent_picos = 10_000_i128
        .checked_mul(PICOS_PER_MICRODOLLAR)
        .ok_or(SurfaceError::InvalidTerminal)?;
    let rounded = before_rounding
        .checked_add(cent_picos - 1)
        .map(|value| value / cent_picos * cent_picos)
        .ok_or(SurfaceError::InvalidTerminal)?;
    rounded
        .checked_sub(before_rounding)
        .ok_or(SurfaceError::InvalidTerminal)
}

fn whole_cent_exit_rounding_cost_picos(
    exit_notional_picos: i128,
    exit_fee_picos: i128,
) -> Result<i128, SurfaceError> {
    let before_rounding = exit_notional_picos
        .checked_sub(exit_fee_picos)
        .ok_or(SurfaceError::InvalidTerminal)?;
    if before_rounding <= 0 {
        return Ok(0);
    }
    let cent_picos = 10_000_i128
        .checked_mul(PICOS_PER_MICRODOLLAR)
        .ok_or(SurfaceError::InvalidTerminal)?;
    Ok(before_rounding.rem_euclid(cent_picos))
}

fn append_settlement(
    surface: &mut ForecastSurface,
    market: &LifecycleMarket,
    settlement: &SettlementValuation,
) -> Result<(), SurfaceError> {
    let probability_yes = valid_probability(settlement.probability_yes)?;
    if settlement.geometry_generation != surface.contract_generation
        || settlement.geometry_digest != market.rule_digest
        || settlement.settlement_ns <= surface.cut_ns
        || !settlement.uncertainty_probability.is_finite()
        || !(0.0..=1.0).contains(&settlement.uncertainty_probability)
    {
        return Err(SurfaceError::InvalidIdentity);
    }
    let uncertainty_micros =
        (settlement.uncertainty_probability * market.payout_micros as f64).round() as i64;
    let horizon_ns = settlement.settlement_ns - surface.cut_ns;
    for (side, probability) in [
        (Side::Yes, probability_yes),
        (Side::No, 1.0 - probability_yes),
    ] {
        let future_bid = probability;
        let provenance_digest = candidate_provenance(
            LifecycleClass::Settle,
            side,
            horizon_ns,
            probability,
            None,
            (probability * market.payout_micros as f64).round() as i64,
            uncertainty_micros,
            0,
            usize::MAX,
            Some((
                settlement.geometry_generation,
                settlement.geometry_digest,
                settlement.settlement_ns,
            )),
        );
        surface.candidates.push(SurfaceCandidate {
            lifecycle: LifecycleClass::Settle,
            side,
            horizon_ns,
            fixed_expiry_ns: Some(settlement.settlement_ns),
            probability,
            entry_limit_micros: None,
            future_bid_micros: unit_to_micros(future_bid)?,
            uncertainty_per_contract_micros: uncertainty_micros,
            model_cost_per_contract_micros: 0,
            source_terminal_index: usize::MAX,
            provenance_digest,
        });
    }
    if surface.candidates.len() > MAX_FORECAST_CANDIDATES {
        return Err(SurfaceError::InvalidTerminal);
    }
    Ok(())
}

fn candidate_tie_key(candidate: &SelectedLifecycleCandidate) -> (u8, u8, u64, usize) {
    let side = match candidate.side {
        Side::Yes => 0,
        Side::No => 1,
    };
    let lifecycle = match candidate.lifecycle {
        LifecycleClass::CatchUp => 0,
        LifecycleClass::Settle => 1,
    };
    (
        side,
        lifecycle,
        candidate.horizon_ns,
        candidate.source_terminal_index,
    )
}

#[cfg(any())]
fn decode_selected_three(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    let start = values
        .len()
        .checked_sub(SELECTED_THREE_SURFACE_VALUES)
        .ok_or(SurfaceError::InvalidTerminal)?;
    let tail = &values[start..];
    if tail[0] != SELECTED_THREE_SURFACE_MAGIC
        || tail[1] != SELECTED_THREE_SURFACE_VERSION
        || !(0.05..=60.0).contains(&tail[2])
        || !(0.0..=1.0).contains(&tail[8])
        || !(0.0..=1.0).contains(&tail[9])
    {
        return Err(SurfaceError::InvalidTerminal);
    }
    let horizon_ns = (tail[2] * 1e9).round() as u64;
    push_single_with_entry(
        candidates,
        LifecycleClass::CatchUp,
        Side::Yes,
        horizon_ns,
        tail[3],
        Some(tail[4]),
        tail[6],
        tail[8],
        tail[9],
        start + 6,
    )?;
    push_single_with_entry(
        candidates,
        LifecycleClass::CatchUp,
        Side::No,
        horizon_ns,
        1.0 - tail[3],
        Some(tail[5]),
        tail[7],
        tail[8],
        tail[9],
        start + 7,
    )
}

fn decode_incremental(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 4 {
        return Err(SurfaceError::InvalidTerminal);
    }
    for (index, (response, horizon_ns)) in [(values[2], 250_000_000), (values[3], 1_500_000_000)]
        .into_iter()
        .enumerate()
    {
        let probability_yes = sigmoid(logit(valid_probability(values[1])?) + response);
        let uncertainty = (0.005 + 0.5 * (values[2] - values[3]).abs()).clamp(0.001, 0.25);
        push_probability_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizon_ns,
            probability_yes,
            uncertainty,
            0.0,
            1 + index,
        )?;
    }
    Ok(())
}

fn decode_dual_clock(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 15 {
        return Err(SurfaceError::InvalidTerminal);
    }
    for (start, horizon_ns) in [(5, 250_000_000), (10, 1_500_000_000)] {
        push_probability_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizon_ns,
            values[start + 1],
            values[start + 2],
            values[start + 3] + values[start + 4],
            start,
        )?;
    }
    Ok(())
}

fn decode_execution(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 12 || values[2].abs() > 10_000.0 {
        return Err(SurfaceError::InvalidTerminal);
    }
    let side = if values[2] > 0.0 {
        Some(Side::Yes)
    } else if values[2] < 0.0 {
        Some(Side::No)
    } else {
        None
    };
    if let Some(side) = side {
        push_single(
            candidates,
            LifecycleClass::CatchUp,
            side,
            1_000_000_000,
            0.75,
            0.70,
            0.0,
            0.0,
            2,
        )?;
    } else {
        push_pair(
            candidates,
            LifecycleClass::CatchUp,
            1_000_000_000,
            0.5,
            0.001,
            0.001,
            0.01,
            0.0,
            2,
        )?;
    }
    Ok(())
}

fn decode_fusion(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 11 {
        return Err(SurfaceError::InvalidTerminal);
    }
    for (start, horizon_ns) in [(5, 250_000_000), (8, 1_500_000_000)] {
        push_probability_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizon_ns,
            values[start + 1],
            values[start + 2],
            0.0,
            start,
        )?;
    }
    Ok(())
}

fn decode_odds(values: &[f64], candidates: &mut Vec<SurfaceCandidate>) -> Result<(), SurfaceError> {
    if values.len() < 24 || !(values.len() - 14).is_multiple_of(5) {
        return Err(SurfaceError::InvalidTerminal);
    }
    let horizons = [250_000_000, 1_500_000_000];
    for (index, chunk) in values[14..].chunks_exact(5).enumerate() {
        push_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizons[index % horizons.len()],
            chunk[1],
            chunk[2],
            chunk[3],
            chunk[4],
            0.0,
            14 + index * 5,
        )?;
    }
    Ok(())
}

fn decode_reference(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 25 {
        return Err(SurfaceError::InvalidTerminal);
    }
    let start = values.len() - 18;
    let horizons = [250_000_000, 1_000_000_000, 5_000_000_000];
    for (index, chunk) in values[start..].chunks_exact(6).enumerate() {
        push_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizons[index],
            chunk[2],
            chunk[3],
            chunk[4],
            chunk[5],
            0.0,
            start + index * 6,
        )?;
    }
    Ok(())
}

fn decode_doge_lean(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 24 {
        return Err(SurfaceError::InvalidTerminal);
    }
    let horizons = [200_000_000, 1_000_000_000];
    for side_index in 0..2 {
        for (horizon_index, horizon_ns) in horizons.into_iter().enumerate() {
            let start = 12 + (side_index * 2 + horizon_index) * 3;
            push_single(
                candidates,
                LifecycleClass::CatchUp,
                if side_index == 0 { Side::Yes } else { Side::No },
                horizon_ns,
                values[start + 1],
                (values[start + 1] - 0.01).clamp(0.001, 0.999),
                values[start + 2],
                0.0,
                start,
            )?;
        }
    }
    Ok(())
}

fn decode_sol_transfer(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 81 {
        return Err(SurfaceError::InvalidTerminal);
    }
    for (index, (side, horizon_ns)) in [(Side::Yes, 200_000_000), (Side::No, 1_000_000_000)]
        .into_iter()
        .enumerate()
    {
        let start = 69 + index * 6;
        let probability = match side {
            Side::Yes => (values[start + 3] + 0.01).clamp(0.001, 0.999),
            Side::No => (values[start + 3] + 0.01).clamp(0.001, 0.999),
        };
        push_single(
            candidates,
            LifecycleClass::CatchUp,
            side,
            horizon_ns,
            probability,
            values[start + 3],
            values[start + 4],
            values[start + 5],
            start,
        )?;
    }
    Ok(())
}

fn decode_sol_hybrid(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 15 {
        return Err(SurfaceError::InvalidTerminal);
    }
    let start = values.len() - 15;
    let horizons = [200_000_000, 1_000_000_000, 5_000_000_000];
    for (index, chunk) in values[start..].chunks_exact(5).enumerate() {
        push_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizons[index],
            chunk[0],
            chunk[2],
            chunk[3],
            chunk[4],
            0.0,
            start + index * 5,
        )?;
    }
    Ok(())
}

fn decode_delta_tail(
    values: &[f64],
    start: usize,
    horizons: [u64; 3],
    market: &LifecycleMarket,
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    let midpoint = market.midpoint_yes().clamp(0.001, 0.999);
    if start == 20 {
        if values.len() < 29 {
            return Err(SurfaceError::InvalidTerminal);
        }
        for (index, chunk) in values[start..start + 9].chunks_exact(3).enumerate() {
            let probability_yes = sigmoid(logit(midpoint) + chunk[0]);
            push_probability_pair(
                candidates,
                LifecycleClass::CatchUp,
                horizons[index],
                probability_yes,
                chunk[1],
                0.0,
                start + index * 3,
            )?;
        }
    } else {
        if values.len() < start + 3 {
            return Err(SurfaceError::InvalidTerminal);
        }
        for index in 0..3 {
            let probability_yes = sigmoid(logit(midpoint) + values[start + index]);
            push_probability_pair(
                candidates,
                LifecycleClass::CatchUp,
                horizons[index],
                probability_yes,
                0.01,
                0.0,
                start + index,
            )?;
        }
    }
    Ok(())
}

fn decode_sol_imitation(
    values: &[f64],
    candidates: &mut Vec<SurfaceCandidate>,
) -> Result<(), SurfaceError> {
    if values.len() < 69 {
        return Err(SurfaceError::InvalidTerminal);
    }
    let horizons = [200_000_000, 1_000_000_000, 5_000_000_000];
    for (index, chunk) in values[51..69].chunks_exact(6).enumerate() {
        push_pair(
            candidates,
            LifecycleClass::CatchUp,
            horizons[index],
            chunk[0],
            chunk[2],
            chunk[3],
            chunk[4],
            0.0,
            51 + index * 6,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn push_pair(
    candidates: &mut Vec<SurfaceCandidate>,
    lifecycle: LifecycleClass,
    horizon_ns: u64,
    probability_yes: f64,
    bid_yes: f64,
    bid_no: f64,
    uncertainty: f64,
    model_cost: f64,
    source_terminal_index: usize,
) -> Result<(), SurfaceError> {
    let probability_yes = valid_probability(probability_yes)?;
    push_single(
        candidates,
        lifecycle,
        Side::Yes,
        horizon_ns,
        probability_yes,
        bid_yes,
        uncertainty,
        model_cost,
        source_terminal_index,
    )?;
    push_single(
        candidates,
        lifecycle,
        Side::No,
        horizon_ns,
        1.0 - probability_yes,
        bid_no,
        uncertainty,
        model_cost,
        source_terminal_index,
    )
}

fn push_probability_pair(
    candidates: &mut Vec<SurfaceCandidate>,
    lifecycle: LifecycleClass,
    horizon_ns: u64,
    probability_yes: f64,
    uncertainty: f64,
    model_cost: f64,
    source_terminal_index: usize,
) -> Result<(), SurfaceError> {
    let probability_yes = valid_probability(probability_yes)?;
    push_pair(
        candidates,
        lifecycle,
        horizon_ns,
        probability_yes,
        (probability_yes - 0.01).clamp(0.001, 0.999),
        (1.0 - probability_yes - 0.01).clamp(0.001, 0.999),
        uncertainty,
        model_cost,
        source_terminal_index,
    )
}

#[allow(clippy::too_many_arguments)]
fn push_single(
    candidates: &mut Vec<SurfaceCandidate>,
    lifecycle: LifecycleClass,
    side: Side,
    horizon_ns: u64,
    probability: f64,
    future_bid: f64,
    uncertainty: f64,
    model_cost: f64,
    source_terminal_index: usize,
) -> Result<(), SurfaceError> {
    push_single_with_entry(
        candidates,
        lifecycle,
        side,
        horizon_ns,
        probability,
        None,
        future_bid,
        uncertainty,
        model_cost,
        source_terminal_index,
    )
}

#[allow(clippy::too_many_arguments)]
fn push_single_with_entry(
    candidates: &mut Vec<SurfaceCandidate>,
    lifecycle: LifecycleClass,
    side: Side,
    horizon_ns: u64,
    probability: f64,
    entry_limit: Option<f64>,
    future_bid: f64,
    uncertainty: f64,
    model_cost: f64,
    source_terminal_index: usize,
) -> Result<(), SurfaceError> {
    let probability = valid_probability(probability)?;
    let entry_limit_micros = entry_limit.map(unit_to_micros).transpose()?;
    if horizon_ns == 0
        || entry_limit.is_some_and(|price| !(0.0..1.0).contains(&price))
        || !(0.0..1.0).contains(&future_bid)
        || !(0.0..=1.0).contains(&uncertainty)
        || !(0.0..=1.0).contains(&model_cost)
    {
        return Err(SurfaceError::InvalidTerminal);
    }
    let future_bid_micros = unit_to_micros(future_bid)?;
    let uncertainty_per_contract_micros = unit_to_micros(uncertainty)?;
    let model_cost_per_contract_micros = unit_to_micros(model_cost)?;
    candidates.push(SurfaceCandidate {
        lifecycle,
        side,
        horizon_ns,
        fixed_expiry_ns: None,
        probability,
        entry_limit_micros,
        future_bid_micros,
        uncertainty_per_contract_micros,
        model_cost_per_contract_micros,
        source_terminal_index,
        provenance_digest: candidate_provenance(
            lifecycle,
            side,
            horizon_ns,
            probability,
            entry_limit_micros,
            future_bid_micros,
            uncertainty_per_contract_micros,
            model_cost_per_contract_micros,
            source_terminal_index,
            None,
        ),
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn candidate_provenance(
    lifecycle: LifecycleClass,
    side: Side,
    horizon_ns: u64,
    probability: f64,
    entry_limit_micros: Option<i64>,
    future_value_micros: i64,
    uncertainty_micros: i64,
    model_cost_micros: i64,
    source_terminal_index: usize,
    settlement_geometry: Option<(u64, [u8; 32], u64)>,
) -> [u8; 32] {
    Sha256::digest(format!(
        "{lifecycle:?}:{side:?}:{horizon_ns}:{}:{entry_limit_micros:?}:{future_value_micros}:{uncertainty_micros}:{model_cost_micros}:{source_terminal_index}:{settlement_geometry:?}",
        probability.to_bits()
    ))
    .into()
}

fn valid_probability(value: f64) -> Result<f64, SurfaceError> {
    if value.is_finite() && (0.0..=1.0).contains(&value) {
        Ok(value.clamp(0.001, 0.999))
    } else {
        Err(SurfaceError::InvalidTerminal)
    }
}

fn unit_to_micros(value: f64) -> Result<i64, SurfaceError> {
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(SurfaceError::InvalidTerminal);
    }
    Ok((value * MICROS_PER_DOLLAR).round() as i64)
}

fn engine_id(engine: Engine) -> &'static str {
    match engine {
        Engine::BtcLatencyRescue => "btc-latency-rescue",
        Engine::BtcIncrementalState => "btc-incremental-state",
        Engine::BtcDualClock => "btc-dual-clock",
        Engine::BtcExecutionOwner => "btc-execution-owner",
        Engine::BtcFamilyFusion => "btc-family-fusion",
        Engine::BtcOddsCatchup => "btc-odds-catchup",
        Engine::BtcReferenceDislocation => "btc-reference-dislocation",
        Engine::DogeLeanForecaster => "doge-lean-forecaster",
        Engine::DogeAggressiveExtremum => "doge-aggressive-extremum",
        Engine::SolCorrectedTransfer => "sol-corrected-transfer",
        Engine::SolHybridSlot => "sol-hybrid-slot",
        Engine::SolLiquidityGraph => "sol-liquidity-graph",
        Engine::SolFlowExhaustion => "sol-flow-exhaustion",
        Engine::SolOracleImitation => "sol-oracle-imitation",
    }
}

fn hex_prefix(bytes: &[u8; 32], length: usize) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(length * 2);
    for byte in bytes.iter().take(length) {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

#[cfg(any())]
mod selected_three_side_first_tests {
    use super::*;

    fn market() -> LifecycleMarket {
        LifecycleMarket {
            version: 1,
            event_id: "selected-three-book".to_owned(),
            market_ticker: "KXBTC15M-SELECTED-THREE".to_owned(),
            rule_digest: [1; 32],
            operator_limit_digest: [2; 32],
            admission_ns: 1,
            yes_ask_micros: 500_000,
            yes_bid_micros: 490_000,
            no_ask_micros: 510_000,
            no_bid_micros: 500_000,
            visible_depth_centis: 100,
            payout_micros: 1_000_000,
            entry_fee_micros: 60_000,
            future_exit_fee_micros: 60_000,
            unseen_slippage_per_contract_micros: 0,
            arrival_cost_per_contract_micros: 0,
            settlement_cost_micros: 0,
            cancel_remainder_per_contract_micros: 0,
            send_to_ack_q90_ns: 1,
            tif_timeout_ns: 1,
            measured_reconciliation_cost_micros: 0,
            measured_reconciliation_q90_ns: 1,
        }
    }

    #[test]
    fn selected_three_side_is_chosen_from_signal_before_quantity_dependent_costs() {
        let surface = ForecastSurface {
            engine: Engine::BtcLatencyRescue,
            contract_generation: 1,
            forecast_revision: 1,
            cut_ns: 2,
            forecast_digest: [3; 32],
            candidates: vec![SurfaceCandidate {
                lifecycle: LifecycleClass::CatchUp,
                side: Side::Yes,
                horizon_ns: 1_000_000_000,
                fixed_expiry_ns: None,
                probability: 0.60,
                entry_limit_micros: None,
                future_bid_micros: 600_000,
                uncertainty_per_contract_micros: 0,
                model_cost_per_contract_micros: 0,
                source_terminal_index: 0,
                provenance_digest: [4; 32],
            }],
        };
        let market = market();
        let signal = rank_signal_candidate(&surface, &market, 1.0)
            .unwrap()
            .expect("positive forecast signal chooses YES before sizing");
        assert_eq!(signal.side, Side::Yes);
        assert_eq!(signal.expected_net_micros, 100_000);

        let (reason, exact) = select_candidate(&surface, &market, 100, 1.0).unwrap();
        assert_eq!(reason, DecisionReason::CostsToFlat);
        assert!(exact.is_none(), "exact fees still govern order eligibility");
    }

    #[test]
    fn selected_three_resting_limit_is_valued_independently_from_allocation_and_offer() {
        let mut values = vec![0.0; SELECTED_THREE_SURFACE_VALUES];
        values.copy_from_slice(&[
            SELECTED_THREE_SURFACE_MAGIC,
            SELECTED_THREE_SURFACE_VERSION,
            5.0,
            0.50,
            0.40,
            0.50,
            0.48,
            0.42,
            0.01,
            0.0,
            0.08,
            0.000_2,
        ]);
        let mut candidates = Vec::new();
        decode_selected_three(&values, &mut candidates).unwrap();
        let market = market();
        let selected = rank_signal_candidate(
            &ForecastSurface {
                engine: Engine::BtcLatencyRescue,
                contract_generation: 1,
                forecast_revision: 1,
                cut_ns: 2,
                forecast_digest: [9; 32],
                candidates,
            },
            &market,
            1.0,
        )
        .unwrap()
        .expect("resting low is a positive signal candidate");
        assert_eq!(selected.side, Side::Yes);
        assert_eq!(selected.entry_limit_micros, 400_000);
        assert_eq!(market.yes_ask_micros, 500_000);
        assert_eq!(selected.expected_net_micros, 70_000);
    }

    #[test]
    fn selected_three_exact_candidate_subtracts_fractional_exit_balance_rounding() {
        let mut exact_market = market();
        exact_market.entry_fee_micros = 0;
        exact_market.future_exit_fee_micros = 0;
        let surface = ForecastSurface {
            engine: Engine::BtcLatencyRescue,
            contract_generation: 1,
            forecast_revision: 1,
            cut_ns: 2,
            forecast_digest: [7; 32],
            candidates: vec![SurfaceCandidate {
                lifecycle: LifecycleClass::CatchUp,
                side: Side::Yes,
                horizon_ns: 10_000_000_000,
                fixed_expiry_ns: None,
                probability: 0.56,
                entry_limit_micros: Some(500_000),
                future_bid_micros: 560_000,
                uncertainty_per_contract_micros: 0,
                model_cost_per_contract_micros: 0,
                source_terminal_index: 0,
                provenance_digest: [8; 32],
            }],
        };

        let (_, selected) = select_candidate(&surface, &exact_market, 18, 1.0).unwrap();
        let selected = selected.expect("six-cent move remains positive after exit rounding");

        assert_eq!(selected.expected_net_micros, 10_000);
    }

    #[test]
    fn selected_three_exact_candidate_accepts_quantity_above_legacy_hundred_contract_ceiling() {
        let mut exact_market = market();
        exact_market.visible_depth_centis = 25_000;
        exact_market.entry_fee_micros = 0;
        exact_market.future_exit_fee_micros = 0;
        let surface = ForecastSurface {
            engine: Engine::BtcLatencyRescue,
            contract_generation: 1,
            forecast_revision: 1,
            cut_ns: 2,
            forecast_digest: [11; 32],
            candidates: vec![SurfaceCandidate {
                lifecycle: LifecycleClass::CatchUp,
                side: Side::Yes,
                horizon_ns: 10_000_000_000,
                fixed_expiry_ns: None,
                probability: 0.60,
                entry_limit_micros: Some(500_000),
                future_bid_micros: 600_000,
                uncertainty_per_contract_micros: 0,
                model_cost_per_contract_micros: 0,
                source_terminal_index: 0,
                provenance_digest: [12; 32],
            }],
        };

        let (_, selected) = select_candidate(&surface, &exact_market, 20_000, 1.0).unwrap();
        let selected = selected.expect("venue/account-bounded quantity remains executable");

        assert_eq!(selected.quantity_centis, 20_000);
        assert!(selected.expected_net_micros > 0);
    }
}
