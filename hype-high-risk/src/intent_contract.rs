use std::collections::BTreeSet;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::domain::{ContractSide, OrderAction};

/// Directional ownership is expressed in contract inventory: YES is positive,
/// NO is negative. Evidence can alter amplitude and urgency, but only an
/// explicit leg transition can alter this sign.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegDirection {
    Yes,
    No,
}

impl LegDirection {
    pub fn opposite(self) -> Self {
        match self {
            Self::Yes => Self::No,
            Self::No => Self::Yes,
        }
    }

    pub fn contract_side(self) -> ContractSide {
        match self {
            Self::Yes => ContractSide::Yes,
            Self::No => ContractSide::No,
        }
    }

    pub fn signed(self, amplitude: Decimal) -> Decimal {
        match self {
            Self::Yes => amplitude,
            Self::No => -amplitude,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegPhase {
    Impulse,
    Mature,
    Exhausting,
    Paused,
    ReversalAttempt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegIdentity {
    pub leg_id: Uuid,
    pub parent_leg_id: Option<Uuid>,
    pub market_generation: String,
    pub direction: LegDirection,
    pub phase: LegPhase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetTransition {
    Establish,
    AdjustMagnitude,
    PairedFlip,
    SameSideReentry,
    StopFlip,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetDirective {
    pub version: u64,
    pub market_generation: String,
    pub active_leg_id: Uuid,
    pub parent_leg_id: Option<Uuid>,
    pub direction: LegDirection,
    pub signed_contracts: Decimal,
    pub urgency: Decimal,
    pub transition: TargetTransition,
    pub supersedes_version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReversalAttempt {
    pub prior_leg: LegIdentity,
    pub attempted_leg: LegIdentity,
    pub attempted_target_version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopFlipMemory {
    pub failed_attempt_leg_id: Uuid,
    pub resumed_direction: LegDirection,
    pub continuation_label: ResumedContinuationLabel,
    pub superseded_target_version: u64,
    pub recovery_target_version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumedContinuationLabel {
    ResumedUp,
    ResumedDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextEvidenceKind {
    FairValue,
    SettlementProbability,
    SourceLead,
    OptionalSourceAbsent,
    SpecialistOutput,
    ModelPromotion,
    SpreadDepthFees,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtremumKind {
    LocalLow,
    LocalHigh,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ExtremumIdentity {
    pub market_generation: String,
    pub scale_ms: u64,
    pub source_sequence: u64,
    pub kind: ExtremumKind,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum IntentContractError {
    #[error("leg state is still uninitialized")]
    UninitializedLeg,
    #[error("leg state was already initialized")]
    AlreadyInitialized,
    #[error("active target amplitude must be positive")]
    NonPositiveAmplitude,
    #[error("urgency must be between zero and one")]
    InvalidUrgency,
    #[error("reversal candidate must oppose the active leg")]
    SameDirectionReversal,
    #[error("resumed continuation requires a recorded reversal attempt")]
    MissingReversalAttempt,
    #[error("resumed continuation must restore the direction that preceded the attempt")]
    WrongResumedDirection,
    #[error("same-side re-entry requires a recorded parent leg")]
    MissingParentLeg,
}

/// Minimal semantic state machine used as the build's anti-drift contract.
/// Later estimators must publish into these semantics rather than redefine them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntentContract {
    market_generation: String,
    active_leg: Option<LegIdentity>,
    parent_legs: Vec<LegIdentity>,
    current_target: Option<TargetDirective>,
    reversal_attempt: Option<ReversalAttempt>,
    stop_flip_memory: Option<StopFlipMemory>,
    observed_extrema: BTreeSet<ExtremumIdentity>,
    target_version: u64,
    next_leg_counter: u128,
}

impl IntentContract {
    pub fn new(market_generation: impl Into<String>) -> Self {
        let market_generation = market_generation.into();
        Self {
            next_leg_counter: stable_generation_seed(&market_generation),
            market_generation,
            active_leg: None,
            parent_legs: Vec::new(),
            current_target: None,
            reversal_attempt: None,
            stop_flip_memory: None,
            observed_extrema: BTreeSet::new(),
            target_version: 0,
        }
    }

    pub fn is_uninitialized(&self) -> bool {
        self.active_leg.is_none()
    }

    pub fn active_leg(&self) -> Option<&LegIdentity> {
        self.active_leg.as_ref()
    }

    pub fn current_target(&self) -> Option<&TargetDirective> {
        self.current_target.as_ref()
    }

    pub fn reversal_attempt(&self) -> Option<&ReversalAttempt> {
        self.reversal_attempt.as_ref()
    }

    pub fn stop_flip_memory(&self) -> Option<&StopFlipMemory> {
        self.stop_flip_memory.as_ref()
    }

    pub fn initialize(
        &mut self,
        direction: LegDirection,
        amplitude: Decimal,
        urgency: Decimal,
    ) -> Result<TargetDirective, IntentContractError> {
        if self.active_leg.is_some() {
            return Err(IntentContractError::AlreadyInitialized);
        }
        validate_target_inputs(amplitude, urgency)?;
        let leg = self.new_leg(direction, LegPhase::Impulse, None);
        self.active_leg = Some(leg);
        self.publish_target(amplitude, urgency, TargetTransition::Establish)
    }

    /// Context evidence has no sign-bearing argument by construction.
    pub fn apply_context(
        &mut self,
        _kind: ContextEvidenceKind,
        amplitude: Decimal,
        urgency: Decimal,
    ) -> Result<TargetDirective, IntentContractError> {
        validate_target_inputs(amplitude, urgency)?;
        if self.active_leg.is_none() {
            return Err(IntentContractError::UninitializedLeg);
        }
        self.publish_target(amplitude, urgency, TargetTransition::AdjustMagnitude)
    }

    pub fn begin_reversal_attempt(
        &mut self,
        candidate: LegDirection,
        amplitude: Decimal,
        urgency: Decimal,
    ) -> Result<TargetDirective, IntentContractError> {
        validate_target_inputs(amplitude, urgency)?;
        let prior = self
            .active_leg
            .clone()
            .ok_or(IntentContractError::UninitializedLeg)?;
        if prior.direction == candidate {
            return Err(IntentContractError::SameDirectionReversal);
        }
        let attempted = self.new_leg(candidate, LegPhase::ReversalAttempt, Some(prior.leg_id));
        self.parent_legs.push(prior.clone());
        self.active_leg = Some(attempted.clone());
        let target = self.publish_target(amplitude, urgency, TargetTransition::PairedFlip)?;
        self.reversal_attempt = Some(ReversalAttempt {
            prior_leg: prior,
            attempted_leg: attempted,
            attempted_target_version: target.version,
        });
        Ok(target)
    }

    pub fn confirm_reversal(&mut self) -> Result<(), IntentContractError> {
        let leg = self
            .active_leg
            .as_mut()
            .ok_or(IntentContractError::UninitializedLeg)?;
        if self.reversal_attempt.is_none() {
            return Err(IntentContractError::MissingReversalAttempt);
        }
        leg.phase = LegPhase::Impulse;
        self.reversal_attempt = None;
        Ok(())
    }

    pub fn resumed_continuation(
        &mut self,
        resumed: LegDirection,
        continuation_label: ResumedContinuationLabel,
        amplitude: Decimal,
        urgency: Decimal,
    ) -> Result<TargetDirective, IntentContractError> {
        validate_target_inputs(amplitude, urgency)?;
        let attempt = self
            .reversal_attempt
            .clone()
            .ok_or(IntentContractError::MissingReversalAttempt)?;
        if attempt.prior_leg.direction != resumed {
            return Err(IntentContractError::WrongResumedDirection);
        }
        let recovery = self.new_leg(resumed, LegPhase::Impulse, Some(attempt.prior_leg.leg_id));
        self.active_leg = Some(recovery);
        self.parent_legs.pop();
        let target = self.publish_target(amplitude, urgency, TargetTransition::StopFlip)?;
        self.stop_flip_memory = Some(StopFlipMemory {
            failed_attempt_leg_id: attempt.attempted_leg.leg_id,
            resumed_direction: resumed,
            continuation_label,
            superseded_target_version: attempt.attempted_target_version,
            recovery_target_version: target.version,
        });
        self.reversal_attempt = None;
        Ok(target)
    }

    pub fn return_to_parent(
        &mut self,
        amplitude: Decimal,
        urgency: Decimal,
    ) -> Result<TargetDirective, IntentContractError> {
        validate_target_inputs(amplitude, urgency)?;
        let parent = self
            .parent_legs
            .pop()
            .ok_or(IntentContractError::MissingParentLeg)?;
        let reentry = self.new_leg(parent.direction, LegPhase::Impulse, Some(parent.leg_id));
        self.active_leg = Some(reentry);
        self.reversal_attempt = None;
        self.publish_target(amplitude, urgency, TargetTransition::SameSideReentry)
    }

    pub fn register_extremum(&mut self, identity: ExtremumIdentity) -> bool {
        self.observed_extrema.insert(identity)
    }

    fn new_leg(
        &mut self,
        direction: LegDirection,
        phase: LegPhase,
        parent_leg_id: Option<Uuid>,
    ) -> LegIdentity {
        let leg_id = Uuid::from_u128(self.next_leg_counter);
        self.next_leg_counter = self.next_leg_counter.wrapping_add(1);
        LegIdentity {
            leg_id,
            parent_leg_id,
            market_generation: self.market_generation.clone(),
            direction,
            phase,
        }
    }

    fn publish_target(
        &mut self,
        amplitude: Decimal,
        urgency: Decimal,
        transition: TargetTransition,
    ) -> Result<TargetDirective, IntentContractError> {
        let leg = self
            .active_leg
            .as_ref()
            .ok_or(IntentContractError::UninitializedLeg)?;
        let supersedes_version = self.current_target.as_ref().map(|target| target.version);
        self.target_version += 1;
        let target = TargetDirective {
            version: self.target_version,
            market_generation: self.market_generation.clone(),
            active_leg_id: leg.leg_id,
            parent_leg_id: leg.parent_leg_id,
            direction: leg.direction,
            signed_contracts: leg.direction.signed(amplitude),
            urgency,
            transition,
            supersedes_version,
        };
        self.current_target = Some(target.clone());
        Ok(target)
    }
}

fn validate_target_inputs(amplitude: Decimal, urgency: Decimal) -> Result<(), IntentContractError> {
    if amplitude <= Decimal::ZERO {
        return Err(IntentContractError::NonPositiveAmplitude);
    }
    if urgency < Decimal::ZERO || urgency > Decimal::ONE {
        return Err(IntentContractError::InvalidUrgency);
    }
    Ok(())
}

fn stable_generation_seed(value: &str) -> u128 {
    let mut hash = 0xcbf29ce484222325u128;
    for byte in value.bytes() {
        hash ^= u128::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash << 64) | 1
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CycleOrder {
    pub client_order_id: String,
    pub target_version: u64,
    pub side: ContractSide,
    pub action: OrderAction,
    pub price_dollars: Decimal,
    pub quantity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CycleFill {
    pub fill_id: String,
    pub client_order_id: String,
    pub side: ContractSide,
    pub action: OrderAction,
    pub price_dollars: Decimal,
    pub quantity: Decimal,
    pub fee_dollars: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CycleLedgerEntry {
    pub completed_side: ContractSide,
    pub entry_price_dollars: Decimal,
    pub exit_price_dollars: Decimal,
    pub quantity: Decimal,
    pub gross_pnl_dollars: Decimal,
    pub fee_cost_dollars: Decimal,
    pub net_realized_pnl_dollars: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub enum ReferenceCycleStep {
    SourceExtremum {
        side: ContractSide,
        kind: ExtremumKind,
        executable_price_dollars: Decimal,
    },
    LegActivated(LegIdentity),
    Target(TargetDirective),
    Order(CycleOrder),
    Fill(CycleFill),
    HeldThroughContinuation {
        side: ContractSide,
    },
    Ledger(CycleLedgerEntry),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReferenceCycleTrace {
    pub market_generation: String,
    pub starting_side: ContractSide,
    pub completed_leg_id: Uuid,
    pub flip_leg_id: Uuid,
    pub steps: Vec<ReferenceCycleStep>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MultiFlipTrace {
    pub market_generation: String,
    pub targets: Vec<TargetDirective>,
}

/// Produces two complete NO→YES→NO round trips and two complete YES→NO→YES
/// round trips within one market generation. Repeated entries on each side have
/// distinct leg IDs and monotonically superseding target versions.
pub fn build_multi_flip_trace() -> MultiFlipTrace {
    let market_generation = "fixture-kxhype15m-multiflip-generation-1";
    let mut contract = IntentContract::new(market_generation);
    let mut targets = vec![contract
        .initialize(LegDirection::No, Decimal::ONE, Decimal::new(6, 1))
        .expect("valid initial multi-flip target")];
    for direction in [
        LegDirection::Yes,
        LegDirection::No,
        LegDirection::Yes,
        LegDirection::No,
        LegDirection::Yes,
    ] {
        targets.push(
            contract
                .begin_reversal_attempt(direction, Decimal::ONE, Decimal::new(8, 1))
                .expect("alternating direction is a valid reversal"),
        );
        contract
            .confirm_reversal()
            .expect("multi-flip target has a reversal attempt");
    }
    MultiFlipTrace {
        market_generation: market_generation.to_owned(),
        targets,
    }
}

/// Builds a deterministic, explicitly symbolic Phase 0 fixture. Values are
/// test inputs, never production sizing, fee, or price doctrine.
pub fn build_reference_cycle(starting_side: ContractSide) -> ReferenceCycleTrace {
    let direction = match starting_side {
        ContractSide::Yes => LegDirection::Yes,
        ContractSide::No => LegDirection::No,
    };
    let mut contract = IntentContract::new("fixture-kxhype15m-generation-1");
    let quantity = Decimal::ONE;
    let entry = Decimal::new(32, 2);
    let exit = Decimal::new(60, 2);
    let fee = Decimal::new(1, 2);
    let initial_target = contract
        .initialize(direction, quantity, Decimal::new(60, 2))
        .expect("valid deterministic fixture target");
    let completed_leg = contract.active_leg().expect("initialized leg").clone();
    let flip_target = contract
        .begin_reversal_attempt(direction.opposite(), quantity, Decimal::new(90, 2))
        .expect("valid deterministic paired flip");
    contract
        .confirm_reversal()
        .expect("fixture reversal has an attempt");
    let flip_leg = contract.active_leg().expect("flipped leg").clone();

    let prefix = match starting_side {
        ContractSide::Yes => "yes",
        ContractSide::No => "no",
    };
    let entry_order = CycleOrder {
        client_order_id: format!("fixture-{prefix}-entry"),
        target_version: initial_target.version,
        side: starting_side,
        action: OrderAction::Buy,
        price_dollars: entry,
        quantity,
    };
    let exit_order = CycleOrder {
        client_order_id: format!("fixture-{prefix}-exit"),
        target_version: flip_target.version,
        side: starting_side,
        action: OrderAction::Sell,
        price_dollars: exit,
        quantity,
    };
    let opposite_order = CycleOrder {
        client_order_id: format!("fixture-{prefix}-flip-open"),
        target_version: flip_target.version,
        side: starting_side.opposite(),
        action: OrderAction::Buy,
        price_dollars: Decimal::ONE - exit,
        quantity,
    };
    let gross = (exit - entry) * quantity;
    let fees = fee + fee;
    let ledger = CycleLedgerEntry {
        completed_side: starting_side,
        entry_price_dollars: entry,
        exit_price_dollars: exit,
        quantity,
        gross_pnl_dollars: gross,
        fee_cost_dollars: fees,
        net_realized_pnl_dollars: gross - fees,
    };

    ReferenceCycleTrace {
        market_generation: "fixture-kxhype15m-generation-1".to_owned(),
        starting_side,
        completed_leg_id: completed_leg.leg_id,
        flip_leg_id: flip_leg.leg_id,
        steps: vec![
            ReferenceCycleStep::SourceExtremum {
                side: starting_side,
                kind: ExtremumKind::LocalLow,
                executable_price_dollars: entry,
            },
            ReferenceCycleStep::LegActivated(completed_leg),
            ReferenceCycleStep::Target(initial_target.clone()),
            ReferenceCycleStep::Order(entry_order.clone()),
            ReferenceCycleStep::Fill(CycleFill {
                fill_id: format!("fill-{}", entry_order.client_order_id),
                client_order_id: entry_order.client_order_id,
                side: entry_order.side,
                action: entry_order.action,
                price_dollars: entry_order.price_dollars,
                quantity,
                fee_dollars: fee,
            }),
            ReferenceCycleStep::HeldThroughContinuation {
                side: starting_side,
            },
            ReferenceCycleStep::SourceExtremum {
                side: starting_side,
                kind: ExtremumKind::LocalHigh,
                executable_price_dollars: exit,
            },
            ReferenceCycleStep::Target(flip_target),
            ReferenceCycleStep::Order(exit_order.clone()),
            ReferenceCycleStep::Fill(CycleFill {
                fill_id: format!("fill-{}", exit_order.client_order_id),
                client_order_id: exit_order.client_order_id,
                side: exit_order.side,
                action: exit_order.action,
                price_dollars: exit_order.price_dollars,
                quantity,
                fee_dollars: fee,
            }),
            ReferenceCycleStep::Ledger(ledger),
            ReferenceCycleStep::Order(opposite_order.clone()),
            ReferenceCycleStep::Fill(CycleFill {
                fill_id: format!("fill-{}", opposite_order.client_order_id),
                client_order_id: opposite_order.client_order_id,
                side: opposite_order.side,
                action: opposite_order.action,
                price_dollars: opposite_order.price_dollars,
                quantity,
                fee_dollars: fee,
            }),
            ReferenceCycleStep::LegActivated(flip_leg),
        ],
    }
}
