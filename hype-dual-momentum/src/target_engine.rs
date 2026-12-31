//! Phase 7 multiscale arbitration and continuous signed-target primitives.
//!
//! The engine consumes confirmed Phase 6 scale-leg state.  It does not infer
//! legs, size orders, or own inventory.  One selected leg owns target sign;
//! every other scale remains visible as attribution and context.

use std::collections::BTreeSet;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    intent_contract::{LegDirection, TargetTransition},
    risk::CapabilityDecision,
    turn_engine::{ContinuationClass, LegPhase, ScaleLegState, TurnDirection},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScaleCandidate {
    pub state: ScaleLegState,
    /// Lower values are finer scales.  This rank is an artifact/configuration
    /// input, not an inferred production constant.
    pub fineness_rank: u32,
    pub execution_tiers: BTreeSet<String>,
    pub confirmation: Decimal,
    pub maturity: Decimal,
    pub quality: Decimal,
    pub observed_monotonic_ns: u64,
    pub continuation: ContinuationClass,
}

impl ScaleCandidate {
    fn direction(&self) -> Result<LegDirection, TargetEngineError> {
        match self.state.direction {
            TurnDirection::Up => Ok(LegDirection::Yes),
            TurnDirection::Down => Ok(LegDirection::No),
            TurnDirection::Uninitialized => Err(TargetEngineError::InvalidCandidate(
                "an uninitialized scale cannot own target sign".into(),
            )),
        }
    }

    fn matches_tier(&self, tier: &str) -> bool {
        self.execution_tiers.contains(tier)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmplitudeWeights {
    pub turn_maturity: Decimal,
    pub parent_context: Decimal,
    pub source_quality: Decimal,
    pub executable_depth: Decimal,
    pub fee_quality: Decimal,
    pub fill_quality: Decimal,
    pub time_quality: Decimal,
    pub account_headroom: Decimal,
    pub final_minute_alignment: Decimal,
}

impl AmplitudeWeights {
    fn values(&self) -> [Decimal; 9] {
        [
            self.turn_maturity,
            self.parent_context,
            self.source_quality,
            self.executable_depth,
            self.fee_quality,
            self.fill_quality,
            self.time_quality,
            self.account_headroom,
            self.final_minute_alignment,
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArbitrationConfig {
    pub version: String,
    pub active_execution_tier: String,
    pub enter_confirmation: Decimal,
    pub retain_confirmation: Decimal,
    pub parent_prior_weight: Decimal,
    pub required_switch_observations: u32,
    pub parent_conflict_extra_observations: u32,
    pub parent_support_observation_credit: u32,
    pub maximum_control_snapshot_age_ns: u64,
    pub ordinary_amplitude_rate_per_second: Decimal,
    pub turn_amplitude_rate_per_second: Decimal,
    pub resumed_amplitude_rate_per_second: Decimal,
    pub base_urgency: Decimal,
    pub turn_urgency_weight: Decimal,
    pub resumed_urgency_weight: Decimal,
    pub final_minute_sensitivity_weight: Decimal,
    pub runway_urgency_weight: Decimal,
    pub fill_risk_urgency_weight: Decimal,
    pub parent_recovery_urgency_weight: Decimal,
    pub amplitude_weights: AmplitudeWeights,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalMinuteContext {
    pub probability_yes: Decimal,
    pub sensitivity: Decimal,
    /// One means ample recovery runway; zero means no remaining runway.
    pub runway: Decimal,
    pub uncertainty: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetFactors {
    /// Supplied by the external run/account configuration.  Neither field has
    /// a default in this module.
    pub external_capacity: Decimal,
    pub external_active_floor: Decimal,
    pub executable_depth_quality: Decimal,
    pub fee_quality: Decimal,
    pub fill_quality: Decimal,
    pub time_quality: Decimal,
    pub account_headroom: Decimal,
    pub optional_source_quality: Decimal,
    pub final_minute: Option<FinalMinuteContext>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetInput {
    pub market_generation: String,
    pub now_monotonic_ns: u64,
    pub candidates: Vec<ScaleCandidate>,
    pub factors: TargetFactors,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveScaleOwner {
    pub scale_id: String,
    pub leg_id: String,
    pub parent_leg_id: Option<String>,
    pub direction: LegDirection,
    pub phase: LegPhase,
    pub fineness_rank: u32,
}

impl ActiveScaleOwner {
    fn from_candidate(candidate: &ScaleCandidate) -> Result<Self, TargetEngineError> {
        Ok(Self {
            scale_id: candidate.state.scale_id.clone(),
            leg_id: candidate.state.leg_id.clone(),
            parent_leg_id: candidate.state.parent_leg_id.clone(),
            direction: candidate.direction()?,
            phase: candidate.state.phase,
            fineness_rank: candidate.fineness_rank,
        })
    }

    fn matches(&self, candidate: &ScaleCandidate) -> bool {
        self.scale_id == candidate.state.scale_id && self.leg_id == candidate.state.leg_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentContext {
    pub parent_leg_id: Option<String>,
    pub parent_direction: Option<LegDirection>,
    /// Zero is opposing, one is supporting, and one-half is unavailable.
    pub alignment: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmplitudeBreakdown {
    pub turn_maturity: Decimal,
    pub parent_context: Decimal,
    pub source_quality: Decimal,
    pub executable_depth: Decimal,
    pub fee_quality: Decimal,
    pub fill_quality: Decimal,
    pub time_quality: Decimal,
    pub account_headroom: Decimal,
    pub final_minute_alignment: Decimal,
    pub weighted_score: Decimal,
    pub unbounded_amplitude: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VirtualScaleTarget {
    pub owner: ActiveScaleOwner,
    pub signed_contracts: Decimal,
    pub parent_context: ParentContext,
    pub amplitude: AmplitudeBreakdown,
    pub selected_for_physical_target: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedTarget {
    pub version: u64,
    pub supersedes_version: Option<u64>,
    pub market_generation: String,
    pub active_owner: ActiveScaleOwner,
    /// The exact sign-authoritative target before the magnitude rate bound.
    pub desired_signed_contracts: Decimal,
    /// Same sign as `active_owner`; rate bounds apply only to magnitude.
    pub signed_contracts: Decimal,
    pub urgency: Decimal,
    pub transition: TargetTransition,
    pub generated_monotonic_ns: u64,
    pub control_snapshot_deadline_ns: u64,
    pub parent_context: ParentContext,
    pub amplitude: AmplitudeBreakdown,
    pub virtual_targets: Vec<VirtualScaleTarget>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TargetDecision {
    Uninitialized {
        generated_monotonic_ns: u64,
        reason: String,
    },
    Active(PublishedTarget),
    Frozen {
        generated_monotonic_ns: u64,
        reason: String,
        physical_signed_contracts: Decimal,
        counterfactual_target: Option<PublishedTarget>,
    },
    Killed {
        generated_monotonic_ns: u64,
        reason: String,
        physical_signed_contracts: Decimal,
        counterfactual_target: Option<PublishedTarget>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingOwner {
    scale_id: String,
    leg_id: String,
    observations: u32,
    last_observed_monotonic_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OwnershipAttempt {
    attempted_target_version: u64,
    former_owner: ActiveScaleOwner,
}

#[derive(Debug, Clone)]
pub struct MultiscaleTargetEngine {
    config: ArbitrationConfig,
    market_generation: Option<String>,
    active_owner: Option<ActiveScaleOwner>,
    last_owner_candidate: Option<ScaleCandidate>,
    pending_owner: Option<PendingOwner>,
    current_target: Option<PublishedTarget>,
    reversal_attempt: Option<OwnershipAttempt>,
    next_version: u64,
}

impl MultiscaleTargetEngine {
    pub fn new(config: ArbitrationConfig) -> Result<Self, TargetEngineError> {
        validate_config(&config)?;
        Ok(Self {
            config,
            market_generation: None,
            active_owner: None,
            last_owner_candidate: None,
            pending_owner: None,
            current_target: None,
            reversal_attempt: None,
            next_version: 0,
        })
    }

    pub fn active_owner(&self) -> Option<&ActiveScaleOwner> {
        self.active_owner.as_ref()
    }

    pub fn current_target(&self) -> Option<&PublishedTarget> {
        self.current_target.as_ref()
    }

    pub fn decide(
        &mut self,
        input: TargetInput,
        capability: CapabilityDecision,
    ) -> Result<TargetDecision, TargetEngineError> {
        validate_input(&input)?;
        if self.market_generation.as_deref() != Some(input.market_generation.as_str()) {
            self.reset_for_generation(&input.market_generation);
        }
        match capability {
            CapabilityDecision::Frozen(reason) => {
                return Ok(TargetDecision::Frozen {
                    generated_monotonic_ns: input.now_monotonic_ns,
                    reason,
                    physical_signed_contracts: Decimal::ZERO,
                    counterfactual_target: self.current_target.clone(),
                });
            }
            CapabilityDecision::Killed(reason) => {
                return Ok(TargetDecision::Killed {
                    generated_monotonic_ns: input.now_monotonic_ns,
                    reason,
                    physical_signed_contracts: Decimal::ZERO,
                    counterfactual_target: self.current_target.clone(),
                });
            }
            CapabilityDecision::Ready => {}
        }
        if self
            .current_target
            .as_ref()
            .is_some_and(|target| input.now_monotonic_ns < target.generated_monotonic_ns)
        {
            return Err(TargetEngineError::InvalidInput(
                "control time cannot move backward inside one market generation".into(),
            ));
        }
        if let Some(active) = self.active_owner.as_ref() {
            for candidate in &input.candidates {
                if active.matches(candidate) && candidate.direction()? != active.direction {
                    return Err(TargetEngineError::InvalidCandidate(format!(
                        "active leg identity {} cannot mutate direction",
                        candidate.state.leg_id
                    )));
                }
            }
        }

        let fresh = input
            .candidates
            .iter()
            .filter(|candidate| {
                input
                    .now_monotonic_ns
                    .saturating_sub(candidate.observed_monotonic_ns)
                    <= self.config.maximum_control_snapshot_age_ns
            })
            .collect::<Vec<_>>();
        let usable = fresh
            .iter()
            .copied()
            .filter(|candidate| candidate.matches_tier(&self.config.active_execution_tier))
            .collect::<Vec<_>>();

        let resumed = self.resumed_owner(&usable)?;
        let selected = if let Some(candidate) = resumed {
            self.pending_owner = None;
            Some((candidate, true))
        } else {
            self.select_with_hysteresis(&usable, &fresh)?
                .map(|candidate| (candidate, false))
        };

        let selected_owned = match selected {
            Some((candidate, resumed_override)) => (candidate.clone(), resumed_override, false),
            None if self.active_owner.is_none() => {
                return Ok(TargetDecision::Uninitialized {
                    generated_monotonic_ns: input.now_monotonic_ns,
                    reason: "no confirmed leg matching the active execution tier".into(),
                });
            }
            None => {
                let mut retained = self
                    .last_owner_candidate
                    .clone()
                    .expect("an initialized owner retains its last candidate");
                retained.quality = Decimal::ZERO;
                retained.maturity = retained.maturity.min(self.config.retain_confirmation);
                (retained, false, true)
            }
        };

        let (selected, resumed_override, degraded_retention) = selected_owned;
        let next_owner = ActiveScaleOwner::from_candidate(&selected)?;
        let prior_owner = self.active_owner.clone();
        let transition = transition_for(prior_owner.as_ref(), &next_owner, resumed_override);
        let parent_context = parent_context(&selected, &fresh)?;
        let amplitude = amplitude_for(&self.config, &selected, &parent_context, &input.factors)?;
        let desired_signed = next_owner.direction.signed(amplitude.unbounded_amplitude);
        let bounded_amplitude = self.rate_bounded_amplitude(
            amplitude.unbounded_amplitude,
            transition,
            input.now_monotonic_ns,
            input.factors.external_active_floor,
        );
        let signed_contracts = next_owner.direction.signed(bounded_amplitude);
        let urgency = urgency_for(&self.config, transition, &parent_context, &input.factors);
        self.next_version = self.next_version.saturating_add(1);
        let supersedes_version = self.current_target.as_ref().map(|target| target.version);
        let mut virtual_targets =
            virtual_targets(&self.config, &fresh, &input.factors, &next_owner)?;
        if degraded_retention
            && !virtual_targets
                .iter()
                .any(|target| target.selected_for_physical_target)
        {
            virtual_targets.push(VirtualScaleTarget {
                owner: next_owner.clone(),
                signed_contracts: desired_signed,
                parent_context: parent_context.clone(),
                amplitude: amplitude.clone(),
                selected_for_physical_target: true,
            });
        }
        let reason = physical_reason(
            &next_owner,
            transition,
            &parent_context,
            degraded_retention,
            &virtual_targets,
        );
        let published = PublishedTarget {
            version: self.next_version,
            supersedes_version,
            market_generation: input.market_generation,
            active_owner: next_owner.clone(),
            desired_signed_contracts: desired_signed,
            signed_contracts,
            urgency,
            transition,
            generated_monotonic_ns: input.now_monotonic_ns,
            control_snapshot_deadline_ns: input
                .now_monotonic_ns
                .saturating_add(self.config.maximum_control_snapshot_age_ns),
            parent_context,
            amplitude,
            virtual_targets,
            reason,
        };

        if transition == TargetTransition::PairedFlip {
            if let Some(former_owner) = prior_owner {
                self.reversal_attempt = Some(OwnershipAttempt {
                    attempted_target_version: published.version,
                    former_owner,
                });
            }
        } else if resumed_override || transition == TargetTransition::SameSideReentry {
            self.reversal_attempt = None;
        }
        self.active_owner = Some(next_owner);
        self.last_owner_candidate = Some(selected);
        self.current_target = Some(published.clone());
        Ok(TargetDecision::Active(published))
    }

    fn reset_for_generation(&mut self, market_generation: &str) {
        self.market_generation = Some(market_generation.to_owned());
        self.active_owner = None;
        self.last_owner_candidate = None;
        self.pending_owner = None;
        self.current_target = None;
        self.reversal_attempt = None;
        self.next_version = 0;
    }

    fn resumed_owner<'a>(
        &self,
        usable: &[&'a ScaleCandidate],
    ) -> Result<Option<&'a ScaleCandidate>, TargetEngineError> {
        let Some(attempt) = self.reversal_attempt.as_ref() else {
            return Ok(None);
        };
        for candidate in usable {
            let (direction, version) = match candidate.continuation {
                ContinuationClass::Ordinary => continue,
                ContinuationClass::ResumedUp { target_version } => {
                    (LegDirection::Yes, target_version)
                }
                ContinuationClass::ResumedDown { target_version } => {
                    (LegDirection::No, target_version)
                }
            };
            if version == attempt.attempted_target_version
                && direction == attempt.former_owner.direction
                && candidate.state.scale_id == attempt.former_owner.scale_id
                && candidate.state.leg_id == attempt.former_owner.leg_id
            {
                return Ok(Some(*candidate));
            }
        }
        Ok(None)
    }

    fn select_with_hysteresis<'a>(
        &mut self,
        usable: &[&'a ScaleCandidate],
        context_candidates: &[&ScaleCandidate],
    ) -> Result<Option<&'a ScaleCandidate>, TargetEngineError> {
        let mut entering = usable
            .iter()
            .copied()
            .filter(|candidate| {
                adjusted_confirmation(candidate, context_candidates, &self.config)
                    .is_ok_and(|value| value >= self.config.enter_confirmation)
            })
            .collect::<Vec<_>>();
        entering.sort_by_key(|candidate| {
            (
                candidate.fineness_rank,
                candidate.state.scale_id.as_str(),
                candidate.state.leg_id.as_str(),
            )
        });
        let desired = entering.first().copied();
        let Some(active) = self.active_owner.as_ref() else {
            self.pending_owner = None;
            return Ok(desired);
        };
        let retained = usable.iter().copied().find(|candidate| {
            active.matches(candidate)
                && adjusted_confirmation(candidate, context_candidates, &self.config)
                    .is_ok_and(|value| value >= self.config.retain_confirmation)
        });
        if desired.is_some_and(|candidate| active.matches(candidate)) {
            self.pending_owner = None;
            return Ok(desired);
        }
        let Some(desired) = desired else {
            self.pending_owner = None;
            return Ok(retained);
        };
        if let Some(retained) = retained {
            if desired.fineness_rank > active.fineness_rank {
                self.pending_owner = None;
                return Ok(Some(retained));
            }
        }
        let observations = match self.pending_owner.as_mut() {
            Some(pending)
                if pending.scale_id == desired.state.scale_id
                    && pending.leg_id == desired.state.leg_id =>
            {
                if desired.observed_monotonic_ns > pending.last_observed_monotonic_ns {
                    pending.observations = pending.observations.saturating_add(1);
                    pending.last_observed_monotonic_ns = desired.observed_monotonic_ns;
                }
                pending.observations
            }
            _ => {
                self.pending_owner = Some(PendingOwner {
                    scale_id: desired.state.scale_id.clone(),
                    leg_id: desired.state.leg_id.clone(),
                    observations: 1,
                    last_observed_monotonic_ns: desired.observed_monotonic_ns,
                });
                1
            }
        };
        let context = parent_context(desired, context_candidates)?;
        let required = required_observations(&self.config, context.alignment);
        if observations >= required {
            self.pending_owner = None;
            Ok(Some(desired))
        } else {
            Ok(retained)
        }
    }

    fn rate_bounded_amplitude(
        &self,
        desired: Decimal,
        transition: TargetTransition,
        now_ns: u64,
        floor: Decimal,
    ) -> Decimal {
        let Some(previous) = self.current_target.as_ref() else {
            return desired;
        };
        let elapsed_ns = now_ns.saturating_sub(previous.generated_monotonic_ns);
        let elapsed_seconds = Decimal::from(elapsed_ns) / Decimal::from(1_000_000_000u64);
        let rate = match transition {
            TargetTransition::StopFlip => self.config.resumed_amplitude_rate_per_second,
            TargetTransition::PairedFlip | TargetTransition::SameSideReentry => {
                self.config.turn_amplitude_rate_per_second
            }
            TargetTransition::Establish | TargetTransition::AdjustMagnitude => {
                self.config.ordinary_amplitude_rate_per_second
            }
        };
        let maximum_change = rate * elapsed_seconds;
        if matches!(
            transition,
            TargetTransition::PairedFlip
                | TargetTransition::SameSideReentry
                | TargetTransition::StopFlip
        ) {
            return desired.min(floor + maximum_change).max(floor);
        }
        let prior = previous.signed_contracts.abs();
        desired
            .min(prior + maximum_change)
            .max((prior - maximum_change).max(floor))
    }
}

fn transition_for(
    previous: Option<&ActiveScaleOwner>,
    next: &ActiveScaleOwner,
    resumed_override: bool,
) -> TargetTransition {
    let Some(previous) = previous else {
        return TargetTransition::Establish;
    };
    if resumed_override {
        return TargetTransition::StopFlip;
    }
    if previous.scale_id == next.scale_id && previous.leg_id == next.leg_id {
        TargetTransition::AdjustMagnitude
    } else if previous.parent_leg_id.as_deref() == Some(next.leg_id.as_str()) {
        TargetTransition::SameSideReentry
    } else if previous.direction != next.direction {
        TargetTransition::PairedFlip
    } else {
        TargetTransition::SameSideReentry
    }
}

fn parent_context(
    candidate: &ScaleCandidate,
    candidates: &[&ScaleCandidate],
) -> Result<ParentContext, TargetEngineError> {
    let Some(parent_id) = candidate.state.parent_leg_id.as_ref() else {
        return Ok(ParentContext {
            parent_leg_id: None,
            parent_direction: None,
            alignment: Decimal::new(5, 1),
        });
    };
    let parent = candidates
        .iter()
        .copied()
        .find(|possible| possible.state.leg_id == *parent_id);
    let Some(parent) = parent else {
        return Ok(ParentContext {
            parent_leg_id: Some(parent_id.clone()),
            parent_direction: None,
            alignment: Decimal::new(5, 1),
        });
    };
    let parent_direction = parent.direction()?;
    let alignment = if parent_direction == candidate.direction()? {
        Decimal::ONE
    } else {
        Decimal::ZERO
    };
    Ok(ParentContext {
        parent_leg_id: Some(parent_id.clone()),
        parent_direction: Some(parent_direction),
        alignment,
    })
}

fn adjusted_confirmation(
    candidate: &ScaleCandidate,
    candidates: &[&ScaleCandidate],
    config: &ArbitrationConfig,
) -> Result<Decimal, TargetEngineError> {
    let context = parent_context(candidate, candidates)?;
    // Parent support may accelerate confirmation, while parent conflict is
    // expressed through the observation requirement below.  A parent cannot
    // numerically veto an independently confirmed child.
    let centered_parent =
        ((context.alignment - Decimal::new(5, 1)) * Decimal::from(2u32)).max(Decimal::ZERO);
    Ok(clamp01(
        candidate.confirmation + config.parent_prior_weight * centered_parent,
    ))
}

fn required_observations(config: &ArbitrationConfig, parent_alignment: Decimal) -> u32 {
    let mut required = config.required_switch_observations;
    if parent_alignment < Decimal::new(5, 1) {
        required = required.saturating_add(config.parent_conflict_extra_observations);
    } else if parent_alignment > Decimal::new(5, 1) {
        required = required.saturating_sub(config.parent_support_observation_credit);
    }
    required.max(1)
}

fn amplitude_for(
    config: &ArbitrationConfig,
    candidate: &ScaleCandidate,
    parent: &ParentContext,
    factors: &TargetFactors,
) -> Result<AmplitudeBreakdown, TargetEngineError> {
    let direction = candidate.direction()?;
    let final_alignment = factors
        .final_minute
        .as_ref()
        .map_or(Decimal::ONE, |final_minute| {
            let raw = match direction {
                LegDirection::Yes => final_minute.probability_yes,
                LegDirection::No => Decimal::ONE - final_minute.probability_yes,
            };
            clamp01(raw * (Decimal::ONE - final_minute.uncertainty))
        });
    let final_runway = factors
        .final_minute
        .as_ref()
        .map_or(Decimal::ONE, |context| context.runway);
    let time_quality = factors.time_quality.min(final_runway);
    let source_quality =
        (candidate.quality + factors.optional_source_quality) / Decimal::from(2u32);
    let values = [
        candidate.maturity,
        parent.alignment,
        source_quality,
        factors.executable_depth_quality,
        factors.fee_quality,
        factors.fill_quality,
        time_quality,
        factors.account_headroom,
        final_alignment,
    ];
    let weights = config.amplitude_weights.values();
    let total_weight: Decimal = weights.iter().copied().sum();
    let weighted_sum: Decimal = values
        .iter()
        .zip(weights)
        .map(|(value, weight)| *value * weight)
        .sum();
    let weighted_score = clamp01(weighted_sum / total_weight);
    let unbounded_amplitude = factors.external_active_floor
        + (factors.external_capacity - factors.external_active_floor) * weighted_score;
    Ok(AmplitudeBreakdown {
        turn_maturity: candidate.maturity,
        parent_context: parent.alignment,
        source_quality,
        executable_depth: factors.executable_depth_quality,
        fee_quality: factors.fee_quality,
        fill_quality: factors.fill_quality,
        time_quality,
        account_headroom: factors.account_headroom,
        final_minute_alignment: final_alignment,
        weighted_score,
        unbounded_amplitude,
    })
}

fn virtual_targets(
    config: &ArbitrationConfig,
    candidates: &[&ScaleCandidate],
    factors: &TargetFactors,
    selected: &ActiveScaleOwner,
) -> Result<Vec<VirtualScaleTarget>, TargetEngineError> {
    let mut result = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let owner = ActiveScaleOwner::from_candidate(candidate)?;
        let parent = parent_context(candidate, candidates)?;
        let amplitude = amplitude_for(config, candidate, &parent, factors)?;
        result.push(VirtualScaleTarget {
            signed_contracts: owner.direction.signed(amplitude.unbounded_amplitude),
            selected_for_physical_target: owner == *selected,
            owner,
            parent_context: parent,
            amplitude,
        });
    }
    result.sort_by_key(|target| {
        (
            target.owner.fineness_rank,
            target.owner.scale_id.clone(),
            target.owner.leg_id.clone(),
        )
    });
    Ok(result)
}

fn urgency_for(
    config: &ArbitrationConfig,
    transition: TargetTransition,
    parent: &ParentContext,
    factors: &TargetFactors,
) -> Decimal {
    let is_turn = matches!(
        transition,
        TargetTransition::PairedFlip | TargetTransition::SameSideReentry
    );
    let is_resumed = transition == TargetTransition::StopFlip;
    let final_sensitivity = factors
        .final_minute
        .as_ref()
        .map_or(Decimal::ZERO, |context| context.sensitivity);
    let runway_pressure = factors
        .final_minute
        .as_ref()
        .map_or(Decimal::ONE - factors.time_quality, |context| {
            Decimal::ONE - context.runway
        });
    clamp01(
        config.base_urgency
            + if is_turn {
                config.turn_urgency_weight
            } else {
                Decimal::ZERO
            }
            + if is_resumed {
                config.resumed_urgency_weight
                    + config.parent_recovery_urgency_weight * parent.alignment
            } else {
                Decimal::ZERO
            }
            + config.final_minute_sensitivity_weight * final_sensitivity
            + config.runway_urgency_weight * runway_pressure
            + config.fill_risk_urgency_weight * (Decimal::ONE - factors.fill_quality),
    )
}

fn physical_reason(
    owner: &ActiveScaleOwner,
    transition: TargetTransition,
    parent: &ParentContext,
    degraded: bool,
    virtual_targets: &[VirtualScaleTarget],
) -> String {
    let conflicts = virtual_targets
        .iter()
        .filter(|target| {
            !target.selected_for_physical_target && target.owner.direction != owner.direction
        })
        .count();
    format!(
        "active_scale={} leg={} direction={:?} transition={:?}; parent={:?} alignment={}; opposing_virtual_scales={}; degraded_retention={}; physical sign comes only from active leg",
        owner.scale_id,
        owner.leg_id,
        owner.direction,
        transition,
        parent.parent_leg_id,
        parent.alignment,
        conflicts,
        degraded
    )
}

fn validate_config(config: &ArbitrationConfig) -> Result<(), TargetEngineError> {
    if config.version.trim().is_empty() || config.active_execution_tier.trim().is_empty() {
        return Err(TargetEngineError::InvalidConfig(
            "version and active execution tier are required".into(),
        ));
    }
    for (name, value) in [
        ("enter_confirmation", config.enter_confirmation),
        ("retain_confirmation", config.retain_confirmation),
        ("parent_prior_weight", config.parent_prior_weight),
        ("base_urgency", config.base_urgency),
        ("turn_urgency_weight", config.turn_urgency_weight),
        ("resumed_urgency_weight", config.resumed_urgency_weight),
        (
            "final_minute_sensitivity_weight",
            config.final_minute_sensitivity_weight,
        ),
        ("runway_urgency_weight", config.runway_urgency_weight),
        ("fill_risk_urgency_weight", config.fill_risk_urgency_weight),
        (
            "parent_recovery_urgency_weight",
            config.parent_recovery_urgency_weight,
        ),
    ] {
        require_unit(name, value).map_err(TargetEngineError::InvalidConfig)?;
    }
    if config.retain_confirmation > config.enter_confirmation {
        return Err(TargetEngineError::InvalidConfig(
            "retain confirmation must not exceed enter confirmation".into(),
        ));
    }
    if config.required_switch_observations == 0 || config.maximum_control_snapshot_age_ns == 0 {
        return Err(TargetEngineError::InvalidConfig(
            "switch observations and snapshot-age budget must be positive".into(),
        ));
    }
    for (name, value) in [
        (
            "ordinary_amplitude_rate_per_second",
            config.ordinary_amplitude_rate_per_second,
        ),
        (
            "turn_amplitude_rate_per_second",
            config.turn_amplitude_rate_per_second,
        ),
        (
            "resumed_amplitude_rate_per_second",
            config.resumed_amplitude_rate_per_second,
        ),
    ] {
        if value < Decimal::ZERO {
            return Err(TargetEngineError::InvalidConfig(format!(
                "{name} must be nonnegative"
            )));
        }
    }
    let weights = config.amplitude_weights.values();
    if weights.iter().any(|weight| *weight < Decimal::ZERO)
        || weights.iter().copied().sum::<Decimal>() <= Decimal::ZERO
    {
        return Err(TargetEngineError::InvalidConfig(
            "amplitude weights must be nonnegative with a positive sum".into(),
        ));
    }
    Ok(())
}

fn validate_input(input: &TargetInput) -> Result<(), TargetEngineError> {
    if input.market_generation.trim().is_empty() {
        return Err(TargetEngineError::InvalidInput(
            "market generation is required".into(),
        ));
    }
    let factors = &input.factors;
    if factors.external_capacity <= Decimal::ZERO
        || factors.external_active_floor <= Decimal::ZERO
        || factors.external_active_floor > factors.external_capacity
    {
        return Err(TargetEngineError::InvalidInput(
            "external capacity must be positive and no smaller than the positive active floor"
                .into(),
        ));
    }
    for (name, value) in [
        ("executable_depth_quality", factors.executable_depth_quality),
        ("fee_quality", factors.fee_quality),
        ("fill_quality", factors.fill_quality),
        ("time_quality", factors.time_quality),
        ("account_headroom", factors.account_headroom),
        ("optional_source_quality", factors.optional_source_quality),
    ] {
        require_unit(name, value).map_err(TargetEngineError::InvalidInput)?;
    }
    if let Some(final_minute) = factors.final_minute.as_ref() {
        for (name, value) in [
            ("probability_yes", final_minute.probability_yes),
            ("sensitivity", final_minute.sensitivity),
            ("runway", final_minute.runway),
            ("final_minute_uncertainty", final_minute.uncertainty),
        ] {
            require_unit(name, value).map_err(TargetEngineError::InvalidInput)?;
        }
    }
    let mut leg_ids = BTreeSet::new();
    for candidate in &input.candidates {
        candidate.direction()?;
        if candidate.state.scale_id.trim().is_empty() || candidate.state.leg_id.trim().is_empty() {
            return Err(TargetEngineError::InvalidCandidate(
                "scale and leg identity are required".into(),
            ));
        }
        if !leg_ids.insert(candidate.state.leg_id.as_str()) {
            return Err(TargetEngineError::InvalidCandidate(format!(
                "duplicate leg identity {} makes parent attribution ambiguous",
                candidate.state.leg_id
            )));
        }
        if candidate.observed_monotonic_ns > input.now_monotonic_ns {
            return Err(TargetEngineError::InvalidCandidate(
                "future candidate cannot affect a causal target".into(),
            ));
        }
        for (name, value) in [
            ("confirmation", candidate.confirmation),
            ("maturity", candidate.maturity),
            ("candidate_quality", candidate.quality),
        ] {
            require_unit(name, value).map_err(TargetEngineError::InvalidCandidate)?;
        }
    }
    Ok(())
}

fn require_unit(name: &str, value: Decimal) -> Result<(), String> {
    if value < Decimal::ZERO || value > Decimal::ONE {
        Err(format!("{name} must be between zero and one"))
    } else {
        Ok(())
    }
}

fn clamp01(value: Decimal) -> Decimal {
    value.max(Decimal::ZERO).min(Decimal::ONE)
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TargetEngineError {
    #[error("invalid arbitration configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid target input: {0}")]
    InvalidInput(String),
    #[error("invalid scale candidate: {0}")]
    InvalidCandidate(String),
}
