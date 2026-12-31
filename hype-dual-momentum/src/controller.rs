use rust_decimal::{
    prelude::{Signed, ToPrimitive},
    Decimal,
};
use uuid::Uuid;

use crate::{
    config::ControlConfig,
    domain::{SignedTarget, TargetIntent},
    features::FeatureFrame,
    risk::CapabilityDecision,
    specialists::core::{clamp01, SpecialistSignal},
    state::BotState,
};

pub struct TargetController {
    config: ControlConfig,
    previous_target: Decimal,
    active_leg_id: Uuid,
    last_direction: i8,
}

impl TargetController {
    pub fn new(config: ControlConfig) -> Self {
        Self {
            config,
            previous_target: Decimal::ZERO,
            active_leg_id: Uuid::new_v4(),
            last_direction: 0,
        }
    }

    pub fn decide(
        &mut self,
        state: &BotState,
        features: &FeatureFrame,
        specialist_signals: &[SpecialistSignal],
        capability: CapabilityDecision,
    ) -> TargetIntent {
        match capability {
            CapabilityDecision::Killed(reason) => {
                return TargetIntent::Killed {
                    reason,
                    generated_monotonic_ns: features.generated_monotonic_ns,
                }
            }
            CapabilityDecision::Frozen(reason) => {
                return TargetIntent::Frozen {
                    market_ticker: state.current_market_ticker().map(str::to_owned),
                    reason,
                    generated_monotonic_ns: features.generated_monotonic_ns,
                }
            }
            CapabilityDecision::Ready => {}
        }

        let market_ticker = state
            .current_market_ticker()
            .expect("capability guard established market identity")
            .to_owned();

        let mut scale_sum = Decimal::ZERO;
        let mut uncertainty_sum = Decimal::ZERO;
        let mut turn_probability = Decimal::ZERO;
        let mut resumed_probability = Decimal::ZERO;
        let mut reasons = Vec::new();

        for (index, scale) in features.scales.iter().enumerate() {
            let weight = self
                .config
                .scale_weights
                .get(index)
                .copied()
                .unwrap_or(Decimal::ONE);
            let directional = scale.leg.rise + scale.leg.turn_up + scale.leg.resumed_up
                - scale.leg.fall
                - scale.leg.turn_down
                - scale.leg.resumed_down;
            let quality = Decimal::ONE - clamp01(scale.leg.uncertainty);
            scale_sum += weight * directional * quality;
            uncertainty_sum += weight.abs() * scale.leg.uncertainty;
            turn_probability = turn_probability.max(scale.leg.turn_up.max(scale.leg.turn_down));
            resumed_probability =
                resumed_probability.max(scale.leg.resumed_up.max(scale.leg.resumed_down));
            reasons.push(format!(
                "scale={}ms state={:?} evidence={} quality={}",
                scale.window_ms, scale.leg.state, directional, quality
            ));
        }

        let mut specialist_sum = Decimal::ZERO;
        let mut specialist_urgency = Decimal::ZERO;
        let mut evidence_ids = Vec::new();
        for signal in specialist_signals {
            let contribution = signal.weighted_evidence();
            specialist_sum += contribution;
            specialist_urgency += signal.urgency_delta * clamp01(signal.quality);
            turn_probability = turn_probability.max(signal.turn_up.max(signal.turn_down));
            resumed_probability =
                resumed_probability.max(signal.resumed_up.max(signal.resumed_down));
            evidence_ids.push(signal.evidence_id);
            reasons.push(format!(
                "specialist={} evidence={} quality={} reasons={}",
                signal.specialist,
                signal.directional_evidence,
                signal.quality,
                signal.reasons.join("; ")
            ));
        }
        specialist_sum *= self.config.specialist_weight_scale;

        let total_evidence = scale_sum + specialist_sum;
        let normalized_uncertainty = if features.scales.is_empty() {
            Decimal::ONE
        } else {
            clamp01(uncertainty_sum / Decimal::from(features.scales.len() as u64))
        };
        let continuous_quality = Decimal::ONE - normalized_uncertainty;
        let mut target = self.config.evidence_slope * total_evidence * continuous_quality;

        // Preserve the active baseline without inventing a quantity. When the
        // current evidence is exactly balanced after initialization, retain the
        // previously established target until a causal turn changes it.
        if target == Decimal::ZERO && self.previous_target != Decimal::ZERO {
            target = self.previous_target;
        }

        let target_direction = target.signum().to_i8().unwrap_or(self.last_direction);
        if target_direction != 0 && target_direction != self.last_direction {
            self.active_leg_id = Uuid::new_v4();
            reasons.push("target sign changed: paired flip required".into());
        }
        if target_direction != 0 {
            self.last_direction = target_direction;
        }

        let evidence_change = (target - self.previous_target).abs();
        let remaining_runway_pressure = features
            .seconds_remaining
            .map(|seconds| {
                let fraction_elapsed = Decimal::ONE
                    - (seconds / Decimal::from(900u32))
                        .max(Decimal::ZERO)
                        .min(Decimal::ONE);
                fraction_elapsed
            })
            .unwrap_or(Decimal::ZERO);
        let friction = estimated_friction(state);
        let urgency = clamp01(
            self.config.baseline_urgency
                + evidence_change / (Decimal::ONE + self.previous_target.abs())
                + self.config.turn_urgency_weight * turn_probability
                + self.config.resumed_continuation_weight * resumed_probability
                + self.config.remaining_runway_weight * remaining_runway_pressure
                + specialist_urgency
                - self.config.friction_weight * friction,
        );

        if resumed_probability > turn_probability {
            reasons
                .push("resumed-continuation evidence dominates: stop-flip urgency elevated".into());
        }
        if features.final_minute_required_mean.is_some() {
            reasons
                .push("final-minute accumulator state is active inside the same controller".into());
        }

        self.previous_target = target;
        TargetIntent::Active(SignedTarget {
            market_ticker,
            signed_contracts: target,
            urgency,
            leg_id: self.active_leg_id,
            evidence_ids,
            reasons,
            generated_monotonic_ns: features.generated_monotonic_ns,
        })
    }
}

fn estimated_friction(state: &BotState) -> Decimal {
    let yes_spread = state
        .kalshi_executable
        .four_sided_book
        .as_ref()
        .and_then(
            |book| match (book.yes_bids.first(), book.yes_asks.first()) {
                (Some(bid), Some(ask)) => Some((ask.price - bid.price).max(Decimal::ZERO)),
                _ => None,
            },
        )
        .or_else(|| state.kalshi_executable.yes_book.spread())
        .unwrap_or(Decimal::ONE);
    clamp01(yes_spread)
}
