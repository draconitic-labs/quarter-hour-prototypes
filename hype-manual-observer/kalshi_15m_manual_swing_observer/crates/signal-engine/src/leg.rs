use observer_domain::{DirectionalState, LegState, ScaleContribution};

use crate::SignalThresholds;

#[derive(Debug, Clone)]
pub struct LegDecision {
    pub state: LegState,
    pub broad_bias: DirectionalState,
    pub strength: f64,
    pub urgency: f64,
    pub reversal_attempt_active: bool,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct LegStateMachine {
    prior_direction: Option<DirectionalState>,
    reversal_attempt: Option<DirectionalState>,
    last_state: Option<LegState>,
}

impl LegStateMachine {
    pub fn update(
        &mut self,
        scales: &[ScaleContribution],
        microstructure_exhaustion: f64,
        source_quality: f64,
    ) -> LegDecision {
        self.update_with(
            scales,
            microstructure_exhaustion,
            source_quality,
            SignalThresholds::default(),
        )
    }

    pub fn update_with(
        &mut self,
        scales: &[ScaleContribution],
        microstructure_exhaustion: f64,
        source_quality: f64,
        thresholds: SignalThresholds,
    ) -> LegDecision {
        let weighted_rise = weighted(scales, |s| {
            if s.direction == DirectionalState::Rising {
                s.continuation + s.turn_up
            } else {
                0.0
            }
        });
        let weighted_fall = weighted(scales, |s| {
            if s.direction == DirectionalState::Falling {
                s.continuation + s.turn_down
            } else {
                0.0
            }
        });
        let turn_up = weighted(scales, |s| s.turn_up);
        let turn_down = weighted(scales, |s| s.turn_down);
        let exhaustion = (weighted(scales, |s| s.exhaustion) * 0.65
            + microstructure_exhaustion * 0.35)
            .clamp(0.0, 1.0);
        let broad_bias = scales
            .last()
            .map(|s| s.direction)
            .unwrap_or(DirectionalState::Indeterminate);
        let dominant = if weighted_rise > weighted_fall + 0.08 {
            DirectionalState::Rising
        } else if weighted_fall > weighted_rise + 0.08 {
            DirectionalState::Falling
        } else {
            DirectionalState::Rotational
        };
        let mut reasons = Vec::new();
        let mut state = LegState::RotationalChop;

        if self.reversal_attempt == Some(dominant) {
            self.reversal_attempt = None;
        }

        if dominant == DirectionalState::Rising {
            if self.reversal_attempt == Some(DirectionalState::Falling) {
                state = LegState::ResumedRise;
                reasons.push("A recorded turn-down attempt failed and rising continuation reasserted itself.".into());
                self.reversal_attempt = None;
            } else if exhaustion > thresholds.exhaustion || turn_down > 0.46 {
                state = if turn_down > thresholds.turn_forming {
                    LegState::TurnDownForming
                } else {
                    LegState::RiseExhaustion
                };
                if state == LegState::TurnDownForming {
                    self.reversal_attempt = Some(DirectionalState::Falling);
                }
            } else if weighted_rise > 0.68 {
                state = LegState::RisingImpulse;
            } else {
                state = LegState::MatureRise;
            }
        } else if dominant == DirectionalState::Falling {
            if self.reversal_attempt == Some(DirectionalState::Rising) {
                state = LegState::ResumedFall;
                reasons.push(
                    "A recorded turn-up attempt failed and falling continuation reasserted itself."
                        .into(),
                );
                self.reversal_attempt = None;
            } else if exhaustion > thresholds.exhaustion || turn_up > 0.46 {
                state = if turn_up > thresholds.turn_forming {
                    LegState::TurnUpForming
                } else {
                    LegState::FallExhaustion
                };
                if state == LegState::TurnUpForming {
                    self.reversal_attempt = Some(DirectionalState::Rising);
                }
            } else if weighted_fall > 0.68 {
                state = LegState::FallingImpulse;
            } else {
                state = LegState::MatureFall;
            }
        } else if self.prior_direction.is_some() {
            state = LegState::Pause;
        }

        if source_quality < thresholds.min_quality {
            state = LegState::InsufficientEvidence;
            reasons.push(
                "Essential source quality is too low for a strong directional recommendation."
                    .into(),
            );
        }
        if exhaustion > 0.55 {
            reasons.push(
                "Velocity is losing support while opposing curvature or flow is increasing.".into(),
            );
        }
        if broad_bias != dominant && dominant != DirectionalState::Rotational {
            reasons.push(
                "The local move is counter to the slower window-level interpretation.".into(),
            );
        }
        if matches!(
            dominant,
            DirectionalState::Rising | DirectionalState::Falling
        ) {
            self.prior_direction = Some(dominant);
        }
        self.last_state = Some(state);
        LegDecision {
            state,
            broad_bias,
            strength: (weighted_rise - weighted_fall).abs().clamp(0.0, 1.0) * source_quality,
            urgency: (turn_up.max(turn_down).max(exhaustion) * source_quality).clamp(0.0, 1.0),
            reversal_attempt_active: self.reversal_attempt.is_some(),
            reasons,
        }
    }
}

fn weighted(scales: &[ScaleContribution], f: impl Fn(&ScaleContribution) -> f64) -> f64 {
    if scales.is_empty() {
        return 0.0;
    }
    let mut numerator = 0.0;
    let mut denominator = 0.0;
    for (index, scale) in scales.iter().enumerate() {
        let weight = 1.0 / (index as f64 + 1.0);
        numerator += weight * f(scale) * scale.source_quality;
        denominator += weight;
    }
    (numerator / denominator.max(1e-9)).clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn scale(direction: DirectionalState, turn_up: f64, turn_down: f64) -> ScaleContribution {
        ScaleContribution {
            name: "test".into(),
            horizon_ms: 1000,
            direction,
            leg_state: LegState::RotationalChop,
            continuation: 0.8,
            exhaustion: 0.1,
            turn_up,
            turn_down,
            source_quality: 1.0,
        }
    }
    #[test]
    fn resumed_state_requires_prior_reversal_attempt() {
        let mut machine = LegStateMachine::default();
        let first = machine.update(&[scale(DirectionalState::Rising, 0.0, 0.0)], 0.0, 1.0);
        assert_ne!(first.state, LegState::ResumedRise);
        let _turn = machine.update(&[scale(DirectionalState::Rising, 0.0, 0.9)], 0.8, 1.0);
        let resumed = machine.update(&[scale(DirectionalState::Rising, 0.0, 0.0)], 0.0, 1.0);
        assert_eq!(resumed.state, LegState::ResumedRise);
    }

    #[test]
    fn successful_reversal_is_not_later_reported_as_a_failed_attempt() {
        let mut machine = LegStateMachine::default();
        let _rise = machine.update(&[scale(DirectionalState::Rising, 0.0, 0.0)], 0.0, 1.0);
        let _turn = machine.update(&[scale(DirectionalState::Rising, 0.0, 0.9)], 0.8, 1.0);
        let fall = machine.update(&[scale(DirectionalState::Falling, 0.0, 0.0)], 0.0, 1.0);
        assert_eq!(fall.state, LegState::FallingImpulse);
        let rise = machine.update(&[scale(DirectionalState::Rising, 0.0, 0.0)], 0.0, 1.0);
        assert_ne!(rise.state, LegState::ResumedRise);
    }
}
