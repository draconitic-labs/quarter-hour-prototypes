use crate::math::{
    Derivative, Ema, FeatureTracker, circular_difference, logit, phase_from_jet, sign,
    signed_area_increment,
};
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::CausalMarketState;

pub struct SolCorrectedTransfer {
    config: StrategyConfig,
    features: FeatureTracker,
    underlying_fast: Ema,
    underlying_mid: Ema,
    underlying_slow: Ema,
    kalshi_fast: Ema,
    kalshi_mid: Ema,
    kalshi_slow: Ema,
    underlying_velocity: Derivative,
    kalshi_velocity: Derivative,
    underlying_acceleration: Derivative,
    kalshi_acceleration: Derivative,
    previous_underlying: f64,
    previous_kalshi: f64,
    phase_gap: f64,
    signed_area: f64,
    residual: f64,
    score: f64,
    continuation: f64,
    exhaustion: f64,
    reversal: f64,
    resumed: f64,
    previous_sign: i8,
    source_target: f64,
    forecast_shift: f64,
}

impl SolCorrectedTransfer {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            underlying_fast: Ema::new(0.40),
            underlying_mid: Ema::new(0.16),
            underlying_slow: Ema::new(0.045),
            kalshi_fast: Ema::new(0.42),
            kalshi_mid: Ema::new(0.17),
            kalshi_slow: Ema::new(0.050),
            underlying_velocity: Derivative::default(),
            kalshi_velocity: Derivative::default(),
            underlying_acceleration: Derivative::default(),
            kalshi_acceleration: Derivative::default(),
            previous_underlying: 0.0,
            previous_kalshi: 0.0,
            phase_gap: 0.0,
            signed_area: 0.0,
            residual: 0.0,
            score: 0.0,
            continuation: 0.0,
            exhaustion: 0.0,
            reversal: 0.0,
            resumed: 0.0,
            previous_sign: 0,
            source_target: 0.0,
            forecast_shift: 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct SourceTurnState {
    score: f64,
    exhaustion: f64,
    reversal: f64,
    resumed: f64,
    target: f64,
}

fn source_turn_state(
    response_residual: f64,
    underlying_velocity: f64,
    kalshi_velocity: f64,
    underlying_acceleration: f64,
    kalshi_acceleration: f64,
    phase_gap: f64,
    signed_area: f64,
    previous_sign: i8,
) -> SourceTurnState {
    let dual_momentum = 2.6 * underlying_velocity
        + 1.8 * kalshi_velocity
        + 0.75 * (underlying_velocity - kalshi_velocity);
    let curvature = 0.32 * underlying_acceleration + 0.22 * kalshi_acceleration;
    let phase_term = 0.65 * phase_gap.sin() + 0.18 * signed_area;
    let score = dual_momentum + curvature + response_residual + phase_term;
    let score_sign = sign(score);
    let exhaustion = if previous_sign == 0 {
        0.0
    } else {
        (-(f64::from(previous_sign))
            * (1.4 * underlying_acceleration + kalshi_acceleration + 0.6 * dual_momentum))
            .clamp(-4.0, 4.0)
    };
    let sign_change_impulse =
        if score_sign != 0 && previous_sign != 0 && score_sign != previous_sign {
            1.25 * f64::from(score_sign)
        } else {
            0.0
        };
    let reversal = (exhaustion + sign_change_impulse).clamp(-4.0, 4.0);
    let resumed = if previous_sign == 0 {
        0.0
    } else {
        (f64::from(previous_sign) * dual_momentum - 0.5 * exhaustion).clamp(-4.0, 4.0)
    };
    SourceTurnState {
        score,
        exhaustion,
        reversal,
        resumed,
        target: (0.70 * score + 0.55 * reversal + 0.25 * resumed).tanh(),
    }
}

impl Strategy for SolCorrectedTransfer {
    fn id(&self) -> &'static str {
        "sol-corrected-transfer"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for corrected-transfer inputs",
            );
        };
        let underlying =
            (0.45 * features.coinbase + 0.40 * features.kraken + 0.15 * features.reference)
                .max(1e-12)
                .ln();
        let kalshi = logit(features.kalshi_mid);
        let underlying_changed = features.spot_changed || features.reference_changed;
        if underlying_changed {
            self.underlying_fast.update(underlying);
            self.underlying_mid.update(underlying);
            self.underlying_slow.update(underlying);
        }
        if features.kalshi_changed {
            self.kalshi_fast.update(kalshi);
            self.kalshi_mid.update(kalshi);
            self.kalshi_slow.update(kalshi);
        }
        let underlying_centered = 0.65
            * (self.underlying_fast.value() - self.underlying_mid.value())
            + 0.35 * (self.underlying_mid.value() - self.underlying_slow.value());
        let kalshi_centered = 0.65 * (self.kalshi_fast.value() - self.kalshi_mid.value())
            + 0.35 * (self.kalshi_mid.value() - self.kalshi_slow.value());
        let underlying_velocity = if underlying_changed {
            self.underlying_velocity
                .update(underlying_centered, state.now_ns)
        } else {
            self.underlying_velocity.value()
        };
        let kalshi_velocity = if features.kalshi_changed {
            self.kalshi_velocity.update(kalshi_centered, state.now_ns)
        } else {
            self.kalshi_velocity.value()
        };
        let underlying_acceleration = if underlying_changed {
            self.underlying_acceleration
                .update(underlying_velocity, state.now_ns)
        } else {
            self.underlying_acceleration.value()
        };
        let kalshi_acceleration = if features.kalshi_changed {
            self.kalshi_acceleration
                .update(kalshi_velocity, state.now_ns)
        } else {
            self.kalshi_acceleration.value()
        };
        self.phase_gap = circular_difference(
            phase_from_jet(underlying_centered, underlying_velocity, 0.25),
            phase_from_jet(kalshi_centered, kalshi_velocity, 0.25),
        );
        if underlying_changed || features.kalshi_changed {
            self.signed_area = 0.985 * self.signed_area
                + signed_area_increment(
                    self.previous_underlying,
                    self.previous_kalshi,
                    underlying_centered,
                    kalshi_centered,
                );
            self.previous_underlying = underlying_centered;
            self.previous_kalshi = kalshi_centered;
        }
        if underlying_changed || features.kalshi_changed {
            self.residual = (8.0
                * ((underlying - self.underlying_slow.value())
                    - 0.35 * (kalshi - self.kalshi_slow.value())))
            .clamp(-3.0, 3.0);
            let turn = source_turn_state(
                self.residual,
                underlying_velocity,
                kalshi_velocity,
                underlying_acceleration,
                kalshi_acceleration,
                self.phase_gap,
                self.signed_area,
                self.previous_sign,
            );
            self.score = turn.score;
            self.continuation = 2.6 * underlying_velocity
                + 1.8 * kalshi_velocity
                + 0.75 * (underlying_velocity - kalshi_velocity);
            self.exhaustion = turn.exhaustion;
            self.reversal = turn.reversal;
            self.resumed = turn.resumed;
            self.source_target = turn.target;
            if turn.target.abs() > 0.05 {
                self.previous_sign = sign(turn.target);
            }
            let gain = self.config.parameter("transfer_gain", 1.1);
            self.forecast_shift = (0.20 * gain * turn.target).clamp(-0.25, 0.25);
        }
        let predicted_yes_mid = (features.kalshi_mid + self.forecast_shift).clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[1],
            (0.5 * features.dispersion
                + 0.001 * (underlying_acceleration - kalshi_acceleration).abs())
            .clamp(0.0, 0.04),
            format!(
                "corrected transfer residual={:.5}; phase_gap={:.4}; signed_area={:.5}; score={:.5}; dual_momentum={:.5}; exhaustion={:.3}; reversal={:.5}; resumed={:.5}; source_target={:.5}; forecast_shift={:.5}",
                self.residual,
                self.phase_gap,
                self.signed_area,
                self.score,
                self.continuation,
                self.exhaustion,
                self.reversal,
                self.resumed,
                self.source_target,
                self.forecast_shift,
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        *self = Self::new(self.config.clone());
    }
    fn alpha_digest(&self) -> u64 {
        self.residual.to_bits()
            ^ self.phase_gap.to_bits()
            ^ self.signed_area.to_bits()
            ^ self.score.to_bits()
            ^ self.continuation.to_bits()
            ^ self.exhaustion.to_bits()
            ^ self.reversal.to_bits()
            ^ self.resumed.to_bits()
            ^ self.source_target.to_bits()
            ^ self.forecast_shift.to_bits()
            ^ u64::from(self.previous_sign.unsigned_abs()).rotate_left(19)
    }
}

#[cfg(test)]
mod tests {
    use super::source_turn_state;

    #[test]
    fn supplied_turn_controller_is_an_exact_source_golden() {
        let turn = source_turn_state(0.31, 0.08, 0.03, -0.12, 0.04, 0.7, -0.2, 1);
        assert!((turn.score - 0.962_641_496_704_499_2).abs() < 1e-12);
        assert!((turn.exhaustion + 0.051_7).abs() < 1e-12);
        assert!((turn.reversal + 0.051_7).abs() < 1e-12);
        assert!((turn.resumed - 0.325_35).abs() < 1e-12);
        assert!((turn.target - 0.621_073_956_761_330_9).abs() < 1e-12);
    }

    #[test]
    fn supplied_turn_controller_emits_the_sign_change_impulse() {
        let turn = source_turn_state(-0.8, -0.1, -0.05, 0.0, 0.0, 0.0, 0.0, 1);
        assert!(turn.score < 0.0);
        assert!((turn.reversal - turn.exhaustion + 1.25).abs() < 1e-12);
        assert!(turn.target < 0.0);
    }
}
