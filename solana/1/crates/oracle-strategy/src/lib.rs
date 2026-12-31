#![forbid(unsafe_code)]

use oracle_core::{
    circular_difference, clamp, logit, phase_from_jet, sign, signed_area_increment,
    Derivative, Ema, Event, SharedState, Signal, Strategy,
};
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct EngineStrategy {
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
    signed_area: f64,
    previous_underlying_centered: f64,
    previous_kalshi_centered: f64,
    previous_sign: i8,
}

impl Default for EngineStrategy {
    fn default() -> Self {
        Self {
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
            signed_area: 0.0,
            previous_underlying_centered: 0.0,
            previous_kalshi_centered: 0.0,
            previous_sign: 0,
        }
    }
}

impl Strategy for EngineStrategy {
    fn name(&self) -> &'static str {
        "corrected-transfer"
    }

    fn update(&mut self, _event: &Event, state: &SharedState) -> Signal {
        let underlying = (0.45 * state.native
            + 0.40 * state.cex
            + 0.15 * state.benchmark)
            .max(1e-9)
            .ln();
        let kalshi = logit(state.book.yes_mid());

        let underlying_fast = self.underlying_fast.update(underlying);
        let underlying_mid = self.underlying_mid.update(underlying);
        let underlying_slow = self.underlying_slow.update(underlying);
        let kalshi_fast = self.kalshi_fast.update(kalshi);
        let kalshi_mid = self.kalshi_mid.update(kalshi);
        let kalshi_slow = self.kalshi_slow.update(kalshi);

        let underlying_centered = 0.65 * (underlying_fast - underlying_mid)
            + 0.35 * (underlying_mid - underlying_slow);
        let kalshi_centered = 0.65 * (kalshi_fast - kalshi_mid)
            + 0.35 * (kalshi_mid - kalshi_slow);
        let underlying_velocity = self
            .underlying_velocity
            .update(underlying_centered, state.recv_ns);
        let kalshi_velocity = self
            .kalshi_velocity
            .update(kalshi_centered, state.recv_ns);
        let underlying_acceleration = self
            .underlying_acceleration
            .update(underlying_velocity, state.recv_ns);
        let kalshi_acceleration = self
            .kalshi_acceleration
            .update(kalshi_velocity, state.recv_ns);

        let underlying_phase = phase_from_jet(underlying_centered, underlying_velocity, 0.25);
        let kalshi_phase = phase_from_jet(kalshi_centered, kalshi_velocity, 0.25);
        let phase_gap = circular_difference(underlying_phase, kalshi_phase);
        self.signed_area = 0.985 * self.signed_area
            + signed_area_increment(
                self.previous_underlying_centered,
                self.previous_kalshi_centered,
                underlying_centered,
                kalshi_centered,
            );
        self.previous_underlying_centered = underlying_centered;
        self.previous_kalshi_centered = kalshi_centered;

        // Fair/market response is evidence inside the turn controller, never an action gate.
        let response_residual = clamp(
            8.0 * ((underlying - underlying_slow) - 0.35 * (kalshi - kalshi_slow)),
            -3.0,
            3.0,
        );
        let dual_momentum = 2.6 * underlying_velocity
            + 1.8 * kalshi_velocity
            + 0.75 * (underlying_velocity - kalshi_velocity);
        let curvature = 0.32 * underlying_acceleration + 0.22 * kalshi_acceleration;
        let phase_term = 0.65 * phase_gap.sin() + 0.18 * self.signed_area;
        let score = dual_momentum + curvature + response_residual + phase_term;
        let score_sign = sign(score);
        let exhaustion = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                -(self.previous_sign as f64)
                    * (1.4 * underlying_acceleration
                        + kalshi_acceleration
                        + 0.6 * dual_momentum),
                -4.0,
                4.0,
            )
        };
        let sign_change_impulse = if score_sign != 0
            && self.previous_sign != 0
            && score_sign != self.previous_sign
        {
            1.25 * score_sign as f64
        } else {
            0.0
        };
        let reversal = clamp(exhaustion + sign_change_impulse, -4.0, 4.0);
        let resumed = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                self.previous_sign as f64 * dual_momentum - 0.5 * exhaustion,
                -4.0,
                4.0,
            )
        };
        let target = (0.70 * score + 0.55 * reversal + 0.25 * resumed).tanh();
        if target.abs() > 0.05 {
            self.previous_sign = sign(target);
        }

        Signal {
            target,
            confidence: clamp(
                0.25 + 0.22 * score.abs() + 0.12 * phase_term.abs(),
                0.0,
                1.0,
            ),
            score,
            exhaustion,
            reversal,
            resumed,
            horizon: clamp(
                1.0 + 8.0 / (1.0 + underlying_velocity.abs() + kalshi_velocity.abs()),
                0.2,
                15.0,
            ),
            diagnostics: BTreeMap::from([
                ("underlying_velocity".to_owned(), underlying_velocity),
                ("kalshi_velocity".to_owned(), kalshi_velocity),
                ("underlying_acceleration".to_owned(), underlying_acceleration),
                ("kalshi_acceleration".to_owned(), kalshi_acceleration),
                ("phase_gap".to_owned(), phase_gap),
                ("signed_area".to_owned(), self.signed_area),
                ("response_residual".to_owned(), response_residual),
            ]),
            ..Signal::default()
        }
    }
}
