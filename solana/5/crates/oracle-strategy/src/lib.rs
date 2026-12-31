#![forbid(unsafe_code)]

use oracle_core::{
    circular_difference, clamp, logit, phase_from_jet, sign, signed_area_increment,
    Derivative, Ema, Event, SharedState, Signal, Strategy,
};
use std::collections::BTreeMap;
use std::f64::consts::PI;

const FEATURE_COUNT: usize = 16;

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
    previous_underlying: f64,
    previous_kalshi: f64,
    weights: [f64; FEATURE_COUNT],
    last_features: [f64; FEATURE_COUNT],
    learning_rate: f64,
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
            previous_underlying: 0.0,
            previous_kalshi: 0.0,
            // Balanced initial student: both signs remain reachable before any teacher update.
            weights: [
                0.0, 0.16, 0.20, 0.18, 0.20, 0.08, 0.08, 0.15, -0.03, 0.08,
                0.11, 0.10, 0.08, 0.06, 0.13, 0.07,
            ],
            last_features: [0.0; FEATURE_COUNT],
            learning_rate: 0.012,
            previous_sign: 0,
        }
    }
}

fn dot(left: &[f64; FEATURE_COUNT], right: &[f64; FEATURE_COUNT]) -> f64 {
    left.iter().zip(right).map(|(a, b)| a * b).sum()
}

impl Strategy for EngineStrategy {
    fn name(&self) -> &'static str {
        "oracle-imitation"
    }

    fn update(&mut self, event: &Event, state: &SharedState) -> Signal {
        let underlying = (0.50 * state.native
            + 0.35 * state.cex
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
        let underlying_centered = 0.60 * (underlying_fast - underlying_mid)
            + 0.40 * (underlying_mid - underlying_slow);
        let kalshi_centered = 0.60 * (kalshi_fast - kalshi_mid)
            + 0.40 * (kalshi_mid - kalshi_slow);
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

        self.signed_area = 0.99 * self.signed_area
            + signed_area_increment(
                self.previous_underlying,
                self.previous_kalshi,
                underlying_centered,
                kalshi_centered,
            );
        self.previous_underlying = underlying_centered;
        self.previous_kalshi = kalshi_centered;
        let phase_gap = circular_difference(
            phase_from_jet(underlying_centered, underlying_velocity, 0.30),
            phase_from_jet(kalshi_centered, kalshi_velocity, 0.30),
        );
        let route_envelope = state
            .route
            .into_iter()
            .map(|value| if value == 0.0 { 0.004 } else { value })
            .min_by(f64::total_cmp)
            .unwrap_or(0.004);
        let features = [
            1.0,
            clamp(underlying_centered * 20.0, -4.0, 4.0),
            clamp(kalshi_centered * 5.0, -4.0, 4.0),
            clamp(underlying_velocity * 2.0, -4.0, 4.0),
            clamp(kalshi_velocity * 0.5, -4.0, 4.0),
            clamp(underlying_acceleration * 0.3, -4.0, 4.0),
            clamp(kalshi_acceleration * 0.1, -4.0, 4.0),
            phase_gap.sin(),
            phase_gap.cos(),
            clamp(self.signed_area, -4.0, 4.0),
            clamp((state.buy_flow - state.sell_flow) * 0.02, -4.0, 4.0),
            clamp(
                state.cycle_tension * 2.0 + state.transport_pressure,
                -4.0,
                4.0,
            ),
            clamp(
                (state.inclusion_probability - 0.5) * 2.0 - state.account_conflict,
                -4.0,
                4.0,
            ),
            (2.0 * PI * state.slot_phase).sin(),
            clamp(
                (underlying - underlying_slow) - 0.35 * (kalshi - kalshi_slow),
                -4.0,
                4.0,
            ),
            clamp(-route_envelope * 10.0 - state.sheaf_defect, -4.0, 4.0),
        ];

        // teacher_target is legal only when a delayed/offline label is replayed as an ordinary event.
        // No future label is connected to the live causal process.
        if event.get("kind") == Some("teacher_target") && event.has("target") {
            let target = clamp(event.number("target", 0.0), -1.0, 1.0);
            let prediction = dot(&self.weights, &self.last_features).tanh();
            let gradient = (prediction - target) * (1.0 - prediction * prediction);
            for (weight, feature) in self.weights.iter_mut().zip(self.last_features) {
                *weight -= self.learning_rate * gradient * feature;
            }
        }

        let raw = dot(&self.weights, &features);
        let target = raw.tanh();
        let exhaustion = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                -(self.previous_sign as f64)
                    * (0.7 * underlying_acceleration
                        + 0.4 * kalshi_acceleration
                        + 0.35 * underlying_velocity
                        + 0.2 * kalshi_velocity),
                -4.0,
                4.0,
            )
        };
        let reversal = clamp(
            exhaustion + 0.5 * phase_gap.sin()
                - 0.25 * self.previous_sign as f64 * features[10],
            -4.0,
            4.0,
        );
        let resumed = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                self.previous_sign as f64 * raw - 0.5 * reversal,
                -4.0,
                4.0,
            )
        };
        if target.abs() > 0.05 {
            self.previous_sign = sign(target);
        }
        self.last_features = features;
        let feature_norm = features.iter().map(|value| value * value).sum::<f64>().sqrt();

        Signal {
            target,
            confidence: clamp(
                0.18 + 0.28 * target.abs() + 0.10 * phase_gap.abs()
                    + 0.06 * self.signed_area.abs(),
                0.0,
                1.0,
            ),
            score: raw,
            exhaustion,
            reversal,
            resumed,
            horizon: clamp(
                0.4 + 5.0 / (0.3 + underlying_velocity.abs() + kalshi_velocity.abs()),
                0.15,
                18.0,
            ),
            diagnostics: BTreeMap::from([
                ("student_raw".to_owned(), raw),
                ("phase_gap".to_owned(), phase_gap),
                ("signed_area".to_owned(), self.signed_area),
                ("underlying_velocity".to_owned(), underlying_velocity),
                ("kalshi_velocity".to_owned(), kalshi_velocity),
                ("feature_norm".to_owned(), feature_norm),
            ]),
            ..Signal::default()
        }
    }
}
