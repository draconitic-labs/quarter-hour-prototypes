#![forbid(unsafe_code)]

use oracle_core::{clamp, sign, Derivative, Ema, Event, SharedState, Signal, Strategy};
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct EngineStrategy {
    envelope_fast: Ema,
    envelope_slow: Ema,
    tension_fast: Ema,
    tension_slow: Ema,
    envelope_velocity: Derivative,
    tension_velocity: Derivative,
    curvature: Derivative,
    previous_route_winner: usize,
    holonomy_memory: f64,
    previous_sign: i8,
}

impl Default for EngineStrategy {
    fn default() -> Self {
        Self {
            envelope_fast: Ema::new(0.35),
            envelope_slow: Ema::new(0.055),
            tension_fast: Ema::new(0.30),
            tension_slow: Ema::new(0.045),
            envelope_velocity: Derivative::default(),
            tension_velocity: Derivative::default(),
            curvature: Derivative::default(),
            previous_route_winner: usize::MAX,
            holonomy_memory: 0.0,
            previous_sign: 0,
        }
    }
}

impl Strategy for EngineStrategy {
    fn name(&self) -> &'static str {
        "liquidity-graph-geometry"
    }

    fn update(&mut self, _event: &Event, state: &SharedState) -> Signal {
        let level_mismatch = (state.native - state.cex).abs();
        let mut costs = state.route;
        for (index, cost) in costs.iter_mut().enumerate() {
            if *cost == 0.0 {
                *cost = 0.002 * (index + 1) as f64 + 0.001 * level_mismatch;
            }
        }

        let (winner, envelope) = costs
            .iter()
            .copied()
            .enumerate()
            .min_by(|left, right| left.1.total_cmp(&right.1))
            .expect("route array is nonempty");
        let mut sorted = costs;
        sorted.sort_by(f64::total_cmp);
        let route_margin = sorted[1] - envelope;
        let envelope_fast = self.envelope_fast.update(envelope);
        let envelope_slow = self.envelope_slow.update(envelope);
        let tension_fast = self.tension_fast.update(state.cycle_tension);
        let tension_slow = self.tension_slow.update(state.cycle_tension);
        let envelope_velocity = self
            .envelope_velocity
            .update(envelope_fast - envelope_slow, state.recv_ns);
        let tension_velocity = self
            .tension_velocity
            .update(tension_fast - tension_slow, state.recv_ns);
        let curvature = self.curvature.update(envelope_velocity, state.recv_ns);
        let route_switch = if self.previous_route_winner != usize::MAX
            && winner != self.previous_route_winner
        {
            sign(state.transport_pressure + state.cycle_tension + state.native_return) as f64
        } else {
            0.0
        };
        self.previous_route_winner = winner;

        let gradient = (state.native.max(1e-9) / state.cex.max(1e-9)).ln();
        let curl = state.cycle_tension;
        let harmonic = state.transport_pressure - 0.5 * gradient - 0.4 * curl;
        self.holonomy_memory = 0.96 * self.holonomy_memory
            + 0.04 * (curl + state.sheaf_defect * sign(harmonic) as f64);
        let dual_shadow = -envelope_velocity
            + 0.65 * route_margin * sign(state.transport_pressure) as f64;
        let score = 4.0 * gradient
            + 2.2 * curl
            + 1.6 * harmonic
            + 1.4 * dual_shadow
            + 0.8 * route_switch
            + 0.55 * self.holonomy_memory
            - 0.45 * state.sheaf_defect * sign(gradient + curl) as f64;
        let exhaustion = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                -(self.previous_sign as f64)
                    * (2.1 * curvature + 1.2 * tension_velocity + 0.5 * route_switch),
                -4.0,
                4.0,
            )
        };
        let reversal = clamp(
            exhaustion + 0.9 * route_switch + 0.7 * curl
                - 0.4 * self.previous_sign as f64 * route_margin,
            -4.0,
            4.0,
        );
        let resumed = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                self.previous_sign as f64 * (score - reversal) + route_margin,
                -4.0,
                4.0,
            )
        };
        let target = (0.66 * score + 0.48 * reversal + 0.22 * resumed).tanh();
        if target.abs() > 0.05 {
            self.previous_sign = sign(target);
        }

        Signal {
            target,
            confidence: clamp(
                0.20 + 0.18 * score.abs() + 8.0 * route_margin - 0.18 * state.sheaf_defect,
                0.0,
                1.0,
            ),
            score,
            exhaustion,
            reversal,
            resumed,
            horizon: clamp(
                0.7 + 12.0 * route_margin + 1.2 / (0.2 + tension_velocity.abs()),
                0.2,
                20.0,
            ),
            diagnostics: BTreeMap::from([
                ("tropical_envelope".to_owned(), envelope),
                ("route_margin".to_owned(), route_margin),
                ("route_winner".to_owned(), winner as f64),
                ("hodge_gradient".to_owned(), gradient),
                ("hodge_curl".to_owned(), curl),
                ("hodge_harmonic".to_owned(), harmonic),
                ("holonomy_memory".to_owned(), self.holonomy_memory),
                ("dual_shadow".to_owned(), dual_shadow),
            ]),
            ..Signal::default()
        }
    }
}
