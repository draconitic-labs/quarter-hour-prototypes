#![forbid(unsafe_code)]

use oracle_core::{clamp, entropy3, sign, Derivative, Ema, Event, SharedState, Signal, Strategy};
use std::collections::BTreeMap;
use std::f64::consts::PI;

#[derive(Debug)]
pub struct EngineStrategy {
    native_fast: Ema,
    native_slow: Ema,
    velocity: Derivative,
    acceleration: Derivative,
    saltation_memory: f64,
    previous_slot: u64,
    previous_sign: i8,
}

impl Default for EngineStrategy {
    fn default() -> Self {
        Self {
            native_fast: Ema::new(0.36),
            native_slow: Ema::new(0.055),
            velocity: Derivative::default(),
            acceleration: Derivative::default(),
            saltation_memory: 0.0,
            previous_slot: 0,
            previous_sign: 0,
        }
    }
}

impl Strategy for EngineStrategy {
    fn name(&self) -> &'static str {
        "hybrid-slot-commitment"
    }

    fn update(&mut self, event: &Event, state: &SharedState) -> Signal {
        let price_state = (0.58 * state.native + 0.28 * state.cex + 0.14 * state.oracle)
            .max(1e-9)
            .ln();
        let centered = self.native_fast.update(price_state) - self.native_slow.update(price_state);
        let velocity = self.velocity.update(centered, state.recv_ns);
        let acceleration = self.acceleration.update(velocity, state.recv_ns);

        let commitment_entropy = entropy3(state.commitment);
        let canonical_weight = state.commitment[2]
            + 0.55 * state.commitment[1]
            + 0.15 * state.commitment[0];
        let inclusion_field = (2.0 * state.inclusion_probability - 1.0)
            * (0.4 + 0.6 * state.leader_quality)
            - 0.8 * state.account_conflict
            - 0.12 * state.priority_fee.max(0.0).ln_1p();

        let slot_changed = self.previous_slot != 0
            && state.slot != 0
            && state.slot != self.previous_slot;
        let guard = state.tick_cross
            + state.bin_cross
            + state.fork_transition
            + if slot_changed { 0.35 } else { 0.0 };
        let default_reset = if velocity == 0.0 {
            state.native_return
        } else {
            velocity
        };
        let reset_direction = sign(event.number("reset_direction", default_reset)) as f64;
        self.saltation_memory = 0.78 * self.saltation_memory + guard * reset_direction;

        let slot_kernel = (2.0 * PI * state.slot_phase).sin();
        let leader_kernel = (2.0 * state.leader_quality - 1.0) * (0.55 + 0.45 * slot_kernel);
        let fork_discounted_momentum = canonical_weight * velocity
            - 0.15 * commitment_entropy * sign(velocity) as f64;
        let score = 3.2 * fork_discounted_momentum
            + 0.45 * acceleration
            + 0.85 * inclusion_field
            + 0.70 * leader_kernel
            + 1.05 * self.saltation_memory
            + 0.35 * (state.buy_flow - state.sell_flow);
        let exhaustion = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                -(self.previous_sign as f64) * (2.0 * acceleration + 0.7 * inclusion_field),
                -4.0,
                4.0,
            )
        };
        let reversal = clamp(
            exhaustion + self.saltation_memory
                - self.previous_sign as f64 * commitment_entropy * 0.3,
            -4.0,
            4.0,
        );
        let resumed = if self.previous_sign == 0 {
            0.0
        } else {
            clamp(
                self.previous_sign as f64 * (3.0 * velocity + inclusion_field)
                    - 0.5 * reversal,
                -4.0,
                4.0,
            )
        };
        let target = (0.62 * score + 0.55 * reversal + 0.25 * resumed).tanh();
        if target.abs() > 0.05 {
            self.previous_sign = sign(target);
        }
        self.previous_slot = state.slot;

        Signal {
            target,
            confidence: clamp(
                0.22 + 0.20 * score.abs() + 0.22 * canonical_weight
                    - 0.08 * commitment_entropy,
                0.0,
                1.0,
            ),
            score,
            exhaustion,
            reversal,
            resumed,
            horizon: clamp(
                0.35 + 2.4 * (1.0 - state.slot_phase) + 2.0 * commitment_entropy,
                0.1,
                8.0,
            ),
            diagnostics: BTreeMap::from([
                ("commitment_entropy".to_owned(), commitment_entropy),
                ("canonical_weight".to_owned(), canonical_weight),
                ("inclusion_field".to_owned(), inclusion_field),
                ("leader_kernel".to_owned(), leader_kernel),
                ("saltation_memory".to_owned(), self.saltation_memory),
                ("velocity".to_owned(), velocity),
                ("acceleration".to_owned(), acceleration),
            ]),
            ..Signal::default()
        }
    }
}
