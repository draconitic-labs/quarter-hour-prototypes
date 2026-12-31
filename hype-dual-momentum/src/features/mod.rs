mod kinematics;
mod leg;
mod phase;

pub use kinematics::{KinematicEstimate, KinematicEstimator};
pub use leg::{LegEstimator, LegPosterior, LegState};
pub use phase::{causal_phase, signed_area};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{config::ControlConfig, state::BotState};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScaleFeature {
    pub window_ms: u64,
    pub underlying: KinematicEstimate,
    pub kalshi: KinematicEstimate,
    pub phase_gap_radians: Decimal,
    pub signed_path_area: Decimal,
    pub leg: LegPosterior,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeatureFrame {
    pub scales: Vec<ScaleFeature>,
    pub underlying_level: Option<Decimal>,
    pub kalshi_level: Option<Decimal>,
    pub path_gap: Option<Decimal>,
    pub seconds_remaining: Option<Decimal>,
    pub final_minute_required_mean: Option<Decimal>,
    pub generated_monotonic_ns: u64,
}

pub struct FeatureEngine {
    scales_ms: Vec<u64>,
    kinematics: KinematicEstimator,
    leg_estimators: Vec<LegEstimator>,
}

impl FeatureEngine {
    pub fn new(control: &ControlConfig) -> Self {
        Self {
            scales_ms: control.scale_windows_ms.clone(),
            kinematics: KinematicEstimator::default(),
            leg_estimators: control
                .scale_windows_ms
                .iter()
                .map(|_| LegEstimator::default())
                .collect(),
        }
    }

    pub fn compute(&mut self, state: &BotState) -> FeatureFrame {
        // Official and replica paths remain physically separate. Selection is
        // explicit and never concatenates their samples into mixed history.
        let underlying_history = if !state.official_benchmark.raw_history.is_empty() {
            &state.official_benchmark.raw_history
        } else {
            &state.benchmark_replica.history
        };
        let kalshi_history = &state.kalshi_executable.probability_history;
        let now_monotonic_ns = state.clock.last_event_monotonic_ns;
        let mut scales = Vec::with_capacity(self.scales_ms.len());
        for (index, window_ms) in self.scales_ms.iter().enumerate() {
            let underlying =
                self.kinematics
                    .estimate(underlying_history, now_monotonic_ns, *window_ms);
            let kalshi = self
                .kinematics
                .estimate(kalshi_history, now_monotonic_ns, *window_ms);
            let phase_gap_radians = causal_phase(&underlying) - causal_phase(&kalshi);
            let signed_path_area = signed_area(
                underlying_history,
                kalshi_history,
                now_monotonic_ns,
                *window_ms,
            );
            let leg = self.leg_estimators[index].estimate(
                &underlying,
                &kalshi,
                state.clock.seconds_remaining,
            );
            scales.push(ScaleFeature {
                window_ms: *window_ms,
                underlying,
                kalshi,
                phase_gap_radians,
                signed_path_area,
                leg,
            });
        }

        let underlying_level = state
            .official_benchmark_level()
            .or_else(|| state.benchmark_replica_level());
        let kalshi_level = state.kalshi_level();
        // The two paths have different units. Compare motion in approximately
        // scale-free coordinates rather than subtracting a coin price from a
        // contract probability. The compact baseline uses log-price velocity
        // for the underlying and logit velocity for Kalshi.
        let path_gap = scales.iter().find_map(|scale| {
            if !scale.underlying.valid || !scale.kalshi.valid {
                return None;
            }
            let underlying_denominator = scale.underlying.level.abs().max(Decimal::new(1, 9));
            let probability = scale
                .kalshi
                .level
                .max(Decimal::new(1, 6))
                .min(Decimal::ONE - Decimal::new(1, 6));
            let kalshi_denominator =
                (probability * (Decimal::ONE - probability)).max(Decimal::new(1, 9));
            Some(
                scale.underlying.velocity_per_second / underlying_denominator
                    - scale.kalshi.velocity_per_second / kalshi_denominator,
            )
        });
        let final_minute_required_mean = state.market_definition().and_then(|market| {
            state
                .official_benchmark
                .final_minute
                .required_remaining_mean(market.strike)
        });

        FeatureFrame {
            scales,
            underlying_level,
            kalshi_level,
            path_gap,
            seconds_remaining: state.clock.seconds_remaining,
            final_minute_required_mean,
            generated_monotonic_ns: now_monotonic_ns,
        }
    }
}
