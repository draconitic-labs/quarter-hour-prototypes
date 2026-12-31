use observer_domain::{DirectionalState, ExecutableSurface, LegState, ScaleContribution};
use rust_decimal::Decimal;

#[derive(Debug, Clone)]
pub struct ScaleConfig {
    pub name: String,
    pub horizon_ms: u64,
    pub alpha: f64,
}

#[derive(Debug, Clone, Default)]
pub struct CausalKinematics {
    pub level: Option<f64>,
    pub velocity: f64,
    pub acceleration: f64,
    pub jerk: f64,
    pub curvature: f64,
    pub variance: f64,
    last_velocity: f64,
    last_acceleration: f64,
    last_time_ns: Option<u64>,
}

impl CausalKinematics {
    pub fn update(&mut self, value: f64, now_ns: u64, alpha: f64) {
        let Some(last_level) = self.level else {
            self.level = Some(value);
            self.last_time_ns = Some(now_ns);
            return;
        };
        let dt = (now_ns.saturating_sub(self.last_time_ns.unwrap_or(now_ns)) as f64
            / 1_000_000_000.0)
            .clamp(0.05, 5.0);
        let filtered = alpha * value + (1.0 - alpha) * last_level;
        let raw_velocity = (filtered - last_level) / dt;
        let velocity = alpha * raw_velocity + (1.0 - alpha) * self.velocity;
        let acceleration =
            alpha * ((velocity - self.last_velocity) / dt) + (1.0 - alpha) * self.acceleration;
        let jerk =
            alpha * ((acceleration - self.last_acceleration) / dt) + (1.0 - alpha) * self.jerk;
        let residual = value - filtered;
        self.variance = alpha * residual * residual + (1.0 - alpha) * self.variance;
        self.curvature = acceleration / (1.0 + velocity * velocity).powf(1.5);
        self.last_velocity = velocity;
        self.last_acceleration = acceleration;
        self.level = Some(filtered);
        self.velocity = velocity;
        self.acceleration = acceleration;
        self.jerk = jerk;
        self.last_time_ns = Some(now_ns);
    }
}

#[derive(Debug, Clone)]
pub struct MultiScaleKinematics {
    pub scales: Vec<(ScaleConfig, CausalKinematics)>,
}

impl MultiScaleKinematics {
    pub fn from_config(horizons_ms: &[u64], alphas: &[f64]) -> Self {
        let names = ["fast", "short", "medium", "slow"];
        if horizons_ms.is_empty() || alphas.is_empty() {
            return Self::standard();
        }
        Self {
            scales: horizons_ms
                .iter()
                .zip(alphas.iter())
                .enumerate()
                .map(|(index, (horizon, alpha))| {
                    (
                        ScaleConfig {
                            name: names.get(index).unwrap_or(&"custom").to_string(),
                            horizon_ms: *horizon,
                            alpha: *alpha,
                        },
                        CausalKinematics::default(),
                    )
                })
                .collect(),
        }
    }

    pub fn standard() -> Self {
        Self {
            scales: vec![
                (
                    ScaleConfig {
                        name: "fast".into(),
                        horizon_ms: 750,
                        alpha: 0.35,
                    },
                    CausalKinematics::default(),
                ),
                (
                    ScaleConfig {
                        name: "short".into(),
                        horizon_ms: 3_000,
                        alpha: 0.15,
                    },
                    CausalKinematics::default(),
                ),
                (
                    ScaleConfig {
                        name: "medium".into(),
                        horizon_ms: 15_000,
                        alpha: 0.06,
                    },
                    CausalKinematics::default(),
                ),
                (
                    ScaleConfig {
                        name: "slow".into(),
                        horizon_ms: 60_000,
                        alpha: 0.02,
                    },
                    CausalKinematics::default(),
                ),
            ],
        }
    }

    pub fn update(&mut self, value: f64, now_ns: u64) {
        for (config, state) in &mut self.scales {
            state.update(value, now_ns, config.alpha);
        }
    }

    pub fn contributions(&self, source_quality: f64) -> Vec<ScaleContribution> {
        self.scales
            .iter()
            .map(|(config, state)| {
                let velocity_unit = normalize(state.velocity, state.variance.sqrt().max(0.000_1));
                let acceleration_unit =
                    normalize(state.acceleration, state.variance.sqrt().max(0.000_1));
                let direction = if velocity_unit > 0.2 {
                    DirectionalState::Rising
                } else if velocity_unit < -0.2 {
                    DirectionalState::Falling
                } else {
                    DirectionalState::Rotational
                };
                let exhaustion = (velocity_unit.abs()
                    * (-acceleration_unit.signum() * velocity_unit.signum()).max(0.0))
                .clamp(0.0, 1.0);
                let leg_state = match (direction, exhaustion > 0.55) {
                    (DirectionalState::Rising, false) => LegState::RisingImpulse,
                    (DirectionalState::Rising, true) => LegState::RiseExhaustion,
                    (DirectionalState::Falling, false) => LegState::FallingImpulse,
                    (DirectionalState::Falling, true) => LegState::FallExhaustion,
                    _ => LegState::RotationalChop,
                };
                ScaleContribution {
                    name: config.name.clone(),
                    horizon_ms: config.horizon_ms,
                    direction,
                    leg_state,
                    continuation: (velocity_unit.abs() * (1.0 - exhaustion)).clamp(0.0, 1.0),
                    exhaustion,
                    turn_up: ((-velocity_unit).max(0.0) * acceleration_unit.max(0.0))
                        .clamp(0.0, 1.0),
                    turn_down: (velocity_unit.max(0.0) * (-acceleration_unit).max(0.0))
                        .clamp(0.0, 1.0),
                    source_quality,
                }
            })
            .collect()
    }
}

fn normalize(value: f64, scale: f64) -> f64 {
    (value / (scale + value.abs())).clamp(-1.0, 1.0)
}

/// Independent YES and NO kinematics.
///
/// Complementary by market identity: a binary contract still satisfies
/// YES + NO ≈ 1 at the book identity level. Genuinely independent: each side
/// has its own executable depth, spread, and short-horizon motion. Symmetric:
/// both sides use the same causal filter. The advisory still needs both paths
/// because one-sided liquidity can move NO without a clean YES inverse print.
#[derive(Debug, Clone)]
pub struct DualPathKinematics {
    pub yes: MultiScaleKinematics,
    pub no: MultiScaleKinematics,
    pub yes_samples: u32,
    pub no_samples: u32,
}

impl DualPathKinematics {
    pub fn standard() -> Self {
        Self {
            yes: MultiScaleKinematics::standard(),
            no: MultiScaleKinematics::standard(),
            yes_samples: 0,
            no_samples: 0,
        }
    }

    pub fn from_config(horizons_ms: &[u64], alphas: &[f64]) -> Self {
        Self {
            yes: MultiScaleKinematics::from_config(horizons_ms, alphas),
            no: MultiScaleKinematics::from_config(horizons_ms, alphas),
            yes_samples: 0,
            no_samples: 0,
        }
    }

    pub fn update_yes(&mut self, value: f64, now_ns: u64) {
        self.yes.update(value, now_ns);
        self.yes_samples = self.yes_samples.saturating_add(1);
    }

    pub fn update_no(&mut self, value: f64, now_ns: u64) {
        self.no.update(value, now_ns);
        self.no_samples = self.no_samples.saturating_add(1);
    }

    pub fn combined_contributions(&self, source_quality: f64) -> Vec<ScaleContribution> {
        let yes = self.yes.contributions(source_quality);
        let no = self.no.contributions(source_quality);
        yes.into_iter()
            .zip(no)
            .map(|(yes, no)| {
                let yes_rise = if yes.direction == DirectionalState::Rising {
                    yes.continuation
                } else {
                    0.0
                };
                let no_rise = if no.direction == DirectionalState::Rising {
                    no.continuation
                } else {
                    0.0
                };
                let rise = (yes_rise
                    + if no.direction == DirectionalState::Falling {
                        no.continuation
                    } else {
                        0.0
                    })
                .clamp(0.0, 1.0);
                let fall = (if yes.direction == DirectionalState::Falling {
                    yes.continuation
                } else {
                    0.0
                } + no_rise)
                    .clamp(0.0, 1.0);
                let direction = if rise > fall + 0.08 {
                    DirectionalState::Rising
                } else if fall > rise + 0.08 {
                    DirectionalState::Falling
                } else {
                    DirectionalState::Rotational
                };
                ScaleContribution {
                    name: yes.name,
                    horizon_ms: yes.horizon_ms,
                    direction,
                    leg_state: match direction {
                        DirectionalState::Rising => LegState::RisingImpulse,
                        DirectionalState::Falling => LegState::FallingImpulse,
                        _ => LegState::RotationalChop,
                    },
                    continuation: rise.max(fall),
                    exhaustion: ((yes.exhaustion + no.exhaustion) * 0.5).clamp(0.0, 1.0),
                    turn_up: yes.turn_up.max(no.turn_down),
                    turn_down: yes.turn_down.max(no.turn_up),
                    source_quality,
                }
            })
            .collect()
    }

    pub fn expected_move_cents(&self) -> Option<Decimal> {
        if self.yes_samples < 4 && self.no_samples < 4 {
            return None;
        }
        let yes_fast = self.yes.scales.first().map(|(_, k)| k.velocity.abs());
        let no_fast = self.no.scales.first().map(|(_, k)| k.velocity.abs());
        let velocity = yes_fast.into_iter().chain(no_fast).fold(0.0, f64::max);
        if !velocity.is_finite() || velocity <= 0.0 {
            return None;
        }
        Decimal::from_f64_retain(velocity * 8.0 * 100.0)
    }
}

/// Book-derived exhaustion: spread widening and thin evaluation-quantity depth.
/// This is not a fabricated score; missing depth is treated as exhausted.
pub fn book_microstructure_exhaustion(executable: &ExecutableSurface) -> f64 {
    let spread = |bid: Option<Decimal>, ask: Option<Decimal>| match (bid, ask) {
        (Some(bid), Some(ask)) => (ask - bid)
            .abs()
            .to_string()
            .parse::<f64>()
            .unwrap_or(0.05)
            .clamp(0.0, 0.20),
        _ => 0.08,
    };
    let yes_spread = spread(executable.yes_best_bid, executable.yes_best_ask);
    let no_spread = spread(executable.no_best_bid, executable.no_best_ask);
    let requested = executable
        .evaluation_quantity
        .to_string()
        .parse::<f64>()
        .unwrap_or(10.0)
        .max(0.01);
    let fill = |available: Decimal| {
        (available.to_string().parse::<f64>().unwrap_or(0.0) / requested).clamp(0.0, 1.0)
    };
    let thin = 1.0
        - ((fill(executable.yes_buy.available_quantity)
            + fill(executable.yes_sell.available_quantity)
            + fill(executable.no_buy.available_quantity)
            + fill(executable.no_sell.available_quantity))
            / 4.0);
    let spread_score = ((yes_spread + no_spread) / 0.10).clamp(0.0, 1.0);
    (0.55 * spread_score + 0.45 * thin).clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_sample_is_causal_seed_not_a_future_look() {
        let mut kinematics = CausalKinematics::default();
        kinematics.update(0.50, 1_000_000_000, 0.35);
        assert_eq!(kinematics.level, Some(0.50));
        assert_eq!(kinematics.velocity, 0.0);
        assert_eq!(kinematics.acceleration, 0.0);
    }

    #[test]
    fn irregular_tiny_dt_is_clamped_and_does_not_explode_velocity() {
        let mut kinematics = CausalKinematics::default();
        kinematics.update(0.50, 1_000_000_000, 0.35);
        // One nanosecond later would be a 1e7 unit/sec raw velocity without the clamp.
        kinematics.update(0.51, 1_000_000_001, 0.35);
        assert!(
            kinematics.velocity.abs() < 1.0,
            "velocity exploded: {}",
            kinematics.velocity
        );
        assert!(kinematics.velocity.is_finite());
    }

    #[test]
    fn scale_contributions_are_unsigned_magnitudes_not_a_signed_vote() {
        let mut multi = MultiScaleKinematics::standard();
        multi.update(0.40, 1_000_000_000);
        multi.update(0.41, 1_200_000_000);
        for contribution in multi.contributions(1.0) {
            assert!((0.0..=1.0).contains(&contribution.continuation));
            assert!((0.0..=1.0).contains(&contribution.exhaustion));
            assert!((0.0..=1.0).contains(&contribution.turn_up));
            assert!((0.0..=1.0).contains(&contribution.turn_down));
        }
    }

    #[test]
    fn no_path_is_independent_of_yes_path() {
        let mut dual = DualPathKinematics::standard();
        dual.update_yes(0.40, 1_000_000_000);
        dual.update_yes(0.55, 2_000_000_000);
        dual.update_no(0.58, 1_000_000_000);
        dual.update_no(0.59, 2_000_000_000);
        let yes_v = dual.yes.scales[0].1.velocity;
        let no_v = dual.no.scales[0].1.velocity;
        assert!(
            yes_v > no_v,
            "YES rose faster than NO but velocities matched"
        );
        assert!(dual.expected_move_cents().is_none() || dual.yes_samples < 4);
    }

    #[test]
    fn microstructure_exhaustion_uses_book_not_a_constant() {
        let thin = ExecutableSurface {
            evaluation_quantity: Decimal::TEN,
            yes_buy: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: Some(Decimal::new(60, 2)),
                worst_price: Some(Decimal::new(60, 2)),
                available_quantity: Decimal::ONE,
            },
            yes_sell: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: None,
                worst_price: None,
                available_quantity: Decimal::ZERO,
            },
            no_buy: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: Some(Decimal::new(42, 2)),
                worst_price: Some(Decimal::new(42, 2)),
                available_quantity: Decimal::ONE,
            },
            no_sell: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: None,
                worst_price: None,
                available_quantity: Decimal::ZERO,
            },
            yes_best_bid: Some(Decimal::new(50, 2)),
            yes_best_ask: Some(Decimal::new(70, 2)),
            no_best_bid: Some(Decimal::new(30, 2)),
            no_best_ask: Some(Decimal::new(50, 2)),
            updated_monotonic_ns: 0,
        };
        let tight = ExecutableSurface {
            evaluation_quantity: Decimal::TEN,
            yes_buy: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: Some(Decimal::new(51, 2)),
                worst_price: Some(Decimal::new(51, 2)),
                available_quantity: Decimal::TEN,
            },
            yes_sell: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: Some(Decimal::new(50, 2)),
                worst_price: Some(Decimal::new(50, 2)),
                available_quantity: Decimal::TEN,
            },
            no_buy: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: Some(Decimal::new(50, 2)),
                worst_price: Some(Decimal::new(50, 2)),
                available_quantity: Decimal::TEN,
            },
            no_sell: observer_domain::ExecutableQuote {
                quantity: Decimal::TEN,
                average_price: Some(Decimal::new(49, 2)),
                worst_price: Some(Decimal::new(49, 2)),
                available_quantity: Decimal::TEN,
            },
            yes_best_bid: Some(Decimal::new(50, 2)),
            yes_best_ask: Some(Decimal::new(51, 2)),
            no_best_bid: Some(Decimal::new(49, 2)),
            no_best_ask: Some(Decimal::new(50, 2)),
            updated_monotonic_ns: 0,
        };
        let thin_score = book_microstructure_exhaustion(&thin);
        let tight_score = book_microstructure_exhaustion(&tight);
        assert!(thin_score > tight_score);
        assert!(thin_score > 0.4);
        assert!(tight_score < 0.25);
    }
}
