use std::f64::consts::PI;

use crate::math::{
    Derivative, Ema, FeatureTracker, circular_difference, logit, phase_from_jet, sign,
    signed_area_increment,
};
use crate::{Strategy, StrategyConfig, freshness_weight, make_catch_up_decision};
use bot_domain::{CausalMarketState, SourceValue};

const WEIGHTS: [f64; 16] = [
    0.0, 0.16, 0.20, 0.18, 0.20, 0.08, 0.08, 0.15, -0.03, 0.08, 0.11, 0.10, 0.08, 0.06, 0.13, 0.07,
];

fn fixed_score(values: &[f64; 16]) -> f64 {
    WEIGHTS
        .iter()
        .zip(values)
        .map(|(weight, value)| weight * value)
        .sum()
}

#[allow(clippy::too_many_arguments)]
fn normalized_features(
    underlying_centered: f64,
    kalshi_centered: f64,
    underlying_velocity: f64,
    kalshi_velocity: f64,
    underlying_acceleration: f64,
    kalshi_acceleration: f64,
    phase_gap: f64,
    signed_area: f64,
    signed_flow: f64,
    transport: f64,
    commitment: f64,
    slot_phase: f64,
    response_residual: f64,
    route_envelope: f64,
    sheaf_defect: f64,
) -> [f64; 16] {
    [
        1.0,
        (underlying_centered * 20.0).clamp(-4.0, 4.0),
        (kalshi_centered * 5.0).clamp(-4.0, 4.0),
        (underlying_velocity * 2.0).clamp(-4.0, 4.0),
        (kalshi_velocity * 0.5).clamp(-4.0, 4.0),
        (underlying_acceleration * 0.3).clamp(-4.0, 4.0),
        (kalshi_acceleration * 0.1).clamp(-4.0, 4.0),
        phase_gap.sin(),
        phase_gap.cos(),
        signed_area.clamp(-4.0, 4.0),
        (signed_flow * 0.02).clamp(-4.0, 4.0),
        transport.clamp(-4.0, 4.0),
        ((commitment - 0.5) * 2.0).clamp(-4.0, 4.0),
        (2.0 * PI * slot_phase).sin(),
        response_residual.clamp(-4.0, 4.0),
        (-route_envelope * 10.0 - sheaf_defect).clamp(-4.0, 4.0),
    ]
}

pub struct SolOracleImitation {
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
    signed_area: f64,
    raw_score: f64,
    previous_sign: i8,
    exhaustion: f64,
    reversal: f64,
    resumed: f64,
    forecast_shift: f64,
}

impl SolOracleImitation {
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
            signed_area: 0.0,
            raw_score: 0.0,
            previous_sign: 0,
            exhaustion: 0.0,
            reversal: 0.0,
            resumed: 0.0,
            forecast_shift: 0.0,
        }
    }
}

impl Strategy for SolOracleImitation {
    fn id(&self) -> &'static str {
        "sol-oracle-imitation"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for oracle imitation inputs",
            );
        };
        let underlying =
            (0.50 * features.coinbase + 0.35 * features.kraken + 0.15 * features.reference)
                .max(1e-12)
                .ln();
        let kalshi = logit(features.kalshi_mid);
        if features.spot_changed || features.reference_changed {
            self.underlying_fast.update(underlying);
            self.underlying_mid.update(underlying);
            self.underlying_slow.update(underlying);
        }
        if features.kalshi_changed {
            self.kalshi_fast.update(kalshi);
            self.kalshi_mid.update(kalshi);
            self.kalshi_slow.update(kalshi);
        }
        let uf = self.underlying_fast.value();
        let um = self.underlying_mid.value();
        let us = self.underlying_slow.value();
        let kf = self.kalshi_fast.value();
        let km = self.kalshi_mid.value();
        let ks = self.kalshi_slow.value();
        let uc = 0.60 * (uf - um) + 0.40 * (um - us);
        let kc = 0.60 * (kf - km) + 0.40 * (km - ks);
        let underlying_changed = features.spot_changed || features.reference_changed;
        let uv = if underlying_changed {
            self.underlying_velocity.update(uc, state.now_ns)
        } else {
            self.underlying_velocity.value()
        };
        let kv = if features.kalshi_changed {
            self.kalshi_velocity.update(kc, state.now_ns)
        } else {
            self.kalshi_velocity.value()
        };
        let ua = if underlying_changed {
            self.underlying_acceleration.update(uv, state.now_ns)
        } else {
            self.underlying_acceleration.value()
        };
        let ka = if features.kalshi_changed {
            self.kalshi_acceleration.update(kv, state.now_ns)
        } else {
            self.kalshi_acceleration.value()
        };
        if underlying_changed || features.kalshi_changed {
            self.signed_area = 0.99 * self.signed_area
                + signed_area_increment(self.previous_underlying, self.previous_kalshi, uc, kc);
            self.previous_underlying = uc;
            self.previous_kalshi = kc;
        }
        let phase_gap =
            circular_difference(phase_from_jet(uc, uv, 0.30), phase_from_jet(kc, kv, 0.30));

        let (route_envelope, sheaf_defect, route_coverage) = self
            .config
            .source_max_age_ms
            .contains_key("route-quotes")
            .then(|| state.sources.get("route-quotes"))
            .flatten()
            .and_then(|source| {
                if let SourceValue::Route {
                    best_margin,
                    defect,
                    ..
                } = &source.value
                {
                    let weight = freshness_weight(state, &self.config, "route-quotes");
                    (weight > 0.0).then_some((
                        *best_margin * weight,
                        *defect * weight,
                        "configured-route",
                    ))
                } else {
                    None
                }
            })
            .unwrap_or((0.0, 0.0, "neutral-no-route"));
        let (commitment, slot_phase) = self
            .config
            .source_max_age_ms
            .contains_key("solana-mainnet-rpc")
            .then(|| state.sources.get("solana-mainnet-rpc"))
            .flatten()
            .and_then(|source| {
                if let SourceValue::Rpc {
                    processed_slot,
                    finalized_slot,
                    commitment,
                    ..
                } = &source.value
                {
                    let weight = freshness_weight(state, &self.config, "solana-mainnet-rpc");
                    Some((
                        0.5 + weight
                            * (*commitment
                                / (1.0
                                    + processed_slot.saturating_sub(*finalized_slot) as f64
                                        / 64.0)
                                - 0.5),
                        weight * (*processed_slot % 32) as f64 / 32.0,
                    ))
                } else {
                    None
                }
            })
            .unwrap_or((0.5, 0.0));
        let transport = features.dispersion * 100.0 + features.book_pressure;
        let values = normalized_features(
            uc,
            kc,
            uv,
            kv,
            ua,
            ka,
            phase_gap,
            self.signed_area,
            features.signed_flow,
            transport,
            commitment,
            slot_phase,
            (underlying - us) - 0.35 * (kalshi - ks),
            route_envelope,
            sheaf_defect,
        );
        self.raw_score = fixed_score(&values);
        let gain = self.config.parameter("imitation_gain", 1.0);
        let target = self.raw_score.tanh();
        self.exhaustion = if self.previous_sign == 0 {
            0.0
        } else {
            (-(f64::from(self.previous_sign)) * (0.7 * ua + 0.4 * ka + 0.35 * uv + 0.2 * kv))
                .clamp(-4.0, 4.0)
        };
        self.reversal = (self.exhaustion + 0.5 * phase_gap.sin()
            - 0.25 * f64::from(self.previous_sign) * values[10])
            .clamp(-4.0, 4.0);
        self.resumed = if self.previous_sign == 0 {
            0.0
        } else {
            (f64::from(self.previous_sign) * self.raw_score - 0.5 * self.reversal).clamp(-4.0, 4.0)
        };
        if target.abs() > 0.05 {
            self.previous_sign = sign(target);
        }
        self.forecast_shift =
            gain * (0.45 * target + 0.04 * self.reversal.tanh() + 0.03 * self.resumed.tanh());
        let predicted_yes_mid =
            (features.kalshi_mid + self.forecast_shift.clamp(-0.20, 0.20)).clamp(1e-6, 1.0 - 1e-6);
        let feature_norm = values.iter().map(|value| value * value).sum::<f64>().sqrt();
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[1],
            (0.5 * features.dispersion + 0.001 * feature_norm).clamp(0.0, 0.04),
            format!(
                "fixed oracle imitation score={:.5}; phase_gap={phase_gap:.4}; feature_norm={feature_norm:.3}; exhaustion={:.4}; reversal={:.4}; resumed={:.4}; graph_coverage={route_coverage}; no live teacher",
                self.raw_score, self.exhaustion, self.reversal, self.resumed,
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
        self.raw_score.to_bits()
            ^ self.signed_area.to_bits()
            ^ self.exhaustion.to_bits()
            ^ self.reversal.to_bits()
            ^ self.resumed.to_bits()
            ^ self.forecast_shift.to_bits()
            ^ u64::from(self.previous_sign.unsigned_abs())
    }
}

#[cfg(test)]
mod tests {
    use super::{WEIGHTS, fixed_score, normalized_features};

    #[test]
    fn fixed_student_preserves_all_sixteen_blueprint_weights() {
        for (index, expected) in WEIGHTS.into_iter().enumerate() {
            let mut basis = [0.0; 16];
            basis[index] = 1.0;
            assert!((fixed_score(&basis) - expected).abs() < 1e-12);
        }
        assert!((fixed_score(&[1.0; 16]) - 1.65).abs() < 1e-12);
    }

    #[test]
    fn full_normalized_feature_vector_matches_the_supplied_student_basis() {
        let features = normalized_features(
            0.1,
            -0.2,
            0.3,
            -0.4,
            0.5,
            -0.6,
            std::f64::consts::PI / 6.0,
            0.7,
            8.0,
            -0.9,
            0.8,
            0.25,
            0.12,
            0.004,
            0.01,
        );
        let expected = [
            1.0,
            2.0,
            -1.0,
            0.6,
            -0.2,
            0.15,
            -0.06,
            0.5,
            3.0_f64.sqrt() / 2.0,
            0.7,
            0.16,
            -0.9,
            0.6,
            1.0,
            0.12,
            -0.05,
        ];
        for (actual, expected) in features.into_iter().zip(expected) {
            assert!((actual - expected).abs() < 1e-12);
        }
    }
}
