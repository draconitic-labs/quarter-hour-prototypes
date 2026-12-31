use crate::math::{Ema, FeatureTracker, rao_blackwell_common_move};
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::CausalMarketState;
use market_data::FamilyAccumulator;

pub struct BtcFamilyFusion {
    config: StrategyConfig,
    features: FeatureTracker,
    accumulator: FamilyAccumulator,
    last_score: f64,
    last_disagreement: f64,
    coinbase_variance: Ema,
    kraken_variance: Ema,
    rao_blackwell_move: f64,
    rao_blackwell_variance: f64,
    rao_blackwell_uncertainty: f64,
    family_count: usize,
}

impl BtcFamilyFusion {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            accumulator: FamilyAccumulator::default(),
            last_score: 0.0,
            last_disagreement: 0.0,
            coinbase_variance: Ema::new(0.08),
            kraken_variance: Ema::new(0.08),
            rao_blackwell_move: 0.0,
            rao_blackwell_variance: 0.0,
            rao_blackwell_uncertainty: 0.0,
            family_count: 0,
        }
    }
}

impl Strategy for BtcFamilyFusion {
    fn id(&self) -> &'static str {
        "btc-family-fusion"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for family fusion inputs",
            );
        };
        if features.spot_changed || features.reference_changed {
            let aggregates = self.accumulator.aggregate(
                state
                    .sources
                    .values()
                    .filter(|source| {
                        self.config
                            .source_max_age_ms
                            .contains_key(&source.source_id)
                    })
                    .cloned(),
                state.now_ns,
                5_000,
            );
            self.family_count = aggregates.len();
            let cap = self.config.parameter("family_cap", 1.5).max(1e-6);
            let mut family_values: Vec<f64> = aggregates
                .iter()
                .map(|item| (item.innovation * item.freshness_weight).clamp(-cap, cap))
                .collect();
            family_values.sort_by(f64::total_cmp);
            let family_innovation = if family_values.is_empty() {
                0.0
            } else {
                family_values[family_values.len() / 2]
            };
            let mut deviations: Vec<f64> = family_values
                .iter()
                .map(|value| (value - family_innovation).abs())
                .collect();
            deviations.sort_by(f64::total_cmp);
            let robust_mad = if deviations.is_empty() {
                0.0
            } else {
                deviations[deviations.len() / 2]
            };
            self.last_disagreement =
                aggregates.iter().map(|item| item.disagreement).sum::<f64>() + 1.4826 * robust_mad;
            if features.coinbase_return != 0.0 {
                self.coinbase_variance
                    .update(features.coinbase_return * features.coinbase_return);
            }
            if features.kraken_return != 0.0 {
                self.kraken_variance
                    .update(features.kraken_return * features.kraken_return);
            }
            let rb = rao_blackwell_common_move(
                features.coinbase_return,
                features.kraken_return,
                self.coinbase_variance.value().max(1e-10),
                self.kraken_variance.value().max(1e-10),
            );
            self.rao_blackwell_move = rb.conditional_mean;
            self.rao_blackwell_variance = rb.conditional_variance;
            let penalty = self.config.parameter("disagreement_penalty", 0.5).max(0.0);
            let direct_innovation = 100.0 * self.rao_blackwell_move
                + 70.0 * features.reference_return
                + 0.08 * features.signed_flow;
            let fusion_denominator =
                1.0 + penalty * (self.last_disagreement + features.dispersion * 1_000.0);
            self.last_score = (direct_innovation + family_innovation) / fusion_denominator;
            // Around zero, 0.25*tanh(100*move) has local odds sensitivity 25.
            // Propagate the conditional standard deviation through that same
            // live response map, after the robust fusion denominator. The
            // resulting probability/contract uncertainty is then quantity-
            // scaled by the shared candidate contract rather than appearing
            // only in explanation text.
            let variance_scale = self
                .config
                .parameter("rao_blackwell_variance_scale", 1.0)
                .max(0.0);
            self.rao_blackwell_uncertainty =
                (variance_scale * 25.0 * self.rao_blackwell_variance.max(0.0).sqrt()
                    / fusion_denominator)
                    .clamp(0.0, 0.04);
        }
        let predicted_yes_mid =
            (features.kalshi_mid + 0.25 * self.last_score.tanh()).clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[1],
            self.rao_blackwell_uncertainty,
            format!(
                "family median fusion score={:.5}; disagreement={:.5}; families={}; rao_blackwell_move={:.7}; conditional_variance={:.9}; conditional_uncertainty={:.7}/contract",
                self.last_score,
                self.last_disagreement,
                self.family_count,
                self.rao_blackwell_move,
                self.rao_blackwell_variance,
                self.rao_blackwell_uncertainty,
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.accumulator = FamilyAccumulator::default();
        self.last_score = 0.0;
        self.last_disagreement = 0.0;
        self.coinbase_variance = Ema::new(0.08);
        self.kraken_variance = Ema::new(0.08);
        self.rao_blackwell_move = 0.0;
        self.rao_blackwell_variance = 0.0;
        self.rao_blackwell_uncertainty = 0.0;
        self.family_count = 0;
    }
    fn alpha_digest(&self) -> u64 {
        self.last_score.to_bits()
            ^ self.last_disagreement.to_bits()
            ^ self.rao_blackwell_move.to_bits()
            ^ self.rao_blackwell_variance.to_bits()
            ^ self.rao_blackwell_uncertainty.to_bits()
            ^ u64::try_from(self.family_count).unwrap_or(u64::MAX)
    }
}
