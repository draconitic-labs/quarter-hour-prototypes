use crate::math::{FeatureTracker, structural_probability};
use crate::{
    Strategy, StrategyConfig, make_catch_up_decision, make_settle_decision,
    prefer_lifecycle_decision,
};
use bot_domain::CausalMarketState;

pub struct BtcReferenceDislocation {
    config: StrategyConfig,
    features: FeatureTracker,
    last_dislocation: f64,
    last_adjustment: f64,
    official_samples: u32,
}

impl BtcReferenceDislocation {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            last_dislocation: 0.0,
            last_adjustment: 0.0,
            official_samples: 0,
        }
    }
}

impl Strategy for BtcReferenceDislocation {
    fn id(&self) -> &'static str {
        "btc-reference-dislocation"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for official reference inputs",
            );
        };
        self.last_dislocation = (features.reference / features.spot.max(1e-12)).ln();
        self.official_samples = state.reference_window_count.unwrap_or(0);
        let reference_weight = self.config.parameter("reference_weight", 1.35);
        let locked_weight = (f64::from(self.official_samples) / 60.0).clamp(0.0, 1.0);
        let adjustment = reference_weight * (20.0 + 40.0 * locked_weight) * self.last_dislocation;
        self.last_adjustment = adjustment;
        let settlement_probability = structural_probability(state, &features);
        // CatchUp is exclusively the short-horizon official/reference-versus-
        // spot dislocation response. Settlement geometry is valued below as a
        // separate Settle lifecycle and cannot manufacture a CatchUp candidate.
        let catch_up_probability =
            (features.kalshi_mid + adjustment.clamp(-0.12, 0.12)).clamp(1e-6, 1.0 - 1e-6);
        let coverage = if self.official_samples > 0 {
            "official final window"
        } else {
            "provisional reference"
        };
        let catch_up = make_catch_up_decision(
            &self.config,
            state,
            catch_up_probability,
            self.config.horizons[1],
            0.0,
            format!(
                "reference dislocation={:.6}; samples={}; coverage={coverage}; future executable bid follows exact official-average lead",
                self.last_dislocation, self.official_samples,
            ),
        );
        let settle = make_settle_decision(
            &self.config,
            state,
            settlement_probability,
            0.0,
            format!(
                "reference dislocation={:.6}; samples={}; coverage={coverage}; independent exact-reference Settle candidate; attributable model reserve=0",
                self.last_dislocation, self.official_samples
            ),
        );
        prefer_lifecycle_decision(catch_up, settle)
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.last_dislocation = 0.0;
        self.last_adjustment = 0.0;
        self.official_samples = 0;
    }
    fn alpha_digest(&self) -> u64 {
        self.last_dislocation.to_bits()
            ^ self.last_adjustment.to_bits()
            ^ u64::from(self.official_samples)
    }
}
