use crate::math::{CausalJet, FeatureTracker, structural_probability};
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::CausalMarketState;

pub struct BtcExecutionOwner {
    config: StrategyConfig,
    features: FeatureTracker,
    response_residual: f64,
    last_book_version: u64,
    residual_jet: CausalJet,
    projected_response: f64,
    absorption: f64,
}

impl BtcExecutionOwner {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            response_residual: 0.0,
            last_book_version: 0,
            residual_jet: CausalJet::new(0.28),
            projected_response: 0.0,
            absorption: 0.0,
        }
    }
}

impl Strategy for BtcExecutionOwner {
    fn id(&self) -> &'static str {
        "btc-execution-owner"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for execution response inputs",
            );
        };
        self.last_book_version = state.kalshi_book.version;
        let structural = structural_probability(state, &features);
        self.response_residual = structural - features.kalshi_mid;
        let penalty = self.config.parameter("execution_penalty", 0.002).max(0.0);
        let corrected =
            self.response_residual.signum() * (self.response_residual.abs() - penalty).max(0.0);
        let jet = if features.kalshi_changed || features.spot_changed || features.reference_changed
        {
            self.residual_jet.update(corrected, state.now_ns)
        } else {
            self.residual_jet.state()
        };
        if features.kalshi_changed && corrected.abs() > 1e-9 {
            self.absorption = (features.kalshi_return / corrected).clamp(-1.0, 2.0);
        }
        let seconds = self.config.horizons[0] as f64 / 1_000.0;
        let residual_path =
            corrected + jet.velocity * seconds + 0.5 * jet.acceleration * seconds.powi(2);
        self.projected_response = (1.0 - self.absorption.clamp(0.0, 1.0)) * residual_path
            - features.spread * corrected.signum();
        let predicted_yes_mid = (features.kalshi_mid + self.projected_response.clamp(-0.35, 0.35))
            .clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[0],
            0.0,
            format!(
                "executable response residual={:.5}; spread={:.5}; response_jet=(v={:.5},a={:.5}); absorption={:.3}; projected_response={:.5}",
                self.response_residual,
                features.spread,
                jet.velocity,
                jet.acceleration,
                self.absorption,
                self.projected_response,
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.response_residual = 0.0;
        self.last_book_version = 0;
        self.residual_jet = CausalJet::new(0.28);
        self.projected_response = 0.0;
        self.absorption = 0.0;
    }
    fn alpha_digest(&self) -> u64 {
        self.last_book_version
            ^ self.response_residual.to_bits()
            ^ self.projected_response.to_bits()
            ^ self.absorption.to_bits()
    }
}
