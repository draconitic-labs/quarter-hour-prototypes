use crate::math::FeatureTracker;
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::{CausalMarketState, TargetDecision};

pub struct BtcOddsCatchup {
    config: StrategyConfig,
    features: FeatureTracker,
    fast_signal: f64,
    slow_signal: f64,
    fast_probability: f64,
    slow_probability: f64,
    selected_horizon: u64,
}

impl BtcOddsCatchup {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            fast_signal: 0.0,
            slow_signal: 0.0,
            fast_probability: 0.5,
            slow_probability: 0.5,
            selected_horizon: 0,
        }
    }
}

fn selection_utility(decision: &TargetDecision) -> i64 {
    decision.expected_net.raw()
}

impl Strategy for BtcOddsCatchup {
    fn id(&self) -> &'static str {
        "btc-odds-catchup"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for two-horizon odds inputs",
            );
        };
        let gain = self.config.parameter("catchup_gain", 1.4);
        if features.spot_changed {
            self.fast_signal = 170.0 * features.spot_return;
        }
        if features.reference_changed || features.spot_changed {
            self.slow_signal = 80.0 * features.reference_return
                + features.drift_per_second * self.config.horizons[1] as f64 / 1_000.0;
        }
        let fast_decay =
            (-(features.newest_spot_age_ms as f64) / self.config.horizons[0].max(1) as f64).exp();
        let reference_age_ms = state.sources["settlement-reference-state"].age_ms(state.now_ns);
        let slow_decay = (-(reference_age_ms as f64) / self.config.horizons[1].max(1) as f64).exp();
        self.fast_probability =
            (features.kalshi_mid + gain * fast_decay * self.fast_signal).clamp(1e-6, 1.0 - 1e-6);
        self.slow_probability =
            (features.kalshi_mid + gain * slow_decay * self.slow_signal).clamp(1e-6, 1.0 - 1e-6);
        let fast_seconds = self.config.horizons[0] as f64 / 1_000.0;
        let slow_seconds = self.config.horizons[1] as f64 / 1_000.0;
        let fast_risk = (2.0 * features.volatility_per_sqrt_second * fast_seconds.sqrt()
            + features.dispersion)
            .clamp(0.0, 0.05);
        let slow_risk = (2.0 * features.volatility_per_sqrt_second * slow_seconds.sqrt()
            + 0.5 * features.dispersion)
            .clamp(0.0, 0.05);
        let fast = make_catch_up_decision(
            &self.config,
            state,
            self.fast_probability,
            self.config.horizons[0],
            fast_risk,
            "fast odds candidate",
        );
        let slow = make_catch_up_decision(
            &self.config,
            state,
            self.slow_probability,
            self.config.horizons[1],
            slow_risk,
            "slow odds candidate",
        );
        let fast_utility = selection_utility(&fast);
        let slow_utility = selection_utility(&slow);
        let (mut selected_decision, selected) = if slow_utility > fast_utility {
            (slow, "slow")
        } else {
            (fast, "fast")
        };
        self.selected_horizon = selected_decision.horizon_ms;
        selected_decision.reason = format!(
            "two-horizon odds catch-up selected={selected}; fast_net_utility={fast_utility:.1}; slow_net_utility={slow_utility:.1}; {}",
            selected_decision.reason
        );
        selected_decision
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.fast_signal = 0.0;
        self.slow_signal = 0.0;
        self.fast_probability = 0.5;
        self.slow_probability = 0.5;
        self.selected_horizon = 0;
    }
    fn alpha_digest(&self) -> u64 {
        self.fast_signal.to_bits()
            ^ self.slow_signal.to_bits()
            ^ self.fast_probability.to_bits()
            ^ self.slow_probability.to_bits()
            ^ self.selected_horizon
    }
}
