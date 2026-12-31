use crate::math::FeatureTracker;
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::CausalMarketState;

pub struct BtcDualClock {
    config: StrategyConfig,
    features: FeatureTracker,
    timing_weight: f64,
    clock_consistency: f64,
    raw_innovation: f64,
    innovation: f64,
    event_interval_ms: u64,
    receive_interval_ms: u64,
    receive_to_publication_ms: u64,
    publication_to_decision_ms: u64,
    causal_lead_lag: f64,
}

impl BtcDualClock {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            timing_weight: 0.0,
            clock_consistency: 0.5,
            raw_innovation: 0.0,
            innovation: 0.0,
            event_interval_ms: 0,
            receive_interval_ms: 0,
            receive_to_publication_ms: 0,
            publication_to_decision_ms: 0,
            causal_lead_lag: 0.0,
        }
    }
}

impl Strategy for BtcDualClock {
    fn id(&self) -> &'static str {
        "btc-dual-clock"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for dual-clock inputs",
            );
        };
        let fast_weight = self.config.parameter("fast_weight", 0.65).clamp(0.0, 1.0);
        let freshest = features.newest_spot_age_ms as f64;
        let stalest = features.oldest_spot_age_ms as f64;
        self.clock_consistency = match (
            features.spot_receive_interval_ms,
            features.spot_source_interval_ms,
        ) {
            (Some(receive_ms), Some(source_ms)) => {
                let divergence_ms = receive_ms.abs_diff(source_ms) as f64;
                (-divergence_ms / self.config.horizons[1].max(1) as f64).exp()
            }
            _ => 0.5,
        };
        self.receive_interval_ms = features.spot_receive_interval_ms.unwrap_or(0);
        self.event_interval_ms = features.spot_source_interval_ms.unwrap_or(0);
        let newest = ["coinbase-spot", "kraken-spot"]
            .into_iter()
            .filter_map(|id| state.sources.get(id).map(|source| (id, source)))
            .max_by_key(|(_, source)| source.received_at_ns);
        if let Some((id, source)) = newest {
            let published = state
                .source_publication_ns
                .get(id)
                .copied()
                .unwrap_or(source.received_at_ns);
            self.receive_to_publication_ms =
                published.saturating_sub(source.received_at_ns) / 1_000_000;
            self.publication_to_decision_ms = state.now_ns.saturating_sub(published) / 1_000_000;
        }
        self.causal_lead_lag = if self.event_interval_ms > 0 && self.receive_interval_ms > 0 {
            (self.receive_interval_ms as f64 - self.event_interval_ms as f64)
                / self.event_interval_ms.max(1) as f64
        } else {
            0.0
        }
        .clamp(-2.0, 2.0);
        // Admission delay can hide intervening source updates, while an
        // already-published state merely ages toward its slower response
        // horizon. Keeping the terms separate makes the publication clock a
        // forecast coordinate instead of relabeling total receive age.
        let admission_weight = (-(self.receive_to_publication_ms as f64)
            / self.config.horizons[0].max(1) as f64)
            .exp();
        let decision_age_weight = (-(self.publication_to_decision_ms as f64)
            / self.config.horizons[1].max(1) as f64)
            .exp();
        self.timing_weight = admission_weight
            * decision_age_weight
            * (1.0 / (1.0 + (stalest - freshest).max(0.0) / 1_000.0))
            * (0.5 + 0.5 * self.clock_consistency);
        if features.spot_changed || features.reference_changed {
            self.raw_innovation = fast_weight * features.spot_return
                + (1.0 - fast_weight) * features.reference_return;
        }
        self.innovation =
            self.timing_weight * self.raw_innovation * (1.0 - 0.25 * self.causal_lead_lag.abs());
        let predicted_yes_mid =
            (features.kalshi_mid + 120.0 * self.innovation).clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[0],
            0.0,
            format!(
                "dual-clock price innovation={:.6}; timing_weight={:.3}; clock_consistency={:.3}; event_interval={}ms; receive_interval={}ms; receive_to_publication={}ms; publication_to_decision={}ms; lead_lag={:.4}",
                self.innovation,
                self.timing_weight,
                self.clock_consistency,
                self.event_interval_ms,
                self.receive_interval_ms,
                self.receive_to_publication_ms,
                self.publication_to_decision_ms,
                self.causal_lead_lag,
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.timing_weight = 0.0;
        self.clock_consistency = 0.5;
        self.raw_innovation = 0.0;
        self.innovation = 0.0;
        self.event_interval_ms = 0;
        self.receive_interval_ms = 0;
        self.receive_to_publication_ms = 0;
        self.publication_to_decision_ms = 0;
        self.causal_lead_lag = 0.0;
    }
    fn alpha_digest(&self) -> u64 {
        self.timing_weight.to_bits()
            ^ self.clock_consistency.to_bits().rotate_left(7)
            ^ self.raw_innovation.to_bits().rotate_left(17)
            ^ self.innovation.to_bits().rotate_left(29)
            ^ self.causal_lead_lag.to_bits().rotate_left(41)
            ^ self.receive_to_publication_ms.rotate_left(11)
            ^ self.publication_to_decision_ms.rotate_left(23)
    }
}
