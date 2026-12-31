use crate::math::{Ema, FeatureTracker};
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::{CausalMarketState, SourceValue};

pub struct SolLiquidityGraph {
    config: StrategyConfig,
    features: FeatureTracker,
    gradient: Ema,
    route_margin: f64,
    defect: f64,
    tension: f64,
    best_branch: &'static str,
    forecast_shift: f64,
}

impl SolLiquidityGraph {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            gradient: Ema::new(0.22),
            route_margin: 0.0,
            defect: 0.0,
            tension: 0.0,
            best_branch: "none",
            forecast_shift: 0.0,
        }
    }
}

impl Strategy for SolLiquidityGraph {
    fn id(&self) -> &'static str {
        "sol-liquidity-graph"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for liquidity graph inputs",
            );
        };
        let venue_gradient = (features.coinbase / features.kraken.max(1e-12)).ln();
        let smoothed_gradient = if features.spot_changed {
            self.gradient.update(venue_gradient)
        } else {
            self.gradient.value()
        };
        // There is no configured route-depth producer for this profile. Its
        // honest reduced graph therefore contains only the three real price
        // nodes (Coinbase, Kraken, official/provisional reference). We do not
        // consume a synthetic `route-quotes` value or claim route capacity.
        let spot_quote = |id: &str| {
            state
                .sources
                .get(id)
                .and_then(|source| match &source.value {
                    SourceValue::Spot {
                        price, bid, ask, ..
                    } => Some((*price, bid.unwrap_or(*price), ask.unwrap_or(*price))),
                    _ => None,
                })
        };
        let Some((coinbase, coinbase_bid, coinbase_ask)) = spot_quote("coinbase-spot") else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "reduced liquidity graph missing Coinbase node",
            );
        };
        let Some((kraken, kraken_bid, kraken_ask)) = spot_quote("kraken-spot") else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "reduced liquidity graph missing Kraken node",
            );
        };
        let coinbase_branch = (coinbase / features.reference.max(1e-12)).ln();
        let kraken_branch = (kraken / features.reference.max(1e-12)).ln();
        let (best, second, branch) = if coinbase_branch >= kraken_branch {
            (coinbase_branch, kraken_branch, "coinbase-reference")
        } else {
            (kraken_branch, coinbase_branch, "kraken-reference")
        };
        self.best_branch = branch;
        self.route_margin = best - second;
        // Directed executable-quote cycle. A non-zero value is a measured
        // compatibility defect caused by spreads/dislocation, not a made-up
        // DEX route or fictitious liquidity source.
        self.defect = ((coinbase_bid / features.reference.max(1e-12)).ln()
            + (features.reference / kraken_ask.max(1e-12)).ln()
            + (kraken_bid / coinbase_ask.max(1e-12)).ln())
        .abs();
        let envelope = best / (1.0 + 20.0 * self.defect);
        self.tension = smoothed_gradient + envelope;
        let graph_gain = self.config.parameter("graph_gain", 1.2);
        let score = graph_gain * 80.0 * self.tension / (1.0 + 20.0 * self.defect);
        self.forecast_shift = 0.10 * score.tanh();
        let predicted_yes_mid = (features.kalshi_mid + self.forecast_shift).clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[1],
            (0.5 * features.dispersion + self.defect.min(0.03)).clamp(0.0, 0.04),
            format!(
                "liquidity graph tension={:.6}; tropical_best={best:.6}; tropical_second={second:.6}; branch={}; margin={:.6}; executable_cycle_defect={:.6}; coverage=reduced-constituent-no-route-capacity",
                self.tension, self.best_branch, self.route_margin, self.defect
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.gradient = Ema::new(0.22);
        self.route_margin = 0.0;
        self.defect = 0.0;
        self.tension = 0.0;
        self.best_branch = "none";
        self.forecast_shift = 0.0;
    }
    fn alpha_digest(&self) -> u64 {
        self.tension.to_bits()
            ^ self.route_margin.to_bits()
            ^ self.defect.to_bits()
            ^ self.forecast_shift.to_bits()
            ^ self
                .best_branch
                .bytes()
                .fold(0, |digest, byte| digest ^ u64::from(byte))
    }
}
