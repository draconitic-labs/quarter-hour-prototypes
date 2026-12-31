use std::collections::VecDeque;

use crate::math::{FeatureTracker, RecursiveLeastSquares, logit, structural_probability};
use crate::{Strategy, StrategyConfig, make_direct_catch_up_decision};
use bot_domain::{CausalMarketState, Outcome, TargetDecision};

const FEATURE_COUNT: usize = 6;
const MAX_PENDING: usize = 5_000;
const INITIAL_ERROR_VARIANCE: f64 = 0.01;

#[derive(Debug, Clone)]
struct FrozenForecast {
    maturity_ns: u64,
    origin_yes_bid: f64,
    features: [f64; FEATURE_COUNT],
    model: usize,
}

fn inverse_logit(value: f64) -> f64 {
    1.0 / (1.0 + (-value.clamp(-30.0, 30.0)).exp())
}

fn fallback_change(model: usize, features: &[f64; FEATURE_COUNT]) -> f64 {
    let response = if model == 0 { 0.32 } else { 0.70 };
    response * features[1] + 0.004 * features[2] + 0.003 * features[3]
}

fn learned_weight(updates: u64, error_variance: f64) -> f64 {
    let updates = updates as f64;
    let support = updates / (updates + FEATURE_COUNT as f64);
    let calibration =
        (INITIAL_ERROR_VARIANCE / error_variance.max(INITIAL_ERROR_VARIANCE)).clamp(0.0, 1.0);
    (support * calibration).clamp(0.0, 1.0)
}

fn prospective_bids(current_yes_bid: f64, spread: f64, change: f64) -> (f64, f64) {
    let current_yes_bid = current_yes_bid.clamp(0.001, 0.999);
    let probability = inverse_logit(logit(current_yes_bid) + change);
    (
        (probability - 0.35 * spread).clamp(0.001, 0.999),
        (1.0 - probability - 0.35 * spread).clamp(0.001, 0.999),
    )
}

pub struct DogeLeanForecaster {
    config: StrategyConfig,
    features: FeatureTracker,
    models: [RecursiveLeastSquares<FEATURE_COUNT>; 2],
    pending: [VecDeque<FrozenForecast>; 2],
    error_variance: [f64; 2],
    response_forecasts: [f64; 2],
    future_bids: [(f64, f64); 2],
    learned_weights: [f64; 2],
    selected_horizon: u64,
}

impl DogeLeanForecaster {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            // These forgetting factors and the diagonal 80 covariance are the
            // supplied lean-source constants, not newly tuned decorations.
            models: [
                RecursiveLeastSquares::new(0.995, 80.0),
                RecursiveLeastSquares::new(0.998, 80.0),
            ],
            pending: [VecDeque::new(), VecDeque::new()],
            error_variance: [INITIAL_ERROR_VARIANCE; 2],
            response_forecasts: [0.0; 2],
            future_bids: [(0.5, 0.5); 2],
            learned_weights: [0.0; 2],
            selected_horizon: 0,
        }
    }

    fn mature(&mut self, now_ns: u64, current_yes_bid: f64) {
        for model in 0..self.pending.len() {
            while self.pending[model]
                .front()
                .is_some_and(|pending| pending.maturity_ns <= now_ns)
            {
                let pending = self.pending[model].pop_front().expect("front checked");
                let target = logit(current_yes_bid.clamp(0.001, 0.999))
                    - logit(pending.origin_yes_bid.clamp(0.001, 0.999));
                let prediction = self.models[pending.model].predict(&pending.features);
                let error = target - prediction;
                self.models[pending.model].update(&pending.features, target);
                self.error_variance[pending.model] =
                    0.97 * self.error_variance[pending.model] + 0.03 * error * error;
            }
        }
    }

    fn pending_len(&self) -> usize {
        self.pending.iter().map(VecDeque::len).sum()
    }
}

impl Strategy for DogeLeanForecaster {
    fn id(&self) -> &'static str {
        "doge-lean-forecaster"
    }

    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for DOGE constituent inputs",
            );
        };
        let Some(yes_bid) = state.kalshi_book.best_wire_bid(Outcome::Yes) else {
            return TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for executable DOGE Kalshi bid",
            );
        };
        let Some(yes_ask) = state.kalshi_book.best_wire_ask(Outcome::Yes) else {
            return TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for executable DOGE Kalshi ask",
            );
        };
        let current_yes_bid = yes_bid.price.as_f64();
        let spread = (yes_ask.price.as_f64() - current_yes_bid).max(0.001);
        self.mature(state.now_ns, current_yes_bid);

        let fair_probability = structural_probability(state, &features);
        let agreement = (1.0 - features.dispersion / 0.02).clamp(0.0, 1.0);
        let response_features = [
            1.0,
            (logit(fair_probability) - logit(features.kalshi_mid)).clamp(-5.0, 5.0),
            (features.reference_return * 1_000.0).clamp(-5.0, 5.0),
            features.book_pressure.clamp(-1.0, 1.0),
            (features.signed_flow * 1e-5).clamp(-2.0, 2.0),
            agreement,
        ];
        let gain = self.config.parameter("lean_gain", 0.9);
        let mut decisions = Vec::with_capacity(2);
        for model in 0..2 {
            let learned = self.models[model].predict(&response_features);
            let fallback = fallback_change(model, &response_features);
            self.learned_weights[model] =
                learned_weight(self.models[model].updates(), self.error_variance[model]);
            let change = gain
                * (self.learned_weights[model] * learned
                    + (1.0 - self.learned_weights[model]) * fallback);
            self.response_forecasts[model] = change.clamp(-1.5, 1.5);
            self.future_bids[model] =
                prospective_bids(current_yes_bid, spread, self.response_forecasts[model]);
            let horizon_ms = self.config.horizons[model];
            decisions.push(make_direct_catch_up_decision(
                &self.config,
                state,
                self.future_bids[model].0,
                self.future_bids[model].1,
                horizon_ms,
                0.0,
                format!("DOGE lean RLS horizon={horizon_ms}ms"),
            ));
            self.pending[model].push_back(FrozenForecast {
                maturity_ns: state
                    .now_ns
                    .saturating_add(horizon_ms.saturating_mul(1_000_000)),
                origin_yes_bid: current_yes_bid,
                features: response_features,
                model,
            });
        }
        for queue in &mut self.pending {
            while queue.len() > MAX_PENDING / 2 {
                queue.pop_front();
            }
        }
        let mut selected = if decisions[1].expected_net.raw() > decisions[0].expected_net.raw() {
            decisions.swap_remove(1)
        } else {
            decisions.swap_remove(0)
        };
        self.selected_horizon = selected.horizon_ms;
        selected.reason = format!(
            "DOGE lean constituent RLS; features=[fair_residual={:.6},reference_lead={:.6},pressure={:.4},flow={:.6},agreement={agreement:.4}]; fast_change={:.6}; slow_change={:.6}; fast_bids=({:.6},{:.6}); slow_bids=({:.6},{:.6}); updates=({},{}); learned_weights=({:.4},{:.4}); error_std=({:.6},{:.6}); pending={}; selected={}ms; attributable_candidate_uncertainty=0; {}",
            response_features[1],
            response_features[2],
            response_features[3],
            response_features[4],
            self.response_forecasts[0],
            self.response_forecasts[1],
            self.future_bids[0].0,
            self.future_bids[0].1,
            self.future_bids[1].0,
            self.future_bids[1].1,
            self.models[0].updates(),
            self.models[1].updates(),
            self.learned_weights[0],
            self.learned_weights[1],
            self.error_variance[0].sqrt(),
            self.error_variance[1].sqrt(),
            self.pending_len(),
            self.selected_horizon,
            selected.reason,
        );
        selected
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }

    fn reset_interval(&mut self) {
        *self = Self::new(self.config.clone());
    }

    fn alpha_digest(&self) -> u64 {
        self.response_forecasts
            .iter()
            .chain(self.future_bids.iter().flat_map(|(yes, no)| [yes, no]))
            .fold(self.selected_horizon, |digest, value| {
                digest ^ value.to_bits()
            })
            ^ self.models[0].updates()
            ^ self.models[1].updates().rotate_left(17)
            ^ self.learned_weights[0].to_bits().rotate_left(7)
            ^ self.learned_weights[1].to_bits().rotate_left(29)
            ^ u64::try_from(self.pending_len()).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::{fallback_change, learned_weight, prospective_bids};

    #[test]
    fn supplied_lean_fallback_coefficients_are_exact_goldens() {
        let features = [1.0, 0.25, -0.5, 0.4, 1.0, 0.8];
        assert!((fallback_change(0, &features) - 0.0792).abs() < 1e-12);
        assert!((fallback_change(1, &features) - 0.1742).abs() < 1e-12);
    }

    #[test]
    fn supplied_prospective_bid_transform_is_two_sided() {
        let (yes, no) = prospective_bids(0.49, 0.02, 0.2);
        assert!((yes - 0.532_913_559_400_954_6).abs() < 1e-12);
        assert!((no - 0.453_086_440_599_045_35).abs() < 1e-12);
    }

    #[test]
    fn learned_weight_is_smoothly_supported_and_penalizes_prediction_error() {
        assert_eq!(learned_weight(0, 0.01), 0.0);
        assert!(learned_weight(12, 0.01) > learned_weight(1, 0.01));
        assert!(learned_weight(12, 0.04) < learned_weight(12, 0.01));
        assert!(learned_weight(u64::MAX, 0.01) <= 1.0);
    }
}
