#pragma once

#include "oracle/math.hpp"
#include "oracle/state.hpp"

#include <algorithm>
#include <cmath>

namespace oracle {

struct OddsControllerConfig {
    bool enabled{true};
    double max_predicted_odds_move{0.28};
    double edge_scale{0.025};
    double strategy_weight{0.78};
    double leader_weight{0.92};
    double reversal_weight{0.32};
    double residual_decay{0.90};
    double kalshi_catchup_gain{0.82};
    double extra_cost{0.0};
};

class OddsFirstController {
public:
    explicit OddsFirstController(OddsControllerConfig config = {}) : config_(config) {}

    StrategySignal update(const StrategySignal& evidence, const SharedState& state) {
        if (!config_.enabled) return evidence;

        // Faster upstream state is evidence for how Kalshi odds should move. The
        // return scales are deliberately bounded so one malformed source event
        // cannot dominate every other lane.
        const double upstream_return =
            0.44 * state.cex_return + 0.34 * state.native_return +
            0.16 * state.benchmark_return + 0.06 * state.stablecoin_basis;
        const double source_impulse = std::tanh(95.0 * upstream_return);
        const double strategy_impulse = std::tanh(evidence.directional_score);
        const double upstream_impulse = 0.58 * strategy_impulse + 0.42 * source_impulse;
        const double kalshi_catchup = std::tanh(2.2 * state.kalshi_return);
        leader_residual_ = clamp(config_.residual_decay * leader_residual_ + upstream_impulse -
                                     config_.kalshi_catchup_gain * kalshi_catchup,
                                 -3.0, 3.0);

        const double boundary = boundary_sensitivity(state);
        const double turn_impulse = std::tanh(evidence.reversal + 0.45 * evidence.resumed_leg -
                                              0.20 * evidence.exhaustion);
        const double latent_move = config_.strategy_weight * strategy_impulse +
                                   config_.leader_weight * std::tanh(leader_residual_) +
                                   config_.reversal_weight * turn_impulse;
        const double modeled_delta = clamp(config_.max_predicted_odds_move * boundary *
                                               std::tanh(latent_move),
                                           -0.45, 0.45);

        const double modeled_yes_bid = clamp(state.book.yes_bid + modeled_delta, 0.0, 1.0);
        const double modeled_no_bid = clamp(state.book.no_bid - modeled_delta, 0.0, 1.0);
        const double predicted_yes_bid =
            state.has_future_yes_bid ? state.future_yes_bid : modeled_yes_bid;
        const double predicted_no_bid =
            state.has_future_no_bid ? state.future_no_bid : modeled_no_bid;

        // Entry ask to future executable bid already includes the spread. Only
        // additional fee/slippage/queue costs are subtracted here.
        const double execution_cost = std::max(0.0, state.explicit_execution_cost()) +
                                      std::max(0.0, config_.extra_cost);
        const double yes_edge = predicted_yes_bid - state.book.yes_ask - execution_cost;
        const double no_edge = predicted_no_bid - state.book.no_ask - execution_cost;

        double target = 0.0;
        const double best_edge = std::max(yes_edge, no_edge);
        if (best_edge > 0.0) {
            const double scale = std::max(1e-6, config_.edge_scale);
            const double magnitude = clamp(std::tanh(best_edge / scale), 0.0, 1.0);
            if (yes_edge > no_edge) target = magnitude;
            else if (no_edge > yes_edge) target = -magnitude;
            else target = signum(latent_move) * magnitude;
        }

        StrategySignal output = evidence;
        output.signed_target = target;
        output.predicted_yes_bid = predicted_yes_bid;
        output.predicted_no_bid = predicted_no_bid;
        output.yes_edge = yes_edge;
        output.no_edge = no_edge;
        output.leader_residual = leader_residual_;
        output.boundary_sensitivity = boundary;
        output.diagnostics["raw_strategy_target"] = evidence.signed_target;
        output.diagnostics["upstream_impulse"] = upstream_impulse;
        output.diagnostics["kalshi_catchup"] = kalshi_catchup;
        output.diagnostics["leader_residual"] = leader_residual_;
        output.diagnostics["boundary_sensitivity"] = boundary;
        output.diagnostics["predicted_yes_bid"] = predicted_yes_bid;
        output.diagnostics["predicted_no_bid"] = predicted_no_bid;
        output.diagnostics["yes_edge"] = yes_edge;
        output.diagnostics["no_edge"] = no_edge;
        output.diagnostics["execution_cost"] = execution_cost;
        return output;
    }

    double residual() const { return leader_residual_; }

private:
    static double boundary_sensitivity(const SharedState& state) {
        if (!(state.settlement_threshold > 0.0) || !(state.market_duration_seconds > 0.0)) {
            return 1.0;
        }
        const double tau = clamp(state.seconds_remaining / state.market_duration_seconds,
                                 1e-4, 1.0);
        const double reference = state.reference_price();
        double pivot = state.settlement_threshold;
        double effective_tau = tau;
        if (state.settlement_mode == "average" && state.required_remaining_mean > 0.0) {
            pivot = state.required_remaining_mean;
            if (state.observations_total > 0.0 && state.observations_remaining > 0.0) {
                effective_tau = clamp(state.observations_remaining / state.observations_total,
                                      1e-4, 1.0);
            }
        }
        const double base_scale = std::max(0.10, 0.003 * std::abs(reference));
        const double uncertainty_scale = base_scale * std::sqrt(effective_tau + 0.02);
        const double normalized_distance =
            std::abs(reference - pivot) / std::max(1e-9, uncertainty_scale);
        const double near_boundary = std::exp(-0.5 * normalized_distance * normalized_distance);
        const double late_near_gain = 1.0 / std::sqrt(effective_tau + 0.03);
        const double far_saturation = 0.35 + 0.65 * effective_tau;
        return clamp(far_saturation * (1.0 - near_boundary) +
                         late_near_gain * near_boundary,
                     0.20, 4.0);
    }

    OddsControllerConfig config_;
    double leader_residual_{0.0};
};

}  // namespace oracle
