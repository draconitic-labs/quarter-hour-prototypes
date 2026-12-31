#include "oracle/odds_controller.hpp"

#include <cassert>
#include <cmath>
#include <iostream>

int main() {
    oracle::OddsControllerConfig config;
    config.max_predicted_odds_move = 0.30;
    config.edge_scale = 0.025;
    oracle::OddsFirstController controller(config);

    oracle::SharedState state;
    state.book.yes_bid = 0.49;
    state.book.yes_ask = 0.51;
    state.book.no_bid = 0.49;
    state.book.no_ask = 0.51;
    state.native_return = 0.0020;
    state.cex_return = 0.0025;
    state.benchmark_return = 0.0015;

    oracle::StrategySignal evidence;
    evidence.signed_target = 0.8;
    evidence.directional_score = 2.0;
    evidence.reversal = 0.4;
    auto lead = controller.update(evidence, state);
    assert(lead.signed_target > 0.0);
    assert(lead.yes_edge > lead.no_edge);
    assert(lead.predicted_yes_bid > state.book.yes_ask);
    const double residual_before_catchup = lead.leader_residual;

    state.native_return = 0.0;
    state.cex_return = 0.0;
    state.benchmark_return = 0.0;
    state.kalshi_return = 0.75;
    state.book.yes_bid = 0.67;
    state.book.yes_ask = 0.69;
    state.book.no_bid = 0.31;
    state.book.no_ask = 0.33;
    auto caught_up = controller.update(evidence, state);
    assert(caught_up.leader_residual < residual_before_catchup);

    oracle::SharedState expensive = state;
    expensive.round_trip_cost = 0.80;
    oracle::OddsFirstController cost_controller(config);
    auto flat = cost_controller.update(evidence, expensive);
    assert(flat.signed_target == 0.0);
    assert(flat.yes_edge < 0.0 && flat.no_edge < 0.0);

    oracle::SharedState near_boundary;
    near_boundary.settlement_threshold = 150.0;
    near_boundary.benchmark_price = 150.0;
    near_boundary.settlement_value = 150.0;
    near_boundary.seconds_remaining = 8.0;
    near_boundary.market_duration_seconds = 900.0;
    oracle::OddsFirstController near_controller(config);
    auto near = near_controller.update(evidence, near_boundary);

    oracle::SharedState far_boundary = near_boundary;
    far_boundary.benchmark_price = 162.0;
    far_boundary.settlement_value = 162.0;
    oracle::OddsFirstController far_controller(config);
    auto far = far_controller.update(evidence, far_boundary);
    assert(near.boundary_sensitivity > far.boundary_sensitivity);

    oracle::SharedState explicit_surface;
    explicit_surface.book.yes_bid = 0.39;
    explicit_surface.book.yes_ask = 0.41;
    explicit_surface.book.no_bid = 0.59;
    explicit_surface.book.no_ask = 0.61;
    explicit_surface.has_future_yes_bid = true;
    explicit_surface.future_yes_bid = 0.72;
    explicit_surface.has_future_no_bid = true;
    explicit_surface.future_no_bid = 0.25;
    oracle::OddsFirstController explicit_controller(config);
    auto explicit_result = explicit_controller.update(evidence, explicit_surface);
    assert(std::abs(explicit_result.predicted_yes_bid - 0.72) < 1e-12);
    assert(std::abs(explicit_result.predicted_no_bid - 0.25) < 1e-12);
    assert(explicit_result.signed_target > 0.0);

    std::cout << "odds-first controller tests passed\n";
}
