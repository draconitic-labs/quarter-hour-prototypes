#include "oracle/strategy/graph_geometry.hpp"
#include "oracle/math.hpp"

#include <array>

namespace oracle {

StrategySignal GraphGeometryStrategy::update(const Event&, const SharedState& s) {
    std::array<double, 4> costs{s.route_a, s.route_b, s.route_c, s.route_d};
    for (std::size_t i = 0; i < costs.size(); ++i) {
        if (costs[i] == 0.0) costs[i] = 0.002 * static_cast<double>(i + 1) + 0.001 * std::abs(s.native_price - s.cex_price);
    }
    const auto winner_it = std::min_element(costs.begin(), costs.end());
    const double winner = static_cast<double>(std::distance(costs.begin(), winner_it));
    const double envelope = *winner_it;
    const double second = [&]() {
        auto tmp = costs;
        std::sort(tmp.begin(), tmp.end());
        return tmp[1];
    }();
    const double route_margin = second - envelope;
    const double ef = envelope_fast_.update(envelope), es = envelope_slow_.update(envelope);
    const double tv = tension_fast_.update(s.cycle_tension), ts = tension_slow_.update(s.cycle_tension);
    const double envelope_velocity = envelope_velocity_.update(ef - es, s.recv_ns);
    const double tension_velocity = tension_velocity_.update(tv - ts, s.recv_ns);
    const double curvature = curvature_.update(envelope_velocity, s.recv_ns);
    const double route_switch = winner != previous_route_winner_ ? signum(s.transport_pressure + s.cycle_tension + s.native_return) : 0.0;
    previous_route_winner_ = winner;

    // A compact Hodge proxy: gradient is cross-venue level mismatch, curl is cycle tension,
    // harmonic pressure is the slowly persistent residual not explained by either.
    const double gradient = std::log(std::max(1e-9, s.native_price / std::max(1e-9, s.cex_price)));
    const double curl = s.cycle_tension;
    const double harmonic = s.transport_pressure - 0.5 * gradient - 0.4 * curl;
    holonomy_memory_ = 0.96 * holonomy_memory_ + 0.04 * (curl + s.sheaf_defect * signum(harmonic));
    const double dual_shadow = -envelope_velocity + 0.65 * route_margin * signum(s.transport_pressure);
    const double score = 4.0 * gradient + 2.2 * curl + 1.6 * harmonic + 1.4 * dual_shadow
        + 0.8 * route_switch + 0.55 * holonomy_memory_ - 0.45 * s.sheaf_defect * signum(gradient + curl);
    const double exhaustion = previous_sign_ == 0 ? 0.0 : clamp(-previous_sign_ * (2.1 * curvature + 1.2 * tension_velocity + 0.5 * route_switch), -4.0, 4.0);
    const double reversal = clamp(exhaustion + 0.9 * route_switch + 0.7 * curl - 0.4 * previous_sign_ * route_margin, -4.0, 4.0);
    const double resumed = previous_sign_ == 0 ? 0.0 : clamp(previous_sign_ * (score - reversal) + route_margin, -4.0, 4.0);
    const double target = std::tanh(0.66 * score + 0.48 * reversal + 0.22 * resumed);
    if (std::abs(target) > 0.05) previous_sign_ = static_cast<int>(signum(target));

    StrategySignal out;
    out.signed_target = target;
    out.directional_score = score;
    out.confidence = clamp(0.20 + 0.18 * std::abs(score) + 8.0 * route_margin - 0.18 * s.sheaf_defect, 0.0, 1.0);
    out.exhaustion = exhaustion;
    out.reversal = reversal;
    out.resumed_leg = resumed;
    out.horizon_seconds = clamp(0.7 + 12.0 * route_margin + 1.2 / (0.2 + std::abs(tension_velocity)), 0.2, 20.0);
    out.diagnostics = {{"tropical_envelope", envelope}, {"route_margin", route_margin}, {"route_winner", winner},
                       {"hodge_gradient", gradient}, {"hodge_curl", curl}, {"hodge_harmonic", harmonic},
                       {"holonomy_memory", holonomy_memory_}, {"dual_shadow", dual_shadow}};
    return out;
}

}  // namespace oracle
