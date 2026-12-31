#include "oracle/strategy/corrected_transfer.hpp"
#include "oracle/math.hpp"

namespace oracle {

StrategySignal CorrectedTransferStrategy::update(const Event&, const SharedState& s) {
    const double u = std::log(std::max(1e-9, 0.45 * s.native_price + 0.40 * s.cex_price + 0.15 * s.benchmark_price));
    const double k = safe_logit(s.book.yes_mid());
    const double uf = u_fast_.update(u), um = u_mid_.update(u), us = u_slow_.update(u);
    const double kf = k_fast_.update(k), km = k_mid_.update(k), ks = k_slow_.update(k);
    const double u_centered = 0.65 * (uf - um) + 0.35 * (um - us);
    const double k_centered = 0.65 * (kf - km) + 0.35 * (km - ks);
    const double uv = u_vel_.update(u_centered, s.recv_ns);
    const double kv = k_vel_.update(k_centered, s.recv_ns);
    const double ua = u_acc_.update(uv, s.recv_ns);
    const double ka = k_acc_.update(kv, s.recv_ns);
    const double phase_u = phase_from_jet(u_centered, uv, 0.25);
    const double phase_k = phase_from_jet(k_centered, kv, 0.25);
    const double phase_gap = circular_difference(phase_u, phase_k);
    signed_area_ = 0.985 * signed_area_ + signed_area_increment(previous_u_centered_, previous_k_centered_, u_centered, k_centered);
    previous_u_centered_ = u_centered;
    previous_k_centered_ = k_centered;

    // The response residual is evidence, not permission.
    const double response_residual = clamp(8.0 * ((u - us) - 0.35 * (k - ks)), -3.0, 3.0);
    const double dual_momentum = 2.6 * uv + 1.8 * kv + 0.75 * (uv - kv);
    const double curvature = 0.32 * ua + 0.22 * ka;
    const double phase_term = 0.65 * std::sin(phase_gap) + 0.18 * signed_area_;
    const double score = dual_momentum + curvature + response_residual + phase_term;
    const int sign = static_cast<int>(signum(score));
    const double exhaustion = previous_sign_ == 0 ? 0.0 : clamp(-previous_sign_ * (1.4 * ua + 1.0 * ka + 0.6 * dual_momentum), -4.0, 4.0);
    const double reversal = clamp(exhaustion + (sign != 0 && previous_sign_ != 0 && sign != previous_sign_ ? 1.25 * sign : 0.0), -4.0, 4.0);
    const double resumed = previous_sign_ == 0 ? 0.0 : clamp(previous_sign_ * dual_momentum - 0.5 * exhaustion, -4.0, 4.0);
    const double target = std::tanh(0.70 * score + 0.55 * reversal + 0.25 * resumed);
    if (std::abs(target) > 0.05) previous_sign_ = static_cast<int>(signum(target));
    previous_u_velocity_ = uv;
    previous_k_velocity_ = kv;

    StrategySignal out;
    out.signed_target = target;
    out.directional_score = score;
    out.confidence = clamp(0.25 + 0.22 * std::abs(score) + 0.12 * std::abs(phase_term), 0.0, 1.0);
    out.exhaustion = exhaustion;
    out.reversal = reversal;
    out.resumed_leg = resumed;
    out.horizon_seconds = clamp(1.0 + 8.0 / (1.0 + std::abs(uv) + std::abs(kv)), 0.2, 15.0);
    out.diagnostics = {{"underlying_velocity", uv}, {"kalshi_velocity", kv}, {"underlying_acceleration", ua},
                       {"kalshi_acceleration", ka}, {"phase_gap", phase_gap}, {"signed_area", signed_area_},
                       {"response_residual", response_residual}};
    return out;
}

}  // namespace oracle
