#include "oracle/strategy/oracle_imitation.hpp"
#include "oracle/math.hpp"

#include <numeric>

namespace oracle {

StrategySignal OracleImitationStrategy::update(const Event& e, const SharedState& s) {
    const double u = std::log(std::max(1e-9, 0.5 * s.native_price + 0.35 * s.cex_price + 0.15 * s.benchmark_price));
    const double k = safe_logit(s.book.yes_mid());
    const double uf = u_fast_.update(u), um = u_mid_.update(u), us = u_slow_.update(u);
    const double kf = k_fast_.update(k), km = k_mid_.update(k), ks = k_slow_.update(k);
    const double uc = 0.6 * (uf - um) + 0.4 * (um - us);
    const double kc = 0.6 * (kf - km) + 0.4 * (km - ks);
    const double uv = u_vel_.update(uc, s.recv_ns), kv = k_vel_.update(kc, s.recv_ns);
    const double ua = u_acc_.update(uv, s.recv_ns), ka = k_acc_.update(kv, s.recv_ns);
    area_ = 0.99 * area_ + signed_area_increment(previous_u_, previous_k_, uc, kc);
    previous_u_ = uc; previous_k_ = kc;
    const double phase_gap = circular_difference(phase_from_jet(uc, uv, 0.3), phase_from_jet(kc, kv, 0.3));
    const double route_envelope = std::min(std::min(s.route_a, s.route_b), std::min(s.route_c, s.route_d));
    std::array<double, N> f{
        1.0, clamp(uc * 20.0, -4.0, 4.0), clamp(kc * 5.0, -4.0, 4.0), clamp(uv * 2.0, -4.0, 4.0),
        clamp(kv * 0.5, -4.0, 4.0), clamp(ua * 0.3, -4.0, 4.0), clamp(ka * 0.1, -4.0, 4.0),
        std::sin(phase_gap), std::cos(phase_gap), clamp(area_, -4.0, 4.0),
        clamp((s.buy_flow - s.sell_flow) * 0.02, -4.0, 4.0),
        clamp(s.cycle_tension * 2.0 + s.transport_pressure, -4.0, 4.0),
        clamp((s.inclusion_probability - 0.5) * 2.0 - s.account_conflict, -4.0, 4.0),
        std::sin(2.0 * 3.14159265358979323846 * s.slot_phase),
        clamp((u - us) - 0.35 * (k - ks), -4.0, 4.0),
        clamp(-route_envelope * 10.0 - s.sheaf_defect, -4.0, 4.0)
    };

    // Delayed teacher labels are consumed only after they arrive as ordinary events. The teacher itself is
    // explicitly noncausal and must never be connected to a live process.
    if (e.get("kind") == "teacher_target" && e.has("target")) {
        const double y = clamp(e.number("target"), -1.0, 1.0);
        const double pred = std::tanh(std::inner_product(weights_.begin(), weights_.end(), last_features_.begin(), 0.0));
        const double grad = (pred - y) * (1.0 - pred * pred);
        for (std::size_t i = 0; i < N; ++i) weights_[i] -= learning_rate_ * grad * last_features_[i];
    }

    const double raw = std::inner_product(weights_.begin(), weights_.end(), f.begin(), 0.0);
    const double target = std::tanh(raw);
    const double exhaustion = previous_sign_ == 0 ? 0.0 : clamp(-previous_sign_ * (0.7 * ua + 0.4 * ka + 0.35 * uv + 0.2 * kv), -4.0, 4.0);
    const double reversal = clamp(exhaustion + 0.5 * std::sin(phase_gap) - 0.25 * previous_sign_ * f[10], -4.0, 4.0);
    const double resumed = previous_sign_ == 0 ? 0.0 : clamp(previous_sign_ * raw - 0.5 * reversal, -4.0, 4.0);
    if (std::abs(target) > 0.05) previous_sign_ = static_cast<int>(signum(target));
    last_features_ = f;

    StrategySignal out;
    out.signed_target = target;
    out.directional_score = raw;
    out.confidence = clamp(0.18 + 0.28 * std::abs(target) + 0.10 * std::abs(phase_gap) + 0.06 * std::abs(area_), 0.0, 1.0);
    out.exhaustion = exhaustion;
    out.reversal = reversal;
    out.resumed_leg = resumed;
    out.horizon_seconds = clamp(0.4 + 5.0 / (0.3 + std::abs(uv) + std::abs(kv)), 0.15, 18.0);
    out.diagnostics = {{"student_raw", raw}, {"phase_gap", phase_gap}, {"signed_area", area_},
                       {"underlying_velocity", uv}, {"kalshi_velocity", kv}, {"feature_norm", std::sqrt(std::inner_product(f.begin(), f.end(), f.begin(), 0.0))}};
    return out;
}

}  // namespace oracle
