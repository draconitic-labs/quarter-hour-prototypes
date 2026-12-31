#include "oracle/strategy/marked_flow.hpp"
#include "oracle/math.hpp"

namespace oracle {

StrategySignal MarkedFlowStrategy::update(const Event& e, const SharedState& s) {
    const auto kind = e.get("kind");
    const auto lane = e.get("lane");
    const auto side = e.get("side");
    const double mark = std::log1p(std::max(0.0, e.number("mark", e.number("qty", 0.0))));
    if ((kind == "trade" || kind == "swap" || kind == "flow") && side == "buy") {
        if (lane == "native") native_buy_.update(s.recv_ns, mark); else cex_buy_.update(s.recv_ns, mark);
    } else if ((kind == "trade" || kind == "swap" || kind == "flow") && side == "sell") {
        if (lane == "native") native_sell_.update(s.recv_ns, mark); else cex_sell_.update(s.recv_ns, mark);
    }
    if (kind == "liquidation" && side == "buy") liquidation_buy_.update(s.recv_ns, mark);
    if (kind == "liquidation" && side == "sell") liquidation_sell_.update(s.recv_ns, mark);
    if (s.kalshi_return > 0.0) kalshi_up_.update(s.recv_ns, std::abs(s.kalshi_return) * 10.0);
    if (s.kalshi_return < 0.0) kalshi_down_.update(s.recv_ns, std::abs(s.kalshi_return) * 10.0);

    const double nb = native_buy_.decay_to(s.recv_ns), ns = native_sell_.decay_to(s.recv_ns);
    const double cb = cex_buy_.decay_to(s.recv_ns), cs = cex_sell_.decay_to(s.recv_ns);
    const double ku = kalshi_up_.decay_to(s.recv_ns), kd = kalshi_down_.decay_to(s.recv_ns);
    const double lb = liquidation_buy_.decay_to(s.recv_ns), ls = liquidation_sell_.decay_to(s.recv_ns);
    const double native_imb = (nb - ns) / (0.25 + nb + ns);
    const double cex_imb = (cb - cs) / (0.25 + cb + cs);
    const double kalshi_imb = (ku - kd) / (0.25 + ku + kd);
    const double liquidation_imb = (lb - ls) / (0.25 + lb + ls);
    const double imbalance = 0.38 * native_imb + 0.34 * cex_imb + 0.18 * kalshi_imb + 0.10 * liquidation_imb;
    const double imbalance_accel = imbalance_velocity_.update(imbalance, s.recv_ns);
    const double price_velocity = price_velocity_.update(0.55 * s.native_return + 0.35 * s.cex_return + 0.10 * s.kalshi_return, s.recv_ns);
    const double impact = std::abs(s.native_return + s.cex_return) / (1e-6 + nb + ns + cb + cs);
    const double impact_efficiency = impact_fast_.update(impact) - impact_slow_.update(impact);

    const double continuation = 2.5 * imbalance + 0.8 * imbalance_accel + 0.65 * price_velocity;
    const double exhaustion_hazard = std::abs(imbalance) * clamp(-signum(imbalance) * imbalance_accel, 0.0, 4.0)
        + clamp(-impact_efficiency, 0.0, 4.0) + 0.35 * std::abs(kalshi_imb - native_imb);
    const double reversal_hazard = exhaustion_hazard * signum(-imbalance) + 0.7 * (native_imb - kalshi_imb);
    const double resumed_hazard = previous_sign_ == 0 ? 0.0 : previous_sign_ * continuation - exhaustion_hazard;
    const double cascade_nonlinearity = imbalance * std::abs(imbalance) * (1.0 + 0.5 * std::abs(imbalance_accel));
    const double score = continuation + 1.1 * cascade_nonlinearity + 0.55 * (native_imb - kalshi_imb)
        + 0.35 * liquidation_imb + 0.25 * signum(s.tick_cross + s.bin_cross) * std::abs(imbalance);
    const double target = std::tanh(0.72 * score + 0.55 * reversal_hazard + 0.24 * resumed_hazard);
    if (std::abs(target) > 0.05) previous_sign_ = static_cast<int>(signum(target));
    previous_imbalance_ = imbalance;

    StrategySignal out;
    out.signed_target = target;
    out.directional_score = score;
    out.confidence = clamp(0.18 + 0.32 * std::abs(imbalance) + 0.18 * std::abs(score) + 0.10 * std::abs(impact_efficiency), 0.0, 1.0);
    out.exhaustion = exhaustion_hazard;
    out.reversal = reversal_hazard;
    out.resumed_leg = resumed_hazard;
    out.horizon_seconds = clamp(0.25 + 3.5 / (0.2 + nb + ns + cb + cs), 0.08, 12.0);
    out.diagnostics = {{"native_imbalance", native_imb}, {"cex_imbalance", cex_imb},
                       {"kalshi_imbalance", kalshi_imb}, {"liquidation_imbalance", liquidation_imb},
                       {"imbalance_acceleration", imbalance_accel}, {"impact_efficiency", impact_efficiency},
                       {"continuation_hazard", continuation}, {"exhaustion_hazard", exhaustion_hazard}};
    return out;
}

}  // namespace oracle
