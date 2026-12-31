#include "oracle/strategy/hybrid_slot.hpp"
#include "oracle/math.hpp"

namespace oracle {

StrategySignal HybridSlotStrategy::update(const Event& e, const SharedState& s) {
    const double x = std::log(std::max(1e-9, 0.58 * s.native_price + 0.28 * s.cex_price + 0.14 * s.oracle_price));
    const double centered = native_fast_.update(x) - native_slow_.update(x);
    const double velocity = velocity_.update(centered, s.recv_ns);
    const double acceleration = acceleration_.update(velocity, s.recv_ns);
    const double entropy = entropy3(s.commitment_belief[0], s.commitment_belief[1], s.commitment_belief[2]);
    const double canonical_weight = s.commitment_belief[2] + 0.55 * s.commitment_belief[1] + 0.15 * s.commitment_belief[0];
    const double inclusion_field = (2.0 * s.inclusion_probability - 1.0) * (0.4 + 0.6 * s.leader_quality)
        - 0.8 * s.account_conflict - 0.12 * std::log1p(std::max(0.0, s.priority_fee));
    const bool slot_changed = previous_slot_ != 0 && s.slot != 0 && s.slot != previous_slot_;
    const double guard = s.tick_cross + s.bin_cross + s.fork_transition + (slot_changed ? 0.35 : 0.0);
    const double reset_direction = signum(e.number("reset_direction", velocity == 0.0 ? s.native_return : velocity));
    saltation_memory_ = 0.78 * saltation_memory_ + guard * reset_direction;
    const double phase_kernel = std::sin(2.0 * 3.14159265358979323846 * s.slot_phase);
    const double leader_kernel = (2.0 * s.leader_quality - 1.0) * (0.55 + 0.45 * phase_kernel);
    const double fork_discounted_momentum = canonical_weight * velocity - entropy * 0.15 * signum(velocity);
    const double score = 3.2 * fork_discounted_momentum + 0.45 * acceleration + 0.85 * inclusion_field
        + 0.70 * leader_kernel + 1.05 * saltation_memory_ + 0.35 * (s.buy_flow - s.sell_flow);
    const double exhaustion = previous_sign_ == 0 ? 0.0 : clamp(-previous_sign_ * (2.0 * acceleration + 0.7 * inclusion_field), -4.0, 4.0);
    const double reversal = clamp(exhaustion + saltation_memory_ - previous_sign_ * entropy * 0.3, -4.0, 4.0);
    const double resumed = previous_sign_ == 0 ? 0.0 : clamp(previous_sign_ * (3.0 * velocity + inclusion_field) - 0.5 * reversal, -4.0, 4.0);
    const double target = std::tanh(0.62 * score + 0.55 * reversal + 0.25 * resumed);
    if (std::abs(target) > 0.05) previous_sign_ = static_cast<int>(signum(target));
    previous_slot_ = s.slot;
    last_velocity_ = velocity;

    StrategySignal out;
    out.signed_target = target;
    out.directional_score = score;
    out.confidence = clamp(0.22 + 0.20 * std::abs(score) + 0.22 * canonical_weight - 0.08 * entropy, 0.0, 1.0);
    out.exhaustion = exhaustion;
    out.reversal = reversal;
    out.resumed_leg = resumed;
    out.horizon_seconds = clamp(0.35 + 2.4 * (1.0 - s.slot_phase) + 2.0 * entropy, 0.1, 8.0);
    out.diagnostics = {{"commitment_entropy", entropy}, {"canonical_weight", canonical_weight},
                       {"inclusion_field", inclusion_field}, {"leader_kernel", leader_kernel},
                       {"saltation_memory", saltation_memory_}, {"velocity", velocity}, {"acceleration", acceleration}};
    return out;
}

}  // namespace oracle
