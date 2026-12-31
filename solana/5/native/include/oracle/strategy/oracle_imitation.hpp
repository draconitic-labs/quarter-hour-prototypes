#pragma once
#include "oracle/state.hpp"

#include <array>

namespace oracle {

class OracleImitationStrategy final : public Strategy {
public:
    StrategySignal update(const Event& event, const SharedState& state) override;
    const char* name() const override { return "oracle-imitation"; }
private:
    static constexpr std::size_t N = 16;
    std::array<double, N> weights_{0.0, 0.55, 0.40, 0.25, 0.15, 0.10, 0.08, 0.18,
                                   0.0, 0.12, 0.10, 0.12, 0.08, 0.07, 0.35, 0.05};
    std::array<double, N> last_features_{};
    Ema u_fast_{0.42}, u_mid_{0.17}, u_slow_{0.045};
    Ema k_fast_{0.44}, k_mid_{0.18}, k_slow_{0.05};
    Derivative u_vel_, k_vel_, u_acc_, k_acc_;
    double previous_u_{0.0};
    double previous_k_{0.0};
    double area_{0.0};
    double learning_rate_{0.015};
    int previous_sign_{0};
};

}  // namespace oracle
