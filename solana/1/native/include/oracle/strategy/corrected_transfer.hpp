#pragma once
#include "oracle/state.hpp"

namespace oracle {

class CorrectedTransferStrategy final : public Strategy {
public:
    StrategySignal update(const Event& event, const SharedState& state) override;
    const char* name() const override { return "corrected-transfer"; }
private:
    Ema u_fast_{0.40}, u_mid_{0.16}, u_slow_{0.045};
    Ema k_fast_{0.42}, k_mid_{0.17}, k_slow_{0.05};
    Derivative u_vel_, u_acc_, k_vel_, k_acc_;
    double previous_u_velocity_{0.0};
    double previous_k_velocity_{0.0};
    double previous_u_centered_{0.0};
    double previous_k_centered_{0.0};
    double signed_area_{0.0};
    int previous_sign_{0};
};

}  // namespace oracle
