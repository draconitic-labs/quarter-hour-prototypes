#pragma once
#include "oracle/state.hpp"

namespace oracle {

class HybridSlotStrategy final : public Strategy {
public:
    StrategySignal update(const Event& event, const SharedState& state) override;
    const char* name() const override { return "hybrid-slot-commitment"; }
private:
    Ema native_fast_{0.38}, native_slow_{0.07};
    Derivative velocity_, acceleration_;
    double last_velocity_{0.0};
    double saltation_memory_{0.0};
    int previous_sign_{0};
    std::uint64_t previous_slot_{0};
};

}  // namespace oracle
